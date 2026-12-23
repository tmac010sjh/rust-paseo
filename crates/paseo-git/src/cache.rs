use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Instant, SystemTime},
};

use tokio::sync::watch;

use crate::{
    Branch, BranchRef, DiffSummary, DiffTarget, GitError, Repository, Result, Status, Worktree,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Operation {
    Resolve,
    Probe,
    HeadBranch,
    Branches,
    Worktrees,
    Status,
    Diff(DiffTarget),
    BranchRefs { all_remotes: bool },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Key {
    pub cwd: PathBuf,
    pub operation: Operation,
}

#[derive(Clone)]
pub(crate) enum Value {
    Path(Arc<PathBuf>),
    Repository(Arc<Repository>),
    HeadBranch(Option<String>),
    Branches(Arc<Vec<Branch>>),
    BranchRefs(Arc<Vec<BranchRef>>),
    Worktrees(Arc<Vec<Worktree>>),
    Status(Arc<Status>),
    Diff(Arc<DiffSummary>),
}

#[derive(Clone)]
pub(crate) struct Completed {
    pub result: Result<Value>,
    pub expires: Instant,
}
pub(crate) type Sender = watch::Sender<Option<Completed>>;
pub(crate) type Receiver = watch::Receiver<Option<Completed>>;

pub(crate) enum Lookup {
    Ready(Result<Value>),
    Wait(Receiver),
    Start(Sender, Receiver),
    Missing(Sender, GitError),
}

// Directory modification times change during ordinary edits and Git writes.
// A gitfile (e.g. a linked tree's .git pointer) can be retargeted in place.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    #[cfg(unix)]
    file_id: (u64, u64),
    kind: std::fs::FileType,
    created: Option<SystemTime>,
    modified: Option<SystemTime>,
}

impl From<std::fs::Metadata> for Identity {
    fn from(meta: std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            #[cfg(unix)]
            file_id: (meta.dev(), meta.ino()),
            kind: meta.file_type(),
            created: meta.created().ok(),
            modified: if meta.is_file() {
                meta.modified().ok()
            } else {
                None
            },
        }
    }
}

struct Entry {
    // None identifies an absent input directory, never a repository result.
    identity: Option<Identity>,
    sender: Sender,
}

struct Shard {
    entries: Mutex<HashMap<Key, Entry>>,
    capacity: usize,
}
pub(crate) struct Cache {
    shards: Vec<Shard>,
}

const MAX_SHARDS: usize = 64;

impl Cache {
    pub fn new(capacity: usize) -> Self {
        // A small fixed shard count makes unrelated worktrees contend on the
        // same map mutex in the common 50+ worktree burst. Keep shard capacity
        // proportional to the configured hard entry limit while spreading keys
        // across more independent critical sections.
        let count = capacity.min(MAX_SHARDS);
        Self {
            shards: (0..count)
                .map(|i| Shard {
                    entries: Mutex::new(HashMap::new()),
                    capacity: capacity / count + usize::from(i < capacity % count),
                })
                .collect(),
        }
    }

    pub async fn lookup(&self, key: Key) -> Result<Lookup> {
        // Follow aliases for resolution, but validate results against the marker
        // at the canonical root, shared by every alias and subdirectory. Do both
        // before joining a flight and never hold a shard lock across filesystem IO.
        let meta = if key.operation == Operation::Resolve {
            match tokio::fs::metadata(&key.cwd).await {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // Publish this observation. A second lookup of the filesystem
                    // could put a newly created tree under the absent identity.
                    return Ok(match self.admit(key, None)? {
                        Lookup::Start(sender, _) => Lookup::Missing(
                            sender,
                            crate::runner::io_error("resolve working directory", e),
                        ),
                        lookup => lookup,
                    });
                }
                Err(e) => return Err(crate::runner::io_error("resolve working directory", e)),
            }
        } else {
            tokio::fs::metadata(key.cwd.join(".git"))
                .await
                .map_err(|e| crate::runner::io_error("identify working tree", e))?
        };
        self.admit(key, Some(meta.into()))
    }

    fn shard(&self, key: &Key) -> &Shard {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        &self.shards[hash.finish() as usize % self.shards.len()]
    }

    // End admission before Git can observe refs. Readers already subscribed still
    // receive this result; a replacement flight after invalidation is independent.
    pub fn seal_branch_read(&self, key: &Key, sender: &Sender) {
        let mut map = self
            .shard(key)
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map
            .get(key)
            .is_some_and(|entry| entry.sender.same_channel(sender))
        {
            map.remove(key);
        }
    }

    fn admit(&self, key: Key, identity: Option<Identity>) -> Result<Lookup> {
        let shard = self.shard(&key);
        let mut map = shard.entries.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        // Keep identity out of the shard key: a replacement takes the same slot
        // even at capacity. The old worker can publish only to its detached sender.
        if let Some(entry) = map.get(&key).filter(|e| e.identity == identity) {
            let sender = &entry.sender;
            let state = sender.borrow();
            match state.as_ref() {
                Some(completed) if now < completed.expires => {
                    return Ok(Lookup::Ready(completed.result.clone()));
                }
                None => return Ok(Lookup::Wait(sender.subscribe())),
                _ => {}
            }
        }
        map.remove(&key);
        if map.len() >= shard.capacity {
            // Never evict an active flight: that would turn pressure into a spawn
            // storm. Ready entries (expired first) can always be replaced.
            let victim = map
                .iter()
                .filter_map(|(key, entry)| {
                    entry
                        .sender
                        .borrow()
                        .as_ref()
                        .map(|v| (key.clone(), v.expires))
                })
                .min_by_key(|(_, expires)| *expires)
                .map(|(key, _)| key);
            if let Some(victim) = victim {
                map.remove(&victim);
            } else {
                return Err(GitError::Overloaded);
            }
        }
        let (sender, receiver) = watch::channel(None);
        map.insert(
            key,
            Entry {
                identity,
                sender: sender.clone(),
            },
        );
        Ok(Lookup::Start(sender, receiver))
    }

    pub fn invalidate(&self, roots: &[PathBuf]) {
        for shard in &self.shards {
            shard
                .entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain(|key, _| !roots.iter().any(|root| key.cwd.starts_with(root)));
        }
        // Removed flights still own their sender; existing readers get a result,
        // but that older snapshot can no longer become a cached value.
    }

    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .entries
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .len()
            })
            .sum()
    }
}

pub(crate) async fn receive(mut receiver: Receiver) -> Result<Value> {
    loop {
        if let Some(done) = receiver.borrow_and_update().as_ref() {
            return done.result.clone();
        }
        receiver
            .changed()
            .await
            .map_err(|_| GitError::WorkerStopped)?;
    }
}

pub(crate) fn mutation_shard(path: &Path, shards: usize) -> usize {
    let mut hash = DefaultHasher::new();
    path.hash(&mut hash);
    hash.finish() as usize % shards
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saturated_shard_preserves_flights_and_does_not_block_other_shards() {
        let cache = Cache::new(128);
        let identity = std::env::temp_dir().metadata().unwrap().into();
        let lookup = |key| cache.admit(key, Some(identity));
        let mut collisions = Vec::new();
        let mut other = None;
        for index in 0..10_000 {
            let key = Key {
                cwd: PathBuf::from(format!("tree-{index}")),
                operation: Operation::Status,
            };
            let mut hash = DefaultHasher::new();
            key.hash(&mut hash);
            if (hash.finish() as usize).is_multiple_of(MAX_SHARDS) {
                collisions.push(key);
            } else if other.is_none() {
                other = Some(key);
            }
            if collisions.len() == 3 && other.is_some() {
                break;
            }
        }
        assert_eq!(collisions.len(), 3);
        let Lookup::Start(sender, _receiver) = lookup(collisions[0].clone()).unwrap() else {
            panic!("first key must start");
        };
        assert!(matches!(
            lookup(collisions[1].clone()).unwrap(),
            Lookup::Start(..)
        ));
        assert!(matches!(
            lookup(collisions[2].clone()),
            Err(GitError::Overloaded)
        ));
        assert!(matches!(
            lookup(collisions[0].clone()).unwrap(),
            Lookup::Wait(_)
        ));
        assert!(matches!(lookup(other.unwrap()).unwrap(), Lookup::Start(..)));
        sender.send_replace(Some(Completed {
            result: Ok(Value::HeadBranch(None)),
            expires: Instant::now() + std::time::Duration::from_secs(60),
        }));
        assert!(matches!(
            lookup(collisions[2].clone()).unwrap(),
            Lookup::Start(..)
        ));
        assert!(matches!(
            lookup(collisions[1].clone()).unwrap(),
            Lookup::Wait(_)
        ));
        assert_eq!(cache.len(), 3);
    }

    #[test]
    fn cache_shards_scale_with_capacity_without_exceeding_entry_bound() {
        let cache = Cache::new(512);
        assert_eq!(cache.shards.len(), MAX_SHARDS);
        assert_eq!(cache.shards.iter().map(|s| s.capacity).sum::<usize>(), 512);
        assert!(cache.shards.iter().all(|s| s.capacity == 8));

        let tiny = Cache::new(1);
        assert_eq!(tiny.shards.len(), 1);
        assert_eq!(tiny.shards[0].capacity, 1);
    }
}
