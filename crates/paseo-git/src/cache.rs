use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Instant,
};

use tokio::sync::watch;

use crate::{Branch, DiffSummary, DiffTarget, GitError, Repository, Result, Status, Worktree};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Operation {
    Resolve,
    Probe,
    HeadBranch,
    Branches,
    Worktrees,
    Status,
    Diff(DiffTarget),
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
}

struct Shard {
    entries: Mutex<HashMap<Key, Sender>>,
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

    pub fn lookup(&self, key: Key) -> Result<Lookup> {
        let mut hash = DefaultHasher::new();
        key.hash(&mut hash);
        let shard = &self.shards[hash.finish() as usize % self.shards.len()];
        let mut map = shard.entries.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if let Some(sender) = map.get(&key) {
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
                .filter_map(|(key, sender)| {
                    sender.borrow().as_ref().map(|v| (key.clone(), v.expires))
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
        map.insert(key, sender.clone());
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
        let Lookup::Start(sender, _receiver) = cache.lookup(collisions[0].clone()).unwrap() else {
            panic!("first key must start");
        };
        assert!(matches!(
            cache.lookup(collisions[1].clone()).unwrap(),
            Lookup::Start(..)
        ));
        assert!(matches!(
            cache.lookup(collisions[2].clone()),
            Err(GitError::Overloaded)
        ));
        assert!(matches!(
            cache.lookup(collisions[0].clone()).unwrap(),
            Lookup::Wait(_)
        ));
        assert!(matches!(
            cache.lookup(other.unwrap()).unwrap(),
            Lookup::Start(..)
        ));
        sender.send_replace(Some(Completed {
            result: Ok(Value::HeadBranch(None)),
            expires: Instant::now() + std::time::Duration::from_secs(60),
        }));
        assert!(matches!(
            cache.lookup(collisions[2].clone()).unwrap(),
            Lookup::Start(..)
        ));
        assert!(matches!(
            cache.lookup(collisions[1].clone()).unwrap(),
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
