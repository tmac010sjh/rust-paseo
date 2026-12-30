use std::{
    collections::{HashMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, Weak},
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
    Start(Sender, Receiver, Option<WorktreeCheck>),
    Missing(Sender, GitError),
}

pub(crate) struct WorktreeCheck {
    trees: Arc<Vec<Worktree>>,
    expires: Instant,
}

// A single rendezvous slot per shard, not a second result cache. The receiver
// stays at its initial version: only an unpublished, live scan may be joined.
struct RegistryScan {
    trees: Weak<Vec<Worktree>>,
    result: watch::Receiver<bool>,
}

impl WorktreeCheck {
    pub async fn validate(self, cache: &Cache) -> Option<Completed> {
        // Cap the number of local file checks even with a large output budget.
        const MAX_LINKS: usize = 256;
        let (main, linked) = self.trees.split_first()?;
        if linked.len() > MAX_LINKS || main.bare {
            return None;
        }
        // Different querying roots can have identical lists. Share only the
        // filesystem scan; keep each root's flight, Arc and expiry independent.
        let mut publish = None;
        let mut peer = None;
        if !linked.is_empty() {
            let shard = &cache.shards[mutation_shard(&main.path, cache.shards.len())];
            let mut slot = shard.scan.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(scan) = slot.as_ref()
                && let Ok(false) = scan.result.has_changed()
                && let Some(trees) = scan.trees.upgrade()
            {
                peer = Some((trees, scan.result.clone()));
            } else {
                let (sender, result) = watch::channel(false);
                *slot = Some(RegistryScan {
                    trees: Arc::downgrade(&self.trees),
                    result,
                });
                publish = Some(sender);
            }
        }
        // Compare outside the lock. On a collision or a different snapshot,
        // validate independently rather than relying on an unrelated verdict.
        let unchanged = if let Some((trees, mut result)) = peer
            && trees == self.trees
        {
            result.changed().await.ok()?;
            *result.borrow()
        } else {
            let trees = self.trees.clone();
            tokio::task::spawn_blocking(move || {
                let valid = Self::check_files(&trees).is_some();
                if let Some(sender) = publish {
                    sender.send_replace(valid);
                }
                valid
            })
            .await
            .ok()?
        };
        (unchanged && Instant::now() < self.expires).then_some(Completed {
            result: Ok(Value::Worktrees(self.trees)),
            expires: self.expires,
        })
    }

    // Only prove an unchanged ordinary files-backend registry; let Git handle
    // other layouts and ambiguous states.
    fn check_files(trees: &[Worktree]) -> Option<()> {
        let (main, linked) = trees.split_first()?;
        let common = main.path.join(".git");
        let mut packed = HashMap::new();
        check_head(&common, &common, main, &mut packed)?;
        let mut expected: HashMap<_, _> = linked
            .iter()
            .map(|tree| (tree.path.join(".git"), tree))
            .collect();
        if expected.len() != linked.len() {
            return None;
        }
        match std::fs::read_dir(common.join("worktrees")) {
            Ok(entries) => {
                // Every entry must consume a different cached row. A move edits
                // gitdir without necessarily renaming the registration itself.
                for entry in entries {
                    let entry = entry.ok()?;
                    if !entry.file_type().ok()?.is_dir() {
                        return None;
                    }
                    let admin = entry.path();
                    let marker =
                        crate::parse::path("worktrees", &admin_line(&admin.join("gitdir")).ok()?)
                            .ok()?;
                    let tree = expected.remove(&marker)?;
                    if !marker.is_file() || admin.join("locked").try_exists().ok()? {
                        return None;
                    }
                    check_head(&common, &admin, tree, &mut packed)?;
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
        if !expected.is_empty() {
            return None;
        }
        if !packed.is_empty() {
            check_packed_heads(&common, packed)?;
        }
        Some(())
    }
}

fn check_head<'a>(
    common: &Path,
    admin: &Path,
    tree: &'a Worktree,
    packed: &mut HashMap<&'a [u8], &'a [u8]>,
) -> Option<()> {
    if tree.locked.is_some() || tree.prunable.is_some() {
        return None;
    }
    let head = admin_line(&admin.join("HEAD")).ok()?;
    let oid = tree.head.as_ref()?.as_bytes();
    if tree.detached {
        return (head == oid).then_some(());
    }
    let branch = tree.branch.as_ref()?;
    if head.strip_prefix(b"ref: ")? != branch.as_bytes()
        || !branch.starts_with("refs/heads/")
        || !Path::new(branch)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
    {
        return None;
    }
    // A loose ref overrides an older packed value, even after automatic gc.
    match admin_line(&common.join(branch)) {
        Ok(value) => (value == oid).then_some(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => packed
            .insert(branch.as_bytes(), oid)
            .is_none()
            .then_some(()),
        Err(_) => None,
    }
}

// Read a small packed-refs file only once per list, not once per missing ref.
// An oversized file or an unrecognized record falls back to Git.
fn check_packed_heads(common: &Path, mut expected: HashMap<&[u8], &[u8]>) -> Option<()> {
    let bytes = admin_file(&common.join("packed-refs"), 64 * 1024).ok()?;
    let mut previous = &[][..];
    for line in bytes.strip_suffix(b"\n")?.split(|&b| b == b'\n') {
        if line.starts_with(b"# pack-refs with:") || line.starts_with(b"^") {
            continue;
        }
        let mut fields = line.splitn(2, |&b| b == b' ');
        let oid = fields.next()?;
        let name = fields.next()?;
        if name <= previous || expected.remove(name).is_some_and(|want| want != oid) {
            return None;
        }
        previous = name;
    }
    expected.is_empty().then_some(())
}

fn admin_line(path: &Path) -> io::Result<Vec<u8>> {
    let mut bytes = admin_file(path, 4096)?;
    if bytes.pop() != Some(b'\n') {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(bytes)
}

fn admin_file(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = Vec::new();
    if file.take(limit + 1).read_to_end(&mut bytes)? > limit as usize {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(bytes)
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
    scan: Mutex<Option<RegistryScan>>,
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
                    scan: Mutex::new(None),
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
                        Lookup::Start(sender, _, _) => Lookup::Missing(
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
        let mut check = None;
        if let Some(entry) = map.get(&key).filter(|e| e.identity == identity) {
            let sender = &entry.sender;
            let state = sender.borrow();
            match state.as_ref() {
                Some(completed) if now < completed.expires => {
                    // External changes to siblings need not touch this root's .git.
                    // Reserve one flight for both validation and any Git reload.
                    if let Ok(Value::Worktrees(trees)) = &completed.result {
                        check = Some(WorktreeCheck {
                            trees: trees.clone(),
                            expires: completed.expires,
                        });
                    } else {
                        return Ok(Lookup::Ready(completed.result.clone()));
                    }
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
        Ok(Lookup::Start(sender, receiver, check))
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
        let Lookup::Start(sender, _receiver, _) = lookup(collisions[0].clone()).unwrap() else {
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

#[cfg(test)]
#[path = "registry_tests.rs"]
mod registry_tests;
