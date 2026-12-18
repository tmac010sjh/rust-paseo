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

impl Cache {
    pub fn new(capacity: usize) -> Self {
        let count = capacity.min(16);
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
