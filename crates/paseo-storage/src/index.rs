use std::{
    collections::{
        HashMap,
        hash_map::{Entry, RandomState},
    },
    hash::BuildHasher,
    sync::{Arc, RwLock, Weak},
};

use tokio::sync::Mutex;

const SHARDS: usize = 32;

/// Index guards never survive an await or disk access.
pub(crate) struct ShardedIndex<T> {
    shards: [RwLock<HashMap<String, Arc<T>>>; SHARDS],
    hasher: RandomState,
}

impl<T> Default for ShardedIndex<T> {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(HashMap::new())),
            hasher: RandomState::new(),
        }
    }
}

impl<T> ShardedIndex<T> {
    fn shard(&self, key: &str) -> usize {
        self.hasher.hash_one(key) as usize % SHARDS
    }

    /// Exclusive access during initial load; no shard lock or second lookup.
    pub fn entry(&mut self, key: String) -> Entry<'_, String, Arc<T>> {
        let shard = self.shard(&key);
        self.shards[shard]
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
    }

    pub fn get(&self, key: &str) -> Option<Arc<T>> {
        self.shards[self.shard(key)]
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get(key)
            .cloned()
    }

    pub fn insert(&self, key: String, value: T) {
        self.shards[self.shard(&key)]
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, Arc::new(value));
    }

    pub fn remove(&self, key: &str) {
        self.shards[self.shard(key)]
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(key);
    }

    pub fn values(&self) -> Vec<Arc<T>> {
        self.shards
            .iter()
            .flat_map(|shard| {
                shard
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .values()
                    .cloned()
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

impl<T> ShardedIndex<Weak<T>> {
    /// Caller serializes creation for a given key. Prune dead entries locally,
    /// without holding any shard guard across file access.
    pub fn insert_weak(&self, key: String, value: &Arc<T>) {
        let mut shard = self.shards[self.shard(&key)]
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if shard.len() >= 64 {
            shard.retain(|_, item| item.strong_count() > 0);
        }
        shard.insert(key, Arc::new(Arc::downgrade(value)));
    }
}

/// Weak entries are reclaimed; a daemon processing many short-lived IDs does not
/// retain one mutex per historical request. The same live key always gets one lock.
#[derive(Default)]
pub(crate) struct KeyedLocks<T = ()> {
    shards: [std::sync::Mutex<HashMap<String, Weak<Mutex<T>>>>; SHARDS],
    hasher: RandomState,
}

impl<T: Default> KeyedLocks<T> {
    pub fn get(&self, key: &str) -> Arc<Mutex<T>> {
        let bucket = self.hasher.hash_one(key) as usize % SHARDS;
        let mut shard = self.shards[bucket]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(lock) = shard.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        if shard.len() >= 64 {
            shard.retain(|_, lock| lock.strong_count() > 0);
        }
        let lock = Arc::new(Mutex::new(T::default()));
        shard.insert(key.to_string(), Arc::downgrade(&lock));
        lock
    }
}
