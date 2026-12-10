//! Short-lived sharded index guards; callers cannot carry a guard across an await.

use std::collections::{HashMap, hash_map::RandomState};
use std::hash::{BuildHasher, Hash};
use tokio::sync::RwLock;

pub(crate) struct ShardedIndex<K, V> {
    hash: RandomState,
    shards: Box<[RwLock<HashMap<K, V>>]>,
}

impl<K: Eq + Hash, V> ShardedIndex<K, V> {
    pub(crate) fn new(shards: usize) -> Self {
        assert!(shards > 0, "shard count must be positive");
        Self {
            hash: RandomState::new(),
            shards: (0..shards).map(|_| RwLock::new(HashMap::new())).collect(),
        }
    }

    fn shard(&self, key: &K) -> &RwLock<HashMap<K, V>> {
        &self.shards[self.hash.hash_one(key) as usize % self.shards.len()]
    }

    pub(crate) async fn read<R>(&self, key: &K, f: impl FnOnce(Option<&V>) -> R) -> R {
        let shard = self.shard(key).read().await;
        f(shard.get(key))
    }

    pub(crate) async fn write<R>(&self, key: &K, f: impl FnOnce(&mut HashMap<K, V>) -> R) -> R {
        let mut shard = self.shard(key).write().await;
        f(&mut shard)
    }

    pub(crate) async fn collect<R>(&self, mut f: impl FnMut(&V) -> R) -> Vec<R> {
        let mut values = Vec::new();
        for shard in &self.shards {
            // This snapshot is intentionally not a transaction across shards.
            let shard = shard.read().await;
            values.extend(shard.values().map(&mut f));
        }
        values
    }
}
