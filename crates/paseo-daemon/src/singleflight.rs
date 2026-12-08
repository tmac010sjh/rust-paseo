//! Per-key, cancel-safe Singleflight with a completion-based success TTL.

use crate::sharded::ShardedIndex;
use std::{collections::HashMap, future::Future, hash::Hash, sync::Arc, time::Duration};
use tokio::{sync::OnceCell, time::Instant};

type Flight<V> = Arc<OnceCell<Cached<V>>>;

struct Cached<V> {
    expires_at: Instant,
    value: Arc<V>,
}

/// Successful results are shared for TTL; failures and cancelled initializers retry.
/// The key set should be bounded (e.g. the installed provider IDs).
pub struct RefreshCache<K, V> {
    entries: ShardedIndex<K, Flight<V>>,
    ttl: Duration,
}

impl<K: Clone + Eq + Hash, V> RefreshCache<K, V> {
    pub fn new(shards: usize, ttl: Duration) -> Self {
        Self {
            entries: ShardedIndex::new(shards),
            ttl,
        }
    }

    pub async fn get_or_try_init<E, F, Fut>(&self, key: K, init: F) -> Result<Arc<V>, E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
    {
        let cell = self
            .entries
            .write(&key, |entries: &mut HashMap<K, Flight<V>>| {
                let cell = entries
                    .entry(key.clone())
                    .or_insert_with(|| Arc::new(OnceCell::new()));
                if cell
                    .get()
                    .is_some_and(|cached| cached.expires_at <= Instant::now())
                {
                    *cell = Arc::new(OnceCell::new());
                }
                cell.clone()
            })
            .await;
        let cached = cell
            .get_or_try_init(|| async {
                let value = init().await?;
                Ok(Cached {
                    expires_at: Instant::now() + self.ttl,
                    value: Arc::new(value),
                })
            })
            .await?;
        Ok(cached.value.clone())
    }
}
