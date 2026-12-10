//! Resource-local mutation queues. Weak entries disappear after the last waiter.
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::sharded::ShardedIndex;

pub(crate) struct ResourceLocks(ShardedIndex<String, Weak<Mutex<()>>>);

impl Default for ResourceLocks {
    fn default() -> Self {
        Self(ShardedIndex::new(32))
    }
}

impl ResourceLocks {
    pub(crate) async fn lock(&self, key: String) -> OwnedMutexGuard<()> {
        let lock = self
            .0
            .write(&key.clone(), |shard| {
                // Reclaim idle keys without retaining a lock per historical request.
                shard.retain(|_, lock| lock.strong_count() > 0);
                if let Some(lock) = shard.get(&key).and_then(Weak::upgrade) {
                    lock
                } else {
                    let lock = Arc::new(Mutex::new(()));
                    shard.insert(key, Arc::downgrade(&lock));
                    lock
                }
            })
            .await;
        lock.lock_owned().await
    }
}
