//! Resource-local mutation queues. Weak entries disappear after the last waiter.
use std::sync::{Arc, Weak};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::sharded::ShardedIndex;

pub(crate) type ResourceLocks = ResourceTable<Mutex<()>>;

pub(crate) struct ResourceTable<T>(ShardedIndex<String, Weak<T>>);

impl<T> Default for ResourceTable<T> {
    fn default() -> Self {
        Self(ShardedIndex::new(32))
    }
}

impl<T: Default> ResourceTable<T> {
    pub(crate) async fn get(&self, key: String) -> Arc<T> {
        self.0
            .write(&key.clone(), |shard| {
                // Reclaim idle keys without retaining a lock per historical request.
                shard.retain(|_, lock| lock.strong_count() > 0);
                if let Some(lock) = shard.get(&key).and_then(Weak::upgrade) {
                    lock
                } else {
                    let lock = Arc::new(T::default());
                    shard.insert(key, Arc::downgrade(&lock));
                    lock
                }
            })
            .await
    }
}

impl ResourceLocks {
    pub(crate) async fn lock(&self, key: String) -> OwnedMutexGuard<()> {
        self.get(key).await.lock_owned().await
    }
}
