//! Per-provider singleflight with success *and failure* TTLs.
use std::{
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tokio::sync::watch;

use crate::ProviderError;

type CachedResult<T> = Result<Arc<T>, ProviderError>;
type Flight<T> = watch::Receiver<Option<CachedResult<T>>>;

struct State<T> {
    ready: Option<(Instant, Instant, CachedResult<T>)>,
    flight: Option<Flight<T>>,
}

struct Inner<T> {
    state: Mutex<State<T>>,
    success_ttl: Duration,
    error_ttl: Duration,
}

pub struct Singleflight<T>(Arc<Inner<T>>);

impl<T> Clone for Singleflight<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: Send + Sync + 'static> Singleflight<T> {
    pub fn new(success_ttl: Duration, error_ttl: Duration) -> Self {
        Self(Arc::new(Inner {
            state: Mutex::new(State {
                ready: None,
                flight: None,
            }),
            success_ttl,
            error_ttl,
        }))
    }

    pub async fn get_or_refresh<F, Fut>(&self, load: F) -> CachedResult<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, ProviderError>> + Send + 'static,
    {
        self.get_or_refresh_since(None, load).await
    }

    /// Force a refresh unless an overlapping request has already completed one.
    /// A running loader is always joined, including one that began before `since`.
    /// Completion time is fenced under this key's metadata lock, not a global lock.
    pub async fn get_or_refresh_since<F, Fut>(
        &self,
        since: Option<Instant>,
        load: F,
    ) -> CachedResult<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, ProviderError>> + Send + 'static,
    {
        let mut rx = {
            // Only the metadata of this provider's catalog is locked, never I/O or await.
            let mut state = self.0.state.lock().expect("catalog metadata lock");
            if let Some((deadline, completed, result)) = &state.ready
                && Instant::now() < *deadline
                && since.is_none_or(|since| *completed >= since)
            {
                return result.clone();
            }
            if let Some(rx) = &state.flight {
                rx.clone()
            } else {
                let (tx, rx) = watch::channel(None);
                state.flight = Some(rx.clone());
                let inner = Arc::clone(&self.0);
                // The refresh is owned by the cache, not by the first requester's lifetime.
                tokio::spawn(async move {
                    let result = tokio::spawn(async move { load().await })
                        .await
                        .unwrap_or(Err(ProviderError::TaskStopped))
                        .map(Arc::new);
                    let ttl = if result.is_ok() {
                        inner.success_ttl
                    } else {
                        inner.error_ttl
                    };
                    let mut state = inner.state.lock().expect("catalog metadata lock");
                    let completed = Instant::now();
                    state.ready = Some((completed + ttl, completed, result.clone()));
                    state.flight = None;
                    tx.send_replace(Some(result));
                });
                rx
            }
        };
        loop {
            if let Some(result) = rx.borrow_and_update().clone() {
                return result;
            }
            rx.changed().await.map_err(|_| ProviderError::TaskStopped)?;
        }
    }
}
