//! Force refresh fences for the public Provider catalog; no subprocesses.
use paseo_providers::Singleflight;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::Semaphore;

#[tokio::test]
async fn forced_refresh_joins_running_work_and_overlapping_completed_requests() {
    let cache = Singleflight::new(Duration::from_secs(60), Duration::from_secs(60));
    assert_eq!(*cache.get_or_refresh(|| async { Ok(0) }).await.unwrap(), 0);
    let since = Instant::now();
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Semaphore::new(0));
    let release = Arc::new(Semaphore::new(0));
    let (c, count, start, gate) = (
        cache.clone(),
        calls.clone(),
        started.clone(),
        release.clone(),
    );
    let loader = tokio::spawn(async move {
        c.get_or_refresh_since(Some(since), move || async move {
            count.fetch_add(1, Ordering::SeqCst);
            start.add_permits(1);
            gate.acquire().await.unwrap().forget();
            Ok(1)
        })
        .await
    });
    started.acquire().await.unwrap().forget();
    loader.abort(); // Refresh lifetime belongs to the cache, not its caller.
    let mut waiters = tokio::task::JoinSet::new();
    for _ in 0..24 {
        let cache = cache.clone();
        waiters.spawn(async move {
            cache
                .get_or_refresh_since(Some(since), || async { panic!("duplicate refresh") })
                .await
        });
    }
    release.add_permits(1);
    while let Some(row) = waiters.join_next().await {
        assert_eq!(*row.unwrap().unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(*cache.get_or_refresh(|| async { Ok(99) }).await.unwrap(), 1);
    assert_eq!(
        *cache
            .get_or_refresh_since(Some(Instant::now()), || async { Ok(2) })
            .await
            .unwrap(),
        2
    );
}
