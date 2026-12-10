use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use paseo_providers::{ProviderError, Singleflight};
use tokio::time::{sleep, timeout};

#[tokio::test]
async fn expired_failures_retry_and_recovered_successes_use_their_own_ttl() {
    let cache = Singleflight::new(Duration::from_millis(200), Duration::from_millis(50));
    let calls = Arc::new(AtomicUsize::new(0));
    let query = || {
        let calls = Arc::clone(&calls);
        cache.get_or_refresh(move || async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Err(ProviderError::Rpc("temporary".into()))
            } else {
                Ok(n)
            }
        })
    };
    assert!(query().await.is_err());
    assert!(query().await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    sleep(Duration::from_millis(70)).await;
    let first = query().await.unwrap();
    assert_eq!(*first, 1);
    sleep(Duration::from_millis(70)).await;
    let second = query().await.unwrap();
    assert!(
        Arc::ptr_eq(&first, &second),
        "success outlives the error TTL"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    sleep(Duration::from_millis(150)).await;
    assert_eq!(*query().await.unwrap(), 2);
}

#[tokio::test]
async fn a_panicking_loader_releases_waiters_and_is_negative_cached() {
    let cache = Singleflight::<usize>::new(Duration::from_secs(10), Duration::from_secs(10));
    let result = timeout(
        Duration::from_secs(2),
        cache.get_or_refresh(|| async {
            panic!("intentional fake loader failure");
            #[allow(unreachable_code)]
            Ok(1)
        }),
    )
    .await
    .unwrap();
    assert_eq!(result.unwrap_err(), ProviderError::TaskStopped);
    assert_eq!(
        cache.get_or_refresh(|| async { Ok(2) }).await.unwrap_err(),
        ProviderError::TaskStopped
    );
}
