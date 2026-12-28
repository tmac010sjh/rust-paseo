use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn shutdown_between_lookup_and_reuse_closes_peer_and_does_not_pin_owner() {
    let f = Fixture::with_limit(1, "").await;
    let record = codex(&f).await;
    let (warm, pid) = peer(&f, &record).await;
    assert!(f.runs.park_warm_codex(&record.id, warm).await);
    tokio::task::yield_now().await;
    let owner = Arc::downgrade(&f.runs.inner);
    {
        let env = BTreeMap::new();
        let held = f.runs.inner.warm_codex.lock().await;
        let mut reuse = std::pin::pin!(f.runs.take_warm_codex(&record, &env));
        // Control-file I/O may still be pending. Stop admission while keeping
        // the parked session in place until the lookup rejects it.
        assert!(reuse.as_mut().now_or_never().is_none());
        f.runs.inner.shutting_down.store(true, Ordering::Release);
        drop(held);
        assert!(reuse.await.is_none());
    }
    assert!(exited(pid));
    assert!(f.runs.inner.warm_codex.lock().await.is_empty());
    assert!(f.logs("prompt").await.is_empty());
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
    drop(f);
    assert!(owner.upgrade().is_none());
    tokio::time::pause();
    tokio::time::advance(WARM_CODEX_IDLE_TTL + Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(owner.upgrade().is_none());
}
