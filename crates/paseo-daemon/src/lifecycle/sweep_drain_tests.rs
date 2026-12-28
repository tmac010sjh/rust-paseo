use super::*;
use crate::lifecycle::log_worker::{LogWorker, LogWorkerConfig};
use std::fs;
use tokio::time::timeout;

#[tokio::test]
async fn failed_stripe_is_reported_without_losing_the_receipt_and_next_sweep_recovers() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("creations");
    let store = CreationStore::new(root.clone());
    let lease = store
        .begin("agent", "pending", "fp".into(), serde_json::json!({}))
        .await
        .unwrap();
    drop(lease);
    let metrics = Arc::new(RuntimeMetrics::default());
    let logs = LogWorker::start(
        home.path(),
        "test".into(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    let locks = root.join(".locks");
    fs::rename(&locks, home.path().join("saved")).unwrap();
    fs::write(&locks, b"blocked").unwrap();
    let mut config = CreationCleanupConfig::default();
    config.policy.abandoned_ttl = Duration::ZERO;
    config.interval = Duration::from_millis(30);
    let cleanup = CreationCleanup::start(
        store.clone(),
        config.clone(),
        metrics.clone(),
        logs.handle(),
    )
    .unwrap();
    let path = home.path().join("daemon.log");
    timeout(Duration::from_secs(5), async {
        while !fs::read_to_string(&path).unwrap().contains("gc_failed") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cleanup.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.gc_removed, 0);
    assert!(store.read("agent", "pending").await.unwrap().is_some());
    fs::remove_file(&locks).unwrap();
    fs::rename(home.path().join("saved"), &locks).unwrap();
    let cleanup =
        CreationCleanup::start(store.clone(), config, metrics.clone(), logs.handle()).unwrap();
    timeout(Duration::from_secs(5), async {
        while metrics.health_response().1.gc_removed == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cleanup.shutdown().await.unwrap();
    assert!(store.read("agent", "pending").await.unwrap().is_none());
    assert_eq!(metrics.health_response().1.gc_removed, 2);
    logs.shutdown().await.unwrap();
    let raw = fs::read_to_string(path).unwrap();
    assert!(raw.contains("gc_complete"));
    assert!(!raw.contains(home.path().to_str().unwrap()));
}

#[tokio::test]
async fn drop_stops_the_timer_and_joining_after_handles_are_taken_is_idempotent() {
    let home = tempfile::tempdir().unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let logs = LogWorker::start(
        home.path(),
        "test".into(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    let mut cleanup = CreationCleanup::start(
        CreationStore::new(home.path().join("creations")),
        Default::default(),
        metrics.clone(),
        logs.handle(),
    )
    .unwrap();
    let task = cleanup.task.take().unwrap();
    drop(cleanup);
    timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap();
    let drained = CreationCleanup {
        stop: None,
        task: None,
    };
    drained.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.gc_removed, 0);
    logs.shutdown().await.unwrap();
}
