#![cfg(target_os = "linux")]

use std::{path::Path, sync::Arc, time::Duration};

use paseo_daemon::lifecycle::{
    creation_cleanup::{CreationCleanup, CreationCleanupConfig},
    log_worker::{LogWorker, LogWorkerConfig},
    metrics::RuntimeMetrics,
};
use paseo_storage::{CreationLease, CreationStore, TtlPolicy};
use serde_json::json;
use tokio::time::{sleep, timeout};

async fn completed(store: &CreationStore, key: &str) -> CreationLease {
    let lease = store
        .begin("agent", key, "fixture-fp".into(), json!({}))
        .await
        .unwrap();
    let mut record = lease.read().await.unwrap();
    record.snapshot["phase"] = json!("completed");
    lease.save(record).await.unwrap();
    assert!(lease.claim("agent", key, false).await.unwrap());
    lease
}

async fn collected(store: &CreationStore, key: &str, metrics: &RuntimeMetrics, target: u64) {
    timeout(Duration::from_secs(5), async {
        loop {
            if store.read("agent", key).await.unwrap().is_none()
                && metrics.health_response().1.gc_removed == target
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn zero_ttl() -> CreationCleanupConfig {
    CreationCleanupConfig {
        policy: TtlPolicy {
            completed_ttl: Duration::ZERO,
            abandoned_ttl: Duration::ZERO,
            orphan_claim_ttl: Duration::ZERO,
            scan_budget: 256,
        },
        interval: Duration::from_millis(10),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn periodic_cleanup_counts_every_sweep_protects_leases_and_joins_before_logs_close() {
    let home = tempfile::tempdir().unwrap();
    let store = CreationStore::new(home.path().join("creations"));
    let metrics = Arc::new(RuntimeMetrics::default());
    let logs = LogWorker::start(
        home.path(),
        "fixture-host".into(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    let first = completed(&store, "first").await;
    let active = completed(&store, "active").await;
    drop(first);
    let cleanup =
        CreationCleanup::start(store.clone(), zero_ttl(), metrics.clone(), logs.handle()).unwrap();
    // Receipt + lease + resource claim are three independently removed files.
    collected(&store, "first", &metrics, 3).await;
    assert!(store.read("agent", "active").await.unwrap().is_some());
    assert_eq!(metrics.health_response().1.gc_removed, 3);
    let second = completed(&store, "second").await;
    drop(second);
    collected(&store, "second", &metrics, 6).await;
    assert!(store.read("agent", "active").await.unwrap().is_some());
    drop(active);
    collected(&store, "active", &metrics, 9).await;
    cleanup.shutdown().await.unwrap();
    let after = completed(&store, "after-shutdown").await;
    drop(after);
    sleep(Duration::from_millis(50)).await;
    assert!(
        store
            .read("agent", "after-shutdown")
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(metrics.health_response().1.gc_removed, 9);
    logs.shutdown().await.unwrap();
    let rows = events(home.path());
    assert!(rows.iter().filter(|event| *event == "gc_complete").count() >= 3);
    assert!(!rows.iter().any(|event| event == "gc_failed"));
}

fn events(home: &Path) -> Vec<String> {
    std::fs::read_to_string(home.join("daemon.log"))
        .unwrap()
        .lines()
        .map(|line| {
            serde_json::from_str::<serde_json::Value>(line).unwrap()["event"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn cleanup_errors_are_logged_without_paths_and_do_not_stop_the_service() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("private-invalid-directory");
    std::fs::write(&path, "not a directory").unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let logs = LogWorker::start(
        home.path(),
        "fixture-host".into(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    let cleanup = CreationCleanup::start(
        CreationStore::new(path),
        zero_ttl(),
        metrics.clone(),
        logs.handle(),
    )
    .unwrap();
    timeout(Duration::from_secs(3), async {
        loop {
            if std::fs::read_to_string(home.path().join("daemon.log"))
                .unwrap()
                .contains("gc_failed")
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cleanup.shutdown().await.unwrap();
    logs.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.gc_removed, 0);
    let raw = std::fs::read_to_string(home.path().join("daemon.log")).unwrap();
    assert!(!raw.contains("private-invalid-directory"));
    assert!(!raw.contains(home.path().to_str().unwrap()));
    assert!(events(home.path()).iter().all(|event| event == "gc_failed"));
}

#[tokio::test]
async fn cleanup_rejects_unbounded_or_zero_timer_configuration_before_spawning() {
    let home = tempfile::tempdir().unwrap();
    let store = CreationStore::new(home.path().join("creations"));
    let metrics = Arc::new(RuntimeMetrics::default());
    let logs = LogWorker::start(
        home.path(),
        "fixture-host".into(),
        LogWorkerConfig::default(),
        metrics.clone(),
    )
    .await
    .unwrap();
    let mut configurations = [zero_ttl(), zero_ttl()];
    configurations[0].interval = Duration::ZERO;
    configurations[1].policy.scan_budget = 0;
    for config in configurations {
        assert!(matches!(
            CreationCleanup::start(store.clone(), config, metrics.clone(), logs.handle()),
            Err(error) if error.kind() == std::io::ErrorKind::InvalidInput
        ));
    }
    logs.shutdown().await.unwrap();
}
