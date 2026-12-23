use std::{
    fs,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use paseo_storage::{
    CreationRecord, CreationStore, StorageError, TtlPolicy, creation_identity, request_fingerprint,
    resource_identity, write_json_atomic,
};
use serde_json::json;
use tempfile::tempdir;

fn zero_ttl(budget: usize) -> TtlPolicy {
    TtlPolicy {
        completed_ttl: Duration::ZERO,
        abandoned_ttl: Duration::ZERO,
        orphan_claim_ttl: Duration::ZERO,
        scan_budget: budget,
    }
}

fn legacy_record(phase: &str) -> CreationRecord {
    serde_json::from_value(json!({
        "fingerprint": "legacy-fingerprint", "inFlight": null,
        "snapshot": {"kind": "agent", "idempotencyKey": "legacy", "revision": 1, "phase": phase, "agentId": "a", "workspaceId": null, "error": null}
    })).unwrap()
}

#[tokio::test]
async fn receipt_and_claim_replay_are_compatible_and_conflicts_are_rejected() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let fingerprint = request_fingerprint(&json!({"provider":"pi","cwd":"/tmp/example"}));
    let lease = store
        .begin(
            "agent",
            "request",
            fingerprint.clone(),
            json!({"agentId":"chosen-id"}),
        )
        .await
        .unwrap();
    let identity = creation_identity("agent", "request");
    assert_eq!(lease.identity(), identity);
    assert!(lease.claim("agent", "chosen-id", false).await.unwrap());
    assert!(!lease.claim("agent", "chosen-id", true).await.unwrap());
    assert_eq!(
        fs::read_to_string(
            dir.path()
                .join(format!("{}.claim", resource_identity("agent", "chosen-id")))
        )
        .unwrap(),
        identity
    );
    let mut record = lease.read().await.unwrap();
    record.snapshot["phase"] = json!("completed");
    record.snapshot["revision"] = json!(1);
    record
        .extra
        .insert("futureField".into(), json!({"keep": true}));
    lease.save(record.clone()).await.unwrap();
    drop(lease);
    let replay = store
        .begin(
            "agent",
            "request",
            fingerprint,
            json!({"agentId":"must-not-replace"}),
        )
        .await
        .unwrap();
    assert_eq!(replay.read().await.unwrap(), record);
    drop(replay);
    assert!(matches!(
        store
            .begin("agent", "request", "different".into(), json!({}))
            .await,
        Err(StorageError::RequestConflict)
    ));
    let other = store
        .begin("agent", "other-request", "fingerprint".into(), json!({}))
        .await
        .unwrap();
    assert!(matches!(
        other.claim("agent", "chosen-id", false).await,
        Err(StorageError::ResourceConflict)
    ));
    assert!(matches!(
        other.claim("workspace", "already-on-disk", true).await,
        Err(StorageError::ResourceConflict)
    ));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for suffix in ["json", "claim"] {
            let id = if suffix == "json" {
                identity.clone()
            } else {
                resource_identity("agent", "chosen-id")
            };
            assert_eq!(
                fs::metadata(dir.path().join(format!("{id}.{suffix}")))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_stores_singleflight_the_same_request_and_claim_races() {
    let dir = tempdir().unwrap();
    let executions = Arc::new(AtomicUsize::new(0));
    let mut tasks = Vec::new();
    for _ in 0..32 {
        // Independent instances deliberately do not share any in-memory locks.
        let store = CreationStore::new(dir.path());
        let executions = executions.clone();
        tasks.push(tokio::spawn(async move {
            let lease = store
                .begin(
                    "agent",
                    "same-request",
                    "same-fingerprint".into(),
                    json!({"agentId":"same-agent"}),
                )
                .await
                .unwrap();
            let mut record = lease.read().await.unwrap();
            if record.snapshot["phase"] == "accepted" {
                assert!(lease.claim("agent", "same-agent", false).await.unwrap());
                executions.fetch_add(1, Ordering::SeqCst);
                record.in_flight = Some("agent".into());
                lease.save(record.clone()).await.unwrap();
                tokio::task::yield_now().await;
                record.in_flight = None;
                record.snapshot["phase"] = json!("completed");
                lease.save(record).await.unwrap();
            }
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    let mut tasks = Vec::new();
    for i in 0..16 {
        let store = CreationStore::new(dir.path());
        tasks.push(tokio::spawn(async move {
            let lease = store
                .begin("workspace", &format!("w{i}"), "fp".into(), json!({}))
                .await
                .unwrap();
            lease.claim("workspace", "shared-resource", false).await
        }));
    }
    let mut winners = 0;
    for task in tasks {
        match task.await.unwrap() {
            Ok(true) => winners += 1,
            Err(StorageError::ResourceConflict) => (),
            result => panic!("unexpected claim result {result:?}"),
        }
    }
    assert_eq!(winners, 1);
}

#[tokio::test]
async fn active_execution_lease_protects_receipts_across_independent_store_cleanup() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let other = CreationStore::new(dir.path());
    let lease = store
        .begin("agent", "live", "fp".into(), json!({}))
        .await
        .unwrap();
    let mut record = lease.read().await.unwrap();
    record.snapshot["phase"] = json!("completed");
    lease.save(record).await.unwrap();
    assert!(lease.claim("agent", "live-id", false).await.unwrap());
    let future = SystemTime::now() + Duration::from_secs(30 * 24 * 3600);
    let report = other.cleanup_at(zero_ttl(100), future).await.unwrap();
    assert_eq!(report.removed_receipts, 0);
    assert!(report.skipped_active > 0);
    assert!(other.read("agent", "live").await.unwrap().is_some());
    assert!(
        tokio::time::timeout(
            Duration::from_millis(30),
            other.begin("agent", "live", "fp".into(), json!({}))
        )
        .await
        .is_err()
    );
    drop(lease);
    let resumed = other
        .begin("agent", "live", "fp".into(), json!({}))
        .await
        .unwrap();
    assert_eq!(resumed.read().await.unwrap().snapshot["phase"], "completed");
    drop(resumed);
    for _ in 0..3 {
        other.cleanup_at(zero_ttl(100), future).await.unwrap();
    }
    assert!(other.read("agent", "live").await.unwrap().is_none());
    assert!(
        !dir.path()
            .join(format!("{}.claim", resource_identity("agent", "live-id")))
            .exists()
    );
    assert_eq!(fs::read_dir(dir.path().join(".leases")).unwrap().count(), 0);
}

#[tokio::test]
async fn ttl_respects_terminal_abandoned_inflight_future_and_corrupt_files() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let now = SystemTime::now();
    let old = now - Duration::from_secs(2 * 24 * 3600);
    let very_old = now - Duration::from_secs(10 * 24 * 3600);
    let samples = [
        ("completed", "completed", None, old),
        ("failed", "failed", None, old),
        ("pending", "accepted", None, old),
        ("abandoned", "accepted", None, very_old),
        ("inflight", "failed", Some("prompt"), very_old),
        ("fresh", "completed", None, now),
        ("future", "completed", None, now + Duration::from_secs(3600)),
    ];
    for (key, phase, stage, modified) in samples {
        let id = creation_identity("agent", key);
        let mut record = legacy_record(phase);
        record.in_flight = stage.map(str::to_owned);
        let path = dir.path().join(format!("{id}.json"));
        write_json_atomic(&path, &record).unwrap();
        fs::File::open(path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }
    let corrupt = dir
        .path()
        .join(format!("{}.json", creation_identity("agent", "corrupt")));
    fs::write(&corrupt, b"bad-json").unwrap();
    fs::File::open(&corrupt)
        .unwrap()
        .set_modified(very_old)
        .unwrap();
    let orphan = dir
        .path()
        .join(format!("{}.claim", resource_identity("agent", "orphan")));
    fs::write(&orphan, creation_identity("agent", "nonexistent")).unwrap();
    fs::File::open(&orphan)
        .unwrap()
        .set_modified(very_old)
        .unwrap();
    let unknown = dir.path().join("unrelated.json");
    fs::write(&unknown, b"do not delete").unwrap();
    let report = store.cleanup_at(TtlPolicy::default(), now).await.unwrap();
    assert!(report.cycle_complete);
    assert_eq!(report.removed_receipts, 4);
    assert_eq!(report.removed_claims, 1);
    assert_eq!(report.skipped_in_flight, 1);
    assert_eq!(report.errors, 0);
    for key in ["pending", "inflight", "fresh", "future"] {
        assert!(store.read("agent", key).await.unwrap().is_some());
    }
    for key in ["completed", "failed", "abandoned", "corrupt"] {
        assert!(store.read("agent", key).await.unwrap().is_none());
    }
    assert_eq!(fs::read(&unknown).unwrap(), b"do not delete");
}

#[tokio::test]
async fn ttl_expires_at_the_inclusive_mtime_boundary_but_keeps_younger_receipt() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let now = SystemTime::now();
    let ttl = Duration::from_secs(3_600);
    for (key, modified) in [
        ("at-boundary", now - ttl),
        ("still-young", now - (ttl - Duration::from_secs(5))),
    ] {
        let id = creation_identity("agent", key);
        let path = dir.path().join(format!("{id}.json"));
        write_json_atomic(&path, &legacy_record("completed")).unwrap();
        fs::File::open(path)
            .unwrap()
            .set_modified(modified)
            .unwrap();
    }
    let report = store
        .cleanup_at(
            TtlPolicy {
                completed_ttl: ttl,
                abandoned_ttl: Duration::from_secs(7 * 24 * 3600),
                orphan_claim_ttl: Duration::from_secs(7 * 24 * 3600),
                scan_budget: 10,
            },
            now,
        )
        .await
        .unwrap();
    assert!(report.cycle_complete);
    assert_eq!(report.removed_receipts, 1);
    assert!(store.read("agent", "at-boundary").await.unwrap().is_none());
    assert!(store.read("agent", "still-young").await.unwrap().is_some());
}

#[tokio::test]
async fn old_claims_stay_while_owner_receipt_exists_and_orphan_leases_are_reaped() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let lease = store
        .begin("agent", "pending", "fp".into(), json!({}))
        .await
        .unwrap();
    lease
        .claim("agent", "protected-resource", false)
        .await
        .unwrap();
    drop(lease);
    let orphan_id = creation_identity("agent", "crashed-before-receipt");
    let orphan_lease = dir.path().join(".leases").join(&orphan_id);
    fs::write(&orphan_lease, b"").unwrap();
    let now = SystemTime::now() + Duration::from_secs(1);
    let policy = TtlPolicy {
        completed_ttl: Duration::from_secs(9999),
        abandoned_ttl: Duration::from_secs(9999),
        orphan_claim_ttl: Duration::ZERO,
        scan_budget: 100,
    };
    store.cleanup_at(policy, now).await.unwrap();
    assert!(
        dir.path()
            .join(format!(
                "{}.claim",
                resource_identity("agent", "protected-resource")
            ))
            .exists()
    );
    assert!(orphan_lease.exists());
    for _ in 0..3 {
        store.cleanup_at(zero_ttl(100), now).await.unwrap();
    }
    assert!(!orphan_lease.exists());
}

#[cfg(unix)]
#[tokio::test]
async fn ttl_does_not_follow_symbolic_links() {
    use std::os::unix::fs::symlink;
    let dir = tempdir().unwrap();
    let outside = tempdir().unwrap();
    let target = outside.path().join("must-remain.json");
    write_json_atomic(&target, &legacy_record("completed")).unwrap();
    symlink(
        &target,
        dir.path()
            .join(format!("{}.json", creation_identity("agent", "symlink"))),
    )
    .unwrap();
    let store = CreationStore::new(dir.path());
    assert_eq!(
        store
            .cleanup_at(zero_ttl(100), SystemTime::now() + Duration::from_secs(1))
            .await
            .unwrap()
            .removed_receipts,
        0
    );
    assert!(target.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_ttl_engine_removes_expired_files_and_shuts_down() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let path = dir
        .path()
        .join(format!("{}.json", creation_identity("agent", "expired")));
    write_json_atomic(&path, &legacy_record("completed")).unwrap();
    let engine = store
        .start_cleanup(zero_ttl(3), Duration::from_millis(5))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    engine.shutdown().await.unwrap();
    assert!(
        store
            .start_cleanup(zero_ttl(0), Duration::from_millis(5))
            .is_err()
    );
    assert!(store.start_cleanup(zero_ttl(10), Duration::ZERO).is_err());
}

#[tokio::test]
async fn unknown_outcome_receipt_survives_ttl_until_explicit_reconciliation() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let id = creation_identity("agent", "legacy");
    let mut record = legacy_record("failed");
    record.snapshot["outcomeUnknown"] = json!(true);
    write_json_atomic(&dir.path().join(format!("{id}.json")), &record).unwrap();
    let now = SystemTime::now() + Duration::from_secs(3600);
    let report = store.cleanup_at(zero_ttl(100), now).await.unwrap();
    assert_eq!(report.skipped_in_flight, 1);
    assert!(store.read("agent", "legacy").await.unwrap().is_some());
    let lease = store
        .begin("agent", "legacy", record.fingerprint.clone(), json!({}))
        .await
        .unwrap();
    record.snapshot["outcomeUnknown"] = json!(false);
    lease.save(record).await.unwrap();
    drop(lease);
    store.cleanup_at(zero_ttl(100), now).await.unwrap();
    assert!(store.read("agent", "legacy").await.unwrap().is_none());
}

#[tokio::test]
async fn incremental_sweeps_clear_9000_legacy_files_without_exceeding_budget() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let record = serde_json::to_vec(&legacy_record("completed")).unwrap();
    for index in 0..4500 {
        let owner = format!("{index:064x}");
        fs::write(dir.path().join(format!("{owner}.json")), &record).unwrap();
        fs::write(
            dir.path().join(format!("{:064x}.claim", index + 4500)),
            &owner,
        )
        .unwrap();
    }
    let started = Instant::now();
    let mut receipts = 0;
    let mut claims = 0;
    let mut ticks = 0;
    let future = SystemTime::now() + Duration::from_secs(1);
    while receipts + claims < 9000 && ticks < 1000 {
        let report = store.cleanup_at(zero_ttl(37), future).await.unwrap();
        assert!(report.scanned <= 37);
        assert_eq!(report.errors, 0);
        receipts += report.removed_receipts;
        claims += report.removed_claims;
        ticks += 1;
    }
    assert_eq!((receipts, claims), (4500, 4500));
    let leftovers = fs::read_dir(dir.path())
        .unwrap()
        .filter(|entry| entry.as_ref().unwrap().file_type().unwrap().is_file())
        .count();
    assert_eq!(leftovers, 0);
    let lock_count = fs::read_dir(dir.path().join(".locks")).unwrap().count();
    assert!(lock_count <= 64);
    println!(
        "TTL_9000_FILES elapsed_ms={} ticks={ticks} budget=37 persistent_stripe_files={lock_count}",
        started.elapsed().as_millis()
    );
}
