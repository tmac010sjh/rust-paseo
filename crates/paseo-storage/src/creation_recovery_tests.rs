#[path = "isolated_cleanup.rs"]
mod isolated_cleanup;
use super::*;

#[tokio::test]
async fn invalid_updates_cannot_change_receipt_or_reassign_identity() {
    let home = tempfile::tempdir().unwrap();
    let store = CreationStore::new(home.path());
    for (kind, snapshot, reason) in [
        (
            "task",
            json!({}),
            "creation kind must be agent or workspace",
        ),
        ("agent", Value::Null, "creation snapshot must be an object"),
    ] {
        assert!(
            matches!(store.begin(kind,"k","f".into(),snapshot).await,Err(StorageError::Invalid(msg)) if msg==reason)
        );
    }
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    let lease = store
        .begin("agent", "k", "f".into(), json!({"extra":42}))
        .await
        .unwrap();
    let path = receipt_path(&store.inner, lease.identity());
    let original = fs::read(&path).unwrap();
    let record = lease.read().await.unwrap();
    for (field, value) in [
        ("kind", json!("task")),
        ("idempotencyKey", json!(false)),
        ("revision", json!(-1)),
        ("phase", json!("unknown")),
        ("agentId", json!(0)),
        ("outcomeUnknown", json!("true")),
    ] {
        let mut bad = record.clone();
        bad.snapshot[field] = value;
        assert!(matches!(
            lease.save(bad).await,
            Err(StorageError::Invalid("invalid creation snapshot"))
        ));
        assert_eq!(fs::read(&path).unwrap(), original);
    }
    for bad in [
        CreationRecord {
            snapshot: Value::Null,
            ..record.clone()
        },
        CreationRecord {
            fingerprint: String::new(),
            ..record.clone()
        },
    ] {
        assert!(matches!(
            lease.save(bad).await,
            Err(StorageError::Invalid("invalid creation receipt"))
        ));
    }
    let mut bad = record.clone();
    bad.in_flight = Some("bad".into());
    assert!(matches!(
        lease.save(bad).await,
        Err(StorageError::Invalid("invalid creation stage"))
    ));
    let mut other = record.clone();
    other.snapshot["idempotencyKey"] = json!("other");
    for bad in [
        other,
        CreationRecord {
            fingerprint: "other".into(),
            ..record.clone()
        },
    ] {
        assert!(matches!(
            lease.save(bad).await,
            Err(StorageError::RequestConflict)
        ));
    }
    assert_eq!(fs::read(&path).unwrap(), original);
    drop(lease);
    assert_eq!(
        CreationStore::new(home.path())
            .read("agent", "k")
            .await
            .unwrap(),
        Some(record)
    );
}

#[tokio::test]
async fn sweep_distinguishes_locked_orphan_and_unreadable_leases() {
    if isolated_cleanup::run_cleanup_in_child(
        "creations::boundary_tests::sweep_distinguishes_locked_orphan_and_unreadable_leases",
    ) {
        return;
    }
    use std::os::unix::ffi::OsStrExt;
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("store");
    let store = CreationStore::new(&dir);
    let policy = TtlPolicy {
        abandoned_ttl: Duration::ZERO,
        orphan_claim_ttl: Duration::ZERO,
        ..Default::default()
    };
    let sweep = || store.cleanup(policy.clone());
    assert!(sweep().await.unwrap().cycle_complete);
    let lease = store
        .begin("agent", "k", "f".into(), json!({}))
        .await
        .unwrap();
    let receipt = receipt_path(&store.inner, lease.identity());
    let orphan = lease_path(&store.inner, lease.identity());
    fs::remove_file(&receipt).unwrap();
    assert!(matches!(
        lease.read().await,
        Err(StorageError::Invalid("leased receipt is missing"))
    ));
    let unrelated = dir.join(std::ffi::OsStr::from_bytes(b"other-\xff"));
    fs::write(&unrelated, b"unknown").unwrap();
    let claim = dir.join(format!("{}.claim", "c".repeat(64)));
    fs::write(&claim, [255]).unwrap();
    let foreign = dir.join("not-a-receipt");
    fs::write(&foreign, b"keep").unwrap();
    let report = sweep().await.unwrap();
    assert_eq!((report.removed_claims, report.skipped_active), (1, 1));
    assert!(!claim.exists() && orphan.exists());
    let stripe = stripe_lock(&store.inner, lease.identity(), false)
        .unwrap()
        .unwrap();
    drop(lease);
    assert_eq!(sweep().await.unwrap().skipped_active, 1);
    assert!(orphan.exists());
    drop(stripe);
    assert_eq!(sweep().await.unwrap().removed_lease_files, 1);
    assert!(!orphan.exists());
    fs::write(&receipt, b"{").unwrap();
    fs::create_dir(&orphan).unwrap();
    assert_eq!(sweep().await.unwrap().errors, 1);
    assert_eq!(fs::read(&receipt).unwrap(), b"{");
    fs::remove_dir(&orphan).unwrap();
    assert_eq!(sweep().await.unwrap().removed_receipts, 1);
    assert_eq!(fs::read(&unrelated).unwrap(), b"unknown");
    assert_eq!(fs::read(&foreign).unwrap(), b"keep");
    let handle = store
        .start_cleanup(policy, Duration::from_secs(60))
        .unwrap();
    drop(handle);
}

#[test]
fn sweep_rechecks_removed_and_replaced_receipts_after_enumeration() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("receipts");
    fs::create_dir(&dir).unwrap();
    let store = CreationStore::new(&dir);
    let id = "b".repeat(64);
    let receipt = receipt_path(&store.inner, &id);
    let policy = TtlPolicy {
        abandoned_ttl: Duration::ZERO,
        ..Default::default()
    };
    let mut report = CleanupReport::default();
    for replacement in [false, true] {
        fs::write(&receipt, b"old").unwrap();
        let entry = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap())
            .find(|e| e.path() == receipt)
            .unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::remove_file(&receipt).unwrap();
        if replacement {
            fs::create_dir(&receipt).unwrap();
            fs::write(receipt.join("keep"), b"new").unwrap();
        }
        clean_entry(
            &store.inner,
            entry,
            false,
            &policy,
            SystemTime::now(),
            &mut report,
        )
        .unwrap();
        assert_eq!((report.removed_receipts, report.errors), (0, 0));
        assert_eq!(receipt.exists(), replacement);
    }
    assert_eq!(fs::read(receipt.join("keep")).unwrap(), b"new");
    fs::create_dir(dir.join(".leases")).unwrap();
    let lease = lease_path(&store.inner, &id);
    fs::create_dir(&lease).unwrap();
    assert!(
        matches!(try_lease(&store.inner,&id,false),Err(StorageError::Io(e)) if e.kind()!=io::ErrorKind::NotFound)
    );
    let not_dir = dir.join("foreign");
    fs::write(&not_dir, b"original").unwrap();
    let foreign = CreationStore::new(&not_dir);
    assert!(
        matches!(sweep(&foreign.inner,&policy,SystemTime::now()),Err(StorageError::Io(e)) if e.kind()==io::ErrorKind::NotADirectory)
    );
    assert_eq!(fs::read(not_dir).unwrap(), b"original");
}

#[tokio::test]
async fn background_cleanup_reports_real_directory_failure_then_recovers_and_releases_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("receipts");
    fs::write(&root, b"unrelated").unwrap();
    let store = CreationStore::new(&root);
    let worker = store
        .start_cleanup(TtlPolicy::default(), Duration::from_millis(10))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while worker.last_report().errors == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let failed = worker.last_report();
    assert_eq!((failed.errors, failed.scanned), (1, 0));
    assert!(!failed.cycle_complete);
    let saved = dir.path().join("moved");
    fs::rename(&root, &saved).unwrap();
    fs::create_dir(&root).unwrap();
    fs::write(root.join("unowned"), b"retain").unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let report = worker.last_report();
            if report.cycle_complete && report.scanned == 1 {
                assert_eq!(
                    (
                        report.errors,
                        report.removed_receipts,
                        report.removed_claims
                    ),
                    (0, 0, 0)
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let weak = Arc::downgrade(&store.inner);
    drop(store);
    worker.shutdown().await.unwrap();
    assert!(weak.upgrade().is_none());
    assert_eq!(fs::read(&saved).unwrap(), b"unrelated");
    assert_eq!(fs::read(root.join("unowned")).unwrap(), b"retain");
}
