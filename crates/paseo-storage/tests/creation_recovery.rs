//! Process death at committed CreationStore boundaries, not a power-loss test.
use std::{
    fs,
    path::{Path, PathBuf},
    pin::pin,
    time::{Duration, SystemTime},
};

use paseo_storage::{
    CleanupReport, CreationRecord, CreationStore, StorageError, TtlPolicy, creation_identity,
    resource_identity,
};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio::time::timeout;

#[path = "creation_recovery/cleanup.rs"]
mod cleanup;
#[path = "creation_recovery/writer.rs"]
mod writer;

const KEY: &str = "create-once";
const FP: &str = "original-fingerprint";
const AGENT: &str = "original-agent";
const WAIT: Duration = Duration::from_secs(10);

fn receipt(dir: &Path, key: &str) -> PathBuf {
    dir.join(format!("{}.json", creation_identity("agent", key)))
}

fn claim(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("{}.claim", resource_identity("agent", id)))
}

fn lease_file(dir: &Path, key: &str) -> PathBuf {
    dir.join(".leases").join(creation_identity("agent", key))
}

async fn expired_sweep(store: &CreationStore) -> CleanupReport {
    let future = SystemTime::now() + Duration::from_secs(30 * 86400);
    let report = timeout(WAIT, store.cleanup_at(TtlPolicy::default(), future))
        .await
        .unwrap()
        .unwrap();
    assert!(report.cycle_complete);
    assert_eq!(report.errors, 0);
    report
}

#[tokio::test]
async fn reopen_at_persisted_checkpoints() {
    if let Ok(checkpoint) = std::env::var(writer::STOP_AT) {
        return writer::hold_at(&checkpoint).await;
    }

    for (checkpoint, phase, revision, in_flight) in [
        ("begin", "accepted", 0, None),
        ("claim", "accepted", 0, None),
        ("in-flight", "accepted", 1, Some("agent")),
        ("unknown", "failed", 2, None),
        ("completed", "completed", 2, None),
    ] {
        let home = tempdir().unwrap();
        let dir = home.path().join("creations");
        writer::Writer::start(home.path(), checkpoint).interrupt();

        let mut expected = json!({
            "fingerprint": FP, "inFlight": in_flight,
            "snapshot": {"kind": "agent", "idempotencyKey": KEY, "phase": phase,
                "revision": revision, "agentId": AGENT, "workspaceId": null,
                "error": null, "ext": [1, 2]}
        });
        if revision > 0 {
            expected["trace"] = json!({"attempt": 1});
        }
        if checkpoint == "unknown" {
            expected["snapshot"]["error"] = json!("lost reply");
            expected["snapshot"]["outcomeUnknown"] = json!(true);
        }
        let bytes = fs::read(receipt(&dir, KEY)).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            expected,
            "{checkpoint}"
        );
        let owner = creation_identity("agent", KEY);
        let claimed = checkpoint != "begin";
        if claimed {
            assert_eq!(fs::read_to_string(claim(&dir, AGENT)).unwrap(), owner);
        } else {
            assert!(!claim(&dir, AGENT).try_exists().unwrap());
        }

        let store = CreationStore::new(&dir);
        let expected: CreationRecord = serde_json::from_value(expected).unwrap();
        assert_eq!(
            store.read("agent", KEY).await.unwrap().as_ref(),
            Some(&expected)
        );
        let uncertain = in_flight.is_some() || checkpoint == "unknown";
        if uncertain {
            // No live process remains: only the durable marker protects this work.
            let report = expired_sweep(&store).await;
            assert_eq!(report.skipped_active, 0);
            assert_eq!(report.skipped_in_flight, 1);
            assert_eq!(
                report.removed_receipts + report.removed_claims + report.removed_lease_files,
                0
            );
        }

        let lease = timeout(
            WAIT,
            store.begin("agent", KEY, FP.into(), json!({"agentId": "retry"})),
        )
        .await
        .expect("dead writer retained the lease")
        .unwrap();
        assert_eq!(lease.identity(), owner);
        assert_eq!(lease.read().await.unwrap(), expected);
        assert_eq!(fs::read(receipt(&dir, KEY)).unwrap(), bytes);
        assert_eq!(
            lease.claim("agent", AGENT, claimed).await.unwrap(),
            !claimed
        );
        assert_eq!(fs::read_to_string(claim(&dir, AGENT)).unwrap(), owner);
        if uncertain {
            let mut reconciled = expected;
            reconciled.in_flight = None;
            reconciled.snapshot["outcomeUnknown"] = json!(false);
            reconciled.snapshot["phase"] = json!("completed");
            reconciled.snapshot["error"] = Value::Null;
            reconciled.snapshot["revision"] = json!(3);
            lease.save(reconciled).await.unwrap();
        }
        drop(lease);
        let first = expired_sweep(&store).await;
        assert_eq!(first.removed_receipts, 1);
        assert_eq!(first.removed_lease_files, 1);
        // A claim encountered before its owner's receipt needs the next cycle.
        assert_eq!(
            first.removed_claims + expired_sweep(&store).await.removed_claims,
            1
        );
        for path in [
            receipt(&dir, KEY),
            lease_file(&dir, KEY),
            claim(&dir, AGENT),
        ] {
            assert!(!path.try_exists().unwrap(), "{checkpoint}: {path:?}");
        }
    }
}

#[tokio::test]
async fn live_owner_excludes_same_key_and_cleanup_until_interrupted() {
    let home = tempdir().unwrap();
    let dir = home.path().join("creations");
    let writer = writer::Writer::start(home.path(), "completed");
    let store = CreationStore::new(&dir);
    let other = CreationStore::new(&dir);
    let bytes = fs::read(receipt(&dir, KEY)).unwrap();
    let report = expired_sweep(&store).await;
    assert_eq!(report.skipped_active, 1);
    assert_eq!(
        report.removed_receipts + report.removed_claims + report.removed_lease_files,
        0
    );
    assert_eq!(fs::read(receipt(&dir, KEY)).unwrap(), bytes);
    assert!(lease_file(&dir, KEY).is_file());
    assert_eq!(
        fs::read_to_string(claim(&dir, AGENT)).unwrap(),
        creation_identity("agent", KEY)
    );

    let rival = timeout(WAIT, store.begin("agent", "rival", FP.into(), json!({})))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        rival.claim("agent", AGENT, false).await,
        Err(StorageError::ResourceConflict)
    ));
    drop(rival);

    // Keep both futures alive across SIGKILL; the stores share no in-memory locks.
    let mut retry = pin!(store.begin("agent", KEY, FP.into(), json!({"agentId": "retry"})));
    let mut conflict = pin!(other.begin("agent", KEY, "different".into(), json!({})));
    tokio::select! {
        _ = &mut retry => panic!("replay bypassed the live writer"),
        _ = &mut conflict => panic!("conflicting request bypassed the live writer"),
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
    writer.interrupt();
    let replay = timeout(WAIT, retry).await.unwrap().unwrap();
    let record = replay.read().await.unwrap();
    assert_eq!(record.snapshot["phase"], "completed");
    assert_eq!(record.snapshot["agentId"], AGENT);
    assert!(!replay.claim("agent", AGENT, true).await.unwrap());
    drop(replay);
    assert!(matches!(
        timeout(WAIT, conflict).await.unwrap(),
        Err(StorageError::RequestConflict)
    ));
    assert_eq!(fs::read(receipt(&dir, KEY)).unwrap(), bytes);
}
