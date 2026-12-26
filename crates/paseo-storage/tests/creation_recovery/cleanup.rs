use std::{
    fs,
    path::Path,
    time::{Duration, SystemTime},
};

use paseo_storage::{CleanupReport, CreationLease, CreationStore, TtlPolicy};
use serde_json::json;
use tempfile::tempdir;

use super::{AGENT, FP, KEY, claim, lease_file, receipt, writer::Writer};

#[path = "../support/isolated_cleanup.rs"]
mod isolated_cleanup;
use isolated_cleanup::run_cleanup_in_child;

const NS: Duration = Duration::from_nanos(1);

async fn seed(store: &CreationStore, key: &str, phase: &str) -> CreationLease {
    store
        .begin(
            "agent",
            key,
            FP.into(),
            json!({"agentId": key, "phase": phase}),
        )
        .await
        .unwrap()
}

async fn sweep(store: &CreationStore, policy: &TtlPolicy, now: SystemTime) -> CleanupReport {
    let report = store.cleanup_at(policy.clone(), now).await.unwrap();
    assert_eq!(report.errors, 0);
    assert_eq!(report.skipped_active, 0, "{report:?}");
    assert!(report.scanned <= policy.scan_budget, "{report:?}");
    assert!(
        report.cycle_complete || report.scanned == policy.scan_budget,
        "{report:?}"
    );
    report
}

#[tokio::test]
async fn receipt_expiry_is_inclusive_at_its_own_mtime_plus_ttl() {
    if run_cleanup_in_child("cleanup::receipt_expiry_is_inclusive_at_its_own_mtime_plus_ttl") {
        return;
    }
    let policy = TtlPolicy {
        completed_ttl: Duration::from_secs(7),
        abandoned_ttl: Duration::from_secs(19),
        ..TtlPolicy::default()
    };
    for (phase, damage, ttl) in [
        ("completed", None, policy.completed_ttl),
        ("failed", None, policy.completed_ttl),
        ("accepted", None, policy.abandoned_ttl),
        ("agent_ready", None, policy.abandoned_ttl),
        ("completed", Some("{"), policy.abandoned_ttl),
        (
            "completed",
            Some(r#"{"fingerprint":"x","snapshot":{}}"#),
            policy.abandoned_ttl,
        ),
    ] {
        let home = tempdir().unwrap();
        let dir = home.path().join("creations");
        let store = CreationStore::new(&dir);
        drop(seed(&store, KEY, phase).await);
        let path = receipt(&dir, KEY);
        if let Some(bytes) = damage {
            fs::write(&path, bytes).unwrap();
        }
        // Offset the receipt from the lease and use the actual filesystem precision.
        fs::File::open(&path)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
            .unwrap();
        let mtime = path.metadata().unwrap().modified().unwrap();
        let due = mtime + ttl;
        for (now, removed) in [(mtime - NS, 0), (due - NS, 0), (due, 1)] {
            let report = sweep(&store, &policy, now).await;
            assert!(report.cycle_complete);
            assert_eq!(
                report.removed_receipts, removed,
                "{phase} {damage:?} at {now:?}"
            );
            assert_eq!(report.removed_lease_files, removed);
            assert_eq!(path.try_exists().unwrap(), removed == 0);
            assert_eq!(lease_file(&dir, KEY).try_exists().unwrap(), removed == 0);
        }
    }
}

#[tokio::test]
async fn orphan_claim_and_lease_have_separate_inclusive_deadlines() {
    if run_cleanup_in_child("cleanup::orphan_claim_and_lease_have_separate_inclusive_deadlines") {
        return;
    }
    let home = tempdir().unwrap();
    let dir = home.path().join("creations");
    let store = CreationStore::new(&dir);
    let policy = TtlPolicy {
        orphan_claim_ttl: Duration::from_secs(3),
        abandoned_ttl: Duration::from_secs(11),
        ..TtlPolicy::default()
    };
    let base = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for key in ["orphan", "owned"] {
        let owner = seed(&store, key, "accepted").await;
        assert!(owner.claim("agent", key, false).await.unwrap());
        drop(owner);
        for path in [claim(&dir, key), lease_file(&dir, key)] {
            fs::File::open(path).unwrap().set_modified(base).unwrap();
        }
    }
    fs::remove_file(receipt(&dir, "orphan")).unwrap();
    // The surviving owner is one second younger than its claim and lease.
    fs::File::open(receipt(&dir, "owned"))
        .unwrap()
        .set_modified(base + Duration::from_secs(1))
        .unwrap();
    let claim_due = base + policy.orphan_claim_ttl;
    let lease_due = base + policy.abandoned_ttl;
    for (now, claims, leases) in [
        (claim_due - NS, 0, 0),
        (claim_due, 1, 0),
        (lease_due - NS, 0, 0),
        (lease_due, 0, 1),
    ] {
        let report = sweep(&store, &policy, now).await;
        assert!(report.cycle_complete);
        assert_eq!(report.removed_receipts, 0);
        assert_eq!(report.removed_claims, claims);
        assert_eq!(report.removed_lease_files, leases);
        assert_eq!(claim(&dir, "orphan").try_exists().unwrap(), now < claim_due);
        assert_eq!(
            lease_file(&dir, "orphan").try_exists().unwrap(),
            now < lease_due
        );
        assert!(claim(&dir, "owned").is_file());
        assert!(lease_file(&dir, "owned").is_file());
    }
}

fn entry_count(dir: &Path) -> usize {
    fs::read_dir(dir).unwrap().count() + fs::read_dir(dir.join(".leases")).unwrap().count()
}

// A tick hitting the budget exactly can require one final read to observe EOF.
// Removing receipts can also shrink .leases before that directory is visited.
async fn cycle(
    store: &CreationStore,
    dir: &Path,
    policy: &TtlPolicy,
    now: SystemTime,
) -> CleanupReport {
    let entries = entry_count(dir);
    let mut totals = CleanupReport::default();
    for _ in 0..=entries / policy.scan_budget {
        let tick = sweep(store, policy, now).await;
        totals.scanned += tick.scanned;
        totals.removed_receipts += tick.removed_receipts;
        totals.removed_claims += tick.removed_claims;
        totals.removed_lease_files += tick.removed_lease_files;
        totals.skipped_in_flight += tick.skipped_in_flight;
        if tick.cycle_complete {
            assert_eq!(totals.skipped_in_flight, 1);
            assert!(totals.scanned <= entries);
            return totals;
        }
    }
    panic!("cursor did not finish {entries} entries: {totals:?}");
}

#[tokio::test]
async fn one_entry_ticks_converge_across_receipts_claims_and_lease_directory() {
    if run_cleanup_in_child(
        "cleanup::one_entry_ticks_converge_across_receipts_claims_and_lease_directory",
    ) {
        return;
    }
    let home = tempdir().unwrap();
    let dir = home.path().join("creations");
    Writer::start(home.path(), "unknown").interrupt();
    let store = CreationStore::new(&dir);
    let policy = TtlPolicy {
        scan_budget: 1,
        ..TtlPolicy::default()
    };
    const COUNT: usize = 12;
    for i in 0..COUNT {
        let key = format!("expired-{i}");
        let owner = seed(&store, &key, "completed").await;
        assert!(owner.claim("agent", &key, false).await.unwrap());
    }
    drop(seed(&store, "orphan", "accepted").await);
    fs::remove_file(receipt(&dir, "orphan")).unwrap();
    let unrelated = [dir.join("notes.json"), dir.join(".leases/notes")];
    for path in &unrelated {
        fs::write(path, "keep").unwrap();
    }
    let now = SystemTime::now() + Duration::from_secs(30 * 86400);
    let first = cycle(&store, &dir, &policy, now).await;
    assert_eq!(first.removed_receipts, COUNT);
    assert_eq!(first.removed_lease_files, COUNT + 1);
    let second = cycle(&store, &dir, &policy, now).await;
    assert_eq!(second.removed_receipts + second.removed_lease_files, 0);
    assert_eq!(first.removed_claims + second.removed_claims, COUNT);
    let stable = cycle(&store, &dir, &policy, now).await;
    assert_eq!(
        stable.removed_receipts + stable.removed_claims + stable.removed_lease_files,
        0
    );
    // Two directories, two unrelated entries, one protected receipt/claim/lease.
    assert_eq!(entry_count(&dir), 7);
    assert_eq!(stable.scanned, entry_count(&dir));
    assert!(lease_file(&dir, KEY).is_file());
    assert!(claim(&dir, AGENT).is_file());
    assert_eq!(
        store.read("agent", KEY).await.unwrap().unwrap().snapshot["outcomeUnknown"],
        true
    );
    for path in unrelated {
        assert_eq!(fs::read_to_string(path).unwrap(), "keep");
    }
}
