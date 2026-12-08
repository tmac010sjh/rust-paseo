#![cfg(target_os = "linux")]

use paseo_daemon::lifecycle::{
    gc::{EntryKind, GcEntry, GcPolicy, plan_gc},
    pid::ProcessIdentity,
    recovery::{INTERRUPTED_ERROR, SessionSnapshot, may_reap, plan_session_recovery},
};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Corpus {
    old_execution: String,
    sessions: Vec<SessionSnapshot>,
    expected_recovery_ids: Vec<String>,
    gc_now_ms: u64,
    gc_ttl_ms: u64,
    gc_entries: Vec<GcEntry>,
    expected_gc_names: Vec<String>,
    benchmark_corpus: BenchmarkCorpus,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BenchmarkCorpus {
    session_counts: Vec<usize>,
    creation_counts: Vec<usize>,
    log_boundary_bytes: Vec<u64>,
}

fn corpus() -> Corpus {
    serde_json::from_str(include_str!("fixtures/lifecycle/corpus.json")).unwrap()
}

#[test]
fn recovery_only_repairs_old_owner_running_sessions_and_is_idempotent() {
    let mut corpus = corpus();
    let patches = plan_session_recovery(&corpus.old_execution, &corpus.sessions);
    assert_eq!(
        patches.iter().map(|p| p.id.clone()).collect::<Vec<_>>(),
        corpus.expected_recovery_ids
    );
    for patch in patches {
        assert_eq!(patch.last_status, "error");
        assert_eq!(patch.last_error, INTERRUPTED_ERROR);
        let session = corpus
            .sessions
            .iter_mut()
            .find(|s| s.id == patch.id)
            .unwrap();
        assert_eq!(
            session.owner_execution.as_deref(),
            Some(patch.expected_owner_execution.as_str())
        );
        assert_eq!(session.last_status, patch.expected_last_status);
        session.last_status = patch.last_status;
    }
    assert!(plan_session_recovery(&corpus.old_execution, &corpus.sessions).is_empty());
    assert!(plan_session_recovery("", &corpus.sessions).is_empty());
}

fn identity() -> ProcessIdentity {
    let pid = if std::process::id() == 2_000_000 {
        2_000_001
    } else {
        2_000_000
    };
    ProcessIdentity {
        pid,
        uid: 1000,
        boot_id: "fixture-current-boot".into(),
        start_ticks: "123456".into(),
        process_group: pid,
    }
}

#[test]
fn orphan_plan_rejects_pid_reuse_boot_change_uid_group_and_self() {
    let recorded = identity();
    assert!(may_reap(&recorded, &recorded, 1000));
    let mut observed = recorded.clone();
    observed.start_ticks = "123457".into();
    assert!(!may_reap(&recorded, &observed, 1000));
    observed = recorded.clone();
    observed.boot_id = "fixture-another-boot".into();
    assert!(!may_reap(&recorded, &observed, 1000));
    observed = recorded.clone();
    observed.uid = 1001;
    assert!(!may_reap(&recorded, &observed, 1000));
    assert!(!may_reap(&recorded, &recorded, 1001));
    for pid in [0, 1, std::process::id(), u32::MAX] {
        let mut unsafe_identity = recorded.clone();
        unsafe_identity.pid = pid;
        unsafe_identity.process_group = pid;
        assert!(!may_reap(&unsafe_identity, &unsafe_identity, 1000));
    }
    for invalid_ticks in ["", "0", "-1", "abc"] {
        let mut unsafe_identity = recorded.clone();
        unsafe_identity.start_ticks = invalid_ticks.into();
        assert!(!may_reap(&unsafe_identity, &unsafe_identity, 1000));
    }
    let mut unsafe_identity = recorded.clone();
    let own_group = paseo_daemon::lifecycle::pid::process_identity(std::process::id())
        .unwrap()
        .process_group;
    unsafe_identity.pid = own_group;
    unsafe_identity.process_group = own_group;
    assert!(!may_reap(&unsafe_identity, &unsafe_identity, 1000));
    let mut unsafe_identity = recorded.clone();
    unsafe_identity.process_group += 1;
    assert!(!may_reap(&unsafe_identity, &unsafe_identity, 1000));
    unsafe_identity = recorded;
    unsafe_identity.boot_id.clear();
    assert!(!may_reap(&unsafe_identity, &unsafe_identity, 1000));
}

#[test]
fn gc_golden_covers_ttl_boundary_active_entries_symlinks_and_paths() {
    let corpus = corpus();
    let policy = GcPolicy {
        ttl_ms: corpus.gc_ttl_ms,
        scan_limit: 256,
    };
    let plan = plan_gc(&corpus.gc_entries, 0, corpus.gc_now_ms, policy).unwrap();
    assert_eq!(
        plan.candidates
            .iter()
            .map(|c| c.name.clone())
            .collect::<Vec<_>>(),
        corpus.expected_gc_names
    );
    assert_eq!(plan.scanned, corpus.gc_entries.len());
    assert_eq!(plan.next_cursor, 0);
    assert_eq!(plan.candidates[0].inode, 1);
    assert_eq!(plan.candidates[0].modified_ms, 8999);
    assert!(
        plan_gc(&[], usize::MAX, 0, GcPolicy::default())
            .unwrap()
            .candidates
            .is_empty()
    );
    assert!(
        plan_gc(
            &[],
            0,
            0,
            GcPolicy {
                ttl_ms: 0,
                scan_limit: 256
            }
        )
        .is_err()
    );
    assert!(
        plan_gc(
            &[],
            0,
            0,
            GcPolicy {
                ttl_ms: 1,
                scan_limit: 0
            }
        )
        .is_err()
    );
}

#[test]
fn gc_cursor_eventually_visits_entries_after_busy_prefix() {
    let entries: Vec<_> = (0..9172)
        .map(|index| GcEntry {
            name: format!("{index}.json"),
            kind: EntryKind::File,
            modified_ms: Some(0),
            inode: index as u64 + 1,
            size: 1,
            active: index < 256,
        })
        .collect();
    let policy = GcPolicy {
        ttl_ms: 1000,
        scan_limit: 256,
    };
    let mut cursor = 0;
    let mut found = BTreeSet::new();
    for _ in 0..entries.len().div_ceil(policy.scan_limit) {
        let plan = plan_gc(&entries, cursor, 1000, policy).unwrap();
        assert!(plan.scanned <= 256);
        cursor = plan.next_cursor;
        found.extend(plan.candidates.into_iter().map(|candidate| candidate.name));
    }
    assert_eq!(found.len(), 9172 - 256);
    assert!(found.contains("9171.json"));
}

#[test]
fn benchmark_corpus_workloads_have_expected_counts_without_timing_claims() {
    let corpus = corpus();
    for count in corpus.benchmark_corpus.session_counts {
        let sessions: Vec<_> = (0..count)
            .map(|id| SessionSnapshot {
                id: id.to_string(),
                last_status: "running".into(),
                owner_execution: Some("old".into()),
            })
            .collect();
        assert_eq!(plan_session_recovery("old", &sessions).len(), count);
    }
    for count in corpus.benchmark_corpus.creation_counts {
        let entries: Vec<_> = (0..count)
            .map(|id| GcEntry {
                name: format!("{id}.json"),
                kind: EntryKind::File,
                modified_ms: Some(0),
                inode: id as u64 + 1,
                size: 1,
                active: false,
            })
            .collect();
        let plan = plan_gc(
            &entries,
            usize::MAX,
            1000,
            GcPolicy {
                ttl_ms: 1,
                scan_limit: 256,
            },
        )
        .unwrap();
        assert_eq!(plan.scanned, count.min(256));
    }
    assert_eq!(
        corpus.benchmark_corpus.log_boundary_bytes,
        [10 * 1024 * 1024 - 1, 10 * 1024 * 1024, 10 * 1024 * 1024 + 1]
    );
}
