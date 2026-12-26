//! Deterministic real filesystem interleavings between the expensive proof
//! phase and the short commit, without sleeps or replacing disk operations.
use super::*;

const ID: &str = "agent";

#[track_caller]
fn prepare(store: &TimelineStore) -> Plan {
    let mut report = ArchiveCleanupReport::default();
    let policy = ArchiveTtlPolicy::default();
    let now = SystemTime::now() + policy.ttl + Duration::from_secs(60);
    let entries = store
        .expired_batch(policy, now, &mut report)
        .unwrap()
        .remove(ID)
        .unwrap();
    let Some(proof) = plan(&store.directory, ID, entries, &mut report).unwrap() else {
        panic!("missing cleanup plan: {report:?}");
    };
    assert_eq!(proof.obsolete.len(), 1);
    assert!(report.cycle_complete);
    proof
}

#[tokio::test]
async fn archive_cleanup_rechecks_live_generation_and_candidate_after_validation() {
    if crate::timeline_archive::segments_tests::run_cleanup_in_child(
        "timeline_archive::cleanup::tests::archive_cleanup_rechecks_live_generation_and_candidate_after_validation",
    ) {
        return;
    }
    let home = tempfile::tempdir().unwrap();
    let writer = TimelineStore::new(home.path());
    let cleaner = TimelineStore::new(home.path());
    let hot = home.path().join("agent.jsonl");
    let source: String = (1..=4)
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"offline\",\"item\":null}}\n"))
        .collect();
    fs::write(&hot, source).unwrap();
    let old = writer.compact_archive(ID, 2).await.unwrap();
    let new = writer.compact_archive(ID, 4).await.unwrap();
    let mut report = ArchiveCleanupReport::default();
    for path in [&old.archive_path, &new.archive_path] {
        let proof = prepare(&cleaner);
        // Same bytes, new inode: neither a stale TTL nor stale evidence is usable.
        let replacement = home.path().join("replacement");
        fs::copy(path, &replacement).unwrap();
        fs::rename(replacement, path).unwrap();
        proof.commit(home.path(), ID, &mut report).unwrap();
        assert!(old.archive_path.exists());
    }
    let proof = prepare(&cleaner);
    let future = SystemTime::now() + Duration::from_secs(86400 * 30);
    let old_file = File::open(&old.archive_path).unwrap();
    old_file.set_modified(future).unwrap();
    proof.commit(home.path(), ID, &mut report).unwrap();
    assert!(old.archive_path.exists());
    old_file.set_modified(SystemTime::now()).unwrap();
    for path in [hot.with_extension("txn.lock"), old.archive_path.clone()] {
        let proof = prepare(&cleaner);
        let lease = File::open(path).unwrap();
        FileExt::lock_shared(&lease).unwrap();
        let skipped = report.skipped_active;
        proof.commit(home.path(), ID, &mut report).unwrap();
        assert_eq!(report.skipped_active, skipped + 1);
        assert!(old.archive_path.exists());
        FileExt::unlock(&lease).unwrap();
    }
    assert_eq!(report.skipped_active, 2);
    // A cut can start and crash between proof and commit while the old
    // manifest is still byte-for-byte unchanged. Even unreadable WALs protect it.
    let proof = prepare(&cleaner);
    let pending = hot.with_extension("trim.wal");
    fs::write(&pending, b"incomplete").unwrap();
    proof.commit(home.path(), ID, &mut report).unwrap();
    assert!(old.archive_path.exists());
    fs::remove_file(pending).unwrap();
    let proof = prepare(&cleaner);
    // A publisher can adopt the unchanged candidate between proof and commit.
    assert_eq!(writer.compact_archive(ID, 2).await.unwrap(), old);
    proof.commit(home.path(), ID, &mut report).unwrap();
    assert_eq!(report.unlinked_bytes, 0);
    assert_eq!(report.errors, 0);
    assert_eq!(cleaner.read_archive_range(ID, 1, 9).await.unwrap().len(), 2);
    writer.compact_archive(ID, 4).await.unwrap();
    prepare(&cleaner)
        .commit(home.path(), ID, &mut report)
        .unwrap();
    assert_eq!(report.skipped_active, 2);
    assert_eq!(report.unlinked_bytes, old.bytes);
    assert!(!old.archive_path.exists());
}
