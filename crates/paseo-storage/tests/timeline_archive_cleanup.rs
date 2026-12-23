//! GC uses only isolated timelines, real mtimes and independent file locks.
use std::{
    fs::{self, File},
    os::unix::fs::symlink,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use fs2::FileExt;
use paseo_storage::{ArchiveCleanupReport, ArchiveTtlPolicy, TimelineArchiveReport, TimelineStore};
use sha2::{Digest, Sha256};

const ID: &str = "a.archive-b.c";

fn source(first: u64, last: u64) -> String {
    (first..=last)
        .map(|seq| format!("{{\"seq\":{seq},\"timestamp\":\"offline\",\"item\":null}}\n"))
        .collect()
}

fn fixture() -> (tempfile::TempDir, TimelineStore, PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join(format!("{ID}.jsonl"));
    fs::write(&hot, source(1, 300)).unwrap();
    let store = TimelineStore::new(home.path());
    (home, store, hot)
}

fn index(report: &TimelineArchiveReport) -> PathBuf {
    let hash = report.index_sha256.as_ref().unwrap();
    report
        .archive_path
        .with_file_name(format!("{ID}.archive-{hash}.cidx"))
}

fn after_ttl() -> SystemTime {
    SystemTime::now() + ArchiveTtlPolicy::default().ttl + Duration::from_secs(60)
}

async fn sweep(store: &TimelineStore, now: SystemTime) -> ArchiveCleanupReport {
    let report = store
        .cleanup_archives_at(ArchiveTtlPolicy::default(), now)
        .await
        .unwrap();
    assert!(report.cycle_complete, "{report:?}");
    report
}

fn kept(report: ArchiveCleanupReport) {
    assert_eq!(
        (
            report.removed_segments,
            report.removed_indexes,
            report.unlinked_bytes
        ),
        (0, 0, 0),
        "{report:?}"
    );
}

#[tokio::test]
async fn boundary_reclaims_only_covered_intervals_across_seams_and_preserves_pins() {
    let (home, writer, hot) = fixture();
    let cleaner = TimelineStore::new(home.path());
    let old = writer.compact_archive(ID, 200).await.unwrap();
    let pin = writer.snapshot(ID).await.unwrap();
    let old_index = index(&old);
    let expected = old.bytes + fs::metadata(&old_index).unwrap().len();
    let alias = old.archive_path.with_extension("jsonl");
    fs::copy(&old.archive_path, &alias).unwrap();
    // Shortening leaves a physical write floor. Even the disposable old
    // table is protected until the debt is paid.
    writer.compact_archive(ID, 130).await.unwrap();
    kept(sweep(&cleaner, after_ttl()).await);
    let current = writer.extend_archive(ID, 260).await.unwrap();
    let ttl = ArchiveTtlPolicy::default().ttl;
    assert_eq!(ttl, Duration::from_secs(7 * 86400));
    let modified = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    for path in [&old.archive_path, &old_index] {
        File::open(path).unwrap().set_modified(modified).unwrap();
    }
    let tick = Duration::from_nanos(1);
    for now in [modified - tick, modified + ttl - tick] {
        kept(sweep(&cleaner, now).await);
        assert!(old.archive_path.exists() && old_index.exists());
    }
    let report = sweep(&cleaner, modified + ttl).await;
    assert_eq!(
        (
            report.removed_segments,
            report.removed_indexes,
            report.errors
        ),
        (1, 1, 0)
    );
    assert_eq!(report.unlinked_bytes, expected);
    assert!(!old.archive_path.exists() && !old_index.exists());
    kept(sweep(&cleaner, after_ttl()).await);
    assert_eq!(fs::read_to_string(alias).unwrap(), source(1, 200));
    assert_eq!(fs::read_to_string(hot).unwrap(), source(1, 300));
    for segment in current.segments {
        assert!(segment.archive_path.exists() && index(&segment).exists());
    }
    let mut seq = Vec::new();
    pin.scan(|row| {
        seq.push(row.seq);
        Ok(())
    })
    .unwrap();
    assert_eq!(seq, (1..=300).collect::<Vec<_>>());
    assert_eq!(
        cleaner
            .read_archive_range(ID, 129, 200)
            .await
            .unwrap()
            .len(),
        132
    );
}

#[tokio::test]
async fn packed_candidate_requires_exact_original_bytes_and_full_frame_proof() {
    let (home, store, hot) = fixture();
    // Create a real, valid archive of the same sequence interval but different
    // original line bytes. Even equivalent JSON must not authorize its unlink.
    let (other, independent, foreign) = fixture();
    fs::write(foreign, source(1, 300).replace('\n', "\r\n")).unwrap();
    let different = independent
        .compact_compressed_archive(ID, 199)
        .await
        .unwrap();
    let mismatch = home
        .path()
        .join(different.archive_path.file_name().unwrap());
    fs::copy(&different.archive_path, &mismatch).unwrap();
    drop(other);

    let damaged = store.compact_compressed_archive(ID, 180).await.unwrap();
    let old = store.compact_compressed_archive(ID, 200).await.unwrap();
    let old_size = fs::metadata(&old.archive_path).unwrap().len();
    let live = store.compact_compressed_archive(ID, 130).await.unwrap();
    kept(sweep(&store, after_ttl()).await); // outstanding prior seal
    let current = store.extend_archive(ID, 260).await.unwrap();
    let mut bad = fs::read(&damaged.archive_path).unwrap();
    bad[48] ^= 1;
    fs::write(&damaged.archive_path, &bad).unwrap();
    let guard = File::open(&old.archive_path).unwrap();
    FileExt::lock_shared(&guard).unwrap();
    let busy = sweep(&store, after_ttl()).await;
    assert_eq!(busy.skipped_active, 1);
    kept(busy);
    drop(guard);

    let bytes = fs::read(&live.archive_path).unwrap();
    let mut corrupt = bytes.clone();
    corrupt[48] ^= 1;
    fs::write(&live.archive_path, corrupt).unwrap();
    let failed = sweep(&store, after_ttl()).await;
    assert_eq!(failed.errors, 1);
    kept(failed);
    fs::write(&live.archive_path, bytes).unwrap();
    let now = fs::metadata(&old.archive_path).unwrap().modified().unwrap()
        + ArchiveTtlPolicy::default().ttl;
    kept(sweep(&store, now - Duration::from_nanos(1)).await);
    let report = sweep(&store, now).await;
    assert_eq!(
        (
            report.removed_segments,
            report.unlinked_bytes,
            report.errors
        ),
        (1, old_size, 0)
    );
    assert!(!old.archive_path.exists());
    assert!(mismatch.exists());
    assert_eq!(fs::read(&damaged.archive_path).unwrap(), bad);
    for segment in current.segments {
        assert!(segment.archive_path.exists());
    }
    assert_eq!(fs::read_to_string(hot).unwrap(), source(1, 300));
    kept(sweep(&store, after_ttl()).await);
}

#[tokio::test]
async fn busy_missing_and_nonregular_locks_or_files_never_authorize_deletion() {
    let (home, writer, hot) = fixture();
    let cleaner = TimelineStore::new(home.path());
    let old = writer.compact_archive(ID, 130).await.unwrap();
    writer.compact_archive(ID, 260).await.unwrap();
    let lock = hot.with_extension("txn.lock");
    let now = after_ttl();
    let txn = File::open(&lock).unwrap();
    FileExt::lock_shared(&txn).unwrap();
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        writer.read_archive_range(ID, 130, 2),
    )
    .await;
    assert_eq!(read.unwrap().unwrap().len(), 2);
    let report = sweep(&cleaner, now).await;
    assert_eq!(report.skipped_active, 1);
    kept(report);
    FileExt::lock_exclusive(&txn).unwrap();
    let report = sweep(&cleaner, now).await;
    drop(txn);
    assert_eq!(report.skipped_active, 1);
    kept(report);
    let real = lock.with_extension("real");
    fs::rename(&lock, &real).unwrap();
    kept(sweep(&cleaner, now).await);
    assert!(!lock.exists());
    symlink(&real, &lock).unwrap();
    kept(sweep(&cleaner, now).await);
    fs::rename(&real, &lock).unwrap();
    let table = index(&old);
    let readers = [&table, &old.archive_path].map(|path| {
        let file = File::open(path).unwrap();
        FileExt::lock_shared(&file).unwrap();
        file
    });
    let report = sweep(&cleaner, now).await;
    drop(readers);
    assert_eq!(report.skipped_active, 2);
    kept(report);
    fs::hard_link(&table, &real).unwrap();
    let saved = old.archive_path.with_extension("saved");
    fs::rename(&old.archive_path, &saved).unwrap();
    symlink(&saved, &old.archive_path).unwrap();
    kept(sweep(&cleaner, now).await);
    assert!(old.archive_path.is_symlink());
    fs::remove_file(&old.archive_path).unwrap();
    fs::create_dir(&old.archive_path).unwrap();
    kept(sweep(&cleaner, now).await);
    fs::remove_dir(&old.archive_path).unwrap();
    fs::rename(saved, &old.archive_path).unwrap();
    fs::remove_file(real).unwrap();
    let report = sweep(&cleaner, now).await;
    assert_eq!((report.removed_segments, report.removed_indexes), (1, 1));
}

fn addressed(directory: &Path, bytes: &[u8], suffix: &str) -> PathBuf {
    let hash = Sha256::digest(bytes);
    let path = directory.join(format!("{ID}.archive-{hash:x}.{suffix}"));
    fs::write(&path, bytes).unwrap();
    path
}

#[tokio::test]
async fn corrupt_legacy_or_missing_root_and_unproved_files_stay_intact() {
    let (home, writer, hot) = fixture();
    let old = writer.compact_archive(ID, 130).await.unwrap();
    let current = writer.compact_archive(ID, 260).await.unwrap();
    let root = hot.with_extension("archive.json");
    let valid = fs::read(&root).unwrap();
    let now = after_ttl();
    fs::remove_file(&root).unwrap();
    kept(sweep(&writer, now).await);
    fs::write(&root, "{").unwrap();
    let corrupt = sweep(&writer, now).await;
    assert_eq!(corrupt.errors, 1);
    kept(corrupt);
    // A legacy data path may be concurrently mutable under a different ID.
    let mut legacy = current.clone();
    legacy.archive_path.set_extension("jsonl");
    fs::copy(&current.archive_path, &legacy.archive_path).unwrap();
    fs::write(&root, serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert_eq!(
        writer.read_archive_range(ID, 260, 1).await.unwrap()[0].seq,
        260
    );
    kept(sweep(&writer, now).await);
    fs::write(&root, &valid).unwrap();
    let extra = home.path().join("unrelated.jsonl");
    fs::hard_link(&current.archive_path, &extra).unwrap();
    kept(sweep(&writer, now).await);
    fs::remove_file(extra).unwrap();
    fs::write(
        &current.archive_path,
        source(1, 260).replacen("offline", "damaged", 1),
    )
    .unwrap();
    let corrupt = sweep(&writer, now).await;
    assert_eq!(corrupt.errors, 1);
    kept(corrupt);
    fs::write(&current.archive_path, source(1, 260)).unwrap();
    let mut bad_records = fs::read(index(&old)).unwrap();
    bad_records[72..80].fill(0); // correctly addressed but impossible first fence
    let evidence = [
        addressed(
            home.path(),
            source(50, 70).replace("offline", "unknown").as_bytes(),
            "cold",
        ),
        addressed(home.path(), source(240, 300).as_bytes(), "cold"),
        addressed(home.path(), b"{\"seq\":1", "cold"),
        addressed(home.path(), b"PSCOLD01", "cidx"),
        addressed(home.path(), &bad_records, "cidx"),
        addressed(home.path(), b"unknown", "tmp"),
        legacy.archive_path,
    ];
    let table = index(&old);
    let mut bad_hash = fs::read(&table).unwrap();
    *bad_hash.last_mut().unwrap() ^= 1;
    fs::write(&table, &bad_hash).unwrap();
    let report = sweep(&writer, now).await;
    assert_eq!(
        (
            report.removed_segments,
            report.removed_indexes,
            report.errors
        ),
        (1, 0, 0)
    );
    assert!(!old.archive_path.exists());
    assert_eq!(fs::read(table).unwrap(), bad_hash);
    assert_eq!(fs::read(root).unwrap(), valid);
    assert!(evidence.iter().all(|p| p.exists()));
}

#[tokio::test]
async fn overlapping_spans_require_exact_physical_lines_and_other_agents_progress() {
    let (home, store, hot) = fixture();
    fs::write(&hot, source(1, 4) + &source(7, 12)).unwrap();
    store.compact_archive(ID, 4).await.unwrap();
    store.extend_archive(ID, 12).await.unwrap();
    let correct = [
        source(1, 3),
        source(3, 4) + &source(7, 8),
        source(7, 9),
        source(8, 12),
    ];
    let misleading = [
        source(3, 8),
        source(5, 8),
        source(1, 3) + &source(7, 8),
        source(4, 5),
        source(5, 5),
    ];
    for bytes in correct.iter().chain(&misleading) {
        addressed(home.path(), bytes.as_bytes(), "cold");
    }
    fs::write(home.path().join("a.jsonl"), source(1, 10)).unwrap();
    let other = store.compact_archive("a", 5).await.unwrap();
    fs::write(home.path().join("a.archive.json"), "{").unwrap();
    let report = sweep(&store, after_ttl()).await;
    assert_eq!(report.errors, 1);
    assert_eq!(report.removed_segments, correct.len());
    assert_eq!(
        report.unlinked_bytes,
        correct.iter().map(|s| s.len() as u64).sum::<u64>()
    );
    assert!(other.archive_path.exists());
    for bytes in misleading {
        let hash = Sha256::digest(bytes.as_bytes());
        assert_eq!(
            fs::read_to_string(home.path().join(format!("{ID}.archive-{hash:x}.cold"))).unwrap(),
            bytes
        );
    }
}

#[tokio::test]
async fn bounded_cursor_counts_unrelated_entries_and_resumes_across_clones() {
    let (home, writer, hot) = fixture();
    assert!(
        writer
            .read_archive_range(ID, 1, 1)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!hot.with_extension("txn.lock").exists());
    for seq in 1..=24 {
        writer.compact_archive(ID, seq).await.unwrap();
    }
    for i in 0..500 {
        fs::write(home.path().join(format!("unrelated-{i}")), []).unwrap();
    }
    let absent = home.path().join("absent");
    let empty = TimelineStore::new(&absent);
    let mut policy = ArchiveTtlPolicy {
        ttl: Duration::ZERO,
        scan_budget: 0,
    };
    assert!(empty.cleanup_archives(policy).await.is_err());
    policy.scan_budget = 7;
    assert!(empty.cleanup_archives(policy).await.unwrap().cycle_complete);
    assert!(!absent.exists());
    let (mut total, mut removed) = (0, 0);
    for _ in 0..100 {
        let report = writer
            .clone()
            .cleanup_archives_at(policy, after_ttl())
            .await
            .unwrap();
        assert_eq!(report.errors, 0);
        assert!(report.scanned <= 7);
        total += report.scanned;
        removed += report.removed_segments;
        if report.cycle_complete {
            break;
        }
    }
    assert!((500..550).contains(&total));
    assert_eq!(removed, 23);
    assert_eq!(
        writer.read_archive_range(ID, 1, 99).await.unwrap().len(),
        24
    );
    assert_eq!(
        fs::read_dir(home.path())
            .unwrap()
            .filter(|e| e
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("unrelated-"))
            .count(),
        500
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn separate_stores_reuse_reap_and_page_complete_generations_concurrently() {
    concurrent_reseal(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn packed_reseal_and_reap_with_separate_readers() {
    concurrent_reseal(true).await;
}

async fn concurrent_reseal(packed: bool) {
    let (home, writer, hot) = fixture();
    let cleaner = TimelineStore::new(home.path());
    let reader = TimelineStore::new(home.path());
    writer.compact_archive(ID, 130).await.unwrap();
    writer.extend_archive(ID, 260).await.unwrap();
    let now = after_ttl();
    tokio::join!(
        async {
            for _ in 0..10 {
                writer.compact_archive(ID, 260).await.unwrap();
                if packed {
                    writer.compact_compressed_archive(ID, 130).await.unwrap();
                } else {
                    writer.compact_archive(ID, 130).await.unwrap();
                }
                writer.extend_archive(ID, 260).await.unwrap();
            }
        },
        async {
            for _ in 0..80 {
                let rows = reader.read_archive_range(ID, 129, 200).await.unwrap();
                assert!(matches!(rows.len(), 2 | 132));
                assert!(
                    rows.iter()
                        .enumerate()
                        .all(|(i, row)| row.seq == i as u64 + 129)
                );
                assert_eq!(reader.read_range(ID, 128, 300).await.unwrap().len(), 173);
            }
        },
        async {
            for _ in 0..100 {
                let report = sweep(&cleaner, now).await;
                assert_eq!(report.errors, 0);
                tokio::task::yield_now().await;
            }
        }
    );
    writer.compact_archive(ID, 300).await.unwrap();
    let report = sweep(&cleaner, now).await;
    assert!(report.removed_segments >= 2);
    assert!(report.removed_indexes >= if packed { 1 } else { 2 });
    kept(sweep(&cleaner, now).await);
    assert_eq!(fs::read_to_string(hot).unwrap(), source(1, 300));
    assert_eq!(
        reader.read_archive_range(ID, 1, 300).await.unwrap().len(),
        300
    );
}
