//! Single-segment cold index integrity and fallback. No daemon or production home.
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::{Path, PathBuf},
};

use paseo_storage::{TimelineArchiveReport, TimelineRow, TimelineStore};
use serde_json::json;
use sha2::{Digest, Sha256};

#[path = "support/rewrite.rs"]
mod rewrite;
use rewrite::rewrite_same_len;

const ID: &str = "archive.index";

fn source(rows: u64, gap: bool) -> Vec<u8> {
    let mut buf = Vec::new();
    for i in 1..=rows {
        let seq = if gap && i > 128 { i + 2 } else { i };
        serde_json::to_writer(&mut buf, &json!({
            "seq":seq, "timestamp":"offline", "item":{"type":"assistant_message","text":format!("row-{seq}")}
        })).unwrap();
        buf.push(b'\n');
    }
    buf
}

fn index_path(report: &TimelineArchiveReport) -> PathBuf {
    let hash = report.index_sha256.as_deref().unwrap();
    report
        .archive_path
        .with_file_name(format!("{ID}.archive-{hash}.cidx"))
}

fn seqs(rows: Vec<TimelineRow>) -> Vec<u64> {
    rows.into_iter().map(|row| row.seq).collect()
}

async fn fixture(
    rows: u64,
) -> (
    tempfile::TempDir,
    TimelineStore,
    PathBuf,
    TimelineArchiveReport,
) {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join(format!("{ID}.jsonl"));
    fs::write(&hot, source(rows, false)).unwrap();
    let store = TimelineStore::new(home.path());
    let report = store.compact_archive(ID, rows).await.unwrap();
    (home, store, hot, report)
}

#[tokio::test]
async fn reopened_ranges_cross_batches_holes_and_the_hot_seam_without_renumbering() {
    let home = tempfile::tempdir().unwrap();
    let hot = home.path().join(format!("{ID}.jsonl"));
    let original = source(333, true);
    fs::write(&hot, &original).unwrap();
    let writer = TimelineStore::new(home.path());
    let legacy = writer.compact_archive(ID, 130).await.unwrap();
    assert_eq!(
        (legacy.version, legacy.rows, legacy.index_sha256),
        (1, 128, None)
    );
    let report = writer.compact_archive(ID, 260).await.unwrap();
    assert_eq!((report.version, report.rows), (2, 258));
    assert_eq!(writer.compact_archive(ID, 260).await.unwrap(), report);
    let index = index_path(&report);
    let table = fs::read(&index).unwrap();
    assert_eq!(table.len(), 72 + 3 * 48);
    assert_eq!(
        report.index_sha256.as_ref().unwrap(),
        &format!("{:x}", Sha256::digest(&table))
    );
    assert_eq!(
        fs::metadata(&index).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let store = TimelineStore::new(home.path());
    let physical: Vec<_> = (1..=335).filter(|v| !(129..=130).contains(v)).collect();
    for start in [
        1,
        126,
        128,
        129,
        130,
        131,
        258,
        259,
        260,
        261,
        335,
        336,
        u64::MAX,
    ] {
        for limit in [1, 5, 129, usize::MAX] {
            let expected = physical.iter().copied().filter(|&v| v >= start).take(limit);
            let cold = store.read_archive_range(ID, start, limit).await.unwrap();
            let merged = store.read_range(ID, start, limit).await.unwrap();
            assert_eq!(
                seqs(cold),
                expected
                    .clone()
                    .take_while(|&v| v <= 260)
                    .collect::<Vec<_>>()
            );
            assert_eq!(seqs(merged), expected.collect::<Vec<_>>());
        }
    }
    let suffix = &original[report.bytes as usize..];
    fs::write(&hot, suffix).unwrap();
    for _ in 0..2 {
        assert_eq!(
            seqs(store.read_range(ID, 259, 5).await.unwrap()),
            [259, 260, 261, 262, 263]
        );
    }
    assert_eq!(fs::read(&hot).unwrap(), suffix);
    let page = store.tail(ID, 76).await.unwrap();
    assert_eq!(seqs(page.rows), (260..=335).collect::<Vec<_>>());
    assert_eq!(page.complete_len, suffix.len() as u64);
    assert!(page.bytes_read < original.len() as u64);
    fs::remove_file(&hot).unwrap();
    for limit in [1, 2, 3, 129, 130, 131, usize::MAX] {
        let page = store.tail(ID, limit).await.unwrap();
        let first = 258usize.saturating_sub(limit);
        assert_eq!(seqs(page.rows), physical[first..258]);
        let skipped: usize = original
            .split_inclusive(|b| *b == b'\n')
            .take(first / 128 * 128)
            .map(<[u8]>::len)
            .sum();
        assert_eq!(page.bytes_read, report.bytes - skipped as u64);
    }
    assert!(!hot.exists());
}

#[tokio::test]
async fn stale_cache_never_hides_changed_cold_or_hot_bytes_outside_the_page() {
    let (home, store, hot, report) = fixture(300).await;
    let copy = store.clone();
    assert_eq!(seqs(copy.read_range(ID, 300, 1).await.unwrap()), [300]);
    let good = fs::read_to_string(&hot).unwrap();
    let bad = good.replacen("row-1\"", "alt-1\"", 1);
    // Same inode, same size, valid JSON, edit outside both the query and its batch.
    rewrite_same_len(&hot, bad.as_bytes());
    assert!(store.read_range(ID, 300, 1).await.is_err());
    assert_eq!(
        seqs(store.read_archive_range(ID, 300, 1).await.unwrap()),
        [300]
    );
    fs::write(&hot, &good).unwrap();
    assert_eq!(seqs(copy.read_range(ID, 300, 1).await.unwrap()), [300]);
    rewrite_same_len(&report.archive_path, bad.as_bytes());
    assert!(copy.read_archive_range(ID, 300, 1).await.is_err());
    assert!(store.read_range(ID, 301, 1).await.is_err());
    fs::remove_file(&hot).unwrap();
    assert!(copy.tail(ID, 1).await.is_err());
    let replacement = home.path().join("replacement");
    fs::write(&replacement, &good).unwrap();
    fs::rename(replacement, &report.archive_path).unwrap();
    let page = store.tail(ID, 1).await.unwrap();
    assert_eq!(seqs(page.rows), [300]);
    assert_eq!(
        page.bytes_read, report.bytes,
        "new inode requires a full scan"
    );
    assert_eq!(fs::read_to_string(&report.archive_path).unwrap(), good);
}

#[tokio::test]
async fn missing_truncated_corrupt_and_nonregular_indexes_are_disposable_not_repaired() {
    let (home, store, hot, report) = fixture(300).await;
    fs::remove_file(&hot).unwrap();
    let index = index_path(&report);
    let good = fs::read(&index).unwrap();
    let first = store.tail(ID, 3).await.unwrap();
    assert!(first.bytes_read < report.bytes);
    let fallback = || async {
        let page = store.tail(ID, 3).await.unwrap();
        assert_eq!(page.rows, first.rows);
        assert_eq!(page.bytes_read, report.bytes);
        assert_eq!(
            seqs(store.read_archive_range(ID, 255, 4).await.unwrap()),
            [255, 256, 257, 258]
        );
    };
    let mut corrupt = good.clone();
    corrupt[80] ^= 1;
    rewrite_same_len(&index, &corrupt);
    fallback().await;
    assert_eq!(fs::read(&index).unwrap(), corrupt);
    for damage in [&good[..good.len() - 1], &[]] {
        fs::write(&index, damage).unwrap();
        fallback().await;
        assert_eq!(fs::read(&index).unwrap(), damage);
    }
    fs::remove_file(&index).unwrap();
    fallback().await;
    assert!(!index.exists());
    let other = home.path().join("other");
    fs::write(&other, &good).unwrap();
    symlink(&other, &index).unwrap();
    fallback().await;
    fs::remove_file(&index).unwrap();
    fs::create_dir(&index).unwrap();
    fallback().await;
    fs::remove_dir(&index).unwrap();
    fs::write(&index, &good).unwrap();
    assert_eq!(
        store.tail(ID, 3).await.unwrap().bytes_read,
        first.bytes_read
    );
    assert!(!hot.exists());
}

fn install_table(manifest: &Path, report: &TimelineArchiveReport, table: &[u8]) {
    let mut updated = report.clone();
    updated.index_sha256 = Some(format!("{:x}", Sha256::digest(table)));
    fs::write(index_path(&updated), table).unwrap();
    fs::write(manifest, serde_json::to_vec(&updated).unwrap()).unwrap();
}

#[tokio::test]
async fn digest_matching_table_still_requires_valid_bounds_and_selected_batch_digest() {
    let (_home, store, hot, report) = fixture(257).await;
    fs::remove_file(&hot).unwrap();
    let manifest = hot.with_extension("archive.json");
    let good = fs::read(index_path(&report)).unwrap();
    let first_end = u64::from_le_bytes(good[80..88].try_into().unwrap());
    for byte in [0, 8, 72 + 8, 72 + 48 + 8, 72 + 2 * 48 + 16] {
        let mut invalid = good.clone();
        invalid[byte] ^= 1;
        install_table(&manifest, &report, &invalid);
        // Warm the cache from an earlier batch. A failure in the final batch
        // must discard even the rows collected before that failure.
        assert_eq!(seqs(store.read_archive_range(ID, 1, 1).await.unwrap()), [1]);
        let page = store.tail(ID, 129).await.unwrap();
        assert_eq!(seqs(page.rows), (129..=257).collect::<Vec<_>>());
        assert!(
            page.bytes_read >= report.bytes,
            "full fallback required for offset {byte}"
        );
        if byte == 72 + 2 * 48 + 16 {
            assert_eq!(page.bytes_read, report.bytes + (report.bytes - first_end));
        }
    }
    for (key, bad) in [
        ("version", json!(1)),
        ("version", json!(3)),
        ("index_sha256", json!("../outside")),
        ("index_sha256", json!(null)),
        ("rows", json!(250)),
    ] {
        let mut invalid = json!(report);
        invalid[key] = bad;
        fs::write(&manifest, serde_json::to_vec(&invalid).unwrap()).unwrap();
        assert!(store.read_archive_range(ID, 256, 1).await.is_err());
    }
}

#[tokio::test]
async fn changed_overlap_is_checked_before_repair_even_after_an_append_and_cache_hit() {
    let (home, store, hot, report) = fixture(257).await;
    let reader = store.clone();
    assert_eq!(
        seqs(reader.read_range(ID, 128, 2).await.unwrap()),
        [128, 129]
    );
    let writer = TimelineStore::new(home.path());
    let entry = serde_json::from_value(json!({"timestamp":"later", "item":null})).unwrap();
    assert_eq!(writer.append(ID, entry).await.unwrap().seq, 258);
    for _ in 0..2 {
        assert_eq!(
            seqs(reader.read_range(ID, 257, 2).await.unwrap()),
            [257, 258]
        );
    }
    let original = fs::read_to_string(&hot).unwrap();
    let damaged = original.replacen("row-1\"", "alt-1\"", 1) + "{\"seq\":259";
    fs::write(&hot, &damaged).unwrap();
    assert!(store.read_range(ID, 258, 2).await.is_err());
    assert!(store.snapshot(ID).await.is_err());
    assert!(store.index_stats(ID).await.is_err());
    assert_eq!(fs::read_to_string(&hot).unwrap(), damaged);
    assert_eq!(
        seqs(
            reader
                .read_archive_range(ID, report.last_seq, 2)
                .await
                .unwrap()
        ),
        [257]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn independent_republication_replaces_cache_and_never_clobbers_a_damaged_index() {
    let (home, store, hot, first) = fixture(300).await;
    let writer = TimelineStore::new(home.path());
    let ((), ()) = tokio::join!(
        async {
            for limit in [129, 256, 257, 300] {
                writer.compact_archive(ID, limit).await.unwrap();
            }
        },
        async {
            for _ in 0..15 {
                let page = seqs(store.read_archive_range(ID, 128, usize::MAX).await.unwrap());
                let last = *page.last().unwrap();
                assert!([129, 256, 257, 300].contains(&last));
                assert_eq!(page, (128..=last).collect::<Vec<_>>());
                assert_eq!(
                    seqs(store.read_range(ID, 127, 5).await.unwrap()),
                    [127, 128, 129, 130, 131]
                );
            }
        }
    );
    let index = index_path(&first);
    fs::write(&index, b"unknown file").unwrap();
    let manifest = hot.with_extension("archive.json");
    let original = fs::read(&manifest).unwrap();
    assert!(writer.compact_archive(ID, 300).await.is_err());
    assert_eq!(fs::read(&index).unwrap(), b"unknown file");
    assert_eq!(fs::read(&manifest).unwrap(), original);
    assert_eq!(
        seqs(store.read_archive_range(ID, 300, 1).await.unwrap()),
        [300]
    );
}
