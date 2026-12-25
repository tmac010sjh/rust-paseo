//! Public API vs raw filesystem and known input sequences. The mutation gate
//! checks both sides of the named assertions, including the boolean verdicts.
#![allow(clippy::bool_assert_comparison)]

use std::{
    fs::{self, File},
    io::{ErrorKind, Write},
    path::Path,
    time::{Duration, SystemTime},
};

use fs2::FileExt;
use paseo_storage::{
    CreationStore, StorageError, TimelineEntry, TimelineRow, TimelineStore, TtlPolicy,
};
use serde_json::{Value, json};
use tempfile::{TempDir, tempdir};

fn entry(n: u64) -> TimelineEntry {
    TimelineEntry {
        timestamp: "offline".into(),
        item: json!({"type":"user_message", "text":format!("m{n}")}),
        extra: Default::default(),
    }
}

fn seqs(rows: &[TimelineRow]) -> Vec<u64> {
    rows.iter().map(|row| row.seq).collect()
}

#[tokio::test]
async fn committed_batch() {
    let dir = tempdir().unwrap();
    // An absent file preflights the first encoded seq before returning receipts.
    // Exercise the append path so we observe the batch order itself.
    File::create(dir.path().join("a.jsonl")).unwrap();
    let store = TimelineStore::new(dir.path());
    let writer = store.writer("a").unwrap();
    let (receipts, snapshot) = writer
        .append_batch_if_head((1..=3).map(entry).collect(), 0)
        .await
        .unwrap();
    assert_eq!(seqs(&receipts), [1, 2, 3], "INV:A5");
    let bytes = fs::read_to_string(dir.path().join("a.jsonl")).unwrap();
    assert_eq!(bytes.lines().count(), 3, "INV:D3");
    assert_eq!(snapshot.head, 3, "INV:D4");
    assert_eq!(snapshot.complete_len == bytes.len() as u64, true, "INV:D5");
    assert!(bytes.ends_with('\n'));
    for (i, line) in bytes.lines().enumerate() {
        let row: Value = serde_json::from_str(line).unwrap();
        assert_eq!(row["seq"], i + 1);
        assert_eq!(row["item"]["text"], format!("m{}", i + 1));
        assert_eq!(receipts[i].entry.item, row["item"]);
    }
    drop((snapshot, writer, store));
    let reopened = TimelineStore::new(dir.path());
    assert_eq!(reopened.read_range("a", 1, 4).await.unwrap(), receipts);
}

// Keep the writer alive to exercise the hot path independently of cold preflight.
async fn conditional_commit(head: u64, generation: u64) -> bool {
    let dir = tempdir().unwrap();
    let writer = TimelineStore::new(dir.path()).writer("a").unwrap();
    writer
        .append_batch_if_head(vec![entry(1)], 0)
        .await
        .unwrap();
    let path = dir.path().join("a.jsonl");
    let before = fs::read(&path).unwrap();
    match writer
        .append_batch_if_version(vec![entry(2)], head, generation)
        .await
    {
        Ok(_) => true,
        Err(StorageError::Invalid("timeline head changed before append")) => {
            assert_eq!(fs::read(path).unwrap(), before);
            writer
                .append_batch_if_version(vec![entry(2)], 1, 0)
                .await
                .unwrap();
            false
        }
        Err(error) => panic!("unexpected commit error: {error}"),
    }
}

#[tokio::test]
async fn stale_head() {
    assert_eq!(conditional_commit(0, 0).await, false, "INV:D1");
}

#[tokio::test]
async fn wrong_generation() {
    assert_eq!(conditional_commit(1, 1).await, false, "INV:D2");
}

// Seed without the writer or any production paging/serialization helper.
fn history(n: u64) -> (TempDir, TimelineStore) {
    let dir = tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    let mut file = File::create(dir.path().join("a.jsonl")).unwrap();
    for seq in 1..=n {
        writeln!(
            file,
            "{}",
            json!({"seq":seq, "timestamp":"offline",
            "item":{"type":"user_message", "text":format!("m{seq}")}})
        )
        .unwrap();
    }
    (dir, store)
}

#[tokio::test]
async fn hot_range() {
    let (_dir, store) = history(6);
    let rows = store.read_range("a", 3, 2).await.unwrap();
    assert_eq!(seqs(&rows), [3, 4], "INV:P1");
    assert_eq!(rows[0].entry.item["text"], "m3");
}

#[tokio::test]
async fn hot_limit() {
    let (_dir, store) = history(6);
    assert!(store.read_range("a", 1, 0).await.unwrap().is_empty());
    let rows = store.read_range("a", 1, 1).await.unwrap();
    assert_eq!(seqs(&rows), [1], "INV:P2");
}

#[tokio::test]
async fn block_edge() {
    let (_dir, store) = history(130);
    let rows = store.read_range("a", 128, 2).await.unwrap();
    assert_eq!(seqs(&rows), [128, 129], "INV:P3");
    assert_eq!(seqs(&store.read_range("a", 130, 2).await.unwrap()), [130]);
    assert!(store.read_range("a", 131, 2).await.unwrap().is_empty());
}

#[tokio::test]
async fn archive_seam() {
    // Two archived matches leave one slot, with two more rows on disk.
    let (dir, store) = history(6);
    store.compact_archive("a", 4).await.unwrap();
    store.trim_archive_prefix("a", 4).await.unwrap();
    let cold = TimelineStore::new(dir.path());
    let rows = cold.read_range("a", 3, 3).await.unwrap();
    assert_eq!(seqs(&rows), [3, 4, 5], "INV:P4");
    assert_eq!(seqs(&cold.tail("a", 4).await.unwrap().rows), [3, 4, 5, 6]);
}

#[tokio::test]
async fn tail_cut() {
    let (_dir, store) = history(6);
    let page = store.tail("a", 3).await.unwrap();
    assert_eq!(seqs(&page.rows), [4, 5, 6], "INV:P5");
}

#[tokio::test]
async fn file_locks() {
    let dir = tempdir().unwrap();
    let writer = TimelineStore::new(dir.path()).writer("a").unwrap();
    writer
        .append_batch_if_head(vec![entry(1)], 0)
        .await
        .unwrap();
    for name in ["a.txn.lock", "a.jsonl"] {
        let other = File::open(dir.path().join(name)).unwrap();
        let available = match FileExt::try_lock_exclusive(&other) {
            Ok(()) => true,
            Err(e) if e.kind() == ErrorKind::WouldBlock => false,
            Err(e) => panic!("unexpected lock error: {e}"),
        };
        assert_eq!(available, true, "INV:R1");
    }
    drop(writer);
}

fn policy() -> TtlPolicy {
    TtlPolicy {
        scan_budget: 100,
        completed_ttl: Duration::ZERO,
        abandoned_ttl: Duration::ZERO,
        orphan_claim_ttl: Duration::ZERO,
    }
}

async fn sweep(dir: &Path, now: SystemTime, ttl: TtlPolicy) {
    let report = CreationStore::new(dir).cleanup_at(ttl, now).await.unwrap();
    assert!(report.cycle_complete);
    assert_eq!(report.errors, 0);
}

#[tokio::test]
async fn live_lease() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let lease = store
        .begin("agent", "req", "fp".into(), json!({}))
        .await
        .unwrap();
    let path = dir.path().join(format!("{}.json", lease.identity()));
    let now = path.metadata().unwrap().modified().unwrap() + Duration::from_secs(1);
    sweep(dir.path(), now, policy()).await;
    assert_eq!(path.try_exists().unwrap(), true, "INV:R2");
    assert_eq!(lease.read().await.unwrap().fingerprint, "fp");
}

#[tokio::test]
async fn expiry_edge() {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let lease = store
        .begin("agent", "req", "fp".into(), json!({}))
        .await
        .unwrap();
    let receipt = dir.path().join(format!("{}.json", lease.identity()));
    let lock = dir.path().join(".leases").join(lease.identity());
    drop(lease);
    assert!(lock.try_exists().unwrap());
    let exact = receipt.metadata().unwrap().modified().unwrap();
    sweep(dir.path(), exact, policy()).await;
    assert_eq!(receipt.try_exists().unwrap(), false, "INV:R3");
    assert!(!lock.try_exists().unwrap());
    store
        .begin("agent", "req", "new".into(), json!({}))
        .await
        .unwrap();
}

fn claims(dir: &Path) -> usize {
    dir.read_dir()
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "claim"))
        .count()
}

async fn claimed() -> (TempDir, SystemTime) {
    let dir = tempdir().unwrap();
    let store = CreationStore::new(dir.path());
    let owner = store
        .begin("agent", "owner", "fp".into(), json!({}))
        .await
        .unwrap();
    assert!(owner.claim("agent", "id", false).await.unwrap());
    assert_eq!(claims(dir.path()), 1);
    (dir, SystemTime::now() + Duration::from_secs(60))
}

#[tokio::test]
async fn live_claim() {
    let (dir, now) = claimed().await;
    let ttl = TtlPolicy {
        orphan_claim_ttl: Duration::ZERO,
        ..Default::default()
    };
    sweep(dir.path(), now, ttl).await;
    assert_eq!(claims(dir.path()), 1, "INV:R4");
}

#[tokio::test]
async fn orphan_claim() {
    let (dir, now) = claimed().await;
    // A directory walk can encounter the claim before its owner's receipt.
    sweep(dir.path(), now, policy()).await;
    sweep(dir.path(), now, policy()).await;
    assert_eq!(claims(dir.path()), 0, "INV:R5");
    let store = CreationStore::new(dir.path());
    let next = store
        .begin("agent", "next", "fp".into(), json!({}))
        .await
        .unwrap();
    assert!(next.claim("agent", "id", false).await.unwrap());
}
