//! Only a receipt bound to the replacement hot inode can authorize a cut.
use std::{
    fs,
    io::Write,
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
};

use paseo_storage::{TimelineEntry, TimelineRewindCut, TimelineSnapshot, TimelineStore};
use serde_json::json;

#[path = "timeline_archive_trim/advance.rs"]
mod advance;
#[path = "support/rewrite.rs"]
mod rewrite;
use rewrite::rewrite_same_len;

const ID: &str = "trim.agent";

fn entry(n: u64) -> TimelineEntry {
    let id = format!("m{n}");
    serde_json::from_value(json!({
        "timestamp":"offline", "provider":"claude", "turnId":id,
        "item":{"type":"user_message", "text":id, "messageId":id, "clientMessageId":id}
    }))
    .unwrap()
}

fn fixture(rows: u64) -> (tempfile::TempDir, PathBuf, TimelineStore) {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let path = home.path().join(format!("{ID}.jsonl"));
    let mut hot = fs::File::create(&path).unwrap();
    for seq in 1..=rows {
        let mut value = serde_json::to_value(entry(seq)).unwrap();
        value["seq"] = json!(seq);
        writeln!(hot, "{value}").unwrap();
    }
    (home, path, store)
}

fn scanned(snapshot: &TimelineSnapshot) -> Vec<u64> {
    let mut ids = Vec::new();
    snapshot
        .scan(|row| {
            ids.push(row.seq);
            Ok(())
        })
        .unwrap();
    ids
}

fn damage(path: &Path, bytes: &[u8]) {
    fs::OpenOptions::new()
        .append(true)
        .open(path)
        .unwrap()
        .write_all(bytes)
        .unwrap();
}

fn quarantines(dir: &Path) -> Vec<Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(Result::unwrap)
        .filter(|e| e.file_name().to_string_lossy().contains(".corrupt."))
        .map(|e| fs::read(e.path()).unwrap())
        .collect()
}

#[tokio::test]
async fn trim_mixed_chain_pins_both_snapshots_and_checks_version_before_repair() {
    let (home, path, store) = fixture(300);
    let writer = store.writer(ID).unwrap();
    let (_, original) = writer
        .append_batch_if_head(vec![entry(301)], 300)
        .await
        .unwrap();
    let other = TimelineStore::new(home.path());
    other.compact_compressed_archive(ID, 129).await.unwrap();
    let chain = other.extend_archive(ID, 260).await.unwrap();
    let before = fs::read(&path).unwrap();
    let ino = path.metadata().unwrap().ino();
    assert_eq!(
        other.trim_archive_prefix(ID, 260).await.unwrap(),
        chain.bytes
    );
    assert_eq!(fs::read(&path).unwrap(), &before[chain.bytes as usize..]);
    assert_ne!(ino, path.metadata().unwrap().ino());
    for file in [&path, &path.with_extension("trim.json")] {
        assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    }
    let stats = store.index_stats(ID).await.unwrap();
    assert!(stats.rebuilt);
    assert_eq!(stats.indexed_rows, 41);
    let (_, first) = writer
        .append_batch_if_version(vec![entry(302)], 301, 0)
        .await
        .unwrap();
    assert_eq!(first.complete_len, path.metadata().unwrap().len());
    assert_eq!(
        store.tail(ID, 50).await.unwrap().rows,
        other.read_range(ID, 253, 50).await.unwrap()
    );
    let bad = b"not json\n{\"seq\":";
    damage(&path, bad);
    let damaged = fs::read(&path).unwrap();
    for (head, generation) in [(301, 0), (302, 1)] {
        assert!(
            writer
                .append_batch_if_version(vec![entry(303)], head, generation)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert!(quarantines(home.path()).is_empty());
    }
    let (rows, last) = writer
        .append_batch_if_version(vec![entry(303), entry(304)], 302, 0)
        .await
        .unwrap();
    assert_eq!((rows[0].seq, last.head), (303, 304));
    assert_eq!(quarantines(home.path()), [bad.to_vec()]);
    for snap in [original, first, last, other.snapshot(ID).await.unwrap()] {
        assert_eq!(scanned(&snap), (1..=snap.head).collect::<Vec<_>>());
    }
    assert_eq!(other.index_stats(ID).await.unwrap().indexed_rows, 44);
    assert!(other.trim_archive_prefix(ID, 260).await.is_err());
    assert!(other.extend_archive(ID, 300).await.is_err());
    assert!(other.compact_compressed_archive(ID, 301).await.is_err());
}

#[tokio::test]
async fn trim_rejects_wrong_frontier_dirty_source_and_missing_retirement() {
    let (home, path, store) = fixture(4);
    assert!(store.trim_archive_prefix(ID, 2).await.is_err());
    store.compact_archive(ID, 4).await.unwrap();
    assert!(store.trim_archive_prefix(ID, 4).await.is_err()); // would leave no hot row
    store.compact_archive(ID, 2).await.unwrap();
    assert!(store.trim_archive_prefix(ID, 2).await.is_err()); // old seal at four
    store.append(ID, entry(5)).await.unwrap();
    store.compact_archive(ID, 4).await.unwrap();
    assert!(store.trim_archive_prefix(ID, 3).await.is_err());
    let full = fs::read_to_string(&path).unwrap();
    for broken in [
        format!("{full}{{"),
        full.replace("\"seq\":5", "\"seq\":6"),
        full.replacen("m1", "m9", 1),
    ] {
        assert_ne!(full, broken);
        fs::write(&path, &broken).unwrap();
        assert!(store.trim_archive_prefix(ID, 4).await.is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), broken);
        assert!(!path.with_extension("trim.json").exists());
        assert!(quarantines(home.path()).is_empty());
    }
}

#[tokio::test]
async fn trim_hot_baseline_receipt_and_cold_segments_are_required_even_for_a_cached_writer() {
    for change in [
        "root", "receipt", "missing", "cold", "rewrite", "short", "replace",
    ] {
        let (home, path, store) = fixture(6);
        let old = path.with_extension("archive.json");
        store.compact_archive(ID, 2).await.unwrap();
        let previous = fs::read(&old).unwrap();
        let report = store.compact_compressed_archive(ID, 4).await.unwrap();
        store.trim_archive_prefix(ID, 4).await.unwrap();
        let writer = store.writer(ID).unwrap();
        writer
            .append_batch_if_head(vec![entry(7)], 6)
            .await
            .unwrap();
        let bytes = fs::read(&path).unwrap();
        match change {
            "root" => fs::write(old, previous).unwrap(),
            "receipt" => fs::write(path.with_extension("trim.json"), b"{}").unwrap(),
            "missing" => fs::remove_file(path.with_extension("trim.json")).unwrap(),
            "cold" => fs::write(report.archive_path, b"bad").unwrap(),
            "rewrite" => {
                let edited = String::from_utf8(bytes).unwrap().replacen("m6", "m0", 1);
                rewrite_same_len(&path, edited.as_bytes());
            }
            "short" => fs::write(&path, &bytes[..10]).unwrap(),
            "replace" => {
                let new = path.with_extension("other");
                fs::write(&new, bytes).unwrap();
                fs::rename(new, &path).unwrap();
            }
            _ => unreachable!(),
        }
        let after = fs::read(&path).unwrap();
        assert!(
            writer
                .append_batch_if_head(vec![entry(8)], 7)
                .await
                .is_err(),
            "{change}"
        );
        let other = TimelineStore::new(home.path());
        assert!(other.append(ID, entry(8)).await.is_err(), "{change}");
        assert!(other.index_stats(ID).await.is_err(), "{change}");
        assert!(
            other.begin_rewind(ID, "intent", "m6").await.is_err(),
            "{change}"
        );
        assert_eq!(fs::read(&path).unwrap(), after);
        assert!(quarantines(home.path()).is_empty());
        if !matches!(change, "root" | "cold") {
            assert_eq!(other.read_archive_range(ID, 1, 10).await.unwrap().len(), 4);
        }
    }
}

#[tokio::test]
async fn trim_preserves_retirement_gap_and_new_rewind_can_target_cold_rows() {
    let (home, _, store) = fixture(4);
    store.begin_rewind(ID, "first", "m4").await.unwrap();
    store
        .record_rewind_cut(ID, "first", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind(ID, "first").await.unwrap().unwrap();
    assert_eq!(store.append(ID, entry(6)).await.unwrap().seq, 6);
    store.compact_compressed_archive(ID, 4).await.unwrap();
    let before = store.snapshot(ID).await.unwrap();
    store.trim_archive_prefix(ID, 4).await.unwrap();
    let other = TimelineStore::new(home.path());
    let after = other.snapshot(ID).await.unwrap();
    assert_eq!(before.control, after.control);
    assert_eq!(scanned(&after), [1, 2, 3, 4, 6]);
    assert_eq!(
        before.replay("claude".into()).unwrap().rows().unwrap(),
        after.replay("claude".into()).unwrap().rows().unwrap()
    );
    other.begin_rewind(ID, "second", "m3").await.unwrap();
    other
        .record_rewind_cut(ID, "second", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    assert_eq!(
        other
            .complete_rewind(ID, "second")
            .await
            .unwrap()
            .unwrap()
            .seq,
        7
    );
    assert!(store.append_if_head(ID, entry(8), 6).await.is_err());
    assert_eq!(store.append_if_head(ID, entry(8), 7).await.unwrap().seq, 8);
    assert_eq!(
        scanned(&store.snapshot(ID).await.unwrap()),
        [1, 2, 3, 4, 6, 8]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_stores_serialize_trim_reads_and_appends() {
    let (home, _, store) = fixture(20);
    store.compact_archive(ID, 16).await.unwrap();
    let gate = std::sync::Arc::new(tokio::sync::Barrier::new(5));
    let mut tasks = Vec::new();
    for i in 0..4 {
        let gate = gate.clone();
        let other = TimelineStore::new(home.path());
        tasks.push(tokio::spawn(async move {
            gate.wait().await;
            for j in 0..8 {
                if i == 0 {
                    let snapshot = other.snapshot(ID).await.unwrap();
                    assert_eq!(scanned(&snapshot), (1..=snapshot.head).collect::<Vec<_>>());
                    let page = other.read_range(ID, 14, 7).await.unwrap();
                    assert_eq!(
                        page.iter().map(|r| r.seq).collect::<Vec<_>>(),
                        [14, 15, 16, 17, 18, 19, 20]
                    );
                } else {
                    other.append(ID, entry(100 * i + j)).await.unwrap();
                }
            }
        }));
    }
    gate.wait().await;
    store.trim_archive_prefix(ID, 16).await.unwrap();
    for task in tasks {
        task.await.unwrap();
    }
    let all = store.read_range(ID, 1, 100).await.unwrap();
    assert_eq!(
        all.iter().map(|r| r.seq).collect::<Vec<_>>(),
        (1..=44).collect::<Vec<_>>()
    );
    assert_eq!(
        all.iter()
            .map(|r| r.entry.item["messageId"].as_str().unwrap())
            .collect::<std::collections::HashSet<_>>()
            .len(),
        44
    );
    assert_eq!(store.index_stats(ID).await.unwrap().indexed_rows, 28);
}
