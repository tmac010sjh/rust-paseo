//! Crash, conditional-repair and independent-store regression tests; all data is temporary.
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use paseo_storage::{TimelineEntry, TimelineRow, TimelineStore};
use serde_json::json;

fn entry(text: &str) -> TimelineEntry {
    serde_json::from_value(json!({
        "timestamp": "offline", "item": {"type": "assistant_message", "text": text}
    }))
    .unwrap()
}

fn row(seq: u64) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(&TimelineRow {
        seq,
        entry: entry(&format!("row-{seq}")),
    })
    .unwrap();
    bytes.push(b'\n');
    bytes
}

fn quarantines(home: &Path) -> Vec<PathBuf> {
    fs::read_dir(home)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("agent.jsonl.corrupt.")
        })
        .collect()
}

#[cfg(unix)]
#[test]
fn crash_writer_child() {
    let Some(home) = std::env::var_os("PASEO_STORAGE_CRASH_TEST_HOME") else {
        return;
    };
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(Path::new(&home).join("agent.jsonl"))
        .unwrap();
    // A batch made it through one whole row and part of the next. SIGKILL
    // deliberately prevents unwinding or any library recovery in this process.
    file.write_all(&row(2)).unwrap();
    file.write_all(b"{\"seq\":3,\"timestamp\":").unwrap();
    file.sync_data().unwrap();
    unsafe {
        libc::raise(libc::SIGKILL);
    }
    panic!("SIGKILL did not terminate the crash writer");
}

#[cfg(unix)]
#[tokio::test]
async fn sigkill_preserves_complete_batch_prefix_and_quarantines_only_half_row() {
    use std::{
        os::unix::process::ExitStatusExt,
        process::{Command, Stdio},
    };
    let home = tempfile::tempdir().unwrap();
    fs::write(home.path().join("agent.jsonl"), row(1)).unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_writer_child", "--nocapture"])
        .env("PASEO_STORAGE_CRASH_TEST_HOME", home.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));

    let store = TimelineStore::new(home.path());
    assert_eq!(
        store
            .append("agent", entry("after-crash"))
            .await
            .unwrap()
            .seq,
        3
    );
    let rows = store.read_range("agent", 1, 10).await.unwrap();
    assert_eq!(
        rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(rows[1].entry, entry("row-2"));
    let copies = quarantines(home.path());
    assert_eq!(copies.len(), 1);
    assert_eq!(fs::read(&copies[0]).unwrap(), b"{\"seq\":3,\"timestamp\":");
    for _ in 0..3 {
        assert_eq!(store.snapshot("agent").await.unwrap().head, 3);
    }
    assert_eq!(quarantines(home.path()).len(), 1);
}

#[tokio::test]
async fn rejected_compare_does_not_repair_or_quarantine_damaged_history() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let store = TimelineStore::new(home.path());
    store.append("agent", entry("first")).await.unwrap();
    let valid = fs::read(&path).unwrap();
    for suffix in [b"{\"seq\":2".as_slice(), b"not-json\n".as_slice()] {
        let mut damaged = valid.clone();
        damaged.extend_from_slice(suffix);
        fs::write(&path, &damaged).unwrap();
        let writer = store.writer("agent").unwrap();
        assert!(
            writer
                .append_batch_if_head(vec![entry("stale")], 0)
                .await
                .is_err()
        );
        assert!(
            writer
                .append_batch_if_version(vec![entry("stale-version")], 1, 99)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), damaged);
        assert!(quarantines(home.path()).is_empty());
    }
    assert_eq!(
        store
            .append_if_head("agent", entry("accepted"), 1)
            .await
            .unwrap()
            .seq,
        2
    );
    assert_eq!(quarantines(home.path()).len(), 1);
}

#[tokio::test]
async fn invalid_sequence_and_non_utf8_damage_preserve_the_entire_uncertain_suffix() {
    for suffix in [
        row(0),
        row(1),
        row(9_007_199_254_740_992),
        b"\xff\xfe\n".to_vec(),
    ] {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("agent.jsonl");
        let mut uncertain = suffix;
        uncertain.extend_from_slice(&row(20));
        let mut damaged = row(1);
        damaged.extend_from_slice(&uncertain);
        fs::write(&path, damaged).unwrap();
        let store = TimelineStore::new(home.path());
        assert_eq!(store.snapshot("agent").await.unwrap().head, 1);
        let copies = quarantines(home.path());
        assert_eq!(copies.len(), 1);
        assert_eq!(fs::read(&copies[0]).unwrap(), uncertain);
        assert_eq!(fs::read(&path).unwrap(), row(1));
        assert_eq!(store.append("agent", entry("next")).await.unwrap().seq, 2);
    }
}

#[tokio::test]
async fn range_index_invalidates_for_rename_truncation_and_plausible_offset_bitflip() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let history = (1..=512).flat_map(row).collect::<Vec<_>>();
    fs::write(&path, &history).unwrap();
    let store = TimelineStore::new(home.path());
    assert_eq!(store.index_stats("agent").await.unwrap().indexed_rows, 512);
    assert!(!store.index_stats("agent").await.unwrap().rebuilt);
    let sidecar = path.with_extension("index");
    let mut bytes = fs::read(&sidecar).unwrap();
    // Last record's sequence field, not merely magic bytes. Its checksum must
    // prevent a plausible but wrong range lookup from hiding a source row.
    let at = bytes.len() - 40;
    bytes[at] ^= 1;
    fs::write(&sidecar, bytes).unwrap();
    assert!(store.index_stats("agent").await.unwrap().rebuilt);
    assert_eq!(store.read_range("agent", 512, 1).await.unwrap()[0].seq, 512);
    let replacement = home.path().join("replacement");
    fs::write(&replacement, (1..=256).flat_map(row).collect::<Vec<_>>()).unwrap();
    fs::rename(replacement, &path).unwrap();
    let reset = store.index_stats("agent").await.unwrap();
    assert!(reset.rebuilt);
    assert_eq!(reset.indexed_rows, 256);
    assert!(store.read_range("agent", 257, 1).await.unwrap().is_empty());
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(row(1).len() as u64)
        .unwrap();
    assert_eq!(store.index_stats("agent").await.unwrap().indexed_rows, 1);
    assert_eq!(
        store.append("agent", entry("new-two")).await.unwrap().seq,
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_independent_writers_repair_once_and_range_readers_see_complete_rows() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let mut damaged = row(1);
    damaged.extend_from_slice(b"partial");
    fs::write(&path, damaged).unwrap();
    let mut tasks = Vec::new();
    for writer_id in 0..3 {
        let store = TimelineStore::new(home.path());
        tasks.push(tokio::spawn(async move {
            let _keep_active_handle = store.writer("agent").unwrap();
            for i in 0..24 {
                store
                    .append("agent", entry(&format!("{writer_id}/{i}")))
                    .await
                    .unwrap();
                tokio::task::yield_now().await;
            }
        }));
    }
    let reader_store = TimelineStore::new(home.path());
    let reader = tokio::spawn(async move {
        for _ in 0..32 {
            let rows = reader_store.read_range("agent", 1, 100).await.unwrap();
            assert!(!rows.is_empty());
            assert!(
                rows.iter()
                    .enumerate()
                    .all(|(i, row)| row.seq == i as u64 + 1)
            );
            tokio::task::yield_now().await;
        }
    });
    for task in tasks {
        task.await.unwrap();
    }
    reader.await.unwrap();
    let rows = TimelineStore::new(home.path())
        .read_range("agent", 1, 100)
        .await
        .unwrap();
    assert_eq!(rows.len(), 73);
    let texts = rows
        .iter()
        .map(|row| row.entry.item["text"].as_str().unwrap())
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(texts.len(), 73);
    let copies = quarantines(home.path());
    assert_eq!(copies.len(), 1);
    assert_eq!(fs::read(&copies[0]).unwrap(), b"partial");
}

#[cfg(target_os = "linux")]
#[path = "timeline_recovery/legacy_writer.rs"]
mod legacy_writer;

#[tokio::test]
async fn single_large_record_can_commit_after_rejecting_the_same_payload_in_a_batch() {
    use paseo_storage::StorageError;
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let writer = TimelineStore::new(home.path()).writer("agent").unwrap();
    let large = entry(&"x".repeat(1024 * 1024));
    assert!(matches!(
        writer
            .append_batch_if_head(vec![large.clone(), entry("extra")], 0)
            .await,
        Err(StorageError::Invalid("timeline batch exceeds 1 MiB"))
    ));
    assert!(!path.exists());
    let (rows, pinned) = writer
        .append_batch_if_head(vec![large.clone()], 0)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].seq, 1);
    assert!(rows[0].entry == large);
    let mut bytes = serde_json::to_vec(&rows[0]).unwrap();
    bytes.push(b'\n');
    assert!(fs::read(&path).unwrap() == bytes);
    assert_eq!(pinned.complete_len, bytes.len() as u64);
    let reopened = TimelineStore::new(home.path());
    assert!(reopened.read_range("agent", 1, 2).await.unwrap() == rows);
    assert!(quarantines(home.path()).is_empty());
}
