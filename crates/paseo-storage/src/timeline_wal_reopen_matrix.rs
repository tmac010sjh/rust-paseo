//! Kill only the existing I/O probe in a private home. SIGKILL leaves the kernel
//! page cache intact, so even unsynced complete rows can be visible on reopen.
use std::{
    collections::BTreeMap,
    fs,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use serde_json::{Value, json};
use tempfile::TempDir;

use crate::{TIMELINE_BATCH_ROWS, TimelineEntry, TimelineRow, TimelineStore};

const ID: &str = "agent";

fn row(seq: u64, label: &str) -> TimelineRow {
    TimelineRow {
        seq,
        entry: TimelineEntry {
            timestamp: "offline".into(),
            item: json!({"type":"assistant_message", "text":format!("{label}-{seq}\n尾")}),
            extra: BTreeMap::new(),
        },
    }
}

fn encoded(rows: &[TimelineRow]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for row in rows {
        serde_json::to_writer(&mut bytes, row).unwrap();
        bytes.push(b'\n');
    }
    bytes
}

fn entries(rows: &[TimelineRow]) -> Vec<TimelineEntry> {
    rows.iter().map(|r| r.entry.clone()).collect()
}

async fn seed(count: u64) -> (TempDir, PathBuf, Vec<TimelineRow>) {
    let root = tempfile::Builder::new()
        .prefix("io-recovery-")
        .tempdir()
        .unwrap();
    let dir = root.path().join("home/timelines");
    let writer = TimelineStore::new(&dir).writer(ID).unwrap();
    let rows: Vec<_> = (1..=count).map(|seq| row(seq, "confirmed")).collect();
    for batch in rows.chunks(TIMELINE_BATCH_ROWS) {
        let (ack, _) = writer
            .append_batch_if_head(entries(batch), batch[0].seq - 1)
            .await
            .unwrap();
        assert_eq!(ack, batch);
    }
    (root, dir, rows)
}

fn crash(dir: &Path, mut request: Value, site: &str, mode: &str, cut: Option<usize>) {
    request["fault"] = json!({"site":site, "mode":mode, "cut":cut});
    let (status, events) = invoke_child(dir, request);
    assert_eq!(
        status.signal(),
        Some(libc::SIGKILL),
        "{site}/{mode} {cut:?}"
    );
    // A kill alone cannot prove the intended site was hit before acknowledgement.
    assert_eq!(
        events,
        [json!({"hit":site, "mode":mode, "bytes":cut.unwrap_or(0)})]
    );
}

fn invoke_child(dir: &Path, request: Value) -> (std::process::ExitStatus, Vec<Value>) {
    let home = dir.parent().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--ignored",
            "--exact",
            "io_recovery::probe::child",
            "--nocapture",
        ])
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env("TMPDIR", home)
        .env("RP12C_CHILD", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(child.stdin.take().unwrap(), &request).unwrap();
    let output = child.wait_with_output().unwrap();
    let events: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("RP12C "))
        .map(|event| serde_json::from_str(event).unwrap())
        .collect();
    (output.status, events)
}

#[path = "timeline_publish_retry_tests.rs"]
mod publish_retry;

fn files(dir: &Path, prefix: &str) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(Result::unwrap)
        .filter_map(|file| {
            let name = file.file_name().into_string().unwrap();
            name.starts_with(prefix)
                .then(|| (name, fs::read(file.path()).unwrap()))
        })
        .collect()
}

async fn check_view(dir: &Path, rows: &[TimelineRow], cold: usize, stable: bool) {
    let store = TimelineStore::new(dir);
    let hot = &rows[cold..];
    let bytes = encoded(hot);
    let head = rows.last().unwrap().seq;
    let stats = store.index_stats(ID).await.unwrap();
    if stable {
        assert!(!stats.rebuilt && !stats.incremental);
    }
    assert_eq!(stats.indexed_rows, hot.len() as u64);
    assert_eq!(stats.indexed_bytes, bytes.len() as u64);
    assert_eq!(stats.batches, hot.len().div_ceil(128));
    assert_eq!(fs::read(dir.join("agent.jsonl")).unwrap(), bytes);
    assert!(!dir.join("agent.trim.wal").try_exists().unwrap());

    let snapshot = store.snapshot(ID).await.unwrap();
    assert_eq!(snapshot.head, head);
    assert_eq!(snapshot.complete_len, stats.indexed_bytes);
    let mut scanned = Vec::new();
    snapshot
        .scan(|r| {
            scanned.push(r.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(scanned, rows);
    assert_eq!(store.read_range(ID, 1, rows.len() + 1).await.unwrap(), rows);
    assert_eq!(
        store.read_range(ID, head, 2).await.unwrap(),
        &rows[rows.len() - 1..]
    );
    if cold > 0 {
        assert_eq!(
            store.read_archive_range(ID, 1, rows.len()).await.unwrap(),
            &rows[..cold]
        );
    }
}

async fn check_unrepaired_tail(dir: &Path, rows: &[TimelineRow], cold: usize, torn: &[u8]) {
    let hot = dir.join("agent.jsonl");
    let complete = encoded(&rows[cold..]);
    let before = [complete.as_slice(), torn].concat();
    assert_eq!(fs::read(&hot).unwrap(), before);
    let tail = TimelineStore::new(dir)
        .tail(ID, rows.len() + 1)
        .await
        .unwrap();
    assert_eq!(tail.rows, rows);
    assert_eq!(tail.complete_len, complete.len() as u64);
    assert_eq!(fs::read(&hot).unwrap(), before);
    assert!(files(dir, "agent.jsonl.corrupt.").is_empty());
}

async fn reopen_twice_and_append(dir: &Path, mut rows: Vec<TimelineRow>, cold: usize, torn: &[u8]) {
    check_view(dir, &rows, cold, false).await;
    let copies = files(dir, "agent.jsonl.corrupt.");
    assert_eq!(copies.len(), usize::from(!torn.is_empty()));
    if !torn.is_empty() {
        assert_eq!(copies.values().next().unwrap(), torn);
    }
    let repaired = files(dir, "");
    check_view(dir, &rows, cold, true).await;
    assert_eq!(files(dir, ""), repaired);

    let head = rows.last().unwrap().seq;
    let next = row(head + 1, "after-reopen");
    let ack = TimelineStore::new(dir)
        .append_if_head(ID, next.entry.clone(), head)
        .await
        .unwrap();
    assert_eq!(ack, next);
    rows.push(next);
    check_view(dir, &rows, cold, true).await;
    assert_eq!(files(dir, "agent.jsonl.corrupt."), copies);
}

#[tokio::test]
async fn batch_cuts_straddle_newlines_and_the_sparse_index_boundary() {
    // The first complete row fills the 128-row index batch. The next starts a new one.
    let batch = [row(128, "first"), row(129, "second"), row(130, "third")];
    let request = json!({"op":"append", "head":127, "entries":entries(&batch)});
    for kept in 0..=batch.len() {
        let prefix = encoded(&batch[..kept]).len();
        let mut cuts = vec![0];
        let next = encoded(batch.get(kept).map_or(&[], std::slice::from_ref));
        if !next.is_empty() {
            // First byte, inside a UTF-8 code point, and valid JSON missing only LF.
            let utf8 = next.iter().position(|b| !b.is_ascii()).unwrap();
            cuts.extend([1, utf8 + 1, next.len() - 1]);
        }
        for partial in cuts {
            let (_root, dir, mut rows) = seed(127).await;
            let cut = prefix + partial;
            eprintln!("append.write at byte {cut}, complete rows {kept}, torn bytes {partial}");
            crash(&dir, request.clone(), "append.write", "torn", Some(cut));
            rows.extend_from_slice(&batch[..kept]);
            check_unrepaired_tail(&dir, &rows, 0, &next[..partial]).await;
            reopen_twice_and_append(&dir, rows, 0, &next[..partial]).await;
        }
    }
}

#[tokio::test]
async fn interrupted_repair_does_not_quarantine_again_or_promote_stale_temporaries() {
    let (_root, dir, mut rows) = seed(2).await;
    let batch = [row(3, "visible"), row(4, "unterminated")];
    let request = json!({"op":"append", "head":2, "entries":entries(&batch)});
    let cut = encoded(&batch).len() - 1;
    let torn = serde_json::to_vec(&batch[1]).unwrap();
    let index = dir.join("agent.index");
    let original = fs::read(&index).unwrap();
    crash(&dir, request, "append.write", "torn", Some(cut));
    rows.push(batch[0].clone());
    check_unrepaired_tail(&dir, &rows, 0, &torn).await;

    // The data has been repaired, but the integrity stamp and then the rebuilt
    // index each fail to publish. Neither retry may quarantine the suffix again.
    crash(
        &dir,
        json!({"op":"index"}),
        "integrity.rename",
        "before",
        None,
    );
    let copies = files(&dir, "agent.jsonl.corrupt.");
    assert_eq!(copies.len(), 1);
    assert_eq!(copies.values().next().unwrap(), &torn);
    assert_eq!(fs::read(dir.join("agent.jsonl")).unwrap(), encoded(&rows));
    assert_eq!(fs::read(&index).unwrap(), original);
    crash(
        &dir,
        json!({"op":"index"}),
        "replace.rename",
        "before",
        None,
    );
    assert_eq!(fs::read(&index).unwrap(), original);
    let leftovers = files(&dir, ".paseo-");
    assert_eq!(leftovers.len(), 2);
    reopen_twice_and_append(&dir, rows, 0, &torn).await;
    assert_eq!(files(&dir, "agent.jsonl.corrupt."), copies);
    assert_eq!(files(&dir, ".paseo-"), leftovers);
}

#[tokio::test]
async fn append_sync_after_interrupted_wal_recovery_ignores_unpublished_temporaries() {
    for (rename, cold) in [("before", 1), ("after", 2)] {
        for sync in ["before", "after"] {
            eprintln!("advance.rename/{rename}, wal.clear/before, append.sync/{sync}");
            let (_root, dir, mut rows) = seed(129).await;
            let store = TimelineStore::new(&dir);
            store.compact_archive(ID, 1).await.unwrap();
            store.trim_archive_prefix(ID, 1).await.unwrap();
            let wal = dir.join("agent.trim.wal");
            let advance = json!({"op":"advance", "through":2});

            // Leave a real, synced but unpublished WAL and its matching suffix.
            // The next attempt prepares identical rows under different names.
            crash(&dir, advance.clone(), "wal.rename", "before", None);
            assert!(!wal.try_exists().unwrap());
            let leftovers = files(&dir, ".");
            assert_eq!(leftovers.len(), 2);
            assert_eq!(files(&dir, ".paseo-").len(), 1);
            assert_eq!(
                files(&dir, ".trim-").into_values().collect::<Vec<_>>(),
                [encoded(&rows[2..])]
            );
            check_view(&dir, &rows, 1, false).await;

            // A writer must roll back or redo by hot inode before touching the
            // batch. Interrupt recovery when only WAL removal remains, then retry.
            crash(&dir, advance, "advance.rename", rename, None);
            let journal = fs::read(&wal).unwrap();
            let batch = [row(130, "pending"), row(131, "pending")];
            let append = json!({"op":"append", "head":129, "entries":entries(&batch)});
            crash(&dir, append.clone(), "wal.clear", "before", None);
            assert_eq!(fs::read(&wal).unwrap(), journal);
            assert_eq!(
                fs::read(dir.join("agent.jsonl")).unwrap(),
                encoded(&rows[cold..])
            );
            assert_eq!(files(&dir, "."), leftovers);

            crash(&dir, append, "append.sync", sync, None);
            assert!(!wal.try_exists().unwrap());
            rows.extend(batch);
            check_unrepaired_tail(&dir, &rows, cold, &[]).await;
            reopen_twice_and_append(&dir, rows, cold, &[]).await;
            assert_eq!(files(&dir, "."), leftovers);
        }
    }
}
