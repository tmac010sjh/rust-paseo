//! Cold-prefix snapshot replay. All paths are inside a per-test temporary home.
use std::{fs, path::Path};

use paseo_storage::{
    ProviderSwitchInput, TimelineEntry, TimelineRewindCut, TimelineRow, TimelineSnapshot,
    TimelineStore,
};
use serde_json::json;

const AGENT: &str = "snapshot.test";
fn prompt(turn: &str, id: &str) -> TimelineEntry {
    serde_json::from_value(json!({
        "timestamp":"offline", "provider":"claude", "turnId":turn,
        "item":{"type":"user_message", "text":id, "messageId":id, "clientMessageId":id}
    }))
    .unwrap()
}

fn rows(snapshot: &TimelineSnapshot) -> Vec<TimelineRow> {
    let mut out = Vec::new();
    snapshot
        .scan(|row| {
            out.push(row.clone());
            Ok(())
        })
        .unwrap();
    out
}

fn replace(path: &Path, bytes: &[u8]) {
    let temp = path.with_extension("replacement");
    fs::write(&temp, bytes).unwrap();
    fs::rename(temp, path).unwrap();
}

async fn fixture() -> (tempfile::TempDir, TimelineStore, std::path::PathBuf) {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let store = TimelineStore::new(home.path());
    for (turn, id) in [
        ("first", "a"),
        ("batch", "b"),
        ("batch", "c"),
        ("last", "d"),
    ] {
        store.append(AGENT, prompt(turn, id)).await.unwrap();
    }
    (home, store, path)
}

#[tokio::test]
async fn missing_optional_views_create_nothing_but_a_dangling_manifest_is_not_absence() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    assert_eq!(store.snapshot(AGENT).await.unwrap().head, 0);
    assert_eq!(store.control(AGENT).await.unwrap().generation, 0);
    assert!(store.read_range(AGENT, 1, 1).await.unwrap().is_empty());
    assert!(store.tail(AGENT, 1).await.unwrap().rows.is_empty());
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    let manifest = home.path().join(format!("{AGENT}.archive.json"));
    std::os::unix::fs::symlink("absent", &manifest).unwrap();
    assert!(store.snapshot(AGENT).await.is_err());
    assert!(store.control(AGENT).await.is_err());
    assert!(store.read_range(AGENT, 1, 1).await.is_err());
    assert!(store.tail(AGENT, 1).await.is_err());
}

#[tokio::test]
async fn prompt_batch_crosses_seam_and_detached_snapshots_leave_torn_suffix_alone() {
    let (_home, store, path) = fixture().await;
    let report = store.compact_archive(AGENT, 2).await.unwrap();
    let original = fs::read(&path).unwrap();
    let old = store.snapshot(AGENT).await.unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "batch", "native-batch", 4)
            .await
            .unwrap()
    );
    let enriched = store.snapshot(AGENT).await.unwrap();
    let expected = rows(&enriched);
    assert_eq!(expected.len(), 4);
    for row in &expected[1..=2] {
        assert_eq!(row.entry.extra["providerMessageId"], "native-batch");
        assert_eq!(row.entry.extra["providerPromptBatchStartSeq"], 2);
    }
    assert!(!rows(&old)[1].entry.extra.contains_key("providerMessageId"));
    assert_eq!(enriched.complete_len, original.len() as u64);
    let mut suffix = original[report.bytes as usize..].to_vec();
    let complete = suffix.len();
    suffix.extend_from_slice(b"{\"seq\":5");
    replace(&path, &suffix);
    for snapshot in [
        TimelineSnapshot::open(&path).unwrap(),
        store.snapshot(AGENT).await.unwrap(),
    ] {
        assert_eq!(snapshot.complete_len, complete as u64);
        assert_eq!(rows(&snapshot), expected);
        assert_eq!(snapshot.replay("claude".into()).unwrap().head(), 4);
    }
    assert!(store.begin_rewind(AGENT, "no-write", "d").await.is_err());
    assert_eq!(fs::read(&path).unwrap(), suffix);
    assert_eq!(rows(&enriched), expected);
}

#[tokio::test]
async fn archive_only_replays_retirements_and_does_not_create_hot_source() {
    let (_home, store, path) = fixture().await;
    store.begin_rewind(AGENT, "cut", "d").await.unwrap();
    store
        .record_rewind_cut(AGENT, "cut", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    let fact = store.complete_rewind(AGENT, "cut").await.unwrap().unwrap();
    assert_eq!(fact.seq, 5);
    let end = store.compact_archive(AGENT, 5).await.unwrap();
    assert_eq!(end.last_seq, 4);
    let before = store.snapshot(AGENT).await.unwrap();
    let projected = before.replay("claude".into()).unwrap().rows().unwrap();
    assert_eq!(
        store.append(AGENT, prompt("next", "e")).await.unwrap().seq,
        6
    );
    let full = store.snapshot(AGENT).await.unwrap();
    let bytes = fs::read(&path).unwrap();
    replace(&path, &bytes[end.bytes as usize..]);
    let split = TimelineSnapshot::open(&path).unwrap();
    assert_eq!(rows(&split), rows(&full));
    assert_eq!(
        split.replay("claude".into()).unwrap().rows().unwrap(),
        full.replay("claude".into()).unwrap().rows().unwrap()
    );
    fs::remove_file(&path).unwrap();
    for offline in [
        store.snapshot(AGENT).await.unwrap(),
        TimelineSnapshot::open(&path).unwrap(),
    ] {
        assert_eq!((offline.head, offline.complete_len), (5, 0));
        assert_eq!(rows(&offline), rows(&before));
        assert_eq!(
            offline.replay("claude".into()).unwrap().rows().unwrap(),
            projected
        );
    }
    assert!(store.begin_rewind(AGENT, "blocked", "b").await.is_err());
    assert!(!path.exists());
    assert_eq!(split.replay("claude".into()).unwrap().head(), 6);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pinned_scans_survive_republication_unlink_and_hot_replacement() {
    let (home, store, path) = fixture().await;
    let large = "x".repeat(32 * 1024);
    let mut large_entry = prompt("large", "e");
    large_entry.item["text"] = json!(large);
    store.append(AGENT, large_entry.clone()).await.unwrap();
    let first = store.compact_archive(AGENT, 5).await.unwrap();
    large_entry.item["messageId"] = json!("f");
    store.append(AGENT, large_entry).await.unwrap();
    let frozen = store.snapshot(AGENT).await.unwrap();
    let expected = rows(&frozen);
    let other = TimelineStore::new(home.path());
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let view = frozen.clone();
            let expected = expected.clone();
            tokio::task::spawn_blocking(move || {
                for _ in 0..8 {
                    assert_eq!(rows(&view), expected);
                }
            })
        })
        .collect();
    other.append(AGENT, prompt("next", "g")).await.unwrap();
    assert_eq!(rows(&frozen), expected);
    let second = other.compact_archive(AGENT, 7).await.unwrap();
    assert_ne!(second.archive_path, first.archive_path);
    fs::remove_file(&first.archive_path).unwrap();
    // A scan through the full hot file instead of the pinned archive must fail
    // this test: alter the redundant prefix, not the hot suffix.
    use std::os::unix::fs::FileExt;
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all_at(b"!", 0)
        .unwrap();
    assert_eq!(rows(&frozen), expected);
    replace(&path, &fs::read(&second.archive_path).unwrap());
    assert_eq!(rows(&store.snapshot(AGENT).await.unwrap()).len(), 7);
    for reader in readers {
        reader.await.unwrap();
    }
    assert_eq!(rows(&frozen), expected);
}

#[tokio::test]
async fn invalid_archive_or_overlap_is_rejected_before_repair_and_after_pinning() {
    let (home, store, path) = fixture().await;
    let report = store.compact_archive(AGENT, 2).await.unwrap();
    let frozen = store.snapshot(AGENT).await.unwrap();
    let manifest = path.with_extension("archive.json");
    let valid = fs::read(&manifest).unwrap();
    let mut hot = fs::read(&path).unwrap();
    let intact_len = hot.len() as u64;
    hot.extend_from_slice(b"{\"seq\":5");
    fs::write(&path, &hot).unwrap();
    fs::write(&manifest, b"{").unwrap();
    assert!(TimelineSnapshot::open(&path).is_err());
    fs::write(&manifest, valid).unwrap();
    let mut divergent = hot.clone();
    divergent[0] = b'!';
    fs::write(&path, &divergent).unwrap();
    assert!(store.snapshot(AGENT).await.is_err());
    assert!(store.index_stats(AGENT).await.is_err());
    assert!(store.control(AGENT).await.is_err());
    assert!(store.begin_rewind(AGENT, "blocked", "d").await.is_err());
    assert_eq!(fs::read(&path).unwrap(), divergent);
    fs::write(&path, &hot).unwrap();
    let bytes = fs::read_to_string(&report.archive_path).unwrap();
    let changed = bytes.replace("offline", "changed");
    assert_ne!(changed, bytes);
    fs::write(&report.archive_path, changed).unwrap();
    assert!(store.snapshot(AGENT).await.is_err());
    assert!(frozen.replay("claude".into()).is_err());
    assert_eq!(fs::read(&path).unwrap(), hot);
    assert!(!fs::read_dir(home.path()).unwrap().any(|e| {
        e.unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".corrupt.")
    }));
    fs::write(&report.archive_path, bytes).unwrap();
    assert_eq!(store.snapshot(AGENT).await.unwrap().head, 4);
    assert_eq!(fs::metadata(&path).unwrap().len(), intact_len);
}

#[tokio::test]
async fn scan_checks_the_bytes_consumed_even_if_an_edit_is_restored_before_eof() {
    use std::os::unix::fs::FileExt;
    let (_home, store, _path) = fixture().await;
    for id in ["e", "f"] {
        let mut entry = prompt(id, id);
        entry.item["text"] = json!("x".repeat(64 * 1024));
        store.append(AGENT, entry).await.unwrap();
    }
    let report = store.compact_archive(AGENT, 6).await.unwrap();
    let pinned = store.snapshot(AGENT).await.unwrap();
    let archive = fs::OpenOptions::new()
        .write(true)
        .open(&report.archive_path)
        .unwrap();
    // Offset is inside row 5, beyond the first read buffer and before the
    // final one. The bytes on disk match the manifest both before and after.
    let offset = 32 * 1024;
    let mut restored = false;
    let scan = pinned.scan(|row| {
        if row.seq == 1 {
            archive.write_all_at(b"y", offset)?;
        } else if row.seq == 5 {
            archive.write_all_at(b"x", offset)?;
            restored = true;
        }
        Ok(())
    });
    assert!(restored && scan.is_err());
    assert_eq!(rows(&pinned).len(), 6);
}

#[tokio::test]
async fn detached_prefix_does_not_invent_missing_rows_or_drop_identity_bindings() {
    let (_home, store, path) = fixture().await;
    store.compact_archive(AGENT, 2).await.unwrap();
    let bytes = fs::read_to_string(&path).unwrap();
    let last = format!("{}\n", bytes.lines().last().unwrap());
    replace(&path, last.as_bytes());
    // Physical reads allow holes. A logical replay needs a retirement witness.
    let split = store.snapshot(AGENT).await.unwrap();
    assert!(split.replay("claude".into()).is_err());
    replace(&path, bytes.as_bytes());
    store
        .confirm_submitted_prompt(AGENT, "batch", "native-batch", 4)
        .await
        .unwrap();
    fs::remove_file(&path).unwrap();
    let cold = store.snapshot(AGENT).await.unwrap();
    assert!(cold.scan(|_| Ok(())).is_err());
    assert!(!path.exists());
}

#[tokio::test]
async fn detached_control_and_ranges_preserve_children_suffix_and_full_history_index() {
    let (_home, store, path) = fixture().await;
    let report = store.compact_archive(AGENT, 2).await.unwrap();
    let child = json!({"type":"upsert", "id":"child", "timestamp":"2026-01-01T00:00:00.000Z", "toolCallId":"call"});
    store
        .apply_child(AGENT, "claude", child.clone())
        .await
        .unwrap()
        .unwrap();
    let original = store.snapshot(AGENT).await.unwrap();
    assert!(original.control.children.is_some());
    let children = json!(&*original.children);
    let source = fs::read(&path).unwrap();
    let index = path.with_extension("index");
    let index_bytes = fs::read(&index).unwrap();
    let stamp = path.with_extension("integrity");
    let stamp_bytes = fs::read(&stamp).unwrap();
    for (damage, valid) in [
        ("{\"seq\":5", true),
        ("not-json\n", false),
        ("{\"seq\":2,\"timestamp\":\"x\",\"item\":null}\n", false),
    ] {
        let mut suffix = source[report.bytes as usize..].to_vec();
        suffix.extend_from_slice(damage.as_bytes());
        replace(&path, &suffix);
        let page = store.read_range(AGENT, 2, 4).await;
        if valid {
            assert_eq!(page.unwrap(), rows(&original)[1..]);
        } else {
            assert!(page.is_err());
        }
        assert!(store.index_stats(AGENT).await.is_err());
        assert!(
            store
                .apply_child(AGENT, "claude", child.clone())
                .await
                .is_err()
        );
        assert_eq!(store.control(AGENT).await.unwrap(), original.control);
        assert_eq!(
            json!(&*store.children_snapshot(AGENT).await.unwrap()),
            children
        );
        assert_eq!(fs::read(&path).unwrap(), suffix);
        assert_eq!(fs::read(&index).unwrap(), index_bytes);
        assert_eq!(fs::read(&stamp).unwrap(), stamp_bytes);
    }
    fs::remove_file(&path).unwrap();
    assert_eq!(store.control(AGENT).await.unwrap(), original.control);
    assert_eq!(
        json!(&*store.snapshot(AGENT).await.unwrap().children),
        children
    );
    assert!(!path.exists());
}

#[tokio::test]
async fn detached_snapshot_rejects_marker_redo_instead_of_writing_at_old_offset() {
    let (_home, store, path) = fixture().await;
    let report = store.compact_archive(AGENT, 4).await.unwrap();
    let input: ProviderSwitchInput = serde_json::from_value(json!({
        "messageId":"switch", "fromProvider":"claude", "fromPersistence":null,
        "fromModel":null, "toProvider":"codex", "toConfig":{"provider":"codex","cwd":"/offline"},
        "targetPersistence":null, "context":{}
    }))
    .unwrap();
    store
        .begin_provider_switch(AGENT, "switch", input)
        .await
        .unwrap();
    let marker = serde_json::from_value(json!({"timestamp":"offline", "provider":"codex",
        "item":{"type":"provider_switch", "fromProvider":"claude", "toProvider":"codex", "context":{}}
    })).unwrap();
    store
        .commit_provider_switch(AGENT, "switch", marker, None)
        .await
        .unwrap()
        .unwrap();
    let full = fs::read(&path).unwrap();
    let suffix = &full[report.bytes as usize..];
    replace(&path, suffix);
    assert!(store.snapshot(AGENT).await.is_err());
    assert!(store.control(AGENT).await.is_err());
    assert!(store.children_snapshot(AGENT).await.is_err());
    assert!(store.read_range(AGENT, 1, 9).await.is_err());
    assert_eq!(fs::read(&path).unwrap(), suffix);
    fs::remove_file(&path).unwrap();
    assert!(TimelineSnapshot::open(&path).is_err());
    assert!(store.tail(AGENT, 2).await.is_err());
    assert!(!path.exists());
    // The original complete prefix is sufficient for redo, once, at its real offset.
    fs::write(&path, &full[..report.bytes as usize]).unwrap();
    for _ in 0..2 {
        assert_eq!(store.snapshot(AGENT).await.unwrap().head, 5);
        assert_eq!(fs::read(&path).unwrap(), full);
    }
    store
        .complete_provider_switch(AGENT, "switch")
        .await
        .unwrap();
    replace(&path, suffix);
    assert_eq!(store.snapshot(AGENT).await.unwrap().head, 5);
    fs::remove_file(&path).unwrap();
    assert!(store.snapshot(AGENT).await.is_err()); // Marker missing even though redo is cleared.
    assert!(!path.exists());
}
