use super::*;
use serde_json::json;
use std::collections::BTreeMap;

fn entry(text: &str) -> TimelineEntry {
    TimelineEntry {
        timestamp: "offline".into(),
        item: json!({"type":"assistant_message","text":text}),
        extra: BTreeMap::from([("provider".into(), json!("pi"))]),
    }
}

#[tokio::test]
async fn failed_integrity_hint_replacement_keeps_data_and_cleans_up_tempfile() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let hint = path.with_extension("integrity");
    let store = TimelineStore::new(home.path());
    store.append("agent", entry("first")).await.unwrap();
    let before = std::fs::read(&path).unwrap();
    std::fs::remove_file(&hint).unwrap();
    std::fs::create_dir(&hint).unwrap();
    let file = std::fs::File::open(&path).unwrap();
    assert!(crate::timeline::mark_history_verified(&path, &file).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(std::fs::read_dir(home.path()).unwrap().all(|item| {
        !item
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with(".paseo-")
    }));
    std::fs::remove_dir(&hint).unwrap();
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened.append("agent", entry("second")).await.unwrap().seq,
        2
    );
}

#[tokio::test]
async fn losing_integrity_hint_preserves_committed_prefix_on_reopen() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("agent.jsonl");
    let hint = path.with_extension("integrity");
    let append = async |head| {
        let store = TimelineStore::new(home.path());
        store
            .writer("agent")
            .unwrap()
            .append_batch_if_head(vec![entry("committed")], head)
            .await
    };
    append(0).await.unwrap();
    let first = std::fs::read(&hint).unwrap();
    std::fs::remove_file(&hint).unwrap();
    assert_eq!(append(1).await.unwrap().0[0].seq, 2);
    std::fs::write(&hint, first).unwrap();
    assert_eq!(append(2).await.unwrap().0[0].seq, 3);
    std::fs::write(&hint, b"torn").unwrap();
    assert_eq!(append(3).await.unwrap().0[0].seq, 4);
    assert_eq!(
        std::fs::read_to_string(&hint).unwrap(),
        crate::timeline::history_stamp(&std::fs::File::open(&path).unwrap()).unwrap()
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 4);
}

#[tokio::test]
async fn persistent_batches_reuse_handles_and_sync_once_before_returning_snapshot() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    let (rows, pinned) = writer
        .append_batch_if_head(vec![entry("a"), entry("b")], 0)
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|row| row.seq).collect::<Vec<_>>(), [1, 2]);
    let (rows, next) = writer
        .append_batch_if_head(vec![entry("c")], 2)
        .await
        .unwrap();
    assert_eq!(rows[0].seq, 3);
    assert_eq!(next.head, 3);
    let mut old = Vec::new();
    pinned
        .scan(|row| {
            old.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(old, [1, 2]);
    {
        let files = writer.files.lock().await;
        let files = files.as_ref().unwrap();
        assert_eq!(
            files.reloads, 1,
            "hot append must not reload control or read the tail"
        );
        assert_eq!(
            files.syncs, 2,
            "two batches, not three per-row fdatasync calls"
        );
    }
    drop(writer);
    assert_eq!(
        store.append("agent", entry("reopened")).await.unwrap().seq,
        4
    );
}

#[tokio::test]
async fn active_handles_share_cache_and_weak_index_releases_idle_files() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    let another = store.writer("agent").unwrap();
    assert!(Arc::ptr_eq(&writer.files, &another.files));
    let weak = Arc::downgrade(&writer.files);
    writer
        .append_batch_if_head(vec![entry("a")], 0)
        .await
        .unwrap();
    assert_eq!(store.append("agent", entry("b")).await.unwrap().seq, 2);
    assert_eq!(writer.files.lock().await.as_ref().unwrap().reloads, 1);
    drop((writer, another));
    assert!(weak.upgrade().is_none());
    assert_eq!(store.append("agent", entry("c")).await.unwrap().seq, 3);
}

#[tokio::test]
async fn failed_batch_forgets_speculative_head_and_recovers_only_complete_prefix() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    let (_, pinned) = writer
        .append_batch_if_head(vec![entry("a")], 0)
        .await
        .unwrap();
    let complete = row_bytes(&TimelineRow {
        seq: 2,
        entry: entry("b"),
    })
    .unwrap()
    .len();
    writer
        .files
        .lock()
        .await
        .as_mut()
        .unwrap()
        .fault_after_bytes = Some(complete + 5);
    assert!(
        writer
            .append_batch_if_head(vec![entry("b"), entry("c")], 1)
            .await
            .is_err()
    );
    assert!(writer.files.lock().await.as_ref().unwrap().cached.is_none());
    let mut old = Vec::new();
    pinned
        .scan(|row| {
            old.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(old, [1]);
    assert_eq!(
        writer
            .append_batch_if_head(vec![entry("retry")], 2)
            .await
            .unwrap()
            .0[0]
            .seq,
        3
    );
    // An error after a complete write is ambiguous: recovery keeps those rows,
    // rather than reusing their sequence numbers on the next acknowledged batch.
    writer
        .files
        .lock()
        .await
        .as_mut()
        .unwrap()
        .fault_after_bytes = Some(usize::MAX);
    assert!(
        writer
            .append_batch_if_head(vec![entry("ambiguous")], 3)
            .await
            .is_err()
    );
    assert_eq!(
        writer
            .append_batch_if_head(vec![entry("after")], 4)
            .await
            .unwrap()
            .0[0]
            .seq,
        5
    );
    assert_eq!(
        store
            .snapshot("agent")
            .await
            .unwrap()
            .replay("pi".into())
            .unwrap()
            .head(),
        5
    );
}

#[tokio::test]
async fn invalid_batch_and_stale_head_do_not_change_source_bytes() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch_if_head(vec![entry("a")], 0)
        .await
        .unwrap();
    let path = home.path().join("agent.jsonl");
    let before = fs::read(&path).unwrap();
    assert!(
        writer
            .append_batch_if_head(vec![entry("stale")], 0)
            .await
            .is_err()
    );
    let mut invalid = entry("invalid");
    invalid.extra.insert("seq".into(), json!(999));
    assert!(
        writer
            .append_batch_if_head(vec![entry("valid"), invalid], 1)
            .await
            .is_err()
    );
    assert!(
        writer
            .append_batch_if_head(vec![entry("x"); TIMELINE_BATCH_ROWS + 1], 1)
            .await
            .is_err()
    );
    assert!(
        writer
            .append_batch_if_head(vec![entry(&"x".repeat(BATCH_BYTES)), entry("extra")], 1)
            .await
            .is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    assert_eq!(
        writer
            .append_batch_if_head(vec![entry("retry")], 1)
            .await
            .unwrap()
            .0[0]
            .seq,
        2
    );
}

#[tokio::test]
async fn external_append_partial_suffix_rewrite_and_rename_invalidate_cached_source() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch_if_head(vec![entry("a")], 0)
        .await
        .unwrap();
    let path = home.path().join("agent.jsonl");
    // Another store's append must be observed despite unchanged control generation.
    TimelineStore::new(home.path())
        .append("agent", entry("b"))
        .await
        .unwrap();
    assert!(
        writer
            .append_batch_if_head(vec![entry("stale")], 1)
            .await
            .is_err()
    );
    writer
        .append_batch_if_head(vec![entry("c")], 2)
        .await
        .unwrap();
    // A killed writer left one whole row and half of the next record.
    let mut file = fs::OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(
        &row_bytes(&TimelineRow {
            seq: 4,
            entry: entry("d"),
        })
        .unwrap(),
    )
    .unwrap();
    file.write_all(b"{\"seq\":5").unwrap();
    file.sync_data().unwrap();
    let (_, snapshot) = writer
        .append_batch_if_head(vec![entry("e")], 4)
        .await
        .unwrap();
    let mut seqs = Vec::new();
    snapshot
        .scan(|row| {
            seqs.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(seqs, [1, 2, 3, 4, 5]);
    // Same-length rewrite and then atomic replacement must both cause reloads.
    let original = fs::read_to_string(&path).unwrap();
    let rewritten = original.replace("\"text\":\"a\"", "\"text\":\"z\"");
    assert_ne!(rewritten, original);
    assert_eq!(rewritten.len(), original.len());
    let reloads = writer.files.lock().await.as_ref().unwrap().reloads;
    fs::write(&path, rewritten).unwrap();
    // Two writes can share a filesystem clock tick. Give the external edit a
    // distinct mtime while keeping the same inode and byte length.
    file.set_modified(std::time::UNIX_EPOCH).unwrap();
    writer
        .append_batch_if_head(vec![entry("f")], 5)
        .await
        .unwrap();
    assert_eq!(
        writer.files.lock().await.as_ref().unwrap().reloads,
        reloads + 1
    );
    let replacement = path.with_extension("replacement");
    fs::copy(&path, &replacement).unwrap();
    fs::rename(replacement, &path).unwrap();
    writer
        .append_batch_if_head(vec![entry("g")], 6)
        .await
        .unwrap();
    assert_eq!(
        writer.files.lock().await.as_ref().unwrap().reloads,
        reloads + 2
    );
    assert_eq!(store.tail("agent", 10).await.unwrap().rows.len(), 7);
}

#[tokio::test]
async fn crash_half_row_without_newline_is_preserved_and_truncated_on_next_append() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let first = row_bytes(&TimelineRow {
        seq: 1,
        entry: entry("first"),
    })
    .unwrap();
    let timeline = home.path().join("agent.jsonl");
    let partial = b"{\"seq\":2,\"entry\":";
    let mut bytes = first.clone();
    bytes.extend_from_slice(partial);
    fs::write(&timeline, &bytes).unwrap();

    assert_eq!(store.tail("agent", 20).await.unwrap().rows.len(), 1);
    assert_eq!(fs::read(&timeline).unwrap(), bytes);
    let appended = store.append("agent", entry("recovered")).await.unwrap();
    assert_eq!(appended.seq, 2);
    assert_eq!(store.tail("agent", 20).await.unwrap().rows.len(), 2);

    let quarantine = fs::read_dir(home.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".corrupt.")
        })
        .expect("crash suffix must be preserved separately");
    assert_eq!(fs::read(quarantine).unwrap(), partial);
}

#[tokio::test]
async fn damaged_jsonl_suffix_is_quarantined_before_recovery_and_append() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("agent", entry("first")).await.unwrap();
    let timeline = home.path().join("agent.jsonl");
    let valid = row_bytes(&TimelineRow {
        seq: 1,
        entry: entry("first"),
    })
    .unwrap();
    let later = row_bytes(&TimelineRow {
        seq: 3,
        entry: entry("later"),
    })
    .unwrap();
    let mut damaged = valid.clone();
    damaged.extend_from_slice(b"{\"seq\":2, definitely-not-json}\n");
    damaged.extend_from_slice(&later);
    fs::write(&timeline, &damaged).unwrap();

    // Recovery runs before mutation, while ordinary tail reads retain their
    // bounded suffix-only behavior and do not scan or rewrite old history.
    assert!(store.tail("agent", 20).await.is_err());
    assert_eq!(fs::read(&timeline).unwrap(), damaged);
    assert_eq!(store.append("agent", entry("next")).await.unwrap().seq, 2);
    let page = store.tail("agent", 20).await.unwrap();
    assert_eq!(
        page.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(
        fs::read(&timeline).unwrap().len(),
        valid.len()
            + row_bytes(&TimelineRow {
                seq: 2,
                entry: entry("next")
            })
            .unwrap()
            .len()
    );
    let quarantine = fs::read_dir(home.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".corrupt.")
        })
        .expect("damaged suffix must be preserved separately");
    let quarantined = fs::read(&quarantine).unwrap();
    assert_eq!(quarantined, &damaged[valid.len()..]);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&quarantine).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    // Repeated reads are idempotent and a normal append continues the valid
    // head rather than replaying the quarantined suffix.
    assert_eq!(store.tail("agent", 20).await.unwrap().rows.len(), 2);
    assert_eq!(store.append("agent", entry("next")).await.unwrap().seq, 3);
    assert_eq!(store.tail("agent", 20).await.unwrap().rows.len(), 3);
}

#[tokio::test]
async fn oversized_timeline_line_is_quarantined_without_unbounded_recovery_buffering() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let valid = row_bytes(&TimelineRow {
        seq: 1,
        entry: entry("first"),
    })
    .unwrap();
    let timeline = home.path().join("agent.jsonl");
    let mut bytes = valid.clone();
    bytes.extend(std::iter::repeat_n(b'x', 4 * 1024 * 1024 + 64));
    fs::write(&timeline, &bytes).unwrap();

    assert!(store.tail("agent", 10).await.is_err());
    assert_eq!(fs::read(&timeline).unwrap(), bytes);
    assert_eq!(store.append("agent", entry("next")).await.unwrap().seq, 2);
    let page = store.tail("agent", 10).await.unwrap();
    assert_eq!(
        page.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [1, 2]
    );
    assert_eq!(
        fs::read(&timeline).unwrap().len(),
        valid.len()
            + row_bytes(&TimelineRow {
                seq: 2,
                entry: entry("next")
            })
            .unwrap()
            .len()
    );
    let quarantined = fs::read_dir(home.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(".corrupt.")
        })
        .expect("oversized row must be preserved separately");
    assert_eq!(
        fs::metadata(quarantined).unwrap().len(),
        (4 * 1024 * 1024 + 64) as u64
    );
}

#[tokio::test]
async fn control_generation_and_logical_retirement_head_invalidate_hot_writer() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch_if_head(vec![entry("a"), entry("b")], 0)
        .await
        .unwrap();
    store
        .control_operation("agent", |path, mut control| {
            control.head.retirements.push(crate::TimelineRetirement {
                seq: 3,
                retire_from_seq: 1,
                applied_after_seq: 2,
                intent_id: "rewind".into(),
            });
            crate::timeline_control::save(path, &mut control)
        })
        .await
        .unwrap();
    let (rows, snapshot) = writer
        .append_batch_if_head(vec![entry("c")], 3)
        .await
        .unwrap();
    assert_eq!(rows[0].seq, 4);
    assert_eq!(snapshot.control.generation, 1);
    assert_eq!(snapshot.replay("pi".into()).unwrap().head(), 4);
    assert_eq!(writer.files.lock().await.as_ref().unwrap().reloads, 2);
}

#[tokio::test]
async fn hot_writer_recovers_external_marker_redo_before_allocating_sequence() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch_if_head(vec![entry("a")], 0)
        .await
        .unwrap();
    let input = serde_json::from_value(json!({
        "messageId":"source-message", "fromProvider":"pi", "fromPersistence":null,
        "fromModel":null, "toProvider":"codex", "toConfig":{"provider":"codex","cwd":"/offline"},
        "targetPersistence":{"provider":"codex","sessionId":"target"},
        "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}
    }))
    .unwrap();
    store
        .begin_provider_switch("agent", "switch", input)
        .await
        .unwrap();
    let marker = TimelineEntry {
        timestamp: "offline".into(),
        item: json!({"type":"provider_switch","fromProvider":"pi","toProvider":"codex",
            "fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":"target",
            "context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}}),
        extra: BTreeMap::from([("provider".into(), json!("codex"))]),
    };
    let fault = home.path().join("agent.control.atomic-fault");
    fs::write(&fault, "after-rename").unwrap();
    assert!(
        store
            .commit_provider_switch("agent", "switch", marker, None)
            .await
            .is_err()
    );
    fs::remove_file(fault).unwrap();
    let (rows, snapshot) = writer
        .append_batch_if_version(vec![entry("after redo")], 2, 2)
        .await
        .unwrap();
    assert_eq!(rows[0].seq, 3);
    assert_eq!(snapshot.control.active_segment_start_seq, 2);
    assert_eq!(snapshot.replay("pi".into()).unwrap().head(), 3);
    assert_eq!(store.tail("agent", 10).await.unwrap().rows.len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_active_handles_serialize_against_another_process() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch(vec![entry("initial")], None, None)
        .await
        .unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "timeline_writer::tests::writer_child_process",
            "--test-threads=1",
        ])
        .env("P2_WRITER_CHILD_HOME", home.path())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    for _ in 0..16 {
        writer
            .append_batch(vec![entry("parent"); 2], None, None)
            .await
            .unwrap();
    }
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(status.success());
    let page = store.tail("agent", 100).await.unwrap();
    assert_eq!(
        page.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (1..=65).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn compact_archive_publishes_durable_cold_prefix_without_renumbering_hot_history() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for text in ["first", "second", "third"] {
        store.append("agent", entry(text)).await.unwrap();
    }

    std::fs::write(
        home.path().join("agent.archive.atomic-fault"),
        "before-rename",
    )
    .unwrap();
    assert!(store.compact_archive("agent", 2).await.is_err());
    assert_eq!(store.tail("agent", 10).await.unwrap().rows.len(), 3);
    std::fs::remove_file(home.path().join("agent.archive.atomic-fault")).unwrap();

    let report = store.compact_archive("agent", 2).await.unwrap();
    assert_eq!((report.first_seq, report.last_seq, report.rows), (1, 2, 2));
    let archive = std::fs::read_to_string(&report.archive_path).unwrap();
    assert_eq!(archive.lines().count(), 2);
    assert!(archive.contains("first") && archive.contains("second"));
    assert!(!archive.contains("third"));
    assert!(home.path().join("agent.archive.json").is_file());
    assert_eq!(
        store.read_archive_range("agent", 2, 1).await.unwrap()[0].seq,
        2
    );
    assert_eq!(store.read_archive_range("agent", 3, 1).await.unwrap(), []);

    let repeated = store.compact_archive("agent", 2).await.unwrap();
    assert_eq!(repeated, report);
    let fault = home.path().join("agent.archive.atomic-fault");
    for phase in ["before-temp", "before-rename", "after-rename"] {
        std::fs::write(&fault, phase).unwrap();
        assert!(store.compact_archive("agent", 3).await.is_err());
        std::fs::remove_file(&fault).unwrap();
        let reopened = TimelineStore::new(home.path());
        let cold = reopened.read_archive_range("agent", 1, 10).await.unwrap();
        assert_eq!(cold.len(), if phase == "after-rename" { 3 } else { 2 });
        let merged = reopened.read_range("agent", 1, 10).await.unwrap();
        assert_eq!(merged.len(), 3);
        assert!(merged.starts_with(&cold));
    }

    let appended = store.append("agent", entry("fourth")).await.unwrap();
    assert_eq!(appended.seq, 4);
    let page = store.tail("agent", 10).await.unwrap();
    assert_eq!(
        page.rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(store.read_range("agent", 1, 10).await.unwrap(), page.rows);
}

#[test]
fn writer_child_process() {
    let Some(home) = std::env::var_os("P2_WRITER_CHILD_HOME") else {
        return;
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let store = TimelineStore::new(home);
        let writer = store.writer("agent").unwrap();
        for _ in 0..16 {
            writer
                .append_batch(vec![entry("child"); 2], None, None)
                .await
                .unwrap();
        }
    });
}

#[tokio::test]
async fn blocking_append_defers_busy_locks_and_never_retries_ambiguous_errors() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let writer = store.writer("agent").unwrap();
    let mut batch = vec![entry("first")];
    for local in [true, false] {
        let _local = local.then(|| writer.local.try_lock().unwrap());
        let _files = (!local).then(|| writer.files.try_lock().unwrap());
        assert!(
            writer
                .try_append_batch_if_version_blocking(&mut batch, 0, 0)
                .is_none()
        );
        assert_eq!(batch.len(), 1);
        assert!(!writer.path.exists());
    }
    writer.append_batch_if_version(batch, 0, 0).await.unwrap();
    tokio::task::spawn_blocking(move || {
        let mut stale = vec![entry("stale")];
        assert!(
            writer
                .try_append_batch_if_version_blocking(&mut stale, 1, 1)
                .unwrap()
                .is_err()
        );
        assert!(stale.is_empty());
        let mut invalid = vec![entry("invalid")];
        invalid[0].extra.insert("seq".into(), json!(9));
        assert!(
            writer
                .try_append_batch_if_version_blocking(&mut invalid, 1, 0)
                .unwrap()
                .is_err()
        );
        let mut valid = vec![entry("next")];
        let (rows, snapshot) = writer
            .try_append_batch_if_version_blocking(&mut valid, 1, 0)
            .unwrap()
            .unwrap();
        assert_eq!((rows[0].seq, snapshot.head), (2, 2));
        assert!(valid.is_empty());
        writer
            .files
            .try_lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .fault_after_bytes = Some(usize::MAX);
        let mut ambiguous = vec![entry("ambiguous")];
        assert!(
            writer
                .try_append_batch_if_version_blocking(&mut ambiguous, 2, 0)
                .unwrap()
                .is_err()
        );
        assert!(ambiguous.is_empty());
        assert!(
            writer
                .files
                .try_lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .cached
                .is_none()
        );
    })
    .await
    .unwrap();
    let reopened = TimelineStore::new(home.path());
    let snapshot = reopened.snapshot("agent").await.unwrap();
    assert_eq!(snapshot.head, 3);
    let (rows, _) = reopened
        .writer("agent")
        .unwrap()
        .append_batch_if_head(vec![entry("final")], 3)
        .await
        .unwrap();
    assert_eq!(rows[0].seq, 4);
}
