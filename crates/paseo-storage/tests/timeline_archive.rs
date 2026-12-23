use std::{fs, os::unix::fs::symlink};

use paseo_storage::{
    TimelineArchiveReport, TimelineEntry, TimelineRewindCut, TimelineRow, TimelineStore,
};
use serde_json::json;
use sha2::{Digest, Sha256};

fn entry(id: &str) -> TimelineEntry {
    serde_json::from_value(json!({
        "timestamp": "offline", "provider": "pi",
        "item": {"type":"user_message", "text":id, "messageId":id}
    }))
    .unwrap()
}

async fn fixture() -> (tempfile::TempDir, TimelineStore, TimelineArchiveReport) {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for id in ["one", "two", "three", "four"] {
        store.append("agent", entry(id)).await.unwrap();
    }
    let report = store.compact_archive("agent", 2).await.unwrap();
    (home, store, report)
}

fn seqs(rows: Vec<TimelineRow>) -> Vec<u64> {
    rows.into_iter().map(|row| row.seq).collect()
}

#[tokio::test]
async fn empty_prefix_is_private_and_does_not_skip_first_append() {
    use std::os::unix::fs::PermissionsExt;
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    fs::write(home.path().join("agent.jsonl"), b"").unwrap();
    let report = store.compact_archive("agent", 1).await.unwrap();
    assert_eq!(
        (report.rows, report.first_seq, report.last_seq, report.bytes),
        (0, 0, 0, 0)
    );
    for path in [report.archive_path, home.path().join("agent.archive.json")] {
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let row = store.append("agent", entry("first")).await.unwrap();
    assert!(
        store
            .read_archive_range("agent", 1, 9)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.read_range("agent", 1, 9).await.unwrap(), [row]);
}

#[tokio::test]
async fn ranges_cross_the_seam_once_with_full_suffix_only_or_missing_hot_file() {
    let (home, _, report) = fixture().await;
    let store = TimelineStore::new(home.path());
    let path = home.path().join("agent.jsonl");
    let all = fs::read(&path).unwrap();
    assert!(store.read_archive_range("agent", 0, 1).await.is_err());
    assert!(
        store
            .read_archive_range("agent", 1, 0)
            .await
            .unwrap()
            .is_empty()
    );
    for bytes in [&all[..], &all[report.bytes as usize..]] {
        fs::write(&path, bytes).unwrap();
        for (start, limit, want) in [
            (1, 1, vec![1]),
            (1, 4, vec![1, 2, 3, 4]),
            (2, 2, vec![2, 3]),
            (3, 9, vec![3, 4]),
            (5, 1, vec![]),
        ] {
            assert_eq!(
                seqs(store.read_range("agent", start, limit).await.unwrap()),
                want
            );
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    assert!(store.compact_archive("agent", 4).await.is_err());
    fs::remove_file(&path).unwrap();
    assert!(store.compact_archive("agent", 4).await.is_err());
    assert_eq!(seqs(store.read_range("agent", 1, 9).await.unwrap()), [1, 2]);
    assert!(!path.exists());
    fs::remove_file(home.path().join("agent.archive.json")).unwrap();
    assert!(
        store
            .read_archive_range("agent", 1, 9)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(store.read_range("agent", 1, 9).await.unwrap().is_empty());
    fs::write(&path, all).unwrap();
    assert_eq!(
        seqs(store.read_range("agent", 1, 9).await.unwrap()),
        [1, 2, 3, 4]
    );
}

#[tokio::test]
async fn tail_uses_bounded_hot_reads_and_only_validates_cold_data_when_needed() {
    let (home, store, report) = fixture().await;
    let path = home.path().join("agent.jsonl");
    let all = fs::read(&path).unwrap();
    let mut suffix = all[report.bytes as usize..].to_vec();
    let complete = suffix.len() as u64;
    suffix.extend_from_slice(b"{\"seq\":5");
    fs::write(&path, &suffix).unwrap();
    for (limit, want) in [
        (1, vec![4]),
        (2, vec![3, 4]),
        (3, vec![2, 3, 4]),
        (usize::MAX, vec![1, 2, 3, 4]),
    ] {
        let tail = store.tail("agent", limit).await.unwrap();
        assert_eq!(seqs(tail.rows), want);
        assert_eq!(tail.complete_len, complete);
        assert_eq!(
            tail.bytes_read,
            suffix.len() as u64 + if limit > 2 { report.bytes } else { 0 }
        );
    }
    let cold = fs::read_to_string(&report.archive_path).unwrap();
    fs::write(&report.archive_path, cold.replace("one", "new")).unwrap();
    assert_eq!(seqs(store.tail("agent", 2).await.unwrap().rows), [3, 4]);
    // The corruption is in the first row, outside the requested last three.
    assert!(store.tail("agent", 3).await.is_err());
    assert_eq!(fs::read(&path).unwrap(), suffix);
    fs::remove_file(&path).unwrap();
    assert!(store.tail("agent", 1).await.is_err());
    fs::write(&report.archive_path, cold).unwrap();
    let page = store.tail("agent", 1).await.unwrap();
    assert_eq!(seqs(page.rows), [2]);
    assert_eq!((page.complete_len, page.bytes_read), (0, report.bytes));
    assert!(!path.exists());
    fs::write(home.path().join("agent.archive.json"), "{").unwrap();
    assert!(store.tail("agent", 1).await.is_err());
    assert!(store.tail("agent", 0).await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn tail_does_not_rescan_a_large_archive_when_hot_rows_cover_the_page() {
    let (home, store, _) = fixture().await;
    store
        .append("agent", entry(&"x".repeat(32 * 1024)))
        .await
        .unwrap();
    store.append("agent", entry("last")).await.unwrap();
    let report = store.compact_archive("agent", 6).await.unwrap();
    let tail = store.tail("agent", 1).await.unwrap();
    assert_eq!(seqs(tail.rows), [6]);
    assert_eq!(tail.complete_len, report.bytes);
    assert_eq!(tail.bytes_read, 8192);
    let path = home.path().join("agent.jsonl");
    let all = fs::read_to_string(&path).unwrap();
    for damage in [
        format!("{}\n", all.lines().next().unwrap()),
        all.split_once('\n').unwrap().1.to_owned(),
        String::new(),
    ] {
        fs::write(&path, &damage).unwrap();
        assert!(store.tail("agent", 8).await.is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), damage);
    }
}

#[tokio::test]
async fn writer_does_not_restart_numbering_or_repair_below_published_boundary() {
    let (home, store, report) = fixture().await;
    let path = home.path().join("agent.jsonl");
    let all = fs::read(&path).unwrap();
    let writer = store.writer("agent").unwrap();
    writer
        .append_batch_if_head(vec![entry("fifth")], 4)
        .await
        .unwrap();
    let intact = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    assert!(
        writer
            .append_batch_if_head(vec![entry("restart")], 0)
            .await
            .is_err()
    );
    assert!(store.append("agent", entry("restart")).await.is_err());
    assert!(!path.exists());
    let mut corrupt = all.clone();
    corrupt[report.bytes as usize - 2] = b'!';
    for (bytes, head) in [(&corrupt[..], 1), (&intact[report.bytes as usize..], 5)] {
        fs::write(&path, bytes).unwrap();
        assert!(store.append("agent", entry("wrong")).await.is_err());
        assert!(
            writer
                .append_batch_if_head(vec![entry("wrong")], head)
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
    assert!(!fs::read_dir(home.path()).unwrap().any(|entry| {
        entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains(".corrupt.")
    }));
    // A crash strictly *after* the archived rows is still recoverable.
    let mut torn = intact.clone();
    torn.extend_from_slice(b"{\"seq\":6");
    fs::write(&path, torn).unwrap();
    assert_eq!(store.append("agent", entry("sixth")).await.unwrap().seq, 6);
    let repaired = fs::read(&path).unwrap();
    assert!(repaired.starts_with(&intact));
    assert_eq!(
        seqs(store.read_range("agent", 2, 5).await.unwrap()),
        [2, 3, 4, 5, 6]
    );
}

#[tokio::test]
async fn retirement_gap_is_not_synthesized_or_counted_against_page_limit() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("agent", entry("target")).await.unwrap();
    store
        .begin_rewind("agent", "intent", "target")
        .await
        .unwrap();
    store
        .record_rewind_cut("agent", "intent", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store
        .complete_rewind("agent", "intent")
        .await
        .unwrap()
        .unwrap();
    store.append("agent", entry("next")).await.unwrap();
    store.append("agent", entry("last")).await.unwrap();
    for through in [2, 3] {
        let report = store.compact_archive("agent", through).await.unwrap();
        assert_eq!(report.last_seq, if through == 2 { 1 } else { 3 });
        assert_eq!(seqs(store.read_range("agent", 1, 2).await.unwrap()), [1, 3]);
        assert_eq!(seqs(store.read_range("agent", 2, 2).await.unwrap()), [3, 4]);
        let path = home.path().join("agent.jsonl");
        let original = fs::read(&path).unwrap();
        for bytes in [&original[..], &original[report.bytes as usize..]] {
            fs::write(&path, bytes).unwrap();
            assert_eq!(seqs(store.tail("agent", 3).await.unwrap().rows), [1, 3, 4]);
            assert_eq!(seqs(store.tail("agent", 2).await.unwrap().rows), [3, 4]);
        }
        fs::write(&path, original).unwrap();
    }
    assert_eq!(
        store
            .snapshot("agent")
            .await
            .unwrap()
            .replay("pi".into())
            .unwrap()
            .head(),
        4
    );
}

#[tokio::test]
async fn rejects_stale_overlap_even_if_changed_row_lies_outside_requested_page() {
    let (home, store, _) = fixture().await;
    let path = home.path().join("agent.jsonl");
    let all = fs::read_to_string(&path).unwrap();
    for damage in [
        all.replace("two", "new"),
        format!("{}\n", all.lines().next().unwrap()),
    ] {
        fs::write(&path, &damage).unwrap();
        assert!(store.read_range("agent", 1, 1).await.is_err());
        assert!(store.read_range("agent", 3, 1).await.is_err());
        assert_eq!(
            seqs(store.read_archive_range("agent", 1, 9).await.unwrap()),
            [1, 2]
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), damage);
    }
}

#[tokio::test]
async fn malformed_or_misplaced_manifest_never_triggers_hot_repair() {
    let (home, store, report) = fixture().await;
    let manifest = home.path().join("agent.archive.json");
    let hot = home.path().join("agent.jsonl");
    let mut torn = fs::read(&hot).unwrap();
    torn.extend_from_slice(b"{\"seq\":5");
    fs::write(&hot, &torn).unwrap();
    let other = tempfile::tempdir().unwrap();
    let outside = other.path().join(report.archive_path.file_name().unwrap());
    fs::copy(&report.archive_path, &outside).unwrap();
    // Valid JSON plus whitespace should still be rejected above the byte cap.
    let mut oversized = serde_json::to_vec(&report).unwrap();
    oversized.resize(4097, b' ');
    let mut cases = vec![b"{".to_vec(), oversized];
    for (key, value) in [
        ("agent_id", json!("other")),
        ("archive_path", json!(outside)),
        ("archive_path", json!(hot)),
        ("first_seq", json!(2)),
        ("last_seq", json!(3)),
        ("rows", json!(1)),
        ("bytes", json!(report.bytes + 1)),
        ("version", json!(2)),
    ] {
        let mut bad = json!(report);
        bad[key] = value;
        cases.push(serde_json::to_vec(&bad).unwrap());
    }
    for bytes in cases {
        fs::write(&manifest, &bytes).unwrap();
        assert!(store.read_archive_range("agent", 1, 1).await.is_err());
        assert!(store.read_range("agent", 1, 9).await.is_err());
        assert!(store.compact_archive("agent", 4).await.is_err());
        assert_eq!(fs::read(&manifest).unwrap(), bytes);
        assert_eq!(fs::read(&hot).unwrap(), torn);
    }
    let mut legacy = json!(report);
    legacy.as_object_mut().unwrap().remove("version");
    fs::write(&manifest, serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert_eq!(
        seqs(store.read_archive_range("agent", 1, 9).await.unwrap()),
        [1, 2]
    );
    assert_eq!(fs::read(&hot).unwrap(), torn);
}

#[tokio::test]
async fn digest_shaped_agent_id_never_aliases_a_new_cold_segment() {
    let (home, store, _) = fixture().await;
    let bytes = fs::read(home.path().join("agent.jsonl")).unwrap();
    let other = format!("agent.archive-{:x}", Sha256::digest(&bytes));
    let hot = home.path().join(format!("{other}.jsonl"));
    // Even identical bytes must not cause a publisher to adopt a hot inode.
    fs::write(&hot, &bytes).unwrap();
    let report = store.compact_archive("agent", 4).await.unwrap();
    assert_eq!(report.archive_path, hot.with_extension("cold"));
    assert_eq!(store.append(&other, entry("other")).await.unwrap().seq, 5);
    assert_eq!(fs::read(report.archive_path).unwrap(), bytes);
    assert_eq!(
        seqs(store.read_archive_range("agent", 1, 9).await.unwrap()),
        [1, 2, 3, 4]
    );
}

#[tokio::test]
async fn legacy_v3_canonical_bytes_and_mixed_extensions_are_bound_to_the_root() {
    let (home, store, _) = fixture().await;
    let manifest = home.path().join("agent.archive.json");
    let chain = store.extend_archive("agent", 3).await.unwrap();
    // Build the old wire form independently of the new serializer. Keep the
    // same-digest .cold copies so a mistaken fallback would still be readable.
    let mut descriptors = Vec::new();
    for segment in chain.segments {
        let old = segment.archive_path.with_extension("jsonl");
        fs::copy(&segment.archive_path, &old).unwrap();
        let digest = Sha256::digest(fs::read(old).unwrap());
        descriptors.push(format!(
            r#"{{"first_seq":{},"last_seq":{},"rows":{},"bytes":{},"sha256":"{digest:x}"}}"#,
            segment.first_seq, segment.last_seq, segment.rows, segment.bytes,
        ));
    }
    let mut root = format!(
        r#"{{"version":3,"agent_id":"agent","sealed_high_seq":3,"segments":[{}]}}"#,
        descriptors.join(",")
    );
    let digest = Sha256::digest(root.as_bytes());
    root.pop();
    root.push_str(&format!(r#", "root_sha256":"{digest:x}"}}"#));
    fs::write(&manifest, root).unwrap();
    let mixed = store.extend_archive("agent", 4).await.unwrap();
    assert_eq!(mixed.segments.len(), 3);
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        seqs(reopened.read_archive_range("agent", 1, 9).await.unwrap()),
        [1, 2, 3, 4]
    );
    let mut wire: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest).unwrap()).unwrap();
    assert!(wire["segments"][0].get("cold").is_none());
    assert_eq!(wire["segments"][2]["cold"], true);
    wire["segments"][0]["cold"] = json!(true);
    fs::write(&manifest, serde_json::to_vec(&wire).unwrap()).unwrap();
    assert!(reopened.read_archive_range("agent", 1, 9).await.is_err());
    wire["segments"][0].as_object_mut().unwrap().remove("cold");
    fs::write(&manifest, serde_json::to_vec(&wire).unwrap()).unwrap();
    fs::remove_file(&mixed.segments[0].archive_path).unwrap();
    assert!(reopened.read_archive_range("agent", 1, 9).await.is_err());
}

#[tokio::test]
async fn republishing_does_not_replace_unrelated_files_at_the_digest_path() {
    let (home, store, previous) = fixture().await;
    let all = fs::read(home.path().join("agent.jsonl")).unwrap();
    let hash = Sha256::digest(&all);
    let collision = home.path().join(format!("agent.archive-{hash:x}.cold"));
    fs::write(&collision, b"not an archive").unwrap();
    assert!(store.compact_archive("agent", 4).await.is_err());
    assert_eq!(fs::read(&collision).unwrap(), b"not an archive");
    let manifest = fs::read(home.path().join("agent.archive.json")).unwrap();
    assert_eq!(
        serde_json::from_slice::<TimelineArchiveReport>(&manifest).unwrap(),
        previous
    );
    assert_eq!(
        seqs(store.read_archive_range("agent", 1, 9).await.unwrap()),
        [1, 2]
    );
}

#[tokio::test]
async fn missing_symlinked_and_nonregular_files_are_not_followed() {
    let (home, store, report) = fixture().await;
    for file in [report.archive_path, home.path().join("agent.archive.json")] {
        let target = home.path().join("real");
        fs::rename(&file, &target).unwrap();
        if file.extension().unwrap() == "cold" {
            assert!(store.read_range("agent", 1, 1).await.is_err());
        }
        symlink(&target, &file).unwrap();
        assert!(store.read_archive_range("agent", 1, 1).await.is_err());
        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
        assert!(store.read_range("agent", 1, 1).await.is_err());
        fs::remove_dir(&file).unwrap();
        fs::rename(&target, &file).unwrap();
    }
}

#[tokio::test]
async fn even_correct_digest_cannot_authorize_invalid_rows_or_unterminated_tail() {
    let (home, store, mut report) = fixture().await;
    let good = fs::read_to_string(&report.archive_path).unwrap();
    let first = good.lines().next().unwrap();
    let second = good.lines().nth(1).unwrap();
    fs::write(&report.archive_path, good.replace("two", "new")).unwrap();
    assert!(store.read_archive_range("agent", 1, 1).await.is_err());
    assert!(store.read_range("agent", 1, 1).await.is_err());
    for tail in [
        second.to_owned(),
        format!("{first}\n"),
        second.replace("\"seq\":2", "\"seq\":9007199254740992") + "\n",
        "{\"seq\":\"not-for-errors\",\"timestamp\":\"x\",\"item\":null}\n".to_owned(),
        format!("{second}{}\n", " ".repeat(4 * 1024 * 1024)),
    ] {
        let bytes = format!("{first}\n{tail}");
        let hash = Sha256::digest(bytes.as_bytes());
        report.archive_path = home.path().join(format!("agent.archive-{hash:x}.jsonl"));
        report.bytes = bytes.len() as u64;
        fs::write(&report.archive_path, &bytes).unwrap();
        fs::write(
            home.path().join("agent.archive.json"),
            serde_json::to_vec(&report).unwrap(),
        )
        .unwrap();
        let error = store.read_archive_range("agent", 1, 1).await.unwrap_err();
        assert!(!error.to_string().contains("not-for-errors"));
        assert_eq!(fs::read_to_string(&report.archive_path).unwrap(), bytes);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn independent_stores_only_observe_complete_prefix_publications() {
    let (home, store, _) = fixture().await;
    let publisher = TimelineStore::new(home.path());
    let reader = TimelineStore::new(home.path());
    let ((), (), ()) = tokio::join!(
        async {
            for seq in 5..=20 {
                assert_eq!(
                    store
                        .append("agent", entry(&seq.to_string()))
                        .await
                        .unwrap()
                        .seq,
                    seq
                );
            }
        },
        async {
            for end in 3..=20 {
                publisher.compact_archive("agent", end).await.unwrap();
            }
        },
        async {
            for _ in 0..32 {
                let cold = reader.read_archive_range("agent", 1, 100).await.unwrap();
                let merged = reader.read_range("agent", 1, 100).await.unwrap();
                assert!(cold.len() >= 2 && merged.starts_with(&cold));
                let last = merged.last().unwrap().seq;
                assert_eq!(seqs(merged), (1..=last).collect::<Vec<_>>());
            }
        }
    );
    assert_eq!(
        seqs(reader.read_range("agent", 1, 100).await.unwrap()),
        (1..=20).collect::<Vec<_>>()
    );
}
