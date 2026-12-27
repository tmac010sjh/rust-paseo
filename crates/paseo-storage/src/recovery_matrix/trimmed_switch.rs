//! A switch committed after a trim must never redo into the retained baseline.
use super::*;

#[tokio::test]
async fn marker_replay_requires_the_exact_trim_receipt_and_a_safe_hot_offset() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    let control = hot.with_extension("control.json");
    let receipt = hot.with_extension("trim.json");
    let row = |seq| format!("{{\"seq\":{seq},\"timestamp\":\"t\",\"item\":null}}\n");
    fs::write(&hot, row(1) + &row(2) + &row(3)).unwrap();
    let store = TimelineStore::new(dir);
    let segment = store.compact_compressed_archive("a", 1).await.unwrap();
    let cold = fs::read(&segment.archive_path).unwrap();
    store.trim_archive_prefix("a", 1).await.unwrap();
    let proof = fs::read(&receipt).unwrap();
    let retained = fs::read(&hot).unwrap();
    let input = serde_json::from_value(switch()).unwrap();
    store.begin_provider_switch("a", "i", input).await.unwrap();
    let marker:TimelineEntry=serde_json::from_value(json!({"timestamp":"t","provider":"codex","item":{"type":"provider_switch","fromProvider":"claude","toProvider":"codex"}})).unwrap();
    let committed = store
        .commit_provider_switch("a", "i", marker.clone(), None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(committed.seq, 4);
    let bytes = fs::read(&hot).unwrap();
    let valid = fs::read(&control).unwrap();
    let doc: Value = serde_json::from_slice(&valid).unwrap();
    assert_eq!(doc["markerRedo"]["offset"], retained.len());
    assert_eq!(
        doc["markerRedo"]["trimToken"],
        serde_json::from_slice::<Value>(&proof).unwrap()["token"]
    );
    // Simulate a torn write just beyond the authentic retained suffix.
    let torn = &bytes[..retained.len() + 5];
    fs::write(&hot, torn).unwrap();
    for bad in [
        replaced(&doc, "/markerRedo/offset", json!(retained.len() - 1)),
        replaced(&doc, "/markerRedo/trimToken", Value::Null),
    ] {
        reject_control(dir, bad, "timeline marker redo has a different hot base").await;
        invalid(
            store
                .writer("a")
                .unwrap()
                .append_batch_if_head(vec![marker.clone()], 4)
                .await,
            "timeline marker redo has a different hot base",
        );
        assert_eq!(fs::read(&hot).unwrap(), torn);
    }
    fs::write(&control, &valid).unwrap();
    for _ in 0..2 {
        let reopened = TimelineStore::new(dir);
        let head = reopened.control("a").await.unwrap();
        assert_eq!(head.active_segment_start_seq, 4);
        assert_eq!(
            reopened
                .commit_provider_switch("a", "i", marker.clone(), None)
                .await
                .unwrap(),
            Some(committed.clone())
        );
        assert_eq!(fs::read(&hot).unwrap(), bytes);
        assert_eq!(fs::read(&control).unwrap(), valid);
        assert_eq!(fs::read(&receipt).unwrap(), proof);
        assert_eq!(fs::read(&segment.archive_path).unwrap(), cold);
    }
    store.complete_provider_switch("a", "i").await.unwrap();
    let rows = TimelineStore::new(dir).read_range("a", 1, 8).await.unwrap();
    assert_eq!(rows.iter().map(|r| r.seq).collect::<Vec<_>>(), [1, 2, 3, 4]);
    assert_eq!(rows.last(), Some(&committed));
}

#[tokio::test]
async fn lock_and_control_io_errors_are_not_treated_as_absent_metadata() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path();
    let hot = dir.join("a.jsonl");
    let control = hot.with_extension("control.json");
    let store = TimelineStore::new(dir);
    fs::write(&hot, []).unwrap();
    let nested = hot.join("a.jsonl");
    for err in [
        crate::timeline_control::transaction_lock(&nested, false).unwrap_err(),
        crate::timeline_control::read_lock(&nested).unwrap_err(),
        crate::timeline_control::read_detached(&nested).unwrap_err(),
    ] {
        assert!(matches!(err,StorageError::Io(e) if e.kind()==std::io::ErrorKind::NotADirectory));
    }
    let oversized = vec![b' '; 256 * 1024 + 1];
    fs::write(&control, &oversized).unwrap();
    invalid(
        store.control("a").await,
        "timeline control exceeds byte limit",
    );
    assert_eq!(fs::read(&control).unwrap(), oversized);
    assert_eq!(fs::metadata(&hot).unwrap().len(), 0);
}
