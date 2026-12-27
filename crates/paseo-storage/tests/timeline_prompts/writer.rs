//! Confirmations are serialized by txn.lock but can leave both JSONL and control unchanged.
use super::{AGENT, TimelineSnapshot, TimelineStore, entry, fs, rows, symlink};
use paseo_storage::StorageError;
use serde_json::json;

fn identities(snapshot: &TimelineSnapshot) -> Vec<(u64, String)> {
    rows(snapshot)
        .into_iter()
        .filter_map(|row| {
            Some((
                row["seq"].as_u64().unwrap(),
                row["providerMessageId"].as_str()?.to_owned(),
            ))
        })
        .collect()
}

#[tokio::test]
async fn persistent_writer_pins_external_confirmations_only_in_later_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let writer = TimelineStore::new(dir.path()).writer(AGENT).unwrap();
    let other = TimelineStore::new(dir.path());
    let path = dir.path().join(format!("{AGENT}.jsonl"));
    let (_, first) = writer
        .append_batch_if_head(vec![entry("one", "1")], 0)
        .await
        .unwrap();
    let mut previous = first.clone();
    let mut expected = vec![];
    for (head, turn, native, next) in [(1, "one", "a", "two"), (2, "two", "b", "three")] {
        let source = fs::read(&path).unwrap();
        assert!(
            other
                .confirm_submitted_prompt(AGENT, turn, native, head)
                .await
                .unwrap()
        );
        assert_eq!(fs::read(&path).unwrap(), source);
        assert!(!path.with_extension("control.json").exists());
        let bindings = fs::read(path.with_extension("prompts.json")).unwrap();
        let (batch, current) = writer
            .append_batch_if_version(
                vec![entry(next, &(head + 1).to_string())],
                head,
                previous.control.generation,
            )
            .await
            .unwrap();
        assert_eq!(batch[0].seq, head + 1);
        assert_eq!(identities(&previous), expected);
        expected.push((head, native.to_owned()));
        let reopened = TimelineStore::new(dir.path())
            .snapshot(AGENT)
            .await
            .unwrap();
        assert_eq!(identities(&reopened), expected);
        assert_eq!(identities(&current), expected);
        assert_eq!(rows(&current), rows(&reopened));
        assert_eq!(
            fs::read(path.with_extension("prompts.json")).unwrap(),
            bindings
        );
        previous = current;
    }
    assert!(identities(&first).is_empty());
    assert_eq!(rows(&first).len(), 1);
}

#[tokio::test]
async fn moving_the_legacy_sidecar_out_and_back_only_changes_future_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    store.append(AGENT, entry("one", "1")).await.unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "one", "a", 1)
            .await
            .unwrap()
    );
    let writer = TimelineStore::new(dir.path()).writer(AGENT).unwrap();
    let (_, before) = writer
        .append_batch_if_head(vec![entry("two", "2")], 1)
        .await
        .unwrap();
    let sidecar = dir.path().join(format!("{AGENT}.prompts.json"));
    let saved = dir.path().join("saved");
    let bytes = fs::read(&sidecar).unwrap();
    fs::rename(&sidecar, &saved).unwrap();
    let (_, absent) = writer
        .append_batch_if_head(vec![entry("three", "3")], 2)
        .await
        .unwrap();
    assert!(!sidecar.exists());
    assert_eq!(
        rows(&absent),
        rows(
            &TimelineStore::new(dir.path())
                .snapshot(AGENT)
                .await
                .unwrap()
        )
    );
    fs::rename(&saved, &sidecar).unwrap();
    let (_, restored) = writer
        .append_batch_if_head(vec![entry("four", "4")], 3)
        .await
        .unwrap();
    assert_eq!(
        rows(&restored),
        rows(
            &TimelineStore::new(dir.path())
                .snapshot(AGENT)
                .await
                .unwrap()
        )
    );
    assert_eq!([before.head, absent.head, restored.head], [2, 3, 4]);
    assert_eq!(identities(&before), [(1, "a".into())]);
    assert!(identities(&absent).is_empty());
    assert_eq!(identities(&restored), identities(&before));
    assert_eq!(fs::read(&sidecar).unwrap(), bytes);
}

#[tokio::test]
async fn invalid_replacement_cannot_be_skipped_by_a_warm_writer() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    store.append(AGENT, entry("one", "1")).await.unwrap();
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "one", "a", 1)
            .await
            .unwrap()
    );
    let writer = TimelineStore::new(dir.path()).writer(AGENT).unwrap();
    let (_, pinned) = writer
        .append_batch_if_head(vec![entry("two", "2")], 1)
        .await
        .unwrap();
    let path = dir.path().join(format!("{AGENT}.jsonl"));
    let sidecar = path.with_extension("prompts.json");
    let source = fs::read(&path).unwrap();
    let saved = fs::read(&sidecar).unwrap();
    let mut broken: serde_json::Value = serde_json::from_slice(&saved).unwrap();
    // Keep the length and replace the inode as an independent publisher would.
    broken["1"]["sourceFingerprint"] = json!("g".repeat(64));
    let bytes = serde_json::to_vec(&broken).unwrap();
    assert_eq!(bytes.len(), saved.len());
    let stage = dir.path().join("stage");
    fs::write(&stage, &bytes).unwrap();
    fs::rename(&stage, &sidecar).unwrap();
    let result = writer
        .append_batch_if_head(vec![entry("three", "3")], 2)
        .await;
    assert!(matches!(
        result,
        Err(StorageError::Invalid("invalid prompt identities"))
    ));
    assert_eq!(fs::read(&path).unwrap(), source);
    assert_eq!(fs::read(&sidecar).unwrap(), bytes);
    assert_eq!(identities(&pinned), [(1, "a".to_owned())]);
    fs::write(&sidecar, &saved).unwrap();
    let (_, snapshot) = writer
        .append_batch_if_head(vec![entry("three", "3")], 2)
        .await
        .unwrap();
    assert_eq!(snapshot.head, 3);
    assert_eq!(rows(&snapshot), rows(&store.snapshot(AGENT).await.unwrap()));
    assert_eq!(fs::read(&sidecar).unwrap(), saved);
}

#[tokio::test]
async fn unavailable_lock_or_control_is_not_an_empty_timeline() {
    for ext in ["txn.lock", "control.json"] {
        let dir = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(dir.path());
        let path = dir.path().join(format!("{AGENT}.jsonl"));
        let bad = path.with_extension(ext);
        symlink(&bad, &bad).unwrap();
        assert!(
            matches!(store.control(AGENT).await, Err(StorageError::Io(e)) if e.raw_os_error() == Some(libc::ELOOP))
        );
        assert!(
            matches!(store.append(AGENT, entry("first", "1")).await, Err(StorageError::Io(e)) if e.raw_os_error() == Some(libc::ELOOP))
        );
        assert_eq!(fs::read_link(&bad).unwrap(), bad);
        assert!(!path.exists());
        fs::remove_file(&bad).unwrap();
        assert_eq!(
            store.append(AGENT, entry("first", "1")).await.unwrap().seq,
            1
        );
        assert_eq!(
            rows(
                &TimelineStore::new(dir.path())
                    .snapshot(AGENT)
                    .await
                    .unwrap()
            )
            .len(),
            1
        );
    }
}
