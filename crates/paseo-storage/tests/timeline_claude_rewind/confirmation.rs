use super::*;
use paseo_storage::{StorageError, TimelineRow};

#[tokio::test]
async fn fork_rechecks_the_source_head_and_reserves_original_batch_identities() {
    let home = tempfile::tempdir().unwrap();
    let open = || TimelineStore::new(home.path());
    let store = open();
    seed(&store).await;
    let hot = home.path().join(format!("{AGENT}.jsonl"));
    let control = hot.with_extension("control.json");
    let source = fs::read(&hot).unwrap();
    store.begin_rewind(AGENT, "fork", "target").await.unwrap();
    let version = store.control(AGENT).await.unwrap().generation;
    let request = input(
        100,
        200,
        &[("imported", "fork-a"), ("native-batch", "fork-b")],
        TimelineRewindCut::AtTarget {},
    );
    let redo = store
        .commit_claude_rewind(AGENT, "fork", 4, version, request)
        .await
        .unwrap();
    assert_eq!((redo.source_head, redo.retire_from_seq), (4, 4));
    let committed = fs::read(&control).unwrap();
    let pinned = store.snapshot(AGENT).await.unwrap();
    let identity = identity_file(home.path(), &pinned);
    let old_identity = fs::read(&identity).unwrap();
    let mut changed = source.clone();
    // A legacy writer bypassed txn.lock after the durable fork but before retirement.
    serde_json::to_writer(
        &mut changed,
        &TimelineRow {
            seq: 5,
            entry: entry("late", None, None),
        },
    )
    .unwrap();
    changed.push(b'\n');
    fs::write(&hot, &changed).unwrap();
    assert!(matches!(
        open().complete_rewind(AGENT, "fork").await,
        Err(StorageError::Invalid("Claude rewind source head changed"))
    ));
    assert_eq!(fs::read(&hot).unwrap(), changed);
    assert_eq!(fs::read(&control).unwrap(), committed);
    assert_eq!(fs::read(&identity).unwrap(), old_identity);
    fs::write(&hot, &source).unwrap();
    let fact = open()
        .complete_rewind(AGENT, "fork")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (fact.seq, fact.applied_after_seq, fact.retire_from_seq),
        (5, 4, 4)
    );
    assert!(
        open()
            .complete_rewind(AGENT, "fork")
            .await
            .unwrap()
            .is_none()
    );
    let next = store
        .append(AGENT, entry("later", Some("next"), None))
        .await
        .unwrap();
    assert_eq!(next.seq, 6);
    let after = fs::read(&control).unwrap();
    let history = fs::read(&hot).unwrap();
    for (turn, id, reason) in [
        ("last", "native-last", "submitted prompt is not active"),
        (
            "next",
            "native-batch",
            "native prompt identity already assigned",
        ),
        ("next", "fork-b", "native prompt identity already assigned"),
    ] {
        assert!(
            matches!(open().confirm_submitted_prompt(AGENT,turn,id,6).await,Err(StorageError::Invalid(actual)) if actual==reason),
            "{turn} {id}"
        );
        assert_eq!(fs::read(&control).unwrap(), after);
        assert_eq!(fs::read(&identity).unwrap(), old_identity);
        assert_eq!(fs::read(&hot).unwrap(), history);
    }
    assert!(
        store
            .confirm_submitted_prompt(AGENT, "next", "new-native", 6)
            .await
            .unwrap()
    );
    let published = fs::read(&control).unwrap();
    assert_ne!(published, after);
    assert!(
        open()
            .confirm_submitted_prompt(AGENT, "next", "new-native", 6)
            .await
            .unwrap()
    );
    let reopened = open().snapshot(AGENT).await.unwrap();
    let current = rows(&reopened);
    assert_eq!(current.len(), 5);
    assert_eq!(current[..4], rows(&pinned));
    assert_eq!(current[1]["providerMessageId"], "fork-b");
    assert_eq!(current[2]["providerMessageId"], "fork-b");
    assert_eq!(current[4]["providerMessageId"], "new-native");
    assert_eq!(fs::read(&hot).unwrap(), history);
    assert_eq!(fs::read(&control).unwrap(), published);
    assert_eq!(fs::read(&identity).unwrap(), old_identity);
}
