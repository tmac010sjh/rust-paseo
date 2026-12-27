use super::*;

fn input() -> TimelineClaudeRewindInput {
    TimelineClaudeRewindInput {
        source: session('a'),
        target: session('b'),
        fresh: false,
        cut: TimelineRewindCut::AtTarget {},
        prompt_id_map: [("first".into(), "new".into())].into(),
        replay_prompt_ids: vec!["new".into()],
    }
}

fn imported(provider: &str, id: &str) -> TimelineEntry {
    serde_json::from_value(json!({"timestamp":"t", "provider":provider,
        "item":{"type":"user_message","messageId":id,"text":id}}))
    .unwrap()
}

fn scan(snapshot: &TimelineSnapshot) -> Vec<(u64, Option<String>)> {
    let mut result = vec![];
    snapshot
        .scan(|row| {
            let id = row
                .entry
                .extra
                .get("providerMessageId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            result.push((row.seq, id));
            Ok(())
        })
        .unwrap();
    result
}

#[tokio::test]
async fn conflicting_cut_and_foreign_retained_message_cannot_commit_a_fork() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    store.append("a", imported("pi", "first")).await.unwrap();
    store.append("a", imported("claude", "last")).await.unwrap();
    let path = dir.path().join("a.jsonl");
    let control = path.with_extension("control.json");
    let source = fs::read(&path).unwrap();
    store
        .begin_provider_switch("a", "s", serde_json::from_value(switch()).unwrap())
        .await
        .unwrap();
    let generation = store.control("a").await.unwrap().generation;
    let preparing = fs::read(&control).unwrap();
    invalid(
        store
            .commit_claude_rewind("a", "r", 2, generation, input())
            .await,
        "Claude rewind control changed",
    );
    assert_eq!(fs::read(&control).unwrap(), preparing);
    store.abandon_provider_switch("a", "s").await.unwrap();
    store.begin_rewind("a", "r", "last").await.unwrap();
    for (cut, reason) in [
        (
            TimelineRewindCut::After {
                retained_message_id: Some("first".into()),
            },
            "Claude rewind cut conflicts",
        ),
        (
            TimelineRewindCut::AtTarget {},
            "retained prompt belongs to another provider",
        ),
    ] {
        let reservation = store
            .record_rewind_cut("a", "r", cut)
            .await
            .unwrap()
            .unwrap();
        let generation = store.control("a").await.unwrap().generation;
        let before = fs::read(&control).unwrap();
        let reopened = TimelineStore::new(dir.path());
        invalid(
            reopened
                .commit_claude_rewind("a", "r", 2, generation, input())
                .await,
            reason,
        );
        let state = reopened.control("a").await.unwrap();
        assert_eq!(state.rewind, Some(reservation));
        assert!(state.prompt_identity.is_none() && state.claude_rewind_redo.is_none());
        assert_eq!(fs::read(&control).unwrap(), before);
        assert_eq!(fs::read(&path).unwrap(), source);
    }
    store.abandon_rewind("a", "r").await.unwrap();
    assert_eq!(
        scan(&store.snapshot("a").await.unwrap()),
        [(1, None), (2, None)]
    );
}

#[tokio::test]
async fn durable_redo_blocks_child_and_source_updates_until_one_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(dir.path());
    let path = dir.path().join("a.jsonl");
    let control = path.with_extension("control.json");
    let writer = store.writer("a").unwrap();
    let (_, old) = writer
        .append_batch_if_head(
            vec![imported("claude", "first"), imported("claude", "last")],
            0,
        )
        .await
        .unwrap();
    let source = fs::read(&path).unwrap();
    store.begin_rewind("a", "r", "last").await.unwrap();
    let generation = store.control("a").await.unwrap().generation;
    let redo = store
        .commit_claude_rewind("a", "r", 2, generation, input())
        .await
        .unwrap();
    let committed = fs::read(&control).unwrap();
    let reopened = TimelineStore::new(dir.path());
    let pinned = reopened.snapshot("a").await.unwrap();
    assert_eq!(redo.retire_from_seq, 2);
    assert_eq!(
        reopened
            .commit_claude_rewind("a", "r", 2, generation, input())
            .await
            .unwrap(),
        redo
    );
    let mut conflicting = input();
    conflicting.target = session('c');
    for (id, request) in [("r", conflicting), ("other", input())] {
        invalid(
            reopened
                .commit_claude_rewind("a", id, 2, generation, request)
                .await,
            "Claude rewind commit conflicts",
        );
    }
    let event = json!({"type":"upsert","id":"child","timestamp":"2026-01-01T00:00:00.000Z"});
    assert!(matches!(
        reopened.apply_child("a", "claude", event.clone()).await,
        Err(StorageError::TimelineRewindPending)
    ));
    assert!(matches!(
        writer
            .append_batch_if_head(vec![imported("claude", "next")], 2)
            .await,
        Err(StorageError::TimelineRewindPending)
    ));
    assert!(
        reopened
            .children_snapshot("a")
            .await
            .unwrap()
            .list()
            .is_empty()
    );
    assert_eq!(fs::read(&control).unwrap(), committed);
    assert_eq!(fs::read(&path).unwrap(), source);
    let fact = reopened.complete_rewind("a", "r").await.unwrap().unwrap();
    assert_eq!(
        (fact.seq, fact.applied_after_seq, fact.retire_from_seq),
        (3, 2, 2)
    );
    let settled = fs::read(&control).unwrap();
    assert!(store.complete_rewind("a", "r").await.unwrap().is_none());
    assert_eq!(fs::read(&control).unwrap(), settled);
    assert!(
        store
            .apply_child("a", "claude", event)
            .await
            .unwrap()
            .is_some()
    );
    let (added, current) = writer
        .append_batch_if_head(vec![imported("claude", "next")], 3)
        .await
        .unwrap();
    assert_eq!(added[0].seq, 4);
    assert_eq!(current.control.retirements, [fact]);
    assert_eq!(scan(&old), [(1, None), (2, None)]);
    assert_eq!(scan(&pinned), [(1, Some("new".into())), (2, None)]);
    assert_eq!(
        scan(&current),
        [(1, Some("new".into())), (2, None), (4, None)]
    );
    assert_eq!(
        scan(&TimelineStore::new(dir.path()).snapshot("a").await.unwrap()),
        scan(&current)
    );
    assert_eq!(current.replay("claude".into()).unwrap().size(), 2);
}
