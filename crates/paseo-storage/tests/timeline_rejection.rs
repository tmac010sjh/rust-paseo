//! Rejected operations must leave the committed timeline usable after reopen.
use paseo_storage::{
    StorageError, TimelineClaudeRewindInput, TimelineClaudeSession, TimelineEntry,
    TimelineRewindCut, TimelineStore,
};
use serde_json::json;
use std::fs;

const ID: &str = "offline";

fn entry(id: &str) -> TimelineEntry {
    serde_json::from_value(json!({
        "timestamp":"offline", "provider":"claude",
        "item":{"type":"user_message", "messageId":id, "text":id}
    }))
    .unwrap()
}

#[tokio::test]
async fn legacy_jsonl_is_readable_but_cannot_authorize_trim() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let mut rows = Vec::new();
    for id in ["one", "two", "three"] {
        rows.push(store.append(ID, entry(id)).await.unwrap());
    }
    let mut report = store.compact_archive(ID, 2).await.unwrap();
    let hot = home.path().join("offline.jsonl");
    let original = fs::read(&hot).unwrap();
    let root = hot.with_extension("archive.json");
    // A single v1 segment predates both .cold names and optional indexes.
    let legacy = report.archive_path.with_extension("jsonl");
    fs::rename(&report.archive_path, &legacy).unwrap();
    report.archive_path = legacy.clone();
    report.version = 1;
    report.index_sha256 = None;
    let manifest = serde_json::to_vec(&report).unwrap();
    fs::write(&root, &manifest).unwrap();
    drop(store);

    for _ in 0..2 {
        let reopened = TimelineStore::new(home.path());
        assert_eq!(
            reopened.read_archive_range(ID, 1, 10).await.unwrap(),
            rows[..2]
        );
        assert!(matches!(
            reopened.trim_archive_prefix(ID, 2).await,
            Err(StorageError::Invalid(
                "timeline archive is not eligible for trimming"
            ))
        ));
        assert_eq!(fs::read(&hot).unwrap(), original);
        assert_eq!(fs::read(&root).unwrap(), manifest);
        assert_eq!(
            fs::read(&legacy).unwrap(),
            original[..report.bytes as usize]
        );
        assert!(!hot.with_extension("trim.json").try_exists().unwrap());
        assert_eq!(reopened.read_range(ID, 1, 10).await.unwrap(), rows);
    }
}

#[tokio::test]
async fn fresh_rewind_rejects_stray_mapping_then_commits_once() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let first = store.append(ID, entry("first")).await.unwrap();
    store.begin_rewind(ID, "fork", "first").await.unwrap();
    let generation = store.control(ID).await.unwrap().generation;
    let hot = home.path().join("offline.jsonl");
    let source = fs::read(&hot).unwrap();
    let control = hot.with_extension("control.json");
    let before = fs::read(&control).unwrap();
    let session = |n| TimelineClaudeSession {
        provider: "claude".into(),
        native_id: format!("00000000-0000-4000-8000-{n:012}"),
        cwd: "/offline".into(),
    };
    let mut request = TimelineClaudeRewindInput {
        source: session(1),
        target: session(2),
        fresh: true,
        cut: TimelineRewindCut::After {
            retained_message_id: None,
        },
        prompt_id_map: [("first".into(), "stray".into())].into(),
        replay_prompt_ids: vec![],
    };
    assert!(matches!(
        store
            .commit_claude_rewind(ID, "fork", 1, generation, request.clone())
            .await,
        Err(StorageError::Invalid("invalid prepared Claude rewind"))
    ));
    assert_eq!(fs::read(&control).unwrap(), before);
    assert_eq!(fs::read(&hot).unwrap(), source);
    drop(store);

    request.prompt_id_map.clear();
    let reopened = TimelineStore::new(home.path());
    assert_eq!(reopened.read_range(ID, 1, 10).await.unwrap(), [first]);
    let redo = reopened
        .commit_claude_rewind(ID, "fork", 1, generation, request.clone())
        .await
        .unwrap();
    assert!(redo.fresh);
    assert_eq!((redo.generation, redo.retire_from_seq), (generation + 1, 1));
    let committed = fs::read(&control).unwrap();
    assert_ne!(committed, before);
    drop(reopened);

    let retry = TimelineStore::new(home.path());
    assert_eq!(
        retry
            .commit_claude_rewind(ID, "fork", 1, generation, request)
            .await
            .unwrap(),
        redo
    );
    assert_eq!(fs::read(&control).unwrap(), committed);
    let event = retry.complete_rewind(ID, "fork").await.unwrap().unwrap();
    assert_eq!((event.seq, event.retire_from_seq), (2, 1));
    let snapshot = retry.snapshot(ID).await.unwrap();
    assert!(snapshot.control.claude_rewind_redo.is_none());
    assert!(
        snapshot
            .replay("claude".into())
            .unwrap()
            .rows()
            .unwrap()
            .is_empty()
    );
    assert_eq!(fs::read(&hot).unwrap(), source);
}
