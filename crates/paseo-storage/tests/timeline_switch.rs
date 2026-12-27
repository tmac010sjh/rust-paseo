use std::{collections::BTreeMap, path::Path};

use paseo_storage::{ProviderSwitchInput, StorageError, TimelineEntry, TimelineRow, TimelineStore};
use serde_json::{Value, json};

const AGENT: &str = "offline-switch-agent";

fn input() -> ProviderSwitchInput {
    serde_json::from_value(json!({"messageId":"switch-message","fromProvider":"claude",
        "fromPersistence":null,"fromModel":null,"toProvider":"codex",
        "toConfig":{"provider":"codex","cwd":"/offline"},
        "targetPersistence":{"provider":"codex","sessionId":"offline-target"},
        "context":{"includedItems":1,"truncated":false,"charCount":100,"budgetChars":18000}}))
    .unwrap()
}
fn entry(provider: &str, item: Value) -> TimelineEntry {
    TimelineEntry {
        timestamp: "2026-01-01T00:00:00.000Z".into(),
        item,
        extra: BTreeMap::from([("provider".into(), json!(provider))]),
    }
}
fn marker() -> TimelineEntry {
    entry(
        "codex",
        json!({"type":"provider_switch","fromProvider":"claude","toProvider":"codex",
        "fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":"offline-target",
        "context":input().context}),
    )
}
async fn source(store: &TimelineStore) {
    store
        .append(
            AGENT,
            entry(
                "claude",
                json!({"type":"user_message","text":"source prompt",
        "messageId":"source-message","clientMessageId":"source-message"}),
            ),
        )
        .await
        .unwrap();
}
async fn head(store: &TimelineStore) -> Value {
    let control = store.control(AGENT).await.unwrap();
    let rows = store.tail(AGENT, 100).await.unwrap().rows;
    let intent = control.provider_switch.map(|intent| {
        let mut value = json!({"phase":intent.phase,"messageId":intent.input.message_id,
            "toProvider":intent.input.to_provider});
        if let Some(seq) = intent.marker_seq {
            value["markerSeq"] = json!(seq);
        }
        value
    });
    json!({"seq":rows.last().map_or(0, |row| row.seq),"size":rows.len(),
        "activeSegmentStartSeq":control.active_segment_start_seq,"retirementCount":0,
        "switch":intent,"rewindOpen":control.rewind.is_some()})
}
async fn record(store: &TimelineStore, cases: &mut Vec<Value>, name: &str, extra: Value) {
    let mut case = json!({"name":name,"head":head(store).await});
    case.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    cases.push(case);
}
fn error_name(error: StorageError) -> &'static str {
    match error {
        StorageError::TimelineSwitchPending => "TimelineProviderSwitchPendingError",
        StorageError::TimelineRewindPending => "TimelineRewindPendingError",
        StorageError::TimelineRewindSegmentBoundary => "TimelineRewindSegmentBoundaryError",
        StorageError::TimelineRewindTarget => "TimelineRewindTargetError",
        _ => "Error",
    }
}

#[tokio::test]
async fn control_generation_tracks_commits_and_idempotent_redo() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    source(&store).await;
    assert_eq!(store.control(AGENT).await.unwrap().generation, 0);
    store
        .begin_provider_switch(AGENT, "generation-switch", input())
        .await
        .unwrap();
    assert_eq!(store.control(AGENT).await.unwrap().generation, 1);

    let control_path = home.path().join(format!("{AGENT}.control.json"));
    assert_eq!(
        store
            .commit_provider_switch(AGENT, "generation-switch", marker(), None)
            .await
            .unwrap()
            .unwrap()
            .seq,
        2
    );
    let persisted: Value = serde_json::from_slice(&std::fs::read(&control_path).unwrap()).unwrap();
    assert_eq!(persisted["generation"], 2);
    assert_eq!(persisted["markerRedo"]["generation"], 2);

    let reopened = TimelineStore::new(home.path());
    let committed = reopened.control(AGENT).await.unwrap();
    assert_eq!(committed.generation, 2);
    assert_eq!(committed.provider_switch.unwrap().marker_seq, Some(2));
    assert_eq!(reopened.tail(AGENT, 10).await.unwrap().rows.len(), 2);
    assert_eq!(
        reopened
            .commit_provider_switch(AGENT, "generation-switch", marker(), None)
            .await
            .unwrap()
            .unwrap()
            .seq,
        2
    );
    assert_eq!(reopened.control(AGENT).await.unwrap().generation, 2);
    reopened
        .complete_provider_switch(AGENT, "generation-switch")
        .await
        .unwrap();
    assert_eq!(reopened.control(AGENT).await.unwrap().generation, 3);
}

#[tokio::test]
async fn legacy_control_without_generation_reads_as_zero_and_redo_generation_mismatch_is_rejected()
{
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store
        .begin_provider_switch(AGENT, "legacy", input())
        .await
        .unwrap();
    let control_path = home.path().join(format!("{AGENT}.control.json"));
    let mut legacy: Value = serde_json::from_slice(&std::fs::read(&control_path).unwrap()).unwrap();
    legacy.as_object_mut().unwrap().remove("generation");
    std::fs::write(&control_path, serde_json::to_vec(&legacy).unwrap()).unwrap();
    assert_eq!(
        TimelineStore::new(home.path())
            .control(AGENT)
            .await
            .unwrap()
            .generation,
        0
    );
    assert_eq!(
        store
            .commit_provider_switch(AGENT, "legacy", marker(), None)
            .await
            .unwrap()
            .unwrap()
            .seq,
        1
    );
    let mut committed: Value =
        serde_json::from_slice(&std::fs::read(&control_path).unwrap()).unwrap();
    committed["generation"] = json!(committed["generation"].as_u64().unwrap() + 1);
    std::fs::write(&control_path, serde_json::to_vec(&committed).unwrap()).unwrap();
    let before_history = std::fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
    assert!(
        TimelineStore::new(home.path())
            .control(AGENT)
            .await
            .is_err()
    );
    assert_eq!(
        std::fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
        before_history
    );
}

#[tokio::test]
async fn released_node_17_step_switch_transaction_oracle_matches_durable_storage() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let mut cases = Vec::new();
    source(&store).await;
    record(&store, &mut cases, "initial-source", json!({})).await;
    store
        .begin_provider_switch(AGENT, "first", input())
        .await
        .unwrap();
    record(
        &store,
        &mut cases,
        "begin-reserves-without-consuming-sequence",
        json!({}),
    )
    .await;
    let error = error_name(
        store
            .begin_provider_switch(AGENT, "duplicate", input())
            .await
            .unwrap_err(),
    );
    record(
        &store,
        &mut cases,
        "second-switch-rejected",
        json!({"error":error}),
    )
    .await;
    let error = error_name(
        store
            .begin_rewind(AGENT, "rewind", "source-message")
            .await
            .unwrap_err(),
    );
    record(
        &store,
        &mut cases,
        "rewind-rejected-while-preparing",
        json!({"error":error}),
    )
    .await;
    store
        .complete_provider_switch(AGENT, "wrong-intent")
        .await
        .unwrap();
    store
        .abandon_provider_switch(AGENT, "wrong-intent")
        .await
        .unwrap();
    record(&store, &mut cases, "wrong-id-cleanup-is-no-op", json!({})).await;
    assert!(
        store
            .commit_provider_switch(AGENT, "wrong-intent", marker(), None)
            .await
            .unwrap()
            .is_none()
    );
    record(
        &store,
        &mut cases,
        "wrong-id-commit-is-absent",
        json!({"result":"absent"}),
    )
    .await;
    // Fail before the atomic control replacement, not after the durable commit.
    let control_path = home.path().join(format!("{AGENT}.control.json"));
    let saved = std::fs::read(&control_path).unwrap();
    std::fs::remove_file(&control_path).unwrap();
    std::fs::create_dir(&control_path).unwrap();
    assert!(
        store
            .commit_provider_switch(AGENT, "first", marker(), None)
            .await
            .is_err()
    );
    std::fs::remove_dir(&control_path).unwrap();
    std::fs::write(&control_path, saved).unwrap();
    record(
        &store,
        &mut cases,
        "backend-failure-keeps-preparing-and-sequence",
        json!({"error":"Error"}),
    )
    .await;
    store.abandon_provider_switch(AGENT, "first").await.unwrap();
    record(
        &store,
        &mut cases,
        "abandon-preparing-keeps-history",
        json!({}),
    )
    .await;
    store
        .begin_rewind(AGENT, "rewind", "source-message")
        .await
        .unwrap();
    let error = error_name(
        store
            .begin_provider_switch(AGENT, "first", input())
            .await
            .unwrap_err(),
    );
    record(
        &store,
        &mut cases,
        "switch-rejected-while-rewinding",
        json!({"error":error}),
    )
    .await;
    store.abandon_rewind(AGENT, "rewind").await.unwrap();
    store
        .begin_provider_switch(AGENT, "second", input())
        .await
        .unwrap();
    assert_eq!(
        store
            .commit_provider_switch(AGENT, "second", marker(), None)
            .await
            .unwrap()
            .unwrap()
            .seq,
        2
    );
    record(
        &store,
        &mut cases,
        "commit-advances-marker-and-segment-before-publication",
        json!({"result":"committed","published":1}),
    )
    .await;
    store
        .abandon_provider_switch(AGENT, "second")
        .await
        .unwrap();
    record(
        &store,
        &mut cases,
        "abandon-cannot-erase-committed-switch",
        json!({}),
    )
    .await;
    let error = error_name(
        store
            .begin_rewind(AGENT, "rewind", "source-message")
            .await
            .unwrap_err(),
    );
    record(
        &store,
        &mut cases,
        "rewind-rejected-while-committed",
        json!({"error":error}),
    )
    .await;
    store
        .complete_provider_switch(AGENT, "second")
        .await
        .unwrap();
    record(&store, &mut cases, "complete-only-clears-intent", json!({})).await;
    store
        .complete_provider_switch(AGENT, "second")
        .await
        .unwrap();
    record(&store, &mut cases, "complete-is-idempotent", json!({})).await;
    let error = error_name(
        store
            .begin_rewind(AGENT, "rewind", "source-message")
            .await
            .unwrap_err(),
    );
    record(
        &store,
        &mut cases,
        "source-rewind-rejected-after-switch",
        json!({"error":error}),
    )
    .await;
    let mut next = input();
    next.from_provider = "codex".into();
    next.to_provider = "pi".into();
    next.to_config = json!({"provider":"pi","cwd":"/offline"});
    next.message_id = "switch-again".into();
    next.target_persistence = None;
    store
        .begin_provider_switch(AGENT, "third", next)
        .await
        .unwrap();
    let mut next_marker = marker();
    next_marker.extra.insert("provider".into(), json!("pi"));
    next_marker.item["fromProvider"] = json!("codex");
    next_marker.item["toProvider"] = json!("pi");
    store
        .commit_provider_switch(AGENT, "third", next_marker, None)
        .await
        .unwrap();
    // Dropping/throwing in a fanout callback cannot affect storage already committed.
    record(
        &store,
        &mut cases,
        "publish-failure-does-not-rollback-marker",
        json!({"result":"unpublished"}),
    )
    .await;
    store
        .complete_provider_switch(AGENT, "third")
        .await
        .unwrap();
    record(
        &store,
        &mut cases,
        "publish-failure-can-complete",
        json!({}),
    )
    .await;
    let oracle: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/switch-intent-oracle.json"
    ))
    .unwrap();
    assert_eq!(json!(cases), oracle["cases"]);
}

async fn committed(home: &Path) -> (TimelineStore, Vec<u8>, Value) {
    let store = TimelineStore::new(home);
    source(&store).await;
    let before = std::fs::read(home.join(format!("{AGENT}.jsonl"))).unwrap();
    store
        .begin_provider_switch(AGENT, "crash-intent", input())
        .await
        .unwrap();
    store
        .commit_provider_switch(AGENT, "crash-intent", marker(), None)
        .await
        .unwrap();
    let control =
        serde_json::from_slice(&std::fs::read(home.join(format!("{AGENT}.control.json"))).unwrap())
            .unwrap();
    (store, before, control)
}

#[tokio::test]
async fn crash_redo_recovers_every_partial_marker_and_is_idempotent_with_later_rows() {
    let home = tempfile::tempdir().unwrap();
    let (store, before, control) = committed(home.path()).await;
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let completed = std::fs::read(&path).unwrap();
    for count in [0, 1, 20, completed.len() - before.len() - 1] {
        std::fs::write(&path, &completed[..before.len() + count]).unwrap();
        let reopened = TimelineStore::new(home.path());
        assert_eq!(reopened.tail(AGENT, 10).await.unwrap().rows.len(), 2);
        assert_eq!(std::fs::read(&path).unwrap(), completed);
        assert_eq!(
            serde_json::to_value(reopened.control(AGENT).await.unwrap()).unwrap()["providerSwitch"],
            control["providerSwitch"]
        );
        assert_eq!(
            reopened
                .commit_provider_switch(AGENT, "crash-intent", marker(), None)
                .await
                .unwrap()
                .unwrap()
                .seq,
            2
        );
    }
    store
        .append(
            AGENT,
            entry("codex", json!({"type":"assistant_message","text":"later"})),
        )
        .await
        .unwrap();
    let later = std::fs::read(&path).unwrap();
    for _ in 0..3 {
        TimelineStore::new(home.path())
            .control(AGENT)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), later);
    }
    store
        .complete_provider_switch(AGENT, "crash-intent")
        .await
        .unwrap();
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened
            .control(AGENT)
            .await
            .unwrap()
            .active_segment_start_seq,
        2
    );
    assert_eq!(reopened.tail(AGENT, 10).await.unwrap().rows.len(), 3);
}

#[tokio::test]
async fn committed_redo_rejects_conflicting_complete_history_and_retains_intent_on_io_failure() {
    let home = tempfile::tempdir().unwrap();
    let (store, before, _) = committed(home.path()).await;
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let control_path = home.path().join(format!("{AGENT}.control.json"));
    let saved_control = std::fs::read(&control_path).unwrap();
    let mut conflict = before.clone();
    let wrong = TimelineRow {
        seq: 2,
        entry: entry(
            "claude",
            json!({"type":"assistant_message","text":"conflict"}),
        ),
    };
    conflict.extend(serde_json::to_vec(&wrong).unwrap());
    conflict.push(b'\n');
    std::fs::write(&path, &conflict).unwrap();
    assert!(store.control(AGENT).await.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), conflict);
    assert_eq!(std::fs::read(&control_path).unwrap(), saved_control);
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(
        store
            .abandon_provider_switch(AGENT, "crash-intent")
            .await
            .is_err()
    );
    assert!(
        store
            .complete_provider_switch(AGENT, "crash-intent")
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&control_path).unwrap(), saved_control);
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, before).unwrap();
    store
        .complete_provider_switch(AGENT, "crash-intent")
        .await
        .unwrap();
    assert_eq!(store.tail(AGENT, 10).await.unwrap().rows.len(), 2);
}

#[tokio::test]
async fn begin_and_commit_are_private_bounded_and_do_not_allow_invalid_marker_or_persistence() {
    use std::os::unix::fs::PermissionsExt;
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    source(&store).await;
    store
        .begin_provider_switch(AGENT, "bounded", input())
        .await
        .unwrap();
    let path = home.path().join(format!("{AGENT}.control.json"));
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let missing = home.path().join("missing-home");
    assert!(
        TimelineStore::new(&missing)
            .control("missing-agent")
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert!(!missing.exists());
    let mut wrong = marker();
    wrong.item["fromProvider"] = json!("pi");
    assert!(
        store
            .commit_provider_switch(AGENT, "bounded", wrong, None)
            .await
            .is_err()
    );
    assert!(
        store
            .commit_provider_switch(
                AGENT,
                "bounded",
                marker(),
                Some(Some(json!({"provider":"pi","sessionId":"wrong"})))
            )
            .await
            .is_err()
    );
    assert_eq!(store.tail(AGENT, 10).await.unwrap().rows.len(), 1);
    store
        .abandon_provider_switch(AGENT, "bounded")
        .await
        .unwrap();
    let mut oversized = input();
    oversized.to_config["extra"] = json!("x".repeat(256 * 1024));
    assert!(
        store
            .begin_provider_switch(AGENT, "too-large", oversized)
            .await
            .is_err()
    );
    assert!(
        store
            .control(AGENT)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn different_agents_are_independent_and_concurrent_switches_reserve_once() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    source(&store).await;
    let independent = TimelineStore::new(home.path());
    let (a, b) = tokio::join!(
        store.begin_provider_switch(AGENT, "a", input()),
        independent.begin_provider_switch(AGENT, "b", input())
    );
    assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
    store
        .begin_provider_switch("other-agent", "independent", input())
        .await
        .unwrap();
    assert_eq!(store.tail(AGENT, 10).await.unwrap().rows.len(), 1);
}

#[path = "timeline_switch/redo.rs"]
mod redo;
