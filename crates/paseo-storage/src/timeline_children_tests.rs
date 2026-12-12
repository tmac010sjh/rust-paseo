//! Crash/cancel boundaries for child bundle preparation and parent-control commit.
use super::*;
use crate::TimelineRewindCut;

const PARENT: &str = "offline-parent";
const TIME: &str = "2026-01-01T00:00:00.000Z";
fn event() -> Value {
    json!({"type":"upsert","id":"root","timestamp":TIME,"toolCallId":"spawn"})
}
async fn seed(path: &Path) -> TimelineStore {
    let store = TimelineStore::new(path);
    store.append(PARENT, serde_json::from_value(json!({"timestamp":TIME,"provider":"claude","item":{"type":"user_message","messageId":"u","text":"offline"}})).unwrap()).await.unwrap();
    store.append(PARENT, serde_json::from_value(json!({"timestamp":TIME,"provider":"claude","item":{"type":"tool_call","callId":"spawn","name":"offline","status":"completed","error":null,"detail":{"type":"unknown","input":null,"output":null}}})).unwrap()).await.unwrap();
    store.apply_child(PARENT, "claude", event()).await.unwrap();
    store.apply_child(PARENT,"claude",json!({"type":"timeline","id":"root","timestamp":TIME,"item":{"type":"assistant_message","text":"child history"}})).await.unwrap();
    store
}

#[tokio::test]
async fn child_prepare_and_control_atomic_faults_publish_neither_partial_state_nor_duplicate_retirement()
 {
    for completion in [false, true] {
        for target in ["children", "control"] {
            for phase in ["before-temp", "before-rename", "after-rename"] {
                let home = tempfile::tempdir().unwrap();
                let store = seed(home.path()).await;
                if completion {
                    store.begin_rewind(PARENT, "intent", "u").await.unwrap();
                    store
                        .record_rewind_cut(PARENT, "intent", TimelineRewindCut::AtTarget {})
                        .await
                        .unwrap();
                }
                let control = store.control(PARENT).await.unwrap();
                let old = store.snapshot(PARENT).await.unwrap();
                let history = std::fs::read(home.path().join(format!("{PARENT}.jsonl"))).unwrap();
                let fault = home.path().join(format!("{PARENT}.{target}.atomic-fault"));
                std::fs::write(&fault, phase).unwrap();
                let result = if completion {
                    store.complete_rewind(PARENT, "intent").await.map(|_| ())
                } else {
                    store
                        .apply_child(
                            PARENT,
                            "codex",
                            json!({"type":"upsert","id":"root","timestamp":TIME,"title":"updated"}),
                        )
                        .await
                        .map(|_| ())
                };
                assert!(result.is_err(), "{completion}/{target}/{phase}");
                std::fs::remove_file(fault).unwrap();
                let committed = target == "control" && phase == "after-rename";
                let reopened = TimelineStore::new(home.path());
                let snapshot = reopened.snapshot(PARENT).await.unwrap();
                if completion {
                    assert_eq!(snapshot.children.is_retired("root"), committed);
                    assert_eq!(snapshot.control.rewind.is_none(), committed);
                    assert_eq!(snapshot.control.retirements.len(), usize::from(committed));
                    assert_eq!(
                        reopened
                            .complete_rewind(PARENT, "intent")
                            .await
                            .unwrap()
                            .is_none(),
                        committed
                    );
                    let final_state = reopened.snapshot(PARENT).await.unwrap();
                    assert!(final_state.children.is_retired("root"));
                    assert_eq!(final_state.children.retired_at(3), ["root"]);
                    assert_eq!(final_state.control.retirements.len(), 1);
                    assert_eq!(final_state.children.rows("root"), old.children.rows("root"));
                } else {
                    assert_eq!(
                        snapshot.children.get("root").unwrap()["provider"],
                        if committed { "codex" } else { "claude" }
                    );
                    if !committed {
                        assert_eq!(snapshot.control, control);
                    }
                    reopened
                        .apply_child(
                            PARENT,
                            "codex",
                            json!({"type":"upsert","id":"root","timestamp":TIME,"title":"updated"}),
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        reopened
                            .children_snapshot(PARENT)
                            .await
                            .unwrap()
                            .list()
                            .len(),
                        1
                    );
                }
                assert!(!old.children.is_retired("root"));
                assert_eq!(old.children.get("root").unwrap()["provider"], "claude");
                assert_eq!(
                    std::fs::read(home.path().join(format!("{PARENT}.jsonl"))).unwrap(),
                    history
                );
            }
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_child_mutation_survives_cancellation_and_other_parents_keep_progressing() {
    use fs2::FileExt;
    use std::{future::Future, task::Poll};
    let home = tempfile::tempdir().unwrap();
    let store = seed(home.path()).await;
    let lock = File::open(home.path().join(format!("{PARENT}.txn.lock"))).unwrap();
    FileExt::lock_exclusive(&lock).unwrap();
    let mut operation = Box::pin(store.apply_child(PARENT, "codex", event()));
    std::future::poll_fn(|cx| {
        assert!(operation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(operation);
    store
        .apply_child("other-parent", "claude", event())
        .await
        .unwrap();
    FileExt::unlock(&lock).unwrap();
    let children = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        store.children_snapshot(PARENT),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(children.get("root").unwrap()["provider"], "codex");
    assert_eq!(
        store
            .children_snapshot("other-parent")
            .await
            .unwrap()
            .get("root")
            .unwrap()["provider"],
        "claude"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child_event_racing_parent_retirement_never_revives_the_child_or_loses_the_tombstone() {
    for _ in 0..8 {
        let home = tempfile::tempdir().unwrap();
        let store = seed(home.path()).await;
        store.begin_rewind(PARENT, "intent", "u").await.unwrap();
        store
            .record_rewind_cut(PARENT, "intent", TimelineRewindCut::AtTarget {})
            .await
            .unwrap();
        let other = TimelineStore::new(home.path());
        let (completion, update) = tokio::join!(
            store.complete_rewind(PARENT, "intent"),
            other.apply_child(
                PARENT,
                "claude",
                json!({"type":"upsert","id":"root","timestamp":TIME,"description":"racing"})
            ),
        );
        let fact = completion.unwrap().unwrap();
        update.unwrap();
        let snapshot = TimelineStore::new(home.path())
            .snapshot(PARENT)
            .await
            .unwrap();
        assert_eq!(snapshot.children.retired_at(fact.seq), ["root"]);
        assert!(snapshot.children.get("root").is_none());
        assert_eq!(snapshot.control.retirements.len(), 1);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_parent_completion_preserves_child_history_and_commits_one_shared_fact() {
    use fs2::FileExt;
    use std::{future::Future, task::Poll};
    let home = tempfile::tempdir().unwrap();
    let store = seed(home.path()).await;
    store.begin_rewind(PARENT, "intent", "u").await.unwrap();
    store
        .record_rewind_cut(PARENT, "intent", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    let before = store.snapshot(PARENT).await.unwrap();
    let lock = File::open(home.path().join(format!("{PARENT}.txn.lock"))).unwrap();
    FileExt::lock_exclusive(&lock).unwrap();
    let mut operation = Box::pin(store.complete_rewind(PARENT, "intent"));
    std::future::poll_fn(|cx| {
        assert!(operation.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(operation);
    assert!(
        store
            .children_snapshot("other-parent")
            .await
            .unwrap()
            .list()
            .is_empty()
    );
    FileExt::unlock(&lock).unwrap();
    let after = tokio::time::timeout(std::time::Duration::from_secs(5), store.snapshot(PARENT))
        .await
        .unwrap()
        .unwrap();
    assert!(after.control.rewind.is_none());
    assert_eq!(after.control.retirements.len(), 1);
    assert_eq!(after.children.retired_at(3), ["root"]);
    assert_eq!(after.children.rows("root"), before.children.rows("root"));
    assert!(
        store
            .complete_rewind(PARENT, "intent")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn bundle_metadata_budget_orphans_and_generated_timestamps_have_explicit_boundaries() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store
        .apply_child(PARENT, "claude", json!({"type":"upsert","id":"root"}))
        .await
        .unwrap();
    let old = store.children_snapshot(PARENT).await.unwrap();
    let descriptor = old.get("root").unwrap();
    let timestamp = descriptor["createdAt"].as_str().unwrap();
    assert_eq!(timestamp.len(), 24);
    assert!(timestamp.ends_with('Z'));
    assert_eq!(descriptor["updatedAt"], descriptor["createdAt"]);
    let control = store.control(PARENT).await.unwrap();
    let over = (0..MAX_CHILDREN)
        .map(|n| {
            (
                "claude".to_owned(),
                json!({"type":"upsert","id":format!("c-{n}"),"timestamp":TIME}),
            )
        })
        .collect();
    assert!(store.apply_child_history(PARENT, over).await.is_err());
    assert_eq!(store.control(PARENT).await.unwrap(), control);
    let over = (0..=MAX_ROWS)
        .map(|_| ("claude".to_owned(), event()))
        .collect();
    assert!(store.apply_child_history(PARENT, over).await.is_err());
    assert_eq!(store.control(PARENT).await.unwrap(), control);
    // A valid but unreferenced prepare cannot replace the control's committed state.
    store
        .control_operation(PARENT, |path, control| {
            let mut candidate = (*load(path, &control.head, PARENT)?).clone();
            candidate.apply(PARENT, "codex", &event())?;
            prepare(path, control.head.generation + 1, PARENT, &mut candidate)?;
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        store
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("root")
            .unwrap()["provider"],
        "claude"
    );
    let mut oversized = (*old).clone();
    oversized.children[0].rows = vec![TimelineRow { seq:1, entry:serde_json::from_value(json!({"timestamp":TIME,"provider":"claude","item":{"type":"assistant_message","text":"offline"}})).unwrap() }; MAX_ROWS+1];
    assert!(oversized.validate(PARENT).is_err());
    assert_eq!(store.control(PARENT).await.unwrap(), control);
}
