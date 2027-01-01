//! Single parent writer ownership for persisted provider subevents.
use super::*;
use crate::dispatch::SessionDispatcher;
use std::time::Duration;

const PARENT: &str = "00000000-0000-4000-8000-000000000123";
const TIME: &str = "2026-01-01T00:00:00.000Z";
async fn fixture() -> (tempfile::TempDir, DurableTimeline, RunToken) {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created=dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":PARENT,"config":{"provider":"claude","cwd":home.path()}})).await;
    assert_eq!(created["payload"]["error"], Value::Null);
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    let token=timeline.begin_run(PARENT,json!({"type":"timeline","provider":"claude","turnId":"turn","item":{"type":"user_message","messageId":"target","text":"offline"}}),"input".into()).await.unwrap();
    (home, timeline, token)
}
fn declare(id: &str) -> Value {
    json!({"type":"upsert","id":id,"toolCallId":"spawn","status":"running","timestamp":TIME})
}
#[tokio::test]
async fn child_writer_commits_before_push_without_consuming_parent_sequence_and_fences_stale_runs()
{
    let (_home, timeline, old) = fixture().await;
    let mut events = timeline.child_events();
    let before = timeline.storage.timelines.snapshot(PARENT).await.unwrap();
    timeline
        .publish_child(PARENT, old, "claude", declare("child"))
        .await
        .unwrap();
    let upsert = events.recv().await.unwrap();
    assert_eq!(upsert["payload"]["kind"], "upsert");
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("child")
            .is_some()
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(PARENT)
            .await
            .unwrap()
            .head,
        before.head
    );
    assert_eq!(timeline.child_activity().await.unwrap().len(), 1);
    assert!(
        timeline
            .publish_child(PARENT, old, "codex", declare("wrong-provider"))
            .await
            .is_err()
    );
    assert!(events.try_recv().is_err());
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("wrong-provider")
            .is_none()
    );
    let item = json!({"type":"timeline","id":"child","timestamp":TIME,"item":{"type":"assistant_message","text":"private child"}});
    timeline
        .publish_child(PARENT, old, "claude", item)
        .await
        .unwrap();
    let row = events.recv().await.unwrap();
    assert_eq!(row["payload"]["seq"], 1);
    let _: paseo_protocol::ProviderSubagentUpdate = serde_json::from_value((*row).clone()).unwrap();
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(PARENT)
            .await
            .unwrap()
            .head,
        before.head
    );
    let restarted = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    assert!(restarted.child_activity().await.unwrap().is_empty());
    assert_eq!(
        restarted
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("child")
            .unwrap()["status"],
        "running"
    );
    timeline.cancel_run(PARENT).await.unwrap();
    assert!(timeline.child_activity().await.unwrap().is_empty());
    let new=timeline.begin_run(PARENT,json!({"type":"timeline","provider":"claude","turnId":"new","item":{"type":"user_message","text":"next"}}),"next".into()).await.unwrap();
    assert_eq!(
        timeline
            .publish_child(PARENT, old, "claude", declare("late"))
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    assert!(events.try_recv().is_err());
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("late")
            .is_none()
    );
    timeline
        .publish_child(PARENT, new, "claude", declare("current"))
        .await
        .unwrap();
    events.recv().await.unwrap();
    timeline
        .finish_run(
            PARENT,
            new,
            json!({"type":"turn_completed","provider":"claude"}),
        )
        .await
        .unwrap();
    assert!(timeline.child_activity().await.unwrap().is_empty());
}
#[tokio::test]
async fn invalid_child_write_never_pushes_and_dropped_reply_still_commits() {
    let (_home, timeline, token) = fixture().await;
    let mut events = timeline.child_events();
    assert!(
        timeline
            .publish_child(
                PARENT,
                token,
                "claude",
                json!({"type":"timeline","id":"bad","item":{"type":"invalid"}})
            )
            .await
            .is_err()
    );
    assert!(events.try_recv().is_err());
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("bad")
            .is_none()
    );
    let cell = timeline.cell_for(PARENT, true).await.unwrap();
    let (tx, rx) = oneshot::channel();
    cell.send(Command::Child(
        token,
        "claude".into(),
        declare("accepted"),
        tx,
    ))
    .await
    .unwrap();
    drop(rx);
    timeline.request(PARENT, Command::Snapshot).await.unwrap();
    assert_eq!(
        events.recv().await.unwrap()["payload"]["subagent"]["id"],
        "accepted"
    );
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("accepted")
            .is_some()
    );
    // Ordinary file replacement is reversible and affects only this temp home.
    let path = timeline.storage.home.path().join("timelines");
    let saved = path.with_extension("child-test-saved");
    tokio::fs::rename(&path, &saved).await.unwrap();
    tokio::fs::write(&path, b"block child directory")
        .await
        .unwrap();
    assert!(
        timeline
            .publish_child(PARENT, token, "claude", declare("failed"))
            .await
            .is_err()
    );
    assert!(events.try_recv().is_err());
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::rename(&saved, &path).await.unwrap();
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("failed")
            .is_none()
    );
    timeline
        .publish_child(PARENT, token, "claude", declare("retry"))
        .await
        .unwrap();
    assert_eq!(
        events.recv().await.unwrap()["payload"]["subagent"]["id"],
        "retry"
    );
}
#[tokio::test]
async fn pending_history_and_invalid_child_events_do_not_commit_or_push_and_internal_parents_stay_private()
 {
    let (_home, timeline, token) = fixture().await;
    let mut events = timeline.child_events();
    // An oversized sub-agent payload is truncated and admitted, never refused:
    // refusing it used to kill the whole parent turn (bug-20261216-6fab6f).
    let mut too_large = declare("oversized");
    too_large["description"] = json!("x".repeat(CHILD_EVENT_BYTES + 1024));
    timeline
        .publish_child(PARENT, token, "claude", too_large)
        .await
        .expect("oversized child event is truncated, not refused");
    let upsert = events.recv().await.unwrap();
    let description = upsert["payload"]["subagent"]["description"]
        .as_str()
        .expect("descriptor keeps a string description");
    assert!(description.ends_with("[truncated by rust-paseo]"));
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("oversized")
            .is_some()
    );
    // Genuinely invalid events still never commit and never fan out.
    assert_eq!(
        timeline
            .publish_child(
                PARENT,
                token,
                "claude",
                json!({"type":"nonsense","id":"bad"})
            )
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
    assert!(events.try_recv().is_err());
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("bad")
            .is_none()
    );

    // Exercise the same state guard after loading committed pending operations.
    // The public lifecycle cancels the old run before reserving these operations;
    // here the still-valid token isolates the history guard from STALE_RUN.
    timeline
        .storage
        .timelines
        .begin_rewind(PARENT, "pending", "target")
        .await
        .unwrap();
    let blocked = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    assert_eq!(
        blocked
            .publish_child(PARENT, token, "claude", declare("pending-rewind"))
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    timeline
        .storage
        .timelines
        .abandon_rewind(PARENT, "pending")
        .await
        .unwrap();
    let input: paseo_storage::ProviderSwitchInput = serde_json::from_value(json!({
        "messageId":"switch", "fromProvider":"claude", "fromPersistence":null,
        "fromModel":null,"toProvider":"codex", "toConfig":{"provider":"codex","cwd":"/tmp"},
        "targetPersistence":null,"context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}
    })).unwrap();
    timeline
        .storage
        .timelines
        .begin_provider_switch(PARENT, "pending-switch", input)
        .await
        .unwrap();
    let blocked = DurableTimeline::new(timeline.storage.clone(), timeline.manager.clone());
    assert_eq!(
        blocked
            .publish_child(PARENT, token, "claude", declare("pending-switch"))
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    timeline
        .storage
        .timelines
        .abandon_provider_switch(PARENT, "pending-switch")
        .await
        .unwrap();
    assert!(events.try_recv().is_err());
    // Only the admitted oversized child remains; pending history operations
    // still block new writes entirely.
    let held = timeline
        .storage
        .timelines
        .children_snapshot(PARENT)
        .await
        .unwrap();
    assert_eq!(held.list().len(), 1);
    assert!(held.get("pending-switch").is_none());

    timeline
        .storage
        .agents
        .update(PARENT, |record| {
            record.extra.insert("internal".into(), json!(true));
            Ok(())
        })
        .await
        .unwrap();
    timeline
        .publish_child(PARENT, token, "claude", declare("private"))
        .await
        .unwrap();
    assert!(events.try_recv().is_err());
    assert!(
        timeline
            .storage
            .timelines
            .children_snapshot(PARENT)
            .await
            .unwrap()
            .get("private")
            .is_some()
    );
    timeline.cancel_run(PARENT).await.unwrap();
    timeline.manager.archive(PARENT).await.unwrap();
    assert!(
        timeline
            .publish_child(PARENT, token, "claude", declare("after-archive"))
            .await
            .is_err()
    );
    assert!(events.try_recv().is_err());
    assert!(timeline.child_activity().await.unwrap().is_empty());
}

#[tokio::test]
async fn committed_retirement_pushes_ordered_child_removes_and_rejects_resurrection() {
    let (_home, timeline, token) = fixture().await;
    let mut events = timeline.child_events();
    timeline.publish_run(PARENT,token,json!({"type":"timeline","provider":"claude","turnId":"turn","item":{"type":"tool_call","callId":"spawn","name":"Task","status":"running","error":null,"detail":{"type":"unknown","input":null,"output":null}}})).await.unwrap();
    timeline
        .publish_child(PARENT, token, "claude", declare("child"))
        .await
        .unwrap();
    events.recv().await.unwrap();
    let mut grandchild = declare("grandchild");
    grandchild["parentSubagentId"] = json!("child");
    grandchild["toolCallId"] = json!("nested");
    timeline
        .publish_child(PARENT, token, "claude", grandchild)
        .await
        .unwrap();
    events.recv().await.unwrap();
    timeline.cancel_run(PARENT).await.unwrap();
    use super::retirement::RewindCommand;
    timeline
        .request(PARENT, |tx| {
            Command::Rewind(
                RewindCommand::Begin {
                    intent_id: "rewind".into(),
                    message_id: "target".into(),
                },
                tx,
            )
        })
        .await
        .unwrap();
    timeline
        .request(PARENT, |tx| {
            Command::Rewind(
                RewindCommand::Cut {
                    intent_id: "rewind".into(),
                    cut: paseo_storage::TimelineRewindCut::AtTarget {},
                },
                tx,
            )
        })
        .await
        .unwrap();
    timeline
        .request(PARENT, |tx| {
            Command::Rewind(RewindCommand::Complete("rewind".into()), tx)
        })
        .await
        .unwrap();
    for id in ["child", "grandchild"] {
        let remove = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            remove["payload"],
            json!({"kind":"remove","parentAgentId":PARENT,"subagentId":id})
        );
    }
    assert!(events.try_recv().is_err());
    let new=timeline.begin_run(PARENT,json!({"type":"timeline","provider":"claude","turnId":"after","item":{"type":"user_message","text":"after rewind"}}),"after".into()).await.unwrap();
    assert!(
        !timeline
            .publish_child(PARENT, new, "claude", declare("child"))
            .await
            .unwrap()
    );
    assert!(events.try_recv().is_err());
    assert!(timeline.child_activity().await.unwrap().is_empty());
}

#[tokio::test]
async fn child_terminal_and_remove_updates_release_activity_even_across_resubscription() {
    let (_home, timeline, token) = fixture().await;
    let before = timeline
        .storage
        .timelines
        .snapshot(PARENT)
        .await
        .unwrap()
        .head;
    timeline
        .publish_child(PARENT, token, "claude", declare("active"))
        .await
        .unwrap();
    assert_eq!(timeline.child_activity().await.unwrap().len(), 1);
    let mut events = timeline.child_events();
    for child in ["active", "already-done"] {
        let mut done = declare(child);
        done["status"] = json!("completed");
        timeline
            .publish_child(PARENT, token, "claude", done)
            .await
            .unwrap();
        let event = events.try_recv().unwrap();
        assert_eq!(event["payload"]["kind"], "upsert");
        assert_eq!(event["payload"]["subagent"]["status"], "completed");
        assert!(timeline.child_activity().await.unwrap().is_empty());
    }
    timeline
        .publish_child(PARENT, token, "claude", declare("third"))
        .await
        .unwrap();
    assert_eq!(events.try_recv().unwrap()["payload"]["kind"], "upsert");
    assert_eq!(timeline.child_activity().await.unwrap().len(), 1);
    timeline
        .publish_child(
            PARENT,
            token,
            "claude",
            json!({"type":"remove","id":"third"}),
        )
        .await
        .unwrap();
    assert_eq!(
        events.try_recv().unwrap()["payload"],
        json!({"kind":"remove","parentAgentId":PARENT,"subagentId":"third"})
    );
    assert!(timeline.child_activity().await.unwrap().is_empty());
    let error = timeline
        .fetch_child(&json!({"parentAgentId":PARENT,"subagentId":"third"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "NOT_FOUND");
    assert!(events.try_recv().is_err());
    assert_eq!(
        timeline
            .storage
            .timelines
            .snapshot(PARENT)
            .await
            .unwrap()
            .head,
        before
    );
    timeline.cancel_run(PARENT).await.unwrap();
    timeline.retire(PARENT).await;
}

#[path = "child_reload_tests.rs"]
mod child_reload_tests;

#[tokio::test]
async fn child_activity_overlaps_bounded_writer_barriers_and_preserves_order() {
    use children::{ACTIVITY_IN_FLIGHT, collect_activity};
    let (senders, mut queues): (Vec<_>, Vec<_>) =
        (0..=ACTIVITY_IN_FLIGHT).map(|_| mpsc::channel(1)).unzip();
    let mut activity = std::pin::pin!(collect_activity(senders.into_iter()));
    assert!(futures_util::poll!(&mut activity).is_pending());
    let mut replies = Vec::new();
    for queue in &mut queues[..ACTIVITY_IN_FLIGHT] {
        let Command::ChildActivity(reply) = queue.try_recv().unwrap() else {
            panic!("expected activity request");
        };
        replies.push(reply);
    }
    assert!(queues[ACTIVITY_IN_FLIGHT].is_empty());
    for (index, reply) in replies.into_iter().enumerate().rev() {
        assert!(reply.send(Ok(vec![json!(index)])).is_ok());
    }
    assert!(futures_util::poll!(&mut activity).is_pending());
    let Command::ChildActivity(last) = queues[ACTIVITY_IN_FLIGHT].try_recv().unwrap() else {
        panic!("last writer was skipped");
    };
    assert!(last.send(Ok(vec![json!(ACTIVITY_IN_FLIGHT)])).is_ok());
    let expected: Vec<_> = (0..=ACTIVITY_IN_FLIGHT).map(|index| json!(index)).collect();
    assert_eq!(activity.await.unwrap(), expected);
}

#[tokio::test]
async fn child_activity_propagates_writer_failure_and_cancels_other_receivers() {
    let (failed, mut first) = mpsc::channel(1);
    let (live, mut second) = mpsc::channel(1);
    let mut activity = Box::pin(children::collect_activity([failed, live].into_iter()));
    assert!(futures_util::poll!(&mut activity).is_pending());
    let Command::ChildActivity(reply) = first.try_recv().unwrap() else {
        panic!("expected first request");
    };
    let Command::ChildActivity(other) = second.try_recv().unwrap() else {
        panic!("expected concurrent request");
    };
    assert!(reply.send(Err(DispatchError::conflict("busy"))).is_ok());
    assert_eq!(activity.await.unwrap_err().message, "busy");
    assert!(other.is_closed());

    let (closed, reader) = mpsc::channel(1);
    drop(reader);
    assert!(
        children::collect_activity(std::iter::once(closed))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn child_activity_skips_unrelated_backlog_but_fences_the_first_queued_child() {
    let (_home, timeline, token) = fixture().await;
    let id = PARENT.to_owned();
    // Hold the queue in this task so no scheduler timing or disk latency is needed.
    let (tx, mut queue) = mpsc::channel(4);
    let real = timeline
        .cells
        .write(&id, |shard| {
            shard.get_mut(PARENT).unwrap().pin.replace(tx).unwrap()
        })
        .await;
    let (reply, _pending) = oneshot::channel();
    let writer = timeline.cell(PARENT).await.unwrap();
    writer.try_send(Command::Snapshot(reply)).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), timeline.child_activity())
            .await
            .expect("unrelated timeline blocked discovery")
            .unwrap()
            .is_empty()
    );
    assert_eq!(queue.len(), 1);
    let mut publish = Box::pin(timeline.publish_child(PARENT, token, "claude", declare("queued")));
    assert!(futures_util::poll!(&mut publish).is_pending());
    assert_eq!(queue.len(), 2);
    drop(publish);
    let mut activity = Box::pin(timeline.child_activity());
    assert!(futures_util::poll!(&mut activity).is_pending());
    assert_eq!(queue.len(), 3);
    // The real writer must observe the accepted event despite caller cancellation.
    for _ in 0..3 {
        real.send(queue.try_recv().unwrap()).await.unwrap();
    }
    assert_eq!(activity.await.unwrap()[0]["id"], "queued");
    timeline
        .cells
        .write(&id, |shard| shard.get_mut(PARENT).unwrap().pin = Some(real))
        .await;
    timeline.cancel_run(PARENT).await.unwrap();
    assert!(timeline.child_activity().await.unwrap().is_empty());
    timeline.retire(PARENT).await;
}

#[tokio::test]
async fn child_activity_does_not_hide_a_closed_writer_without_children() {
    let (_home, timeline, _token) = fixture().await;
    let (tx, rx) = mpsc::channel(1);
    drop(rx);
    let id = PARENT.to_owned();
    let real = timeline
        .cells
        .write(&id, |shard| {
            shard.get_mut(PARENT).unwrap().pin.replace(tx).unwrap()
        })
        .await;
    assert!(timeline.child_activity().await.is_err());
    timeline
        .cells
        .write(&id, |shard| shard.get_mut(PARENT).unwrap().pin = Some(real))
        .await;
    timeline.cancel_run(PARENT).await.unwrap();
    timeline.retire(PARENT).await;
}
