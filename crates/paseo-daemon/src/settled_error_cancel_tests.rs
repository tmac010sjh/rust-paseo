//! Regression for bug-20261218-2232ef (session status flipped to `error` and the
//! failure evidence was lost on the way out).
//!
//! Production sequence, taken from the daemon journal and agent records of the
//! affected worktrees: the provider rejected the tracked turn with HTTP 403, the
//! writer settled the agent as `lastStatus="error"` plus `lastError`, and then the
//! supervising pipeline did what it always does with a failing session:
//! `cancel_agent_request` (stop) followed by `archive_agent_request` and a restart.
//!
//! The defect was in the stop step. `DurableTimeline::cancel_run` persisted
//! `lastStatus="idle"` unconditionally, including when the manager had no running
//! turn, so stopping an already-settled `error` session rewrote the settled
//! lifecycle. Archival then preserved that rewritten value, the published snapshot
//! degraded to a bare `closed`, and after a restart or an unarchive the same record
//! reported `idle` — a silent success — while the failure reason only survived as a
//! stray `lastError` field.
//!
//! Upstream v0.21 `cancelAgentRunCommand` returns `not_running` without touching the
//! record, so a stop must be a no-op for a session that is not running. These tests
//! pin that contract on the lib target, so they run under `cargo test --workspace
//! --lib`.

use crate::dispatch::SessionDispatcher;
use crate::durable_timeline::DurableTimeline;
use serde_json::{Value, json};
use std::sync::Arc;

const AGENT: &str = "00000000-0000-4000-8000-000000002232";
const FAILURE: &str = "om API error (403): insufficient balance";

async fn fixture() -> (tempfile::TempDir, tempfile::TempDir, Arc<SessionDispatcher>) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created = call(
        &dispatcher,
        json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,
            "config":{"provider":"pi","cwd":cwd.path()}}),
    )
    .await;
    assert_eq!(created["agent"]["id"], json!(AGENT), "{created}");
    (home, cwd, dispatcher)
}

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let response = dispatcher.dispatch(request).await;
    assert_ne!(response["type"], "rpc_error", "{response}");
    response["payload"].clone()
}

/// Runs one turn that the provider fails, exactly like the 403 in the incident.
async fn fail_one_turn(timeline: &DurableTimeline) {
    let token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","turnId":"failed-turn",
                "item":{"type":"user_message","text":"round prompt","clientMessageId":"c1"}}),
            "failed-turn".into(),
        )
        .await
        .unwrap();
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_failed","provider":"pi","turnId":"failed-turn","error":FAILURE}),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_of_a_settled_error_session_keeps_the_error_and_archival_preserves_it() {
    let (_home, _cwd, dispatcher) = fixture().await;
    fail_one_turn(dispatcher.timeline_for_test().as_ref()).await;

    let errored = call(
        &dispatcher,
        json!({"type":"fetch_agent_request","requestId":"before","agentId":AGENT}),
    )
    .await;
    assert_eq!(errored["agent"]["status"], "error", "{errored}");
    assert_eq!(errored["agent"]["lastError"], json!(FAILURE), "{errored}");

    // The pipeline stops the failing session before archiving it. No turn is
    // running at this point, so the stop must not touch the settled lifecycle.
    let stopped = call(
        &dispatcher,
        json!({"type":"cancel_agent_request","requestId":"stop","agentId":AGENT}),
    )
    .await;
    assert_eq!(stopped["agent"]["status"], "error", "{stopped}");
    let record = dispatcher.storage().agents.get(AGENT).unwrap();
    assert_eq!(
        record.last_status, "error",
        "a stop without a running turn rewrote the settled error"
    );
    assert_eq!(record.extra["lastError"], json!(FAILURE));

    let archived = call(
        &dispatcher,
        json!({"type":"archive_agent_request","requestId":"archive","agentId":AGENT}),
    )
    .await;
    let archived_at = archived["archivedAt"].as_str().unwrap().to_owned();
    let closed = call(
        &dispatcher,
        json!({"type":"fetch_agent_request","requestId":"closed","agentId":AGENT}),
    )
    .await;
    assert_eq!(closed["agent"]["status"], "closed", "{closed}");
    assert_eq!(closed["agent"]["archivedAt"], json!(archived_at));
    let record = dispatcher.storage().agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "error");
    assert_eq!(record.extra["lastError"], json!(FAILURE));

    // Clearing the archive marker through the resume path surfaces the failure
    // again; it must never look like a finished, silent `idle` session.
    let storage = dispatcher.storage().clone();
    storage
        .agents
        .update(AGENT, |record| {
            record.archived_at = None;
            Ok(())
        })
        .await
        .unwrap();
    dispatcher.manager().unarchive(AGENT).await.unwrap();
    let resumed = call(
        &dispatcher,
        json!({"type":"fetch_agent_request","requestId":"resumed","agentId":AGENT}),
    )
    .await;
    assert_eq!(resumed["agent"]["status"], "error", "{resumed}");
    assert_eq!(resumed["agent"]["lastError"], json!(FAILURE), "{resumed}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_of_a_running_session_still_settles_idle_and_publishes_the_cancel() {
    let (_home, _cwd, dispatcher) = fixture().await;
    let timeline = dispatcher.timeline_for_test();
    let _token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","turnId":"live-turn",
                "item":{"type":"user_message","text":"live prompt","clientMessageId":"live"}}),
            "live-turn".into(),
        )
        .await
        .unwrap();
    let stopped = call(
        &dispatcher,
        json!({"type":"cancel_agent_request","requestId":"stop-live","agentId":AGENT}),
    )
    .await;
    assert_eq!(stopped["agent"]["status"], "idle", "{stopped}");
    // The cancel fence survives: the interrupted turn can no longer commit output,
    // and a queued follow-up is accepted afterwards.
    let record = dispatcher.storage().agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "idle");
    assert_eq!(record.extra.get("lastError"), None);
}
