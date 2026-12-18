//! Regression for bug-20261216-808732 (session reported `closed`).
//!
//! Production sequence: the provider rejected the tracked primary turn with HTTP 403,
//! the agent settled as `error`, and an out-of-band GC archived the record before the
//! worker consumed that status. The published lifecycle therefore became `closed`.
//!
//! The archival is owned outside this daemon and is fixed there. What this test pins is
//! the daemon-side contract that must hold regardless: closing a settled-error session
//! never rewrites the settled error, keeps it across a daemon restart, and reports it
//! again once the archive marker is cleared.

use crate::dispatch::SessionDispatcher;
use serde_json::{Value, json};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let response = dispatcher.dispatch(request).await;
    assert_ne!(response["type"], "rpc_error", "{response}");
    response["payload"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archived_error_agent_reports_closed_and_retains_settled_error() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = call(
        &dispatcher,
        json!({"type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()},"title":"Archive Fixture"}),
    )
    .await["workspace"]
        .clone();
    let created = call(
        &dispatcher,
        json!({"type":"agent.create.request","requestId":"create",
            "workspaceId":workspace["id"],
            "config":{"provider":"claude","cwd":cwd.path(),"title":"[并行开发] worker"}}),
    )
    .await;
    let id = created["agent"]["id"].as_str().unwrap().to_owned();

    // The model endpoint rejected the turn before any assistant output existed.
    dispatcher
        .storage()
        .agents
        .update(&id, |record| {
            record.last_status = "error".into();
            record.updated_at = "2026-12-17T10:21:07.295Z".into();
            Ok(())
        })
        .await
        .unwrap();
    let errored = call(
        &dispatcher,
        json!({"type":"fetch_agent_request","requestId":"before","agentId":id}),
    )
    .await;
    assert_eq!(errored["agent"]["status"], "error", "{errored}");

    // The GC archives the tracked primary while its error is still unread.
    let archived = call(
        &dispatcher,
        json!({"type":"archive_agent_request","requestId":"gc","agentId":id}),
    )
    .await;
    let archived_at = archived["archivedAt"].as_str().unwrap().to_owned();

    let closed = call(
        &dispatcher,
        json!({"type":"fetch_agent_request","requestId":"after","agentId":id}),
    )
    .await;
    assert_eq!(closed["agent"]["status"], "closed", "{closed}");
    assert_eq!(closed["agent"]["archivedAt"], json!(archived_at));

    // Closing the session publishes `closed`; it must not erase the settled error.
    let record = dispatcher.storage().agents.get(&id).unwrap();
    assert_eq!(record.last_status, "error");
    assert_eq!(record.archived_at.as_deref(), Some(archived_at.as_str()));

    dispatcher.shutdown().await;
    drop(dispatcher);

    // A restart reloads the same archived record with its rejection reason intact.
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let persisted = call(
        &reopened,
        json!({"type":"fetch_agent_request","requestId":"reopen","agentId":id}),
    )
    .await;
    assert_eq!(persisted["agent"]["status"], "closed", "{persisted}");
    assert_eq!(
        reopened.storage().agents.get(&id).unwrap().last_status,
        "error"
    );

    // Restoring the record (as resume does) surfaces the original failure instead of a
    // silent `idle`, so an archived rejection stays diagnosable after cleanup.
    reopened
        .storage()
        .agents
        .update(&id, |record| {
            record.archived_at = None;
            if record.last_status == "closed" {
                record.last_status = "idle".into();
            }
            Ok(())
        })
        .await
        .unwrap();
    reopened.manager().unarchive(&id).await.unwrap();
    let restored = call(
        &reopened,
        json!({"type":"fetch_agent_request","requestId":"restore","agentId":id}),
    )
    .await;
    assert_eq!(restored["agent"]["status"], "error", "{restored}");
    reopened.shutdown().await;
}
