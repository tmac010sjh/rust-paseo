use super::*;
use crate::{agent_attention::Mutation, session_context::SessionContext, transport::SessionOutput};

#[tokio::test]
async fn untracked_attention_clear_has_no_success_reply_and_invalid_batches_still_fail() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let create = json!({"type":"agent.create.request", "requestId":"create",
        "config":{"provider":"pi","cwd":home.path()}});
    let created = d.dispatch(create).await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    let clear = json!({"type":"clear_agent_attention","agentId":id});
    let invalid = json!({"type":"clear_agent_attention","agentId":[id,"missing"]});
    let expected = json!({"type":"rpc_error","payload":{"requestId":"invalid-request","requestType":"clear_agent_attention","code":"NOT_FOUND","error":"Agent not found"}});
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, true);
    assert!(
        d.timeline
            .attention(id, Mutation::MarkUnread)
            .await
            .unwrap()
    );
    assert_eq!(
        d.dispatch_session(invalid.clone(), &ctx).await,
        Some(expected.clone())
    );
    assert_eq!(
        d.storage().agents.get(id).unwrap().extra["requiresAttention"],
        true
    );
    assert_eq!(d.dispatch_session(clear.clone(), &ctx).await, None);
    assert_eq!(
        d.storage().agents.get(id).unwrap().extra["requiresAttention"],
        false
    );
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert!(
        d.timeline
            .attention(id, Mutation::MarkUnread)
            .await
            .unwrap()
    );
    assert_eq!(d.dispatch(invalid).await, expected);
    assert_eq!(
        d.storage().agents.get(id).unwrap().extra["requiresAttention"],
        true
    );
    assert_eq!(d.dispatch(clear).await, Value::Null);
    let answer = d
        .dispatch(json!({"type":"fetch_agent_request","requestId":"read","agentId":id}))
        .await;
    assert_eq!(answer["payload"]["agent"]["requiresAttention"], false);
    ctx.shutdown();
    d.shutdown().await;
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let record = reopened.storage().agents.get(id).unwrap();
    assert_eq!(record.extra["requiresAttention"], false);
    assert_eq!(record.extra["attentionReason"], Value::Null);
    reopened.shutdown().await;
}

#[tokio::test]
async fn untracked_clear_reports_real_write_failure_and_a_retry_clears_exactly_once() {
    use crate::agent_attention::mutate;
    use std::fs;
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(
        !mutate(&d.storage().snapshot(), "missing", Mutation::Clear)
            .await
            .unwrap()
    );
    let missing = mutate(&d.storage().snapshot(), "missing", Mutation::MarkUnread)
        .await
        .unwrap_err();
    assert_eq!(
        (missing.code, missing.message.as_ref()),
        ("NOT_FOUND", "Agent not found")
    );
    let created = d
        .dispatch(json!({"type":"agent.create.request", "requestId":"create",
        "config":{"provider":"pi","cwd":home.path()}}))
        .await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    assert!(
        d.timeline
            .attention(id, Mutation::MarkUnread)
            .await
            .unwrap()
    );
    let before = d.storage().agents.get(id).unwrap();
    let path = home
        .path()
        .join("agents")
        .join(paseo_storage::AgentRecord::project_directory(&before.cwd))
        .join(format!("{id}.json"));
    let saved = home.path().join("prior");
    let bytes = fs::read(&path).unwrap();
    fs::rename(&path, &saved).unwrap();
    fs::create_dir(&path).unwrap();
    let request = json!({"type":"clear_agent_attention", "agentId":id});
    let failure = d.dispatch(request.clone()).await;
    assert_eq!(
        failure,
        json!({"type":"rpc_error","payload":{"requestType":"clear_agent_attention",
        "requestId":"invalid-request","code":"INTERNAL_ERROR","error":"Persistent storage operation failed"}})
    );
    assert_eq!(d.storage().agents.get(id).unwrap(), before);
    assert_eq!(fs::read(&saved).unwrap(), bytes);
    fs::remove_dir(&path).unwrap();
    fs::rename(saved, &path).unwrap();
    assert_eq!(d.dispatch(request.clone()).await, Value::Null);
    let cleared = d.storage().agents.get(id).unwrap();
    assert_eq!(cleared.extra["requiresAttention"], false);
    assert_eq!(cleared.extra["attentionTimestamp"], Value::Null);
    assert!(cleared.updated_at > before.updated_at);
    let after = fs::read(&path).unwrap();
    assert_ne!(after, bytes);
    assert_eq!(d.dispatch(request).await, Value::Null);
    assert_eq!(d.storage().agents.get(id).unwrap(), cleared);
    assert_eq!(fs::read(&path).unwrap(), after);
    d.shutdown().await;
    drop(d);
    let disk = paseo_storage::Storage::open(home.path()).await.unwrap();
    assert_eq!(disk.agents.get(id).unwrap(), cleared);
}

#[path = "attention_recheck_tests.rs"]
mod attention_recheck_tests;
