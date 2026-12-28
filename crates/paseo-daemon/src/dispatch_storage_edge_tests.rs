//! Admission and best-effort reads around real storage failures.
use super::*;
use crate::{session_context::SessionContext, transport::SessionOutput};

#[tokio::test]
async fn missing_worktree_arguments_do_not_allocate_or_create_a_receipt() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    for (mode, code, msg) in [
        (
            "branch-off",
            "INVALID_REQUEST",
            "Worktree creation requires a git repository",
        ),
        (
            "checkout-branch",
            "INVALID_REQUEST",
            "checkout requires refName or branchName",
        ),
    ] {
        let req = json!({"type":"agent.create.request","requestId":mode,"idempotencyKey":mode,
            "worktree":{"mode":mode},"config":{"provider":"pi","cwd":cwd.path()}});
        let err = d.create_agent(&req).await.unwrap_err();
        assert_eq!((err.code, err.message.as_ref()), (code, msg));
        assert!(
            d.storage()
                .creations
                .read("agent", mode)
                .await
                .unwrap()
                .is_none()
        );
        assert!(d.storage().agents.list_all().is_empty());
        assert!(d.storage().workspaces.list_active().is_empty());
        assert!(!home.path().join("worktrees").exists());
    }
    d.shutdown().await;
}

#[tokio::test]
async fn import_null_labels_and_unreadable_history_keep_identity_and_no_synthetic_answer() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let req = json!({"type":"import_agent_request","requestId":"import","providerId":"pi",
       "providerHandleId":"offline-session","cwd":cwd.path(),"labels":null});
    let response = d.import_agent(&req).await.unwrap();
    assert_eq!(response["payload"]["status"], "agent_resumed");
    let id = response["payload"]["agentId"].as_str().unwrap();
    let record = d.storage().agents.get(id).unwrap();
    assert!(record.labels.is_empty());
    let path = home.path().join("timelines").join(format!("{id}.jsonl"));
    std::fs::create_dir_all(&path).unwrap();
    assert!(d.storage().timelines.tail(id, 32).await.is_err());
    assert_eq!(d.last_assistant_message(id).await, Value::Null);
    assert_eq!(d.storage().agents.get(id).unwrap(), record);
    std::fs::remove_dir(path).unwrap();
    let event = json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"recovered"}});
    d.timeline.publish(id, event).await.unwrap();
    assert_eq!(d.last_assistant_message(id).await, "recovered");
    assert_eq!(d.storage().agents.list_all().len(), 1);
    d.shutdown().await;
}

#[tokio::test]
async fn malformed_request_ids_fail_before_listing_and_leave_the_session_usable() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let (out, mut rx) = SessionOutput::channel(2);
    let context = SessionContext::new(out, false);
    context.auth_method.set("local_credential").unwrap();
    for id in [String::new(), "x".repeat(513)] {
        let err = folder_routes::route(
            home.path(),
            Some(&context),
            json!({"type":"file_explorer_request",
            "requestId":id,"cwd":root.path(),"mode":"list"}),
        )
        .await
        .unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INVALID_REQUEST", "Invalid file explorer request ID")
        );
    }
    let ok = folder_routes::route(
        home.path(),
        Some(&context),
        json!({"type":"file_explorer_request",
        "requestId":"retry","cwd":root.path(),"mode":"list"}),
    )
    .await
    .unwrap();
    assert_eq!(ok["payload"]["requestId"], "retry");
    assert_eq!(ok["payload"]["error"], Value::Null);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    assert!(!*context.stopping.borrow());
    context.shutdown();
}
