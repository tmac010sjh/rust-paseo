use super::*;

#[tokio::test]
async fn optional_dispatch_fields_and_removed_rows_keep_public_boundaries() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();

    let empty_close = dispatcher
        .dispatch(json!({
            "type": "close_items_request",
            "requestId": "omitted-lists"
        }))
        .await;
    assert_eq!(
        empty_close,
        json!({
            "type": "close_items_response",
            "payload": {"requestId": "omitted-lists", "agents": [], "terminals": []}
        })
    );

    let missing_capture = dispatcher
        .dispatch(json!({
            "type": "capture_terminal_request",
            "requestId": "missing-terminal",
            "terminalId": "absent",
        }))
        .await;
    assert_eq!(
        missing_capture,
        json!({
            "type": "capture_terminal_response",
            "payload": {
                "terminalId": "absent",
                "requestId": "missing-terminal",
                "lines": [],
                "totalLines": 0
            }
        })
    );

    let invalid_labels = dispatcher
        .import_agent(&json!({
            "type": "import_agent_request",
            "requestId": "bad-labels",
            "providerId": "pi",
            "providerHandleId": "offline-session",
            "cwd": cwd.path(),
            "labels": []
        }))
        .await
        .unwrap();
    assert_eq!(
        invalid_labels,
        json!({
            "type": "status",
            "payload": {
                "status": "agent_create_failed",
                "requestId": "bad-labels",
                "error": "Invalid labels"
            }
        })
    );
    assert!(dispatcher.storage().agents.list_all().is_empty());

    let created = dispatcher
        .dispatch(json!({
            "type": "agent.create.request",
            "requestId": "create",
            "config": {"provider": "pi", "cwd": cwd.path()}
        }))
        .await;
    let agent_id = created["payload"]["agent"]["id"].as_str().unwrap();
    dispatcher.manager().remove(agent_id).await;
    let rows = dispatcher
        .dispatch(json!({
            "type": "fetch_agents_request",
            "requestId": "after-remove"
        }))
        .await;
    assert_eq!(rows["payload"]["entries"], json!([]));

    dispatcher.shutdown().await;
}
