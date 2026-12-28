use super::*;

#[tokio::test]
async fn provider_model_split_precedes_workspace_allocation() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    for name in ["/model", "claude/ ", " /model"] {
        let error = create_request(&d, json!({"provider":name,"cwd":cwd.path()}))
            .await
            .unwrap_err();
        assert_eq!(error.code, "INVALID_PROVIDER");
        assert_eq!(error.message, "Expected provider/model");
    }
    assert!(d.storage().workspaces.list_active().is_empty());
    let request = create_request(&d, json!({"provider":"pi/offline/model","cwd":cwd.path()}))
        .await
        .unwrap();
    assert_eq!(request["config"]["provider"], "pi");
    assert_eq!(request["config"]["model"], "offline/model");
    assert_eq!(d.storage().workspaces.list_active().len(), 1);
    let ws = request["workspaceId"].as_str().unwrap();
    d.storage()
        .workspaces
        .update(ws, |row| {
            row["archivedAt"] = json!(crate::dispatch::now());
            Ok(())
        })
        .await
        .unwrap();
    let error = create_request(&d, json!({"provider":"pi/offline","workspaceId":ws}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "WORKSPACE_NOT_FOUND");
    assert!(d.storage().agents.list_all().is_empty());
    d.shutdown().await;
}

#[test]
fn list_projection_excludes_ui_only_labels_and_empty_activity_is_explicit() {
    let mut agent = json!({"id":"a","provider":"pi","model":"selected","status":"idle","cwd":"dir",
        "updatedAt":"now","waitingOn":0,"requiresAttention":false,"labels":{"paseo.open-agent-tab.ui":"hidden","work":"visible"}});
    let mut expected = json!({"agentId":"a","title":"","status":"idle","cwd":"dir","provider":"pi/selected",
        "updatedAt":"now","labels":{"work":"visible"}});
    assert_eq!(list_item(&agent), expected);
    agent["labels"] = Value::Null;
    expected.as_object_mut().unwrap().remove("labels");
    assert_eq!(list_item(&agent), expected);
    let incomplete = json!({"item":{"type":"assistant_message"}});
    assert_eq!(
        activity_summary(&[incomplete], false),
        "Showing all 1 activity\n\nNo activity to display."
    );
    let rows = [
        json!({"item":{"type":"reasoning","text":" reason "}}),
        json!({"item":{"type":"error","message":"stopped"}}),
        json!({"item":{"type":"tool_call","name":"tool"}}),
    ];
    assert_eq!(
        activity_summary(&rows, true),
        "Showing latest 3 activities\n\n[Reasoning] reason\n[Error] stopped\n[Tool] tool"
    );
}
