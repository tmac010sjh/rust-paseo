//! Public v0.21 attention mutations with isolated persistent data, no providers.
use paseo_daemon::dispatch::SessionDispatcher;
use serde_json::{Value, json};
use std::sync::Arc;

struct Fixture {
    home: tempfile::TempDir,
    _cwd: tempfile::TempDir,
    dispatcher: Arc<SessionDispatcher>,
    workspace: String,
    sibling: String,
    agents: Vec<(String, String)>,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let created = dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":cwd.path()}})).await;
        let workspace = created["payload"]["workspace"]["id"]
            .as_str()
            .unwrap()
            .to_owned();
        // Same cwd, different owner: no attention mutation may use path identity.
        let sibling = uuid::Uuid::new_v4().to_string();
        let mut record = (*dispatcher.storage().workspaces.get(&workspace).unwrap()).clone();
        record["workspaceId"] = json!(sibling);
        dispatcher
            .storage()
            .workspaces
            .upsert(record)
            .await
            .unwrap();
        let mut agents = Vec::<(String, String)>::new();
        for name in [
            "root",
            "child",
            "background",
            "archived",
            "permission",
            "internal",
            "sibling",
        ] {
            let mut request = json!({"type":"agent.create.request","requestId":"create","workspaceId":if name == "sibling"{&sibling}else{&workspace},"config":{"provider":"claude","cwd":cwd.path(),"title":name}});
            if name == "child" {
                request["labels"] = json!({"paseo.parent-agent-id":agents[0].1});
            }
            if name == "background" {
                request["background"] = json!(true);
            }
            if name == "internal" {
                request["internal"] = json!(true);
            }
            let response = dispatcher.dispatch(request).await;
            assert_eq!(response["type"], "agent.create.response", "{response}");
            let id = response["payload"]["agent"]["id"]
                .as_str()
                .unwrap()
                .to_owned();
            dispatcher
                .storage()
                .agents
                .update(&id, move |record| {
                    record.extra.insert("requiresAttention".into(), json!(true));
                    record.extra.insert(
                        "attentionReason".into(),
                        json!(if name == "permission" {
                            "permission"
                        } else {
                            "finished"
                        }),
                    );
                    record.extra.insert(
                        "attentionTimestamp".into(),
                        json!("2026-01-01T00:00:00.000Z"),
                    );
                    if name == "child" {
                        record.updated_at = "2099-01-01T00:00:00.000Z".into();
                    }
                    Ok(())
                })
                .await
                .unwrap();
            if name == "archived" {
                let response = dispatcher
                    .dispatch(
                        json!({"type":"archive_agent_request","requestId":"archive","agentId":id}),
                    )
                    .await;
                assert_eq!(response["type"], "agent_archived", "{response}");
            }
            agents.push((name.to_owned(), id));
        }
        Self {
            home,
            _cwd: cwd,
            dispatcher,
            workspace,
            sibling,
            agents,
        }
    }
    fn id(&self, name: &str) -> &str {
        &self.agents.iter().find(|a| a.0 == name).unwrap().1
    }
    fn unread(&self, name: &str) -> bool {
        self.dispatcher
            .storage()
            .agents
            .get(self.id(name))
            .unwrap()
            .extra
            .get("requiresAttention")
            == Some(&json!(true))
    }
    async fn call(&self, request: Value) -> Value {
        let response = self.dispatcher.dispatch(request).await;
        assert_ne!(response["type"], "rpc_error", "{response}");
        serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone()).unwrap();
        response["payload"].clone()
    }
}

#[tokio::test]
async fn workspace_clear_is_identity_scoped_and_preserves_permission_archived_internal() {
    let f = Fixture::new().await;
    let before = f.dispatcher.storage().agents.get(f.id("archived")).unwrap();
    let response = f.call(json!({"type":"workspace.clear_attention.request","requestId":"clear","workspaceId":f.workspace})).await;
    assert_eq!(response["success"], true, "{response}");
    let mut cleared = response["clearedAgentIds"].as_array().unwrap().clone();
    cleared.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    let mut expected = vec![
        json!(f.id("root")),
        json!(f.id("child")),
        json!(f.id("background")),
    ];
    expected.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(cleared, expected);
    for name in ["root", "child", "background"] {
        assert!(!f.unread(name), "{name}");
    }
    for name in ["permission", "internal", "sibling"] {
        assert!(f.unread(name), "{name}");
    }
    assert!(!f.unread("archived"));
    assert_eq!(
        f.dispatcher.storage().agents.get(f.id("archived")).unwrap(),
        before
    );
    assert_ne!(f.workspace, f.sibling);
    let workspace = f
        .call(json!({"type":"fetch_workspace_request","requestId":"get","workspaceId":f.workspace}))
        .await;
    assert_eq!(workspace["workspace"]["status"], "needs_input");
    let restarted = SessionDispatcher::open(f.home.path()).await.unwrap();
    for (name, id) in &f.agents {
        let agent = restarted
            .dispatch(json!({"type":"fetch_agent_request","requestId":"read","agentId":id}))
            .await;
        assert_eq!(
            agent["payload"]["agent"]["requiresAttention"] == true,
            f.unread(name),
            "{name}"
        );
    }
}

#[tokio::test]
async fn archive_clears_attention_retains_settled_error_and_never_regresses_updated_at() {
    let f = Fixture::new().await;
    let id = f.id("permission");
    f.dispatcher
        .storage()
        .agents
        .update(id, |record| {
            record.last_status = "error".into();
            record.updated_at = "2099-01-01T00:00:00.000Z".into();
            record
                .extra
                .insert("attentionReason".into(), json!("error"));
            Ok(())
        })
        .await
        .unwrap();
    let request = json!({"type":"archive_agent_request","requestId":"archive","agentId":id});
    let archived = f.call(request.clone()).await;
    let record = f.dispatcher.storage().agents.get(id).unwrap();
    assert_eq!(record.last_status, "error");
    assert_eq!(record.updated_at, "2099-01-01T00:00:00.000Z");
    assert_eq!(record.extra["requiresAttention"], false);
    assert!(record.extra["attentionReason"].is_null());
    assert!(record.extra["attentionTimestamp"].is_null());
    assert_eq!(f.call(request).await, archived);
    assert_eq!(f.dispatcher.storage().agents.get(id).unwrap(), record);
}

#[tokio::test]
async fn mark_unread_selects_read_settled_root_and_batch_clear_validates_first() {
    let f = Fixture::new().await;
    f.call(json!({"type":"workspace.clear_attention.request","requestId":"clear","workspaceId":f.workspace})).await;
    // The child has a future updatedAt, but only a root may represent unread workspace attention.
    let marked=f.call(json!({"type":"workspace.mark_unread.request","requestId":"mark","workspaceId":f.workspace})).await;
    assert_eq!(marked["success"], true, "{marked}");
    assert_eq!(marked["markedAgentId"], f.id("root"));
    assert!(f.unread("root"));
    assert!(!f.unread("child"));
    let repeated=f.call(json!({"type":"workspace.mark_unread.request","requestId":"repeat","workspaceId":f.workspace})).await;
    assert_eq!(repeated["success"], false);
    assert!(repeated["markedAgentId"].is_null());
    let invalid=f.dispatcher.dispatch(json!({"type":"clear_agent_attention","requestId":"bad-batch","agentId":[f.id("root"),"missing"]})).await;
    assert_eq!(invalid["payload"]["code"], "NOT_FOUND");
    assert!(f.unread("root"));
    let before = f.dispatcher.storage().agents.get(f.id("root")).unwrap();
    f.call(json!({"type":"clear_agent_attention","requestId":"batch","agentId":[f.id("root"),f.id("sibling")]})).await;
    assert!(!f.unread("root"));
    assert!(!f.unread("sibling"));
    let after = f.dispatcher.storage().agents.get(f.id("root")).unwrap();
    assert!(after.updated_at > before.updated_at);
    f.call(json!({"type":"clear_agent_attention","requestId":"again","agentId":f.id("root")}))
        .await;
    assert_eq!(
        f.dispatcher.storage().agents.get(f.id("root")).unwrap(),
        after
    );
    let mixed=f.call(json!({"type":"workspace.clear_attention.request","requestId":"mixed","workspaceId":[f.workspace,"missing"]})).await;
    assert_eq!(mixed["success"], false);
    assert_eq!(mixed["results"][0]["success"], true);
    assert_eq!(mixed["results"][1]["success"], false);
}
