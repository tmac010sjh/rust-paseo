//! PRD: docs/prd/rp-4a-node-client-compat-e2e.md §19.
//! SDK-selected creation routes, persisted receipts and truthful workspace features.
use paseo_daemon::dispatch::SessionDispatcher;
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let result = dispatcher.dispatch(request).await;
    serde_json::from_value::<DaemonSessionMessage>(result.clone()).unwrap();
    assert_ne!(result["type"], "rpc_error", "{result}");
    result
}

#[tokio::test]
async fn sdk_creation_routes_and_receipts_survive_restart_without_duplicate_agents() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let features = d.initial_state()["payload"]["features"].clone();
    assert_eq!(features["creationLifecycle"], true);
    assert_eq!(features["workspaceMultiplicity"], true);
    let workspace = call(&d, json!({"type":"workspace.create.request","requestId":"ws", "idempotencyKey":"ws-key", "source":{"kind":"directory","path":cwd.path()}})).await;
    assert_eq!(workspace["payload"]["creation"]["phase"], "completed");
    let listed = call(
        &d,
        json!({"type":"fetch_workspaces_request","requestId":"list"}),
    )
    .await;
    assert_eq!(listed["payload"]["entries"].as_array().unwrap().len(), 1);
    let mut request = json!({"type":"agent.create.request","requestId":"create","idempotencyKey":"agent-key","workspaceId":workspace["payload"]["workspace"]["id"], "config":{"provider":"claude","cwd":cwd.path()}});
    let modern = call(&d, request.clone()).await;
    assert_eq!(
        modern["payload"]["creation"]["agentId"],
        modern["payload"]["agent"]["id"]
    );
    assert_eq!(modern["payload"]["creation"]["phase"], "completed");
    request["requestId"] = json!("replay");
    let replay = call(&d, request.clone()).await;
    assert_eq!(replay["payload"]["agent"], modern["payload"]["agent"]);
    request["config"]["title"] = json!("conflict");
    let conflict = d.dispatch(request).await;
    assert_eq!(conflict["type"], "rpc_error");
    assert_eq!(conflict["payload"]["code"], "CONFLICT");
    let legacy = call(&d, json!({"type":"create_agent_request","requestId":"legacy", "config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(legacy["payload"]["status"], "agent_created");
    assert_eq!(legacy["payload"]["requestId"], "legacy");
    assert_eq!(d.storage().agents.list_all().len(), 2);
    d.shutdown().await;
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    let receipt = call(&restarted, json!({"type":"creation.subscribe.request","requestId":"receipt", "kind":"agent","idempotencyKey":"agent-key"})).await;
    assert_eq!(
        receipt["payload"]["snapshot"],
        modern["payload"]["creation"]
    );
    let missing = call(&restarted, json!({"type":"creation.subscribe.request","requestId":"missing", "kind":"workspace","idempotencyKey":"missing"})).await;
    assert_eq!(missing["payload"]["snapshot"], Value::Null);
    assert_eq!(restarted.storage().agents.list_all().len(), 2);
    restarted.shutdown().await;
}

#[tokio::test]
async fn modern_compound_workspace_returns_agent_and_does_not_recreate_on_replay() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let nested = cwd.path().join("nested");
    std::fs::create_dir(&nested).unwrap();
    let request = json!({"type":"workspace.create.request","requestId":"compound", "idempotencyKey":"compound-key", "source":{"kind":"directory","path":cwd.path()}, "agent":{"config":{"provider":"claude","cwd":nested,"title":"compound"}}});
    let created = call(&d, request.clone()).await;
    assert_eq!(
        created["payload"]["agent"]["workspaceId"],
        created["payload"]["workspace"]["id"]
    );
    assert_eq!(
        created["payload"]["creation"]["agent"],
        created["payload"]["agent"]
    );
    assert_eq!(created["payload"]["agent"]["cwd"], json!(nested));
    let replay = call(&d, request.clone()).await;
    assert_eq!(replay, created);
    assert_eq!(d.storage().agents.list_all().len(), 1);
    let mut unkeyed = request.clone();
    unkeyed.as_object_mut().unwrap().remove("idempotencyKey");
    let unkeyed = call(&d, unkeyed).await;
    assert!(unkeyed["payload"]["agent"]["id"].is_string());
    assert_eq!(unkeyed["payload"]["agent"]["cwd"], json!(nested));
    let outside = tempfile::tempdir().unwrap();
    let mut invalid = request;
    invalid["agent"]["config"]["cwd"] = json!(outside.path());
    let error = d.dispatch(invalid).await;
    assert_eq!(error["payload"]["code"], "INVALID_REQUEST");
    assert_eq!(d.storage().agents.list_all().len(), 2);
    d.shutdown().await;
}
