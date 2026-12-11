use paseo_daemon::dispatch::SessionDispatcher;
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let response = dispatcher.dispatch(request).await;
    assert_ne!(response["type"], "rpc_error", "{response}");
    serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
    response["payload"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_lookup_archives_and_archived_agent_filters_survive_reopen() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    assert!(
        call(
            &dispatcher,
            json!({"type":"fetch_workspace_request","requestId":"missing","workspaceId":"missing"})
        )
        .await["workspace"]
            .is_null()
    );
    assert_eq!(
        call(
            &dispatcher,
            json!({"type":"fetch_workspace_request","requestId":"empty","workspaceId":"  "})
        )
        .await["error"],
        "workspaceId is required"
    );
    let workspace = call(&dispatcher, json!({"type":"workspace.create.request","requestId":"create","source":{"kind":"directory","path":cwd.path()},"title":"Archive Fixture"})).await["workspace"].clone();
    let fetched = call(
        &dispatcher,
        json!({"type":"fetch_workspace_request","requestId":"get","workspaceId":workspace["id"]}),
    )
    .await;
    assert_eq!(fetched["workspace"]["id"], workspace["id"]);
    for n in 1..=3 {
        call(
            &dispatcher,
            json!({"type":"agent.create.request","requestId":format!("create-{n}"),
            "agentId":format!("00000000-0000-4000-8000-{n:012}"),"workspaceId":workspace["id"],
            "config":{"provider":"pi","cwd":cwd.path(),"title":format!("needle-{n}")},
            "labels":if n==3 {json!({"paseo.parent-agent-id":"parent"})} else {json!({})}}),
        )
        .await;
    }
    call(&dispatcher, json!({"type":"archive_agent_request","requestId":"archive","agentId":"00000000-0000-4000-8000-000000000002"})).await;
    let archived = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"archived","filter":{"archivedOnly":true,"workspaceId":workspace["id"]}})).await;
    assert_eq!(archived["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        archived["entries"][0]["agent"]["id"],
        "00000000-0000-4000-8000-000000000002"
    );
    let page = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"page","filter":{"excludeSubagents":true,"includeArchived":true},"sort":[{"key":"archived_at","direction":"desc"}],"page":{"limit":1}})).await;
    assert_eq!(
        page["entries"][0]["agent"]["id"],
        "00000000-0000-4000-8000-000000000002"
    );
    assert_eq!(page["pageInfo"]["totalCount"], 2);
    let absent = call(&dispatcher, json!({"type":"fetch_agents_request","requestId":"absent","filter":{"workspaceId":"no-such-workspace","includeArchived":true}})).await;
    assert_eq!(absent["entries"], json!([]));
    call(&dispatcher, json!({"type":"archive_workspace_request","requestId":"archive-ws","workspaceId":workspace["id"]})).await;
    let archived = call(&dispatcher, json!({"type":"workspace.archive.list.request","requestId":"archives","limit":1,"query":"Archive Fixture"})).await;
    assert_eq!(archived["workspaces"][0]["workspaceId"], workspace["id"]);
    assert_eq!(archived["hasMore"], false);
    dispatcher.shutdown().await;
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let after = call(&reopened, json!({"type":"workspace.archive.list.request","requestId":"after","limit":1,"workspaceId":workspace["id"]})).await;
    assert_eq!(after["workspaces"], archived["workspaces"]);
    assert!(call(&reopened, json!({"type":"fetch_workspace_request","requestId":"gone","workspaceId":workspace["id"]})).await["workspace"].is_null());
    reopened.shutdown().await;
}
