use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

fn agent_id(label: &str) -> String {
    let hash = label.bytes().fold(0u64, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(u64::from(byte))
    });
    format!("00000000-0000-4000-8000-{:012x}", hash & 0xffffffffffff)
}

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

struct Fixture {
    _home: TempDir,
    cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        Self {
            _home: home,
            cwd,
            dispatcher,
        }
    }
    async fn workspace(&self) -> Value {
        self.call(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":self.cwd.path()}})).await["payload"]["workspace"].clone()
    }
    async fn call(&self, request: Value) -> Value {
        let response = timeout(Duration::from_secs(10), self.dispatcher.dispatch(request))
            .await
            .unwrap();
        assert_ne!(response["type"], "rpc_error", "{response}");
        assert!(
            serde_json::from_value::<DaemonSessionMessage>(response.clone()).is_ok(),
            "{response}"
        );
        response
    }
    fn agent_request(&self, ws: &Value, id: &str) -> Value {
        let request = json!({"type":"agent.create.request","requestId":"agent","agentId":agent_id(id),
            "workspaceId":ws["id"],"config":{"provider":"pi","cwd":self.cwd.path(),"title":"test"}});
        let parsed =
            serde_json::from_value::<paseo_protocol::ClientSessionMessage>(request.clone());
        assert!(parsed.is_ok(), "{parsed:?}");
        request
    }
}

#[tokio::test]
async fn missing_agent_lookup_is_an_empty_result_like_node_handle_fetch_agent() {
    let fixture = Fixture::new().await;
    // Original @getpaseo/client.fetchAgent throws for payload.error. Missing
    // records must instead resolve to null, for both full IDs and identifiers.
    for identifier in [agent_id("unknown"), "missing-compat-agent".into()] {
        let request_id = format!("lookup-{identifier}");
        let response = fixture
            .call(json!({"type":"fetch_agent_request","requestId":request_id,"agentId":identifier}))
            .await;
        assert_eq!(
            response,
            json!({"type":"fetch_agent_response","payload":{
                "requestId":request_id,"agent":null,"project":null,"error":null
            }})
        );
    }
    assert!(fixture.dispatcher.storage().agents.list_all().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn formal_directory_and_agent_crud_survive_restart_and_cascade_removal() {
    let fixture = Fixture::new().await;
    let initial = fixture.dispatcher.initial_state();
    serde_json::from_value::<paseo_protocol::ServerInfo>(initial["payload"].clone()).unwrap();
    let ws = fixture.workspace().await;
    assert_eq!(ws["workspaceKind"], "directory");
    let created = fixture.call(fixture.agent_request(&ws, "persisted")).await;
    assert_eq!(created["payload"]["agent"]["status"], "idle");
    let all = fixture
        .call(json!({"type":"fetch_agents_request","requestId":"list"}))
        .await;
    assert_eq!(all["payload"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        all["payload"]["entries"][0]["agent"]["workspaceId"],
        ws["id"]
    );
    let restarted = SessionDispatcher::open(fixture._home.path()).await.unwrap();
    assert_eq!(
        restarted.initial_state()["payload"]["serverId"],
        initial["payload"]["serverId"]
    );
    let loaded = restarted
        .dispatch(
            json!({"type":"fetch_agent_request","requestId":"get","agentId":agent_id("persisted")}),
        )
        .await;
    assert_eq!(loaded["payload"]["agent"]["id"], agent_id("persisted"));
    let removed = restarted.dispatch(json!({"type":"project.remove.request","requestId":"remove","projectId":ws["projectId"]})).await;
    assert_eq!(removed["type"], "project.remove.response", "{removed}");
    assert_eq!(removed["payload"]["removedWorkspaceIds"], json!([ws["id"]]));
    let recovered = SessionDispatcher::open(fixture._home.path()).await.unwrap();
    assert!(recovered.storage().projects.list_active().is_empty());
    assert!(recovered.storage().workspaces.list_active().is_empty());
    assert!(recovered.storage().agents.list_active().is_empty());
    assert!(
        recovered
            .manager()
            .get(&agent_id("persisted"))
            .await
            .unwrap()
            .archived
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_idempotent_create_and_changed_input_conflict() {
    let fixture = Fixture::new().await;
    let ws = fixture.workspace().await;
    let mut request = fixture.agent_request(&ws, "once");
    request["idempotencyKey"] = json!("same-agent");
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..24 {
        let dispatcher = fixture.dispatcher.clone();
        let mut request = request.clone();
        request["requestId"] = json!(format!("retry-{n}"));
        tasks.spawn(async move { dispatcher.dispatch(request).await });
    }
    while let Some(response) = tasks.join_next().await {
        let response = response.unwrap();
        assert_eq!(response["type"], "agent.create.response", "{response}");
        assert_eq!(response["payload"]["agent"]["id"], agent_id("once"));
        assert_eq!(response["payload"]["creation"]["phase"], "completed");
    }
    assert_eq!(fixture.dispatcher.storage().agents.list_all().len(), 1);
    request["config"]["title"] = json!("changed");
    let conflict = fixture.dispatcher.dispatch(request).await;
    assert_eq!(conflict["payload"]["code"], "CONFLICT", "{conflict}");
    let mut workspace_request = json!({"type":"workspace.create.request","requestId":"ws1","idempotencyKey":"same-workspace","source":{"kind":"directory","path":fixture.cwd.path()}});
    let one = fixture.call(workspace_request.clone()).await;
    workspace_request["requestId"] = json!("ws2");
    let two = fixture.call(workspace_request).await;
    assert_eq!(one["payload"]["workspace"], two["payload"]["workspace"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn modern_workspace_creates_keep_same_directory_sessions_separate() {
    let fixture = Fixture::new().await;
    let original = fixture.workspace().await;
    let request = |request_id: &str, key: &str| {
        json!({"type":"workspace.create.request","requestId":request_id,
            "idempotencyKey":key,"source":{"kind":"directory","path":fixture.cwd.path(),
                "projectId":original["projectId"]}})
    };

    let first = fixture
        .call(request("modern-1", "modern-workspace-1"))
        .await;
    let replay = fixture
        .call(request("modern-1-replay", "modern-workspace-1"))
        .await;
    assert_eq!(
        first["payload"]["workspace"]["id"],
        replay["payload"]["workspace"]["id"]
    );

    let second = fixture
        .call(request("modern-2", "modern-workspace-2"))
        .await;
    assert_ne!(
        first["payload"]["workspace"]["id"],
        second["payload"]["workspace"]["id"]
    );
    assert_eq!(fixture.dispatcher.storage().workspaces.list_all().len(), 3);

    let opened = fixture
        .call(json!({"type":"open_project_request","requestId":"open-1",
        "cwd":fixture.cwd.path()}))
        .await;
    let opened_again = fixture
        .call(json!({"type":"open_project_request","requestId":"open-2",
        "cwd":fixture.cwd.path()}))
        .await;
    assert_eq!(
        opened["payload"]["workspace"]["id"],
        opened_again["payload"]["workspace"]["id"]
    );
}

#[tokio::test]
async fn first_agent_context_allocates_separate_workspaces_without_project_id() {
    let fixture = Fixture::new().await;
    let make = |request_id: &str, prompt: &str| {
        json!({"type":"workspace.create.request","requestId":request_id,
            "source":{"kind":"directory","path":fixture.cwd.path()},
            "firstAgentContext":{"prompt":prompt}})
    };
    let first = fixture
        .call(make("compound-1", "First independent session"))
        .await;
    let second = fixture
        .call(make("compound-2", "Second independent session"))
        .await;
    assert_ne!(
        first["payload"]["workspace"]["id"],
        second["payload"]["workspace"]["id"]
    );
    assert_eq!(
        first["payload"]["workspace"]["name"],
        "First independent session"
    );
    assert_eq!(
        second["payload"]["workspace"]["name"],
        "Second independent session"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn same_resource_id_across_keys_is_exclusive_and_legacy_archive_is_idempotent() {
    let fixture = Fixture::new().await;
    let ws = fixture.workspace().await;
    let request = fixture.agent_request(&ws, "shared-id");
    let (a, b) = tokio::join!(
        fixture.dispatcher.dispatch(request.clone()),
        fixture.dispatcher.dispatch(request)
    );
    assert_eq!(
        [&a, &b]
            .iter()
            .filter(|r| r["type"] == "agent.create.response")
            .count(),
        1,
        "{a} {b}"
    );
    let archive = json!({"type":"archive_agent_request","requestId":"archive","agentId":agent_id("shared-id")});
    let a = fixture.call(archive.clone()).await;
    let b = fixture.call(archive).await;
    assert_eq!(a, b);
    let all = fixture
        .call(json!({"type":"fetch_agents_request","requestId":"list"}))
        .await;
    assert_eq!(all["payload"]["entries"], json!([]));
    let all = fixture.call(json!({"type":"fetch_agents_request","requestId":"list","filter":{"includeArchived":true}})).await;
    assert_eq!(all["payload"]["entries"][0]["agent"]["status"], "closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_validation_and_unsupported_effects_are_explicit_and_sanitized() {
    let fixture = Fixture::new().await;
    let bad = fixture.dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"bad","config":{"provider":"pi","cwd":17},"env":{"SECRET":"should-never-appear"}})).await;
    assert_eq!(bad["payload"]["code"], "INVALID_REQUEST");
    assert!(!bad.to_string().contains("should-never-appear"));
    let mut launch = json!({"type":"agent.create.request","requestId":"launch","idempotencyKey":"not-launched","config":{"provider":"pi","cwd":fixture.cwd.path()},"git":{"action":"branch-off"},"labels":{}});
    let error = fixture.dispatcher.dispatch(launch.clone()).await;
    assert_eq!(error["payload"]["code"], "UNSUPPORTED_REQUEST");
    assert!(fixture.dispatcher.storage().agents.list_all().is_empty());
    assert!(
        fixture
            .dispatcher
            .storage()
            .creations
            .read("agent", "not-launched")
            .await
            .unwrap()
            .is_none()
    );
    launch.as_object_mut().unwrap().remove("git");
    launch["initialPrompt"] = Value::Null;
    let error = fixture.dispatcher.dispatch(launch).await;
    assert_eq!(error["payload"]["code"], "INVALID_REQUEST");
    let sync = fixture
        .dispatcher
        .dispatch(json!({"type":"fetch_workspaces_request","requestId":"sync","subscribe":{}}))
        .await;
    // Stateless callers have no delivery channel. They still receive the
    // snapshot and no invented ownership token.
    assert_eq!(sync["type"], "fetch_workspaces_response");
    assert!(sync["payload"]["subscriptionId"].is_null());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paging_and_visibility_filter_without_unbounded_listing() {
    let fixture = Fixture::new().await;
    let ws = fixture.workspace().await;
    for id in ["a", "b", "c"] {
        let mut request = fixture.agent_request(&ws, id);
        request["config"]["title"] = json!(id);
        fixture.call(request).await;
    }
    let mut hidden = fixture.agent_request(&ws, "hidden");
    hidden["internal"] = json!(true);
    fixture.call(hidden).await;
    let first = fixture
        .call(json!({"type":"fetch_agents_request","requestId":"page1","sort":[{"key":"title","direction":"asc"}],"page":{"limit":2}}))
        .await;
    assert_eq!(first["payload"]["entries"].as_array().unwrap().len(), 2);
    assert_eq!(first["payload"]["pageInfo"]["hasMore"], true);
    assert_eq!(first["payload"]["entries"][0]["agent"]["id"], agent_id("a"));
    assert_eq!(first["payload"]["entries"][1]["agent"]["id"], agent_id("b"));
    assert_eq!(first["payload"]["pageInfo"]["totalCount"], 3);
    let second = fixture.call(json!({"type":"fetch_agents_request","requestId":"page2","sort":[{"key":"title","direction":"asc"}],"page":{"limit":2,"cursor":first["payload"]["pageInfo"]["nextCursor"]}})).await;
    assert_eq!(second["payload"]["entries"].as_array().unwrap().len(), 1);
    assert_eq!(
        second["payload"]["entries"][0]["agent"]["id"],
        agent_id("c")
    );
    assert_eq!(second["payload"]["pageInfo"]["hasMore"], false);
    assert!(second["payload"]["pageInfo"]["nextCursor"].is_null());
    // Released v0.21 AgentDirectory always hides internal agents, including
    // when a historical client supplies includeInternal.
    let hidden = fixture.call(json!({"type":"fetch_agents_request","requestId":"all","filter":{"includeInternal":true}})).await;
    assert_eq!(hidden["payload"]["entries"].as_array().unwrap().len(), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn project_removal_racing_agent_create_never_leaves_active_orphan() {
    let fixture = Fixture::new().await;
    let ws = fixture.workspace().await;
    let create = fixture.agent_request(&ws, "racing");
    let remove =
        json!({"type":"project.remove.request","requestId":"remove","projectId":ws["projectId"]});
    let (created, removed) = tokio::join!(
        fixture.dispatcher.dispatch(create),
        fixture.dispatcher.dispatch(remove)
    );
    assert_eq!(removed["type"], "project.remove.response", "{removed}");
    assert!(
        created["type"] == "agent.create.response" || created["payload"]["code"] == "NOT_FOUND",
        "{created}"
    );
    assert!(fixture.dispatcher.storage().agents.list_active().is_empty());
    assert!(
        fixture
            .dispatcher
            .storage()
            .workspaces
            .list_active()
            .is_empty()
    );
}

async fn connect(address: std::net::SocketAddr) -> WebSocketStream<TcpStream> {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    socket.send(Message::text(json!({"type":"hello","clientId":"formal-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    let status = receive(&mut socket).await;
    assert_eq!(status["message"]["payload"]["status"], "server_info");
    socket
}
async fn receive(socket: &mut WebSocketStream<TcpStream>) -> Value {
    let frame = timeout(Duration::from_secs(10), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}
async fn wire_call(socket: &mut WebSocketStream<TcpStream>, request: Value) -> Value {
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    receive(socket).await["message"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_real_websocket_clients_dispatch_concurrently_and_reconnect_to_persistence() {
    let fixture = Fixture::new().await;
    let config = SessionServerConfig::default();
    let server = SessionServer::bind(
        config,
        fixture.dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..50 {
        let cwd = fixture.cwd.path().to_owned();
        tasks.spawn(async move {
            let mut socket = connect(address).await;
            let created = wire_call(&mut socket,json!({"type":"agent.create.request","requestId":format!("create-{n}"),"agentId":agent_id(&format!("network-{n}")),"config":{"provider":"pi","cwd":cwd}})).await;
            assert_eq!(created["type"],"agent.create.response","{created}");
            let ping = wire_call(&mut socket,json!({"type":"ping","requestId":format!("ping-{n}")})).await;
            assert_eq!(ping["type"],"pong");
            socket.close(None).await.unwrap();
            let mut reconnect = connect(address).await;
            let fetched = wire_call(&mut reconnect,json!({"type":"fetch_agent_request","requestId":format!("get-{n}"),"agentId":agent_id(&format!("network-{n}"))})).await;
            assert_eq!(fetched["payload"]["agent"]["id"],agent_id(&format!("network-{n}")));
            reconnect.close(None).await.unwrap();
        });
    }
    timeout(Duration::from_secs(30), async {
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.dispatcher.storage().agents.list_active().len(), 50);
    timeout(Duration::from_secs(5), server.shutdown())
        .await
        .unwrap()
        .unwrap();
}
