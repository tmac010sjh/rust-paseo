use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
struct Fixture {
    home: TempDir,
    cwd: TempDir,
    config: ProviderLaunchConfig,
    dispatcher: Arc<SessionDispatcher>,
}
impl Fixture {
    async fn new(limit: usize) -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        for name in ["pi", "claude", "codex"] {
            let binary = home.path().join(format!("{name}-peer"));
            tokio::fs::write(&binary, include_bytes!("fixtures/provider_peer.py"))
                .await
                .unwrap();
            tokio::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
                .await
                .unwrap();
        }
        let config = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            max_processes: limit,
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(150),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        Self {
            home,
            cwd,
            config,
            dispatcher,
        }
    }
    async fn create(&self, provider: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        let response = self.dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":id,"config":{"provider":provider,"cwd":self.cwd.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        id
    }
    async fn logs(&self, kind: &str) -> Vec<Value> {
        tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
            .await
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| row["kind"] == kind)
            .collect()
    }
    async fn wait_logs(&self, kind: &str, count: usize) -> Vec<Value> {
        timeout(Duration::from_secs(15), async {
            loop {
                let rows = self.logs(kind).await;
                if rows.len() >= count {
                    return rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn wait_idle(&self, agent: &str) {
        timeout(Duration::from_secs(15), async {
            loop {
                let response = self
                    .dispatcher
                    .dispatch(
                        json!({"type":"fetch_agent_request","requestId":"inspect","agentId":agent}),
                    )
                    .await;
                assert_eq!(response["type"], "fetch_agent_response", "{response}");
                if response["payload"]["agent"]["status"] == "idle" {
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    async fn server(&self) -> SessionServer {
        SessionServer::bind(
            SessionServerConfig::default(),
            self.dispatcher.clone(),
            LocalCredential::from_token(TOKEN).unwrap(),
        )
        .await
        .unwrap()
    }
}
fn send(agent: &str, key: &str, text: &str) -> Value {
    json!({"type":"send_agent_message_request","requestId":key,"agentId":agent,"messageId":key,"text":text})
}
fn accepted(response: &Value) {
    assert_eq!(
        response["type"], "send_agent_message_response",
        "{response}"
    );
    assert_eq!(response["payload"]["accepted"], true, "{response}");
}
type Socket = WebSocketStream<TcpStream>;
async fn connect(address: std::net::SocketAddr) -> Socket {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    socket.send(Message::text(json!({"type":"hello","clientId":"provider-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    assert_eq!(receive(&mut socket).await["type"], "status");
    socket
}
async fn receive(socket: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(20), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Text(text) = frame else {
        panic!("expected session JSON");
    };
    let wrapped: Value = serde_json::from_str(&text).unwrap();
    let response = wrapped["message"].clone();
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone()).unwrap();
    response
}
async fn call(socket: &mut Socket, request: Value) -> Value {
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    receive(socket).await
}
async fn reaped(logs: Vec<Value>) {
    timeout(Duration::from_secs(10), async {
        for log in logs {
            let pid = log["pid"].as_u64().unwrap();
            loop {
                // Zombie children also count as not reaped; the owning runtime
                // must collect them rather than leaving a process-table leak.
                if tokio::fs::metadata(format!("/proc/{pid}")).await.is_err() {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_three_real_process_adapters_deliver_durable_turns_over_websocket() {
    let fixture = Fixture::new(3).await;
    let server = fixture.server().await;
    let mut control = connect(server.local_addr()).await;
    let mut observer = connect(server.local_addr()).await;
    for provider in ["pi", "claude", "codex"] {
        let agent = fixture.create(provider).await;
        let ack = call(&mut observer, json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":[agent]})).await;
        assert_eq!(ack["type"], "agent.timeline.set_subscription.response");
        accepted(&call(&mut control, send(&agent, "first", "offline echo 🌏")).await);
        let mut events = vec![];
        loop {
            let response = receive(&mut observer).await;
            assert_eq!(response["type"], "agent_stream", "{response}");
            assert_eq!(
                response["payload"]["subscriptionId"],
                ack["payload"]["subscriptionId"]
            );
            let event = response["payload"]["event"].clone();
            assert!(
                !matches!(
                    event["type"].as_str(),
                    Some("turn_failed" | "turn_canceled")
                ),
                "{provider} failed: {event}"
            );
            let terminal = event["type"] == "turn_completed";
            events.push(event);
            if terminal {
                break;
            }
            assert!(events.len() <= 8, "unexpected stream length");
        }
        assert_eq!(
            events
                .iter()
                .map(|e| e["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["timeline", "turn_started", "timeline", "turn_completed"]
        );
        assert_eq!(events[0]["item"]["clientMessageId"], "first");
        assert_eq!(events[2]["item"]["text"], "offline echo 🌏");
        assert!(
            events
                .iter()
                .all(|event| event["turnId"] == events[0]["turnId"])
        );
        let rows = fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&agent, 10)
            .await
            .unwrap();
        assert_eq!(rows.rows.len(), 2);
        assert_eq!(rows.rows[1].seq, 2);
        let before = fixture.logs("prompt").await.len();
        accepted(&call(&mut control, send(&agent, "first", "offline echo 🌏")).await);
        assert_eq!(fixture.logs("prompt").await.len(), before);
        let conflict = call(&mut control, send(&agent, "first", "different")).await;
        assert_eq!(conflict["payload"]["accepted"], false);
        assert_eq!(fixture.logs("prompt").await.len(), before);
    }
    let launches = fixture.logs("spawn").await;
    assert_eq!(launches.len(), 3);
    for launch in &launches {
        assert_eq!(
            launch["home"],
            fixture
                .home
                .path()
                .join("provider-home")
                .to_string_lossy()
                .as_ref()
        );
    }
    control.close(None).await.unwrap();
    observer.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    reaped(launches).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn simultaneous_message_retries_and_restart_execute_one_durable_admission() {
    let fixture = Fixture::new(2).await;
    let agent = fixture.create("pi").await;
    let mut calls = tokio::task::JoinSet::new();
    for n in 0..24 {
        let dispatcher = fixture.dispatcher.clone();
        let mut request = send(&agent, "same-message", "one execution");
        request["requestId"] = json!(format!("request-{n}"));
        calls.spawn(async move { dispatcher.dispatch(request).await });
    }
    while let Some(response) = calls.join_next().await {
        accepted(&response.unwrap());
    }
    fixture.wait_idle(&agent).await;
    fixture.dispatcher.shutdown().await;
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    assert_eq!(fixture.logs("spawn").await.len(), 1);
    let restarted =
        SessionDispatcher::open_with_providers(fixture.home.path(), fixture.config.clone())
            .await
            .unwrap();
    accepted(
        &restarted
            .dispatch(send(&agent, "same-message", "one execution"))
            .await,
    );
    assert_eq!(fixture.logs("spawn").await.len(), 1);
    let rows = restarted
        .storage()
        .timelines
        .tail(&agent, 10)
        .await
        .unwrap();
    assert_eq!(rows.rows.len(), 2);
    let changed = restarted
        .dispatch(send(&agent, "same-message", "different"))
        .await;
    assert_eq!(changed["payload"]["accepted"], false);
    restarted.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_and_archive_reap_process_groups_and_permit_a_new_turn() {
    let fixture = Fixture::new(1).await;
    for (index, provider) in ["pi", "claude", "codex"].iter().enumerate() {
        let agent = fixture.create(provider).await;
        accepted(
            &fixture
                .dispatcher
                .dispatch(send(&agent, "hung", "hang"))
                .await,
        );
        fixture.wait_logs("descendant", index * 2 + 1).await;
        // A replay must leave the active run and process untouched.
        accepted(
            &fixture
                .dispatcher
                .dispatch(send(&agent, "hung", "hang"))
                .await,
        );
        let status = fixture
            .dispatcher
            .dispatch(json!({"type":"fetch_agent_request","requestId":"running","agentId":agent}))
            .await;
        assert_eq!(status["payload"]["agent"]["status"], "running");
        let canceled = fixture
            .dispatcher
            .dispatch(json!({"type":"cancel_agent_request","requestId":"cancel","agentId":agent}))
            .await;
        assert_eq!(canceled["type"], "cancel_agent_response", "{canceled}");
        assert_eq!(canceled["payload"]["agent"]["status"], "idle");
        reaped(fixture.logs("spawn").await).await;
        reaped(fixture.logs("descendant").await).await;
        accepted(
            &fixture
                .dispatcher
                .dispatch(send(&agent, "after-cancel", "fresh output"))
                .await,
        );
        fixture.wait_idle(&agent).await;
        let rows = fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&agent, 10)
            .await
            .unwrap();
        assert_eq!(rows.rows.len(), 4);
        assert_eq!(rows.rows.last().unwrap().entry.item["text"], "fresh output");
        accepted(
            &fixture
                .dispatcher
                .dispatch(send(&agent, "archive-hung", "hang"))
                .await,
        );
        fixture.wait_logs("descendant", index * 2 + 2).await;
        let archived = fixture
            .dispatcher
            .dispatch(json!({"type":"archive_agent_request","requestId":"archive","agentId":agent}))
            .await;
        assert_eq!(archived["type"], "agent_archived", "{archived}");
        reaped(fixture.logs("spawn").await).await;
        reaped(fixture.logs("descendant").await).await;
        let rejected = fixture
            .dispatcher
            .dispatch(send(&agent, "after-archive", "never executed"))
            .await;
        assert_eq!(rejected["payload"]["accepted"], false);
    }
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnected_sessions_keep_runs_alive_but_server_shutdown_reaps_all_owned_children() {
    let fixture = Fixture::new(2).await;
    let server = fixture.server().await;
    let mut socket = connect(server.local_addr()).await;
    let agent = fixture.create("pi").await;
    accepted(&call(&mut socket, send(&agent, "background", "hang")).await);
    let descendants = fixture.wait_logs("descendant", 1).await;
    socket.close(None).await.unwrap();
    let other = fixture.create("claude").await;
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&other, "parallel", "hang"))
            .await,
    );
    fixture.wait_logs("descendant", 2).await;
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&agent)
            .await
            .unwrap()
            .phase,
        paseo_daemon::manager::AgentPhase::Running
    );
    timeout(Duration::from_secs(10), server.shutdown())
        .await
        .unwrap()
        .unwrap();
    reaped(fixture.logs("spawn").await).await;
    reaped(descendants).await;
    reaped(fixture.logs("descendant").await).await;
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&agent)
            .unwrap()
            .last_status,
        "idle"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn default_interrupt_waits_for_old_group_cleanup_before_starting_replacement() {
    let fixture = Fixture::new(1).await;
    let agent = fixture.create("codex").await;
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "old", "hang"))
            .await,
    );
    let descendants = fixture.wait_logs("descendant", 1).await;
    let leaders = fixture.logs("spawn").await;
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "replacement", "new turn"))
            .await,
    );
    fixture.wait_idle(&agent).await;
    reaped(leaders).await;
    reaped(descendants).await;
    let rows = fixture
        .dispatcher
        .storage()
        .timelines
        .tail(&agent, 10)
        .await
        .unwrap();
    assert_eq!(rows.rows.len(), 4);
    assert_eq!(rows.rows[2].entry.item["text"], "new turn");
    assert_eq!(rows.rows[3].entry.item["text"], "new turn");
    assert_ne!(
        rows.rows[0].entry.extra["turnId"],
        rows.rows[2].entry.extra["turnId"]
    );
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_startup_is_idle_and_its_uncertain_durable_admission_never_reexecutes() {
    let mut fixture = Fixture::new(1).await;
    fixture.config.pi = fixture.home.path().join("pi-missing");
    fixture.dispatcher =
        SessionDispatcher::open_with_providers(fixture.home.path(), fixture.config.clone())
            .await
            .unwrap();
    let agent = fixture.create("pi").await;
    let failed = fixture
        .dispatcher
        .dispatch(send(&agent, "admitted", "one execution at most"))
        .await;
    assert_eq!(failed["type"], "send_agent_message_response");
    assert_eq!(failed["payload"]["accepted"], false);
    fixture.wait_idle(&agent).await;
    assert_eq!(fixture.logs("spawn").await.len(), 0);
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&agent, 10)
            .await
            .unwrap()
            .rows
            .len(),
        1
    );
    tokio::fs::copy(fixture.home.path().join("pi-peer"), &fixture.config.pi)
        .await
        .unwrap();
    let replay = fixture
        .dispatcher
        .dispatch(send(&agent, "admitted", "one execution at most"))
        .await;
    accepted(&replay);
    assert!(
        replay["payload"]["guidance"]
            .as_str()
            .unwrap()
            .contains("execution outcome")
    );
    assert_eq!(fixture.logs("spawn").await.len(), 0);
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "new-admission", "actually execute"))
            .await,
    );
    fixture.wait_idle(&agent).await;
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limits_and_unsupported_delivery_options_fail_before_side_effects() {
    let fixture = Fixture::new(1).await;
    let a = fixture.create("pi").await;
    let b = fixture.create("codex").await;
    accepted(&fixture.dispatcher.dispatch(send(&a, "busy", "hang")).await);
    fixture.wait_logs("descendant", 1).await;
    let full = fixture
        .dispatcher
        .dispatch(send(&b, "limited", "never run"))
        .await;
    assert_eq!(full["payload"]["accepted"], false);
    for option in ["queue", "steer"] {
        let mut request = send(&a, option, "never run");
        request["activeTurnBehavior"] = json!(option);
        let response = fixture.dispatcher.dispatch(request).await;
        assert_eq!(response["payload"]["accepted"], false);
    }
    assert!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&b, 10)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    assert_eq!(
        fixture.dispatcher.manager().get(&a).await.unwrap().phase,
        paseo_daemon::manager::AgentPhase::Running
    );
    fixture.dispatcher.shutdown().await;
    reaped(fixture.logs("spawn").await).await;
    reaped(fixture.logs("descendant").await).await;
}
