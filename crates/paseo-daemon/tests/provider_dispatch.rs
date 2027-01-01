use std::{os::unix::fs::PermissionsExt, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    lifecycle::metrics::RuntimeMetrics,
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
            antigravity: home.path().join("agy-peer"),
            opencode: home.path().join("missing-opencode"),
            supervisor_binary: None,
            max_processes: limit,
            max_starting_processes: limit.min(4),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(150),
            worker_idle_timeout: Duration::from_secs(450),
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
    // The peer logs its descendant after writing "ready" to stdout. The daemon
    // can still be processing that output when cancellation invalidates the run.
    async fn wait_for_first_hang_reply(&self, agent: &str) {
        let timelines = &self.dispatcher.storage().timelines;
        timeout(Duration::from_secs(15), async {
            loop {
                let page = timelines.tail(agent, 2).await.unwrap();
                if let [_, reply] = page.rows.as_slice() {
                    assert_eq!(reply.entry.item["type"], "assistant_message");
                    assert_eq!(reply.entry.item["text"], "ready");
                    return;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("first hang reply was not committed");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restored_unsupported_provider_options_are_held_without_sending_source_prompt_or_suffix() {
    let fixture = Fixture::new(1).await;
    let agent = fixture.create("claude").await;
    fixture.dispatcher.shutdown().await;
    let queue_path = fixture.home.path().join("agent-queues").join(format!(
        "{}.json",
        paseo_storage::request_fingerprint(&json!(agent))
    ));
    let item = |id: &str, seq: u64| {
        json!({
            "id":id,"seq":seq,"enqueued_at":"2026-01-01T00:00:00.000Z",
            "text":"must not reach the source provider","message_id":id,"images":[],
            "fingerprint":format!("fp-{id}"),"sender":{"kind":"user"},
            "held":false,"dispatching":false,"urgent":false
        })
    };
    let mut switched = item("switch", 1);
    switched["provider_switch"] =
        json!({"provider":"pi","model":null,"providerOptions":{"unsupported":true}});
    paseo_storage::write_json_atomic(
        &queue_path,
        &json!({
            "next_seq":3,"items":[switched,item("suffix",2)]
        }),
    )
    .unwrap();
    let reopened =
        SessionDispatcher::open_with_providers(fixture.home.path(), fixture.config.clone())
            .await
            .unwrap();
    let features = reopened.initial_state();
    assert_eq!(features["payload"]["features"]["providerSwitching"], true);
    let response = reopened
        .dispatch(json!({
            "type":"agent.queue.promote.request","requestId":"promote-switch",
            "agentId":agent,"messageId":"switch","activeTurnBehavior":"interrupt"
        }))
        .await;
    assert_eq!(response["payload"]["promoted"], false, "{response}");
    let queue = reopened
        .dispatch(json!({
            "type":"agent.queue.sync.request","requestId":"read-switch",
            "args":{"agentId":agent}
        }))
        .await;
    let entries = queue["payload"]["snapshot"]["items"].as_array().unwrap();
    assert_eq!(entries.len(), 2);
    for entry in entries {
        assert_eq!(entry["value"]["held"], true);
        assert_eq!(entry["value"]["state"], "queued");
    }
    assert_eq!(
        entries[0]["value"]["providerSwitch"],
        json!({"provider":"pi","model":null,"providerOptions":{"unsupported":true}})
    );
    assert_eq!(queue["payload"]["snapshot"]["meta"]["held"], true);
    assert!(fixture.logs("prompt").await.is_empty());
    assert!(fixture.logs("spawn").await.is_empty());
    let state = reopened
        .dispatch(json!({
            "type":"fetch_agent_request","requestId":"inspect-switch","agentId":agent
        }))
        .await;
    assert_eq!(state["payload"]["agent"]["provider"], "claude");
    assert_eq!(state["payload"]["agent"]["status"], "idle");
    reopened.shutdown().await;
    let persisted: Value =
        serde_json::from_slice(&tokio::fs::read(queue_path).await.unwrap()).unwrap();
    assert_eq!(persisted["items"][0]["provider_switch"]["provider"], "pi");
    assert_eq!(persisted["items"][1]["held"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_first_assistant_message_updates_stream_latency_and_process_metrics() {
    let fixture = Fixture::new(1).await;
    let metrics = Arc::new(RuntimeMetrics::default());
    let server = SessionServer::bind_with_metrics(
        SessionServerConfig::default(),
        fixture.dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
        Some(metrics.clone()),
    )
    .await
    .unwrap();

    let agent = fixture.create("pi").await;
    let mut control = connect(server.local_addr()).await;
    accepted(&call(&mut control, send(&agent, "metric-first", "hang")).await);
    fixture.wait_for_first_hang_reply(&agent).await;

    let snapshot = metrics.diagnostics_response().1;
    assert_eq!(snapshot.runtime.stream_first_byte.count, 1);
    assert_eq!(snapshot.runtime.active_provider_processes, 1);
    assert_eq!(snapshot.runtime.requests.count, 1);

    let canceled = fixture
        .dispatcher
        .dispatch(
            json!({"type":"cancel_agent_request","requestId":"cancel-metric","agentId":agent}),
        )
        .await;
    assert_eq!(canceled["type"], "cancel_agent_response", "{canceled}");
    fixture.wait_idle(&agent).await;
    timeout(Duration::from_secs(5), async {
        loop {
            if metrics
                .diagnostics_response()
                .1
                .runtime
                .active_provider_processes
                == 0
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("provider-process activity guard should be released after cancellation");
    drop(control);
    server.shutdown().await.unwrap();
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
        fixture.wait_for_first_hang_reply(&agent).await;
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
async fn pi_runs_can_outlive_startup_slots_without_a_separate_model_quota() {
    let fixture = Fixture::new(ProviderLaunchConfig::default().max_processes).await;
    let count = 5;
    assert_eq!(fixture.config.max_starting_processes, 4);
    // Start one at a time; only the handshakes, not the ongoing runs, are limited to four.
    let mut agents = Vec::new();
    for i in 0..count {
        let agent = fixture.create("pi").await;
        let request = send(&agent, &format!("pi-live-{i}"), "hang");
        let response = timeout(
            Duration::from_secs(10),
            fixture.dispatcher.dispatch(request),
        )
        .await;
        if !matches!(&response, Ok(reply) if reply["payload"]["accepted"] == true) {
            fixture.dispatcher.shutdown().await;
            reaped(fixture.logs("spawn").await).await;
            reaped(fixture.logs("descendant").await).await;
            panic!("Pi run {i} was not admitted: {response:?}");
        }
        fixture.wait_logs("descendant", i + 1).await;
        agents.push(agent);
    }
    let peers = fixture.logs("spawn").await;
    let children = fixture.logs("descendant").await;
    let mut running = 0;
    for agent in agents {
        if fixture
            .dispatcher
            .manager()
            .get(&agent)
            .await
            .unwrap()
            .phase
            == paseo_daemon::manager::AgentPhase::Running
        {
            running += 1;
        }
    }
    fixture.dispatcher.shutdown().await;
    assert_eq!(running, count);
    assert_eq!(fixture.logs("prompt").await.len(), count);
    assert_eq!(peers.len(), count);
    assert_eq!(children.len(), count);
    reaped(peers).await;
    reaped(children).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_saturation_waits_for_capacity_instead_of_rejecting_send() {
    let fixture = Fixture::new(1).await;
    let busy = fixture.create("pi").await;
    let waiting = fixture.create("claude").await;
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&busy, "occupy-only-slot", "hang"))
            .await,
    );
    fixture.wait_logs("descendant", 1).await;
    fixture.wait_for_first_hang_reply(&busy).await;

    let dispatcher = fixture.dispatcher.clone();
    let waiting_agent = waiting.clone();
    let mut waiting_send = tokio::spawn(async move {
        dispatcher
            .dispatch(send(
                &waiting_agent,
                "wait-for-slot",
                "offline echo after capacity",
            ))
            .await
    });
    sleep(Duration::from_millis(50)).await;
    assert!(
        !waiting_send.is_finished(),
        "a saturated process limit must apply backpressure, not reject a valid send"
    );
    assert!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&waiting, 10)
            .await
            .unwrap()
            .rows
            .is_empty(),
        "the waiting send must not be durably admitted before it owns a process slot"
    );

    let canceled = fixture
        .dispatcher
        .dispatch(json!({"type":"cancel_agent_request","requestId":"release-slot","agentId":busy}))
        .await;
    assert_eq!(canceled["type"], "cancel_agent_response", "{canceled}");
    assert_eq!(canceled["payload"]["agent"]["status"], "idle");
    let response = timeout(Duration::from_secs(5), &mut waiting_send)
        .await
        .expect("waiting send did not resume after process capacity was released")
        .unwrap();
    accepted(&response);
    fixture.wait_idle(&waiting).await;
    assert_eq!(fixture.logs("spawn").await.len(), 2);
    reaped(fixture.logs("spawn").await).await;
    reaped(fixture.logs("descendant").await).await;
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
    fixture.wait_for_first_hang_reply(&agent).await;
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
async fn failed_startup_is_error_and_its_uncertain_durable_admission_never_reexecutes() {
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
    let failed_record = fixture.dispatcher.storage().agents.get(&agent).unwrap();
    assert_eq!(failed_record.last_status, "error");
    let startup_error = failed["payload"]["error"].as_str().unwrap();
    assert_eq!(failed_record.extra["lastError"], startup_error);
    let correlation_id = startup_error
        .strip_prefix("Provider startup failed [spawn_failed; correlation_id=")
        .and_then(|message| message.strip_suffix(']'))
        .expect("safe startup category and correlation ID");
    uuid::Uuid::parse_str(correlation_id).unwrap();
    assert_eq!(
        failed_record.metadata["paseo.lastFailure"]["code"],
        "PROVIDER_STARTUP_FAILED"
    );
    assert_eq!(
        failed_record.metadata["paseo.lastFailure"]["agentId"],
        agent
    );
    assert!(
        failed_record.metadata["paseo.lastFailure"]["timestamp"]
            .as_str()
            .unwrap()
            .contains('T')
    );
    assert_eq!(fixture.logs("spawn").await.len(), 0);
    let rows = fixture
        .dispatcher
        .storage()
        .timelines
        .tail(&agent, 10)
        .await
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].entry.item["type"], "user_message");
    assert_eq!(rows[1].entry.item["type"], "error");
    assert!(
        rows[1].entry.item["message"]
            .as_str()
            .unwrap()
            .contains("correlation_id=")
    );
    for diagnostic in [
        &failed,
        &failed_record.metadata["paseo.lastFailure"],
        &rows[1].entry.item,
    ] {
        let rendered = diagnostic.to_string();
        assert!(!rendered.contains("pi-missing"));
        assert!(!rendered.contains(fixture.home.path().to_str().unwrap()));
    }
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
    let c = fixture.create("codex").await;
    accepted(&fixture.dispatcher.dispatch(send(&a, "busy", "hang")).await);
    fixture.wait_logs("descendant", 1).await;
    let limited_dispatcher = fixture.dispatcher.clone();
    let limited_agent = b.clone();
    let mut limited_dispatch = tokio::spawn(async move {
        limited_dispatcher
            .dispatch(send(&limited_agent, "limited", "hang"))
            .await
    });
    assert!(
        timeout(Duration::from_millis(50), &mut limited_dispatch)
            .await
            .is_err(),
        "a valid request should wait while the only provider slot is occupied"
    );

    let mut request = send(&a, "unsupported-session-mode", "never run");
    request["sessionMode"] = json!("plan");
    let response = fixture.dispatcher.dispatch(request).await;
    assert_eq!(response["payload"]["accepted"], false);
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
    let canceled = fixture
        .dispatcher
        .dispatch(json!({"type":"cancel_agent_request","requestId":"cancel","agentId":a}))
        .await;
    assert_eq!(canceled["type"], "cancel_agent_response", "{canceled}");
    assert_eq!(canceled["payload"]["agent"]["status"], "idle", "{canceled}");
    let full = timeout(Duration::from_secs(5), &mut limited_dispatch)
        .await
        .expect("cancelling the owner should release a queued request")
        .expect("queued dispatch should not panic");
    // Saturation delays durable admission until a process slot is available; it
    // does not reject the request. Once accepted, the user message is persisted.
    assert_eq!(full["payload"]["accepted"], true);
    fixture.wait_logs("descendant", 2).await;
    let b_timeline = fixture
        .dispatcher
        .storage()
        .timelines
        .tail(&b, 10)
        .await
        .unwrap();
    assert!(
        b_timeline
            .rows
            .iter()
            .any(|row| row.entry.item["text"] == "hang")
    );
    let mut request = send(&c, "unsupported-session-mode", "never run");
    request["sessionMode"] = json!("plan");
    let response = fixture.dispatcher.dispatch(request).await;
    assert_eq!(response["payload"]["accepted"], false);
    assert!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&c, 10)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    let shutdown_dispatcher = fixture.dispatcher.clone();
    let shutdown_agent = c.clone();
    let mut waiting = tokio::spawn(async move {
        shutdown_dispatcher
            .dispatch(send(&shutdown_agent, "shutdown-waiter", "never run"))
            .await
    });
    assert!(
        timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err(),
        "a request should remain queued while the second provider is running"
    );
    assert_eq!(fixture.logs("prompt").await.len(), 2);
    assert_eq!(
        fixture.dispatcher.manager().get(&a).await.unwrap().phase,
        paseo_daemon::manager::AgentPhase::Idle
    );

    fixture.dispatcher.shutdown().await;
    let full = timeout(Duration::from_secs(5), &mut waiting)
        .await
        .expect("shutdown should release provider capacity waiters")
        .expect("waiting dispatch task should not panic");
    assert_eq!(full["payload"]["accepted"], false);
    reaped(fixture.logs("spawn").await).await;
    reaped(fixture.logs("descendant").await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_turns_drain_in_fifo_order_with_idempotency_and_stop_holds() {
    let fixture = Fixture::new(1).await;
    let agent = fixture.create("pi").await;
    let gate = fixture.home.path().join("turn1.gate");
    let first_text = format!("wait-gate:{}", gate.display());

    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "q-1", &first_text))
            .await,
    );
    fixture.wait_logs("prompt", 1).await;

    let mut q2 = send(&agent, "q-2", "second queued");
    q2["activeTurnBehavior"] = json!("queue");
    let r2 = fixture.dispatcher.dispatch(q2.clone()).await;
    accepted(&r2);
    assert_eq!(r2["payload"]["deliveryStatus"], "queued", "{r2}");
    assert_eq!(r2["payload"]["activeTurnBehavior"], "queue", "{r2}");

    // Same messageId + same payload replays idempotently without enqueuing twice.
    let replay = fixture.dispatcher.dispatch(q2).await;
    accepted(&replay);
    assert!(
        replay["payload"]["guidance"]
            .as_str()
            .is_some_and(|g| g.contains("already admitted")),
        "{replay}"
    );

    // Same messageId + different text conflicts before mutating queue.
    let mut conflict_req = send(&agent, "q-2", "mutated text");
    conflict_req["activeTurnBehavior"] = json!("queue");
    let conflict = fixture.dispatcher.dispatch(conflict_req).await;
    assert_eq!(conflict["payload"]["accepted"], false, "{conflict}");

    let mut q3 = send(&agent, "q-3", "third queued");
    q3["activeTurnBehavior"] = json!("queue");
    let r3 = fixture.dispatcher.dispatch(q3).await;
    accepted(&r3);
    assert_eq!(r3["payload"]["deliveryStatus"], "queued", "{r3}");

    // Node dispatches compatible FIFO entries together, retaining each message's receipt.
    tokio::fs::write(&gate, b"go").await.unwrap();
    let prompts = fixture.wait_logs("prompt", 2).await;
    assert_eq!(prompts[0]["text"], first_text);
    let batch = prompts[1]["text"].as_str().unwrap();
    assert!(batch.find("second queued").unwrap() < batch.find("third queued").unwrap());
    assert!(batch.contains("message-id=\"q-2\"") && batch.contains("message-id=\"q-3\""));
    fixture.wait_idle(&agent).await;

    // Stop retains pending entries as held: they must neither drain nor vanish.
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "hang-1", "hang"))
            .await,
    );
    let descendants = fixture.wait_logs("descendant", 1).await;
    let mut dropped = send(&agent, "q-drop", "must not run after cancel");
    dropped["activeTurnBehavior"] = json!("queue");
    let r_drop = fixture.dispatcher.dispatch(dropped).await;
    accepted(&r_drop);
    assert_eq!(r_drop["payload"]["deliveryStatus"], "queued", "{r_drop}");

    let cancel = fixture
        .dispatcher
        .dispatch(json!({"type":"cancel_agent_request","requestId":"c1","agentId":agent}))
        .await;
    assert_eq!(cancel["type"], "cancel_agent_response", "{cancel}");
    fixture.wait_idle(&agent).await;
    sleep(Duration::from_millis(80)).await;
    assert_eq!(fixture.logs("prompt").await.len(), 3);
    let queue=fixture.dispatcher.dispatch(json!({"type":"agent.queue.sync.request","requestId":"list-held","args":{"agentId":agent}})).await;
    assert_eq!(
        queue["payload"]["snapshot"]["meta"]["held"], true,
        "{queue}"
    );
    assert_eq!(
        queue["payload"]["snapshot"]["items"][0]["value"]["id"],
        "q-drop"
    );
    let withdrawn=fixture.dispatcher.dispatch(json!({"type":"agent.queue.withdraw.request","requestId":"withdraw-held","agentId":agent,"messageId":"q-drop"})).await;
    assert_eq!(withdrawn["payload"]["withdrawn"], true, "{withdrawn}");
    reaped(descendants).await;
    fixture.dispatcher.shutdown().await;
    reaped(fixture.logs("spawn").await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claude_and_codex_permission_prompts_resolve_end_to_end_over_websocket() {
    let fixture = Fixture::new(2).await;
    let server = fixture.server().await;
    let mut control = connect(server.local_addr()).await;
    let mut observer = connect(server.local_addr()).await;

    // 1) Claude allow with updatedInput + deny with message
    let claude = fixture.create("claude").await;
    let ack = call(
        &mut observer,
        json!({"type":"agent.timeline.set_subscription.request","requestId":"sub-c","agentIds":[claude]}),
    )
    .await;
    assert_eq!(ack["type"], "agent.timeline.set_subscription.response");
    accepted(&call(&mut control, send(&claude, "c-perm", "perm-request")).await);

    let perm_id = loop {
        let msg = receive(&mut observer).await;
        assert_eq!(msg["type"], "agent_stream", "{msg}");
        let ev = &msg["payload"]["event"];
        if ev["type"] == "permission_requested" {
            assert_eq!(ev["request"]["name"], "Bash");
            assert_eq!(ev["request"]["provider"], "claude");
            break ev["request"]["id"].as_str().unwrap().to_owned();
        }
    };

    // Snapshot reflects the live pending permission.
    let fetched = call(
        &mut control,
        json!({"type":"fetch_agent_request","requestId":"f-c","agentId":claude}),
    )
    .await;
    assert_eq!(
        fetched["payload"]["agent"]["pendingPermissions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        fetched["payload"]["agent"]["pendingPermissions"][0]["id"],
        perm_id
    );

    // Reply allow with updatedInput.
    let resolved = call(
        &mut control,
        json!({
            "type": "agent_permission_response",
            "agentId": claude,
            "requestId": perm_id,
            "response": { "behavior": "allow", "updatedInput": { "command": "echo rewritten" } }
        }),
    )
    .await;
    assert_eq!(resolved["type"], "agent_permission_resolved", "{resolved}");
    assert_eq!(resolved["payload"]["requestId"], perm_id);

    let mut saw_resolved = false;
    let mut saw_output = false;
    loop {
        let msg = receive(&mut observer).await;
        assert_eq!(msg["type"], "agent_stream", "{msg}");
        let ev = &msg["payload"]["event"];
        if ev["type"] == "permission_resolved" {
            assert_eq!(ev["requestId"], perm_id);
            saw_resolved = true;
        } else if ev["type"] == "timeline" && ev["item"]["type"] == "assistant_message" {
            assert_eq!(ev["item"]["text"], "perm-allow:echo rewritten");
            saw_output = true;
        } else if ev["type"] == "turn_completed" {
            break;
        } else {
            assert_ne!(ev["type"], "turn_failed", "unexpected failure: {ev}");
        }
    }
    assert!(saw_resolved && saw_output);
    let fetched_after = call(
        &mut control,
        json!({"type":"fetch_agent_request","requestId":"f-c2","agentId":claude}),
    )
    .await;
    assert!(
        fetched_after["payload"]["agent"]["pendingPermissions"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // 2) Codex rejects updatedInput while keeping pending permission alive, then accepts clean allow.
    let codex = fixture.create("codex").await;
    let ack2 = call(
        &mut observer,
        json!({"type":"agent.timeline.set_subscription.request","requestId":"sub-x","agentIds":[claude, codex]}),
    )
    .await;
    assert_eq!(ack2["type"], "agent.timeline.set_subscription.response");
    accepted(&call(&mut control, send(&codex, "x-perm", "perm-request")).await);

    let codex_perm_id = loop {
        let msg = receive(&mut observer).await;
        assert_eq!(msg["type"], "agent_stream", "{msg}");
        let ev = &msg["payload"]["event"];
        if ev["type"] == "permission_requested" {
            assert_eq!(ev["request"]["name"], "CodexBash");
            break ev["request"]["id"].as_str().unwrap().to_owned();
        }
    };

    let bad = call(
        &mut control,
        json!({
            "type": "agent_permission_response",
            "agentId": codex,
            "requestId": codex_perm_id,
            "response": { "behavior": "allow", "updatedInput": { "command": "blocked" } }
        }),
    )
    .await;
    assert_eq!(bad["type"], "rpc_error", "{bad}");
    assert_eq!(bad["payload"]["code"], "INVALID_REQUEST", "{bad}");

    let ok = call(
        &mut control,
        json!({
            "type": "agent_permission_response",
            "agentId": codex,
            "requestId": codex_perm_id,
            "response": { "behavior": "allow" }
        }),
    )
    .await;
    assert_eq!(ok["type"], "agent_permission_resolved", "{ok}");

    let mut saw_codex_text = false;
    loop {
        let msg = receive(&mut observer).await;
        let ev = &msg["payload"]["event"];
        if ev["type"] == "timeline" && ev["item"]["type"] == "assistant_message" {
            assert_eq!(ev["item"]["text"], "codex-perm:accept");
            saw_codex_text = true;
        } else if ev["type"] == "turn_completed" {
            break;
        } else {
            assert_ne!(ev["type"], "turn_failed", "unexpected failure: {ev}");
        }
    }
    assert!(saw_codex_text);

    // 3) Claude deny with message completes cleanly and clears pendingPermissions.
    accepted(&call(&mut control, send(&claude, "c-deny", "perm-request")).await);
    let deny_perm_id = loop {
        let msg = receive(&mut observer).await;
        let ev = &msg["payload"]["event"];
        if ev["type"] == "permission_requested" {
            break ev["request"]["id"].as_str().unwrap().to_owned();
        }
    };
    let denied = call(
        &mut control,
        json!({
            "type": "agent_permission_response",
            "agentId": claude,
            "requestId": deny_perm_id,
            "response": { "behavior": "deny", "message": "not allowed" }
        }),
    )
    .await;
    assert_eq!(denied["type"], "agent_permission_resolved", "{denied}");
    let mut saw_deny_text = false;
    loop {
        let msg = receive(&mut observer).await;
        let ev = &msg["payload"]["event"];
        if ev["type"] == "timeline" && ev["item"]["type"] == "assistant_message" {
            assert_eq!(ev["item"]["text"], "perm-deny:not allowed");
            saw_deny_text = true;
        } else if ev["type"] == "turn_completed" {
            break;
        } else {
            assert_ne!(ev["type"], "turn_failed", "unexpected failure: {ev}");
        }
    }
    assert!(saw_deny_text);

    control.close(None).await.unwrap();
    observer.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    fixture.dispatcher.shutdown().await;
    reaped(fixture.logs("spawn").await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resume_agent_unarchives_persisted_session_and_applies_runtime_updates() {
    let fixture = Fixture::new(2).await;
    let server = fixture.server().await;
    let mut client = connect(server.local_addr()).await;

    let claude = fixture.create("claude").await;
    accepted(&call(&mut client, send(&claude, "r-1", "seed session")).await);
    fixture.wait_idle(&claude).await;

    let fetched = call(
        &mut client,
        json!({"type":"fetch_agent_request","requestId":"f1","agentId":claude}),
    )
    .await;
    let agent = &fetched["payload"]["agent"];
    assert_eq!(agent["capabilities"]["supportsSessionPersistence"], true);
    let persistence = agent["persistence"].clone();
    assert_eq!(persistence["provider"], "claude", "{agent}");
    assert_eq!(
        persistence["sessionId"], "claude-offline-session",
        "{agent}"
    );

    // Archive agent, then formally resume it via handle + overrides.
    let archived = call(
        &mut client,
        json!({"type":"archive_agent_request","requestId":"arch1","agentId":claude}),
    )
    .await;
    assert_eq!(archived["type"], "agent_archived", "{archived}");

    let resumed = call(
        &mut client,
        json!({
            "type": "resume_agent_request",
            "requestId": "res1",
            "handle": persistence,
            "overrides": {
                "title": "Resumed Claude",
                "model": "claude-sonnet-4-5",
                "thinkingOptionId": "high"
            }
        }),
    )
    .await;
    assert_eq!(resumed["type"], "status", "{resumed}");
    assert_eq!(resumed["payload"]["status"], "agent_resumed", "{resumed}");
    assert_eq!(resumed["payload"]["agentId"], claude, "{resumed}");
    assert_eq!(resumed["payload"]["agent"]["title"], "Resumed Claude");
    assert_eq!(resumed["payload"]["agent"]["model"], "claude-sonnet-4-5");
    assert_eq!(resumed["payload"]["agent"]["thinkingOptionId"], "high");
    assert_eq!(resumed["payload"]["agent"]["archivedAt"], Value::Null);
    assert!(resumed["payload"]["timelineSize"].as_f64().unwrap() >= 2.0);

    // Update name/labels, model, and thinking level durably.
    let upd = call(
        &mut client,
        json!({
            "type": "update_agent_request",
            "requestId": "u1",
            "agentId": claude,
            "name": "Renamed Agent",
            "labels": { "team": "core" }
        }),
    )
    .await;
    assert_eq!(upd["type"], "update_agent_response", "{upd}");
    assert_eq!(upd["payload"]["accepted"], true);

    let set_m = call(
        &mut client,
        json!({
            "type": "set_agent_model_request",
            "requestId": "m1",
            "agentId": claude,
            "modelId": "claude-opus-4"
        }),
    )
    .await;
    assert_eq!(set_m["type"], "set_agent_model_response", "{set_m}");
    assert_eq!(set_m["payload"]["accepted"], true);

    let set_t = call(
        &mut client,
        json!({
            "type": "set_agent_thinking_request",
            "requestId": "t1",
            "agentId": claude,
            "thinkingOptionId": "max"
        }),
    )
    .await;
    assert_eq!(set_t["type"], "set_agent_thinking_response", "{set_t}");
    assert_eq!(set_t["payload"]["accepted"], true);

    // Follow-up turn executes cleanly on the resumed agent.
    accepted(&call(&mut client, send(&claude, "r-2", "after resume")).await);
    fixture.wait_idle(&claude).await;

    let fetched2 = call(
        &mut client,
        json!({"type":"fetch_agent_request","requestId":"f2","agentId":claude}),
    )
    .await;
    assert_eq!(fetched2["payload"]["agent"]["title"], "Renamed Agent");
    assert_eq!(fetched2["payload"]["agent"]["labels"]["team"], "core");
    assert_eq!(fetched2["payload"]["agent"]["model"], "claude-opus-4");
    assert_eq!(fetched2["payload"]["agent"]["thinkingOptionId"], "max");

    // Null handle fails explicitly.
    let bad = call(
        &mut client,
        json!({"type":"resume_agent_request","requestId":"res-null","handle":null}),
    )
    .await;
    assert_eq!(bad["type"], "rpc_error", "{bad}");

    client.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    fixture.dispatcher.shutdown().await;
    reaped(fixture.logs("spawn").await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wait_for_finish_observes_timeout_completion_and_permission_prompts() {
    let fixture = Fixture::new(2).await;
    let server = fixture.server().await;
    let mut client = connect(server.local_addr()).await;

    // 1) Timeout while gated turn is running, then idle with lastMessage after release.
    let pi = fixture.create("pi").await;
    let gate = fixture.home.path().join("wait-finish.gate");
    let gated_text = format!("wait-gate:{}", gate.display());
    accepted(&call(&mut client, send(&pi, "wf-1", &gated_text)).await);
    fixture.wait_logs("prompt", 1).await;

    let timed_out = call(
        &mut client,
        json!({"type":"wait_for_finish_request","requestId":"w1","agentId":pi,"timeoutMs":60}),
    )
    .await;
    assert_eq!(timed_out["type"], "wait_for_finish_response", "{timed_out}");
    assert_eq!(timed_out["payload"]["status"], "timeout", "{timed_out}");

    let gate_clone = gate.clone();
    tokio::spawn(async move {
        sleep(Duration::from_millis(40)).await;
        tokio::fs::write(&gate_clone, b"go").await.unwrap();
    });
    let completed = call(
        &mut client,
        json!({"type":"wait_for_finish_request","requestId":"w2","agentId":pi,"timeoutMs":5000}),
    )
    .await;
    assert_eq!(completed["type"], "wait_for_finish_response", "{completed}");
    assert_eq!(completed["payload"]["status"], "idle", "{completed}");
    assert_eq!(completed["payload"]["lastMessage"], gated_text);

    // 2) Permission prompt wakes wait_for_finish with status="permission", then resolves to idle.
    let claude = fixture.create("claude").await;
    accepted(&call(&mut client, send(&claude, "wf-perm", "perm-request")).await);
    let perm_wait = call(
        &mut client,
        json!({"type":"wait_for_finish_request","requestId":"w3","agentId":claude,"timeoutMs":5000}),
    )
    .await;
    assert_eq!(perm_wait["type"], "wait_for_finish_response", "{perm_wait}");
    assert_eq!(perm_wait["payload"]["status"], "permission", "{perm_wait}");
    let perm_id = perm_wait["payload"]["final"]["pendingPermissions"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    let resolved = call(
        &mut client,
        json!({
            "type": "agent_permission_response",
            "agentId": claude,
            "requestId": perm_id,
            "response": { "behavior": "allow", "updatedInput": { "command": "echo waited" } }
        }),
    )
    .await;
    assert_eq!(resolved["type"], "agent_permission_resolved", "{resolved}");

    let after_perm = call(
        &mut client,
        json!({"type":"wait_for_finish_request","requestId":"w4","agentId":claude,"timeoutMs":5000}),
    )
    .await;
    assert_eq!(
        after_perm["type"], "wait_for_finish_response",
        "{after_perm}"
    );
    assert_eq!(after_perm["payload"]["status"], "idle", "{after_perm}");
    assert_eq!(
        after_perm["payload"]["lastMessage"],
        "perm-allow:echo waited"
    );

    client.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    fixture.dispatcher.shutdown().await;
    reaped(fixture.logs("spawn").await).await;
}

#[path = "provider_dispatch/questions.rs"]
mod questions;

#[path = "provider_dispatch/steer.rs"]
mod steer;
