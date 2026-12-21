//! Offline reproduction of bug-20261216-f17465 through the foreground daemon
//! and real authenticated WebSocket RPCs. No real provider or external service.
#![cfg(target_os = "linux")]
use crate::{
    lifecycle::{
        service::{ForegroundConfig, run_foreground_with_ready},
        shutdown::{ShutdownCoordinator, ShutdownReason},
    },
    provider_runs::ProviderLaunchConfig,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::Path, time::Duration};
use tokio::{
    net::TcpStream,
    sync::oneshot,
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
const FAULT: &str = r#"
def startup_fault():
    descendant()
    # Saturate the capture, then leave diagnostic words and private canaries.
    os.write(2, b'x' * 24000 + b'\nerror: module not found /CANARY_PRIVATE/path\nAuthorization: Bearer CANARY_BEARER\npassword=CANARY_PASSWORD\nhttps://u:CANARY_URL@example.test\n')
    if 'exit' in fault:
        sys.exit(23)
    if fault == 'protocol':
        os.write(1, b'CANARY_INVALID_PROTOCOL_FRAME\n')
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True:
        time.sleep(0.01)
fault = Path(os.environ['STARTUP_FAULT_FILE']).read_text()
if fault in ('exit', 'timeout', 'protocol'):
    startup_fault()
"#;
struct Fixture {
    home: tempfile::TempDir,
    cwd: tempfile::TempDir,
    socket: Socket,
    shutdown: ShutdownCoordinator,
    task: Option<JoinHandle<std::io::Result<()>>>,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        // Add deterministic faults before handshake or before first native
        // turn admission, while preserving normal provider protocol behavior.
        let peer = include_str!("../tests/fixtures/provider_peer.py")
            .replace("turn = None", &format!("{FAULT}\nturn = None"))
            .replace("    if provider == \"pi\":", "    if fault.startswith('turn-') and kind in ('prompt', 'user', 'turn/start'):\n        startup_fault()\n    if provider == \"pi\":")
            .replace("        if kind == \"get_state\":", "        if kind == 'get_state' and fault == 'identity':\n            descendant()\n            os.write(2, b'error invalid native session state\\nAuthorization: Bearer CANARY_IDENTITY_SECRET\\n')\n            pi_reply(message, {})\n            continue\n        if kind == \"get_state\":");
        for provider in ["pi", "claude", "codex"] {
            executable(&home.path().join(format!("{provider}-peer")), &peer).await;
        }
        let agy = include_str!("../../paseo-providers/tests/fixtures/fake_agy.py")
            .replace("assert home == Path.cwd() and home != Path('/home/ubuntu')", "")
            .replace("case = os.environ.get", "log_path = os.environ['DAEMON_PEER_LOG']\ndef log(kind, **fields):\n    with open(log_path, 'a') as f:\n        f.write(json.dumps({'kind':kind, **fields}) + '\\n')\ndef descendant():\n    child = subprocess.Popen([sys.executable, '-c', 'import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)'])\n    log('descendant', pid=child.pid)\nlog('spawn', pid=os.getpid())\ncase = os.environ.get")
            .replace("if case != 'lazy_init':", &format!("{FAULT}\nif case != 'lazy_init':"))
            .replace("    frame = json.loads(line)", "    frame = json.loads(line)\n    if fault.startswith('turn-'):\n        startup_fault()");
        executable(&home.path().join("antigravity-peer"), &agy).await;
        tokio::fs::write(home.path().join("fault"), "normal")
            .await
            .unwrap();
        let providers = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            antigravity: home.path().join("antigravity-peer"),
            max_processes: 1,
            // Present in integration-test builds: exercise the real guardian
            // without changing the lib-test fixture or using a production home.
            supervisor_binary: option_env!("CARGO_BIN_EXE_paseo-daemon").map(Into::into),
            startup_timeout: Duration::from_secs(1),
            shutdown_timeout: Duration::from_millis(100),
            env: [
                (
                    "STARTUP_FAULT_FILE".into(),
                    home.path().join("fault").to_string_lossy().into_owned(),
                ),
                (
                    "DAEMON_PEER_LOG".into(),
                    home.path()
                        .join("peer.jsonl")
                        .to_string_lossy()
                        .into_owned(),
                ),
                ("CANARY_API_TOKEN".into(), "CANARY_ENV_SECRET".into()),
            ]
            .into(),
        };
        let shutdown = ShutdownCoordinator::default();
        let (ready, listening) = oneshot::channel();
        let config = ForegroundConfig {
            home: home.path().to_owned(),
            listen: "127.0.0.1:0".parse().unwrap(),
            unix_socket: None,
            providers,
            creations: Default::default(),
        };
        let task = tokio::spawn(run_foreground_with_ready(
            config,
            shutdown.clone(),
            move |info| {
                ready.send(info.listen.clone()).unwrap();
                Ok(())
            },
        ));
        let address: std::net::SocketAddr = timeout(Duration::from_secs(15), listening)
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .parse()
            .unwrap();
        assert_ne!(address.port(), 6767);
        let (mut socket, _) = client_async(
            format!("ws://{address}"),
            TcpStream::connect(address).await.unwrap(),
        )
        .await
        .unwrap();
        let credential = tokio::fs::read_to_string(home.path().join("local-credential"))
            .await
            .unwrap();
        socket.send(Message::text(json!({"type":"hello","clientId":"startup-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":credential.trim()}}).to_string())).await.unwrap();
        assert_eq!(receive(&mut socket).await["type"], "status");
        Self {
            home,
            cwd,
            socket,
            shutdown,
            task: Some(task),
        }
    }
    async fn call(&mut self, request: Value) -> Value {
        let id = request["requestId"].clone();
        self.socket
            .send(Message::text(
                json!({"type":"session","message":request}).to_string(),
            ))
            .await
            .unwrap();
        timeout(Duration::from_secs(15), async {
            loop {
                let response = receive(&mut self.socket).await;
                if response["payload"]["requestId"] == id {
                    return response;
                }
            }
        })
        .await
        .unwrap()
    }
    fn create_request(&self, provider: &str, prompt: bool) -> Value {
        let mut request = json!({"type":"agent.create.request","requestId":uuid::Uuid::new_v4().to_string(),"agentId":uuid::Uuid::new_v4().to_string(),"config":{"provider":provider,"cwd":self.cwd.path()}});
        if prompt {
            request["initialPrompt"] = json!("offline startup check");
        }
        request
    }
    async fn log_for(&self, correlation: &str) -> Value {
        timeout(Duration::from_secs(5), async {
            loop {
                let text = tokio::fs::read_to_string(self.home.path().join("daemon.log"))
                    .await
                    .unwrap();
                for line in text.lines() {
                    if let Ok(row) = serde_json::from_str::<Value>(line)
                        && row["correlation_id"] == correlation
                    {
                        return row;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("startup error must reach daemon.log with matching ID")
    }
    async fn reaped(&self) {
        let log = tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
            .await
            .unwrap_or_default();
        for row in log
            .lines()
            .map(|s| serde_json::from_str::<Value>(s).unwrap())
        {
            if let Some(pid) = row["pid"].as_u64() {
                assert!(
                    !Path::new(&format!("/proc/{pid}")).exists(),
                    "process {pid} not reaped before response"
                );
            }
        }
    }
    async fn stop(mut self) {
        let _ = self.socket.close(None).await;
        self.shutdown.request(ShutdownReason::Rpc);
        timeout(Duration::from_secs(15), self.task.take().unwrap())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.shutdown.request(ShutdownReason::Rpc);
    }
}
async fn executable(path: &Path, text: &str) {
    tokio::fs::write(path, text).await.unwrap();
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
}
async fn receive(socket: &mut Socket) -> Value {
    loop {
        let frame = timeout(Duration::from_secs(15), socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Message::Text(text) = frame {
            let wrapped: Value = serde_json::from_str(&text).unwrap();
            let response = wrapped["message"].clone();
            // Strict official wire deserialization proves protocol compatibility.
            serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone())
                .unwrap();
            return response;
        }
    }
}
async fn check_failure(
    fixture: &Fixture,
    response: &Value,
    provider: &str,
    category: &str,
    fault: &str,
) -> String {
    let message = response["payload"]["error"].as_str().unwrap();
    assert!(
        message.starts_with(&format!(
            "Provider startup failed [{category}; correlation_id="
        )),
        "{response}"
    );
    let correlation = message
        .split("correlation_id=")
        .nth(1)
        .unwrap()
        .trim_end_matches(']');
    uuid::Uuid::parse_str(correlation).unwrap();
    let row = fixture.log_for(correlation).await;
    assert_eq!(row["event"], "provider_startup_failed");
    assert_eq!(row["provider"], provider);
    assert_eq!(row["category"], category, "{row}");
    assert_eq!(
        row["stage"],
        if fault == "spawn" {
            "spawn"
        } else if fault == "identity" {
            "preparation"
        } else if fault.starts_with("turn-") || provider == "antigravity" {
            "first_turn"
        } else {
            "handshake"
        },
        "{row}"
    );
    assert!(!row["cause"].as_str().unwrap().is_empty());
    if fault == "identity" {
        assert!(
            row["cause"]
                .as_str()
                .unwrap()
                .contains("no session identity")
        );
    }
    if fault == "spawn" {
        // Both direct spawn and guardian exec failure retain OS evidence.
        assert!(row["cause"].as_str().unwrap().contains("NotFound"), "{row}");
        assert!(row["cause"].as_str().unwrap().contains("Some(2)"), "{row}");
    }
    if fault.contains("exit") {
        assert_eq!(row["exit_code"], 23, "{row}");
    }
    if fault != "spawn" {
        let stderr = row["stderr"].as_str().unwrap();
        let expected = if fault == "identity" {
            "error invalid native session state"
        } else {
            "error module not found"
        };
        assert!(stderr.contains(expected), "{row}");
        assert!(stderr.len() <= 2048);
    }
    for value in [message.to_owned(), row.to_string()] {
        assert!(!value.contains("CANARY"), "private evidence leaked");
        assert!(!value.contains(&fixture.home.path().to_string_lossy().to_string()));
        assert!(!value.contains(&fixture.cwd.path().to_string_lossy().to_string()));
    }
    fixture.reaped().await;
    correlation.to_owned()
}
async fn exercise(fault: &str, category: &str) {
    let mut fixture = Fixture::new().await;
    let providers: &[&str] = if fault == "identity" {
        &["pi"]
    } else {
        &["pi", "claude", "codex", "antigravity"]
    };
    for &provider in providers {
        let binary = fixture.home.path().join(format!("{provider}-peer"));
        let saved = tokio::fs::read_to_string(&binary).await.unwrap();
        if fault == "spawn" {
            tokio::fs::remove_file(&binary).await.unwrap();
        } else {
            tokio::fs::write(fixture.home.path().join("fault"), fault)
                .await
                .unwrap();
        }
        let request = fixture.create_request(provider, true);
        let response = fixture.call(request).await;
        assert_eq!(response["type"], "rpc_error", "{response}");
        assert_eq!(response["payload"]["code"], "INTERNAL_ERROR");
        let first_id = check_failure(&fixture, &response, provider, category, fault).await;
        let request = fixture.create_request(provider, false);
        let agent = request["agentId"].clone();
        assert_eq!(fixture.call(request).await["type"], "agent.create.response");
        let response = fixture.call(json!({"type":"send_agent_message_request","requestId":"failed-send","agentId":agent,"text":"offline startup check"})).await;
        assert_eq!(response["type"], "send_agent_message_response");
        assert_eq!(response["payload"]["accepted"], false);
        let second_id = check_failure(&fixture, &response, provider, category, fault).await;
        assert_ne!(first_id, second_id, "each launch owns a new ID");
        if provider != "antigravity" {
            // Provider switches have a distinct legacy response shape. Verify
            // that failures there retain the same diagnostic/log correlation.
            let source = if provider == "claude" { "pi" } else { "claude" };
            let request = fixture.create_request(source, false);
            let agent = request["agentId"].clone();
            assert_eq!(fixture.call(request).await["type"], "agent.create.response");
            let response = fixture
                .call(json!({
                    "type":"agent.provider.switch.request",
                    "requestId":uuid::Uuid::new_v4().to_string(),
                    "agentId":agent,
                    "provider":provider,
                    "messageId":uuid::Uuid::new_v4().to_string(),
                    "text":"offline startup check"
                }))
                .await;
            assert_eq!(response["type"], "agent.provider.switch.response");
            assert_eq!(response["payload"]["accepted"], false);
            let switch_id = check_failure(&fixture, &response, provider, category, fault).await;
            assert_ne!(first_id, switch_id);
            assert_ne!(second_id, switch_id);
        }
        if fault == "spawn" {
            executable(&binary, &saved).await;
        }
        tokio::fs::write(fixture.home.path().join("fault"), "normal")
            .await
            .unwrap();
        // Only one process slot: a leaked permit would reject this new session.
        let request = fixture.create_request(provider, true);
        let agent = request["agentId"].clone();
        let response = fixture.call(request).await;
        assert_eq!(
            response["type"], "agent.create.response",
            "normal recovery: {response}"
        );
        timeout(Duration::from_secs(8), async {
            loop {
                let response = fixture.call(json!({"type":"fetch_agent_request","requestId":"idle-check","agentId":agent})).await;
                if response["payload"]["agent"]["status"] == "idle" { break; }
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        // Close the completed run before checking all recorded PIDs.
        fixture
            .call(json!({"type":"cancel_agent_request","requestId":"stop","agentId":agent}))
            .await;
        fixture.reaped().await;
    }
    fixture.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_missing_pi_identity_keeps_diagnostics_on_create_send_and_switch() {
    exercise("identity", "preparation").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_spawn_failure_is_correlated_and_releases_single_slot() {
    exercise("spawn", "spawn_failed").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_pre_handshake_exit_preserves_safe_stderr_and_code() {
    exercise("exit", "exited").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_protocol_failure_is_not_masked_by_cleanup_exit() {
    exercise("protocol", "protocol").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_timeout_reaps_descendants_and_allows_recovery() {
    exercise("timeout", "timeout").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_first_turn_exit_is_correlated_and_reaped() {
    exercise("turn-exit", "exited").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_first_turn_timeout_keeps_stderr_and_recovers() {
    exercise("turn-timeout", "timeout").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn initial_provider_failure_keeps_agent_identity_inspectable() {
    let mut fixture = Fixture::new().await;
    tokio::fs::write(fixture.home.path().join("fault"), "exit")
        .await
        .unwrap();
    let request = fixture.create_request("pi", true);
    let agent_id = request["agentId"].as_str().unwrap().to_owned();
    let failed = fixture.call(request).await;
    assert_eq!(failed["type"], "rpc_error", "{failed}");

    // The initial provider turn failed, but creation had already committed the
    // Agent identity. It must remain queryable instead of becoming NOT_FOUND.
    let inspected = fixture
        .call(json!({
            "type": "fetch_agent_request",
            "requestId": uuid::Uuid::new_v4().to_string(),
            "agentId": agent_id,
        }))
        .await;
    assert_eq!(inspected["type"], "fetch_agent_response", "{inspected}");
    assert_eq!(inspected["payload"]["error"], Value::Null, "{inspected}");
    assert_eq!(inspected["payload"]["agent"]["id"], agent_id);
    assert_eq!(inspected["payload"]["agent"]["status"], "error");
    assert!(inspected["payload"]["agent"]["lastError"].is_string());

    let record = fixture
        .home
        .path()
        .join("agents")
        .join(paseo_storage::AgentRecord::project_directory(
            fixture.cwd.path().to_str().unwrap(),
        ))
        .join(format!("{agent_id}.json"));
    let persisted: Value = serde_json::from_slice(&tokio::fs::read(record).await.unwrap()).unwrap();
    assert_eq!(persisted["id"], agent_id);
    assert_eq!(persisted["lastStatus"], "error");
    assert!(persisted["lastError"].is_string());
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_agent_still_returns_empty_fetch_response() {
    let mut fixture = Fixture::new().await;
    let missing = uuid::Uuid::new_v4().to_string();
    let response = fixture
        .call(json!({
            "type": "fetch_agent_request",
            "requestId": uuid::Uuid::new_v4().to_string(),
            "agentId": missing,
        }))
        .await;
    assert_eq!(response["type"], "fetch_agent_response", "{response}");
    assert_eq!(response["payload"]["agent"], Value::Null, "{response}");
    assert_eq!(response["payload"]["error"], Value::Null, "{response}");
    fixture.stop().await;
}
