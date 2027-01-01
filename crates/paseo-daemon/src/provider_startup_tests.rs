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
use std::{
    os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt},
    path::Path,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{Mutex, OwnedMutexGuard, oneshot},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
static STARTUP_TEST_LOCK: OnceLock<Arc<Mutex<()>>> = OnceLock::new();
const FAULT: &str = r#"
def startup_fault():
    descendant()
    # Saturate the capture, then leave diagnostic words and private canaries.
    os.write(2, b'x' * 24000 + b'\nerror: module not found /CANARY_PRIVATE/path\nAuthorization: Bearer CANARY_BEARER\npassword=CANARY_PASSWORD\nhttps://u:CANARY_URL@example.test\n')
    if fault.startswith('signal-'):
        os.kill(os.getpid(), int(fault.split('-', 1)[1]))
    if 'exit' in fault:
        sys.exit(23)
    if fault == 'protocol':
        os.write(1, b'CANARY_INVALID_PROTOCOL_FRAME\n')
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True:
        time.sleep(0.01)
def startup_pressure():
    marker = os.environ['STARTUP_STRESS_FILE']
    if not Path(marker).exists():
        return
    import fcntl, resource
    if sys.platform.startswith('linux'):
        # Limit the offline peer, not the daemon/test runner or the host.
        # Every peer shares one allowed CPU and has its own 64 MiB address cap.
        os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
        cap = 64 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))
    state_path = Path(marker + '.state')
    with state_path.open('a+') as state:
        fcntl.flock(state, fcntl.LOCK_EX)
        state.seek(0)
        values = state.read().strip().split(',')
        active, peak = (map(int, values) if len(values) == 2 else (0, 0))
        active += 1
        peak = max(peak, active)
        state.seek(0)
        state.truncate()
        state.write(f'{active},{peak}')
        state.flush()
        fcntl.flock(state, fcntl.LOCK_UN)
    # Keep a bounded resident working set and do CPU work as well as sleeping;
    # this makes the cap meaningful without risking host-wide resource exhaustion.
    working_set = bytearray(8 * 1024 * 1024)
    for offset in range(0, len(working_set), 4096):
        working_set[offset] = (offset // 4096) & 0xff
    checksum = sum((value * 17) % 251 for value in range(300_000))
    assert checksum > 0
    time.sleep(0.2)
    with state_path.open('r+') as state:
        fcntl.flock(state, fcntl.LOCK_EX)
        state.seek(0)
        values = state.read().strip().split(',')
        active, peak = map(int, values)
        state.seek(0)
        state.truncate()
        state.write(f'{active - 1},{peak}')
        state.flush()
        fcntl.flock(state, fcntl.LOCK_UN)
fault = Path(os.environ['STARTUP_FAULT_FILE']).read_text()
peer_started = time.monotonic_ns()
log('startup_stdio', pipes=[os.fstat(fd).st_ino for fd in (0, 1, 2)])
startup_pressure()
if fault in ('exit', 'timeout', 'protocol') or fault.startswith('signal-'):
    startup_fault()
"#;
struct Fixture {
    home: tempfile::TempDir,
    cwd: tempfile::TempDir,
    socket: Socket,
    shutdown: ShutdownCoordinator,
    task: Option<JoinHandle<std::io::Result<()>>>,
    _serial: OwnedMutexGuard<()>,
}
impl Fixture {
    async fn new() -> Self {
        Self::with_limits(1, 4, Duration::from_secs(1)).await
    }

    async fn with_limits(
        max_processes: usize,
        max_starting_processes: usize,
        startup_timeout: Duration,
    ) -> Self {
        Self::with_timeouts(
            max_processes,
            max_starting_processes,
            startup_timeout,
            ProviderLaunchConfig::default().worker_idle_timeout,
        )
        .await
    }

    async fn with_timeouts(
        max_processes: usize,
        max_starting_processes: usize,
        startup_timeout: Duration,
        idle_timeout: Duration,
    ) -> Self {
        let serial = STARTUP_TEST_LOCK
            .get_or_init(|| Arc::new(Mutex::new(())))
            .clone()
            .lock_owned()
            .await;
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        // Add deterministic faults before handshake or before first native
        // turn admission, while preserving normal provider protocol behavior.
        let peer = include_str!("../tests/fixtures/provider_peer.py")
            .replace("turn = None", &format!("{FAULT}\nturn = None"))
            .replace(
                "log(\"prompt\", text=text,",
                "log('prompt', peer=os.getpid(), startup_ns=time.monotonic_ns()-peer_started, text=text,",
            )
            .replace("    if provider == \"pi\":\n        if kind == \"get_state\":", "    if fault.startswith('turn-') and kind in ('prompt', 'user', 'turn/start'):\n        startup_fault()\n    if provider == \"pi\":\n        if kind == \"get_state\":")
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
            opencode: home.path().join("missing-opencode"),
            max_processes,
            max_starting_processes,
            // Present in integration-test builds: exercise the real guardian
            // without changing the lib-test fixture or using a production home.
            supervisor_binary: option_env!("CARGO_BIN_EXE_paseo-daemon").map(Into::into),
            startup_timeout,
            shutdown_timeout: Duration::from_millis(100),
            worker_idle_timeout: idle_timeout,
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
                (
                    "STARTUP_STRESS_FILE".into(),
                    home.path()
                        .join("startup-stress-enabled")
                        .to_string_lossy()
                        .into_owned(),
                ),
            ]
            .into(),
        };
        let shutdown = ShutdownCoordinator::default();
        let (ready, listening) = oneshot::channel();
        let config = ForegroundConfig {
            home: home.path().to_owned(),
            listen: "127.0.0.1:0".parse().unwrap(),
            mcp_listen: None,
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
            _serial: serial,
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
    async fn concurrent_calls(&mut self, requests: Vec<Value>) -> Vec<Value> {
        let mut pending = requests
            .iter()
            .map(|request| request["requestId"].as_str().unwrap().to_owned())
            .collect::<std::collections::HashSet<_>>();
        for request in requests {
            self.socket
                .send(Message::text(
                    json!({"type":"session","message":request}).to_string(),
                ))
                .await
                .unwrap();
        }
        let mut responses = Vec::with_capacity(pending.len());
        timeout(Duration::from_secs(15), async {
            while !pending.is_empty() {
                let response = receive(&mut self.socket).await;
                if let Some(id) = response["payload"]["requestId"].as_str()
                    && pending.remove(id)
                {
                    responses.push(response);
                }
            }
        })
        .await
        .unwrap();
        responses
    }

    fn create_request(&self, provider: &str, prompt: bool) -> Value {
        let mut request = json!({"type":"agent.create.request","requestId":uuid::Uuid::new_v4().to_string(),"agentId":uuid::Uuid::new_v4().to_string(),"config":{"provider":provider,"cwd":self.cwd.path()}});
        if prompt {
            request["initialPrompt"] = json!("offline startup check");
        }
        request
    }
    async fn spawned_processes(&self, expected: usize) -> Vec<Value> {
        timeout(Duration::from_secs(5), async {
            loop {
                let text = tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
                    .await
                    .unwrap_or_default();
                let rows: Vec<Value> = text
                    .lines()
                    .filter_map(|line| serde_json::from_str(line).ok())
                    .filter(|row: &Value| row["kind"] == "spawn")
                    .collect();
                if rows.len() >= expected {
                    return rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("concurrent provider workers must launch real child processes")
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
    // Successful create acknowledges the first turn, not its completion.
    // drive() closes and reaps the peer before publishing idle.
    async fn wait_idle(&mut self, agents: &[Value]) {
        timeout(Duration::from_secs(8), async {
            for agent in agents {
                loop {
                    let response = self
                        .call(json!({
                            "type": "fetch_agent_request",
                            "requestId": uuid::Uuid::new_v4().to_string(),
                            "agentId": agent,
                        }))
                        .await;
                    if response["payload"]["agent"]["status"] == "idle" {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            }
        })
        .await
        .expect("providers did not finish their first turn");
    }

    async fn reaped(&self) {
        let guardians = self.home.path().join("daemon-processes");
        if guardians.try_exists().unwrap() {
            assert!(
                std::fs::read_dir(guardians).unwrap().next().is_none(),
                "stale guardian registration after provider cleanup"
            );
        }
        // The foreground daemon shares this process with unrelated tests.
        // Check only the pipe inodes recorded by this fixture's own peers.
        let open_pipes = std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::metadata(fd.unwrap().path()).ok())
            .filter(|meta| meta.file_type().is_fifo())
            .map(|meta| meta.ino())
            .collect::<std::collections::HashSet<_>>();
        let log = tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
            .await
            .unwrap_or_default();
        for row in log
            .lines()
            .map(|s| serde_json::from_str::<Value>(s).unwrap())
        {
            if row["kind"] == "startup_stdio" {
                for pipe in row["pipes"].as_array().unwrap() {
                    assert!(
                        !open_pipes.contains(&pipe.as_u64().unwrap()),
                        "provider pipe {pipe} still open after cleanup"
                    );
                }
            }
            if let Some(pid) = row["pid"].as_u64() {
                assert!(
                    !Path::new(&format!("/proc/{pid}")).exists(),
                    "{} {} process {pid} not reaped before response: {}",
                    row["provider"],
                    row["kind"],
                    std::fs::read_to_string(format!("/proc/{pid}/status"))
                        .unwrap_or_default()
                        .lines()
                        .find(|line| line.starts_with("State:"))
                        .unwrap_or("state unavailable")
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
        "{provider}/{fault}: {response}"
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
    if category == "timeout" {
        let elapsed = row["elapsed_ms"].as_u64().expect("startup duration");
        assert!((900..5_000).contains(&elapsed), "1s stage deadline: {row}");
    }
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
    let context = row["resource_context"].as_str().unwrap();
    let cleanup_signal = match (category, row["exit_code"].as_i64()) {
        ("timeout", Some(137)) => Some("SIGKILL"),
        ("timeout", Some(143)) => Some("SIGTERM"),
        _ => None,
    };
    if let Some(signal) = cleanup_signal {
        assert!(
            context.contains(&format!("exit_during_cleanup={signal}")),
            "{row}"
        );
    } else {
        assert!(!context.contains("exit_during_cleanup="), "{row}");
    }
    if let Some(signal) = fault.strip_prefix("signal-") {
        let signal: i32 = signal.parse().unwrap();
        let expected_exit = 128 + signal;
        assert_eq!(row["exit_code"], expected_exit, "{row}");
        assert!(
            row["cause"].as_str().unwrap().contains(if signal == 9 {
                "sigkill"
            } else {
                "sigterm"
            }),
            "{row}"
        );
        assert!(
            row["resource_context"]
                .as_str()
                .unwrap()
                .contains("startup_limit=1"),
            "{row}"
        );
    }
    assert!(
        row["resource_context"]
            .as_str()
            .unwrap()
            .contains("process_limit=1"),
        "{row}"
    );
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
        fixture.wait_idle(std::slice::from_ref(&agent)).await;
        // Close the completed run before checking all recorded PIDs.
        fixture
            .call(json!({"type":"cancel_agent_request","requestId":"stop","agentId":agent}))
            .await;
        fixture.reaped().await;
    }
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn daemon_concurrent_workers_timeout_recover_and_keep_daemon_reachable() {
    let mut fixture =
        Fixture::with_timeouts(2, 2, Duration::from_secs(3), Duration::from_millis(350)).await;

    let silent = fixture.create_request("pi", false);
    let silent_agent = silent["agentId"].as_str().unwrap().to_owned();
    assert_eq!(fixture.call(silent).await["type"], "agent.create.response");
    let accepted = fixture
        .call(json!({
            "type":"send_agent_message_request",
            "requestId":"silent-round",
            "agentId":silent_agent,
            "text":"hang"
        }))
        .await;
    assert_eq!(accepted["payload"]["accepted"], true, "{accepted}");

    let active = fixture.create_request("pi", false);
    let active_agent = active["agentId"].as_str().unwrap().to_owned();
    assert_eq!(fixture.call(active).await["type"], "agent.create.response");
    let accepted = fixture
        .call(json!({
            "type":"send_agent_message_request",
            "requestId":"active-round",
            "agentId":active_agent,
            "text":"active-long"
        }))
        .await;
    assert_eq!(accepted["payload"]["accepted"], true, "{accepted}");

    let spawns = fixture.spawned_processes(2).await;
    assert_eq!(
        spawns.len(),
        2,
        "the two workers must overlap as real processes"
    );
    for row in &spawns {
        let pid = row["pid"].as_u64().unwrap();
        assert!(
            Path::new(&format!("/proc/{pid}")).exists(),
            "worker child {pid} exited before concurrent liveness was checked"
        );
    }

    let failed = fixture
        .call(json!({
            "type":"wait_for_finish_request",
            "requestId":"wait-silent",
            "agentId":silent_agent,
            "timeoutMs":5000
        }))
        .await;
    assert_eq!(failed["payload"]["status"], "error", "{failed}");
    let error = failed["payload"]["error"].as_str().unwrap();
    assert!(error.contains("WORKER_LIVENESS_TIMEOUT"), "{failed}");
    assert!(
        error.contains(&format!("workerId={silent_agent}")),
        "{failed}"
    );
    assert!(error.contains("roundId="), "{failed}");
    assert!(error.contains("lastActivityAtUnixMs="), "{failed}");
    assert!(
        error.contains("waitingPhase=provider_event_stream"),
        "{failed}"
    );
    assert!(error.contains("reason=provider_idle_timeout"), "{failed}");
    let settled = fixture.call(json!({
        "type":"wait_for_finish_request", "requestId":"wait-settled", "agentId":silent_agent, "timeoutMs":5000
    })).await;
    assert_eq!(settled["payload"]["status"], "error", "{settled}");
    assert_eq!(settled["payload"]["error"], error);
    let snapshot = &settled["payload"]["final"];
    assert_eq!(snapshot["lastError"], error);
    let diagnostic = &snapshot["metadata"]["paseo.lastFailure"];
    assert_eq!(diagnostic["code"], "WORKER_LIVENESS_TIMEOUT");
    assert_eq!(diagnostic["workerId"], silent_agent);
    assert_eq!(diagnostic["roundId"], diagnostic["turnId"]);

    let active_result = fixture
        .call(json!({
            "type":"wait_for_finish_request",
            "requestId":"wait-active",
            "agentId":active_agent,
            "timeoutMs":5000
        }))
        .await;
    assert_eq!(
        active_result["payload"]["status"], "idle",
        "{active_result}"
    );

    let recovered = fixture
        .call(json!({
            "type":"send_agent_message_request",
            "requestId":"round-after-timeout",
            "agentId":silent_agent,
            "text":"recovered"
        }))
        .await;
    assert_eq!(recovered["payload"]["accepted"], true, "{recovered}");
    let recovered_result = fixture
        .call(json!({
            "type":"wait_for_finish_request",
            "requestId":"wait-recovered",
            "agentId":silent_agent,
            "timeoutMs":5000
        }))
        .await;
    assert_eq!(
        recovered_result["payload"]["status"], "idle",
        "{recovered_result}"
    );

    let all_spawns = fixture.spawned_processes(3).await;
    assert_eq!(
        all_spawns.len(),
        3,
        "timeout recovery must launch a new child process"
    );
    fixture.reaped().await;
    fixture.stop().await;
}

#[path = "../../../tests/fixtures/provider_nofile.rs"]
mod nofile;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_emfile_is_logged_and_a_later_launch_recovers() {
    if nofile::reexec(
        "provider_startup_tests::startup_emfile_is_logged_and_a_later_launch_recovers",
    )
    .is_some()
    {
        return;
    }
    let low = nofile::Limit::lower(128);
    let mut fixture = Fixture::new().await;
    let mut sends = Vec::new();
    for i in 0..3 {
        let create = fixture.create_request("pi", false);
        let agent = create["agentId"].clone();
        assert_eq!(fixture.call(create).await["type"], "agent.create.response");
        sends.push(json!({"type":"send_agent_message_request","requestId":format!("send-{i}"),"agentId":agent,"text":"offline"}));
    }
    // Allow storage operations but not three stdio pipes.
    let held = low.leave_free(5);
    let started = std::time::Instant::now();
    let failed = fixture.call(sends[0].clone()).await;
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "EMFILE became a startup timeout"
    );
    drop(held);
    let cooled = fixture.call(sends[1].clone()).await;
    for response in [failed, cooled] {
        assert_eq!(
            response["type"], "send_agent_message_response",
            "{response}"
        );
        assert_eq!(response["payload"]["accepted"], false, "{response}");
        let message = response["payload"]["error"].as_str().unwrap();
        let id = message
            .strip_prefix("Provider startup failed [resource_exhausted; correlation_id=")
            .unwrap()
            .strip_suffix("]: local file descriptor limit exhausted (EMFILE/ENFILE)")
            .unwrap();
        uuid::Uuid::parse_str(id).unwrap();
        let log = fixture.log_for(id).await;
        assert_eq!(log["event"], "provider_startup_failed");
        assert_eq!(log["stage"], "spawn", "{log}");
        assert_eq!(log["category"], "resource_exhausted");
        let cause = log["cause"].as_str().unwrap();
        assert!(
            cause.contains("Some(24)")
                && cause.contains("fd_exhaustion nofile_soft=")
                && cause.contains("nofile_hard="),
            "{log}"
        );
    }
    assert!(!fixture.home.path().join("peer.jsonl").exists());
    sleep(Duration::from_millis(1050)).await;
    let recovered = fixture.call(sends[2].clone()).await;
    assert_eq!(recovered["payload"]["accepted"], true, "{recovered}");
    fixture.stop().await;
    drop(low);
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
async fn concurrent_provider_startups_are_bounded_and_complete_under_pressure() {
    // Four waves share one end-to-end budget (the CLI's minimum setting).
    let batch_deadline = Duration::from_secs(5);
    let mut fixture = Fixture::with_limits(8, 2, batch_deadline).await;
    tokio::fs::write(
        fixture.home.path().join("startup-stress-enabled"),
        "enabled",
    )
    .await
    .unwrap();
    let requests = (0..8)
        .map(|_| fixture.create_request("pi", true))
        .collect::<Vec<_>>();
    let agents = requests
        .iter()
        .map(|request| request["agentId"].clone())
        .collect::<Vec<_>>();
    let started = std::time::Instant::now();
    let responses = fixture.concurrent_calls(requests).await;
    assert!(
        responses
            .iter()
            .all(|response| response["type"] == "agent.create.response")
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed < batch_deadline,
        "eight queued creates took {elapsed:?}"
    );
    // The first prompt proves get_state completed. Measure each peer separately
    // from before the constrained work, not from the start of the first wave.
    let log = tokio::fs::read_to_string(fixture.home.path().join("peer.jsonl"))
        .await
        .unwrap();
    let mut peers = std::collections::HashSet::new();
    for line in log.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        if row["kind"] == "prompt" {
            let pid = row["peer"].as_u64().unwrap();
            assert!(peers.insert(pid), "duplicate prompt for peer {pid}");
            let startup = Duration::from_nanos(row["startup_ns"].as_u64().unwrap());
            assert!(
                startup < Duration::from_secs(3),
                "peer {pid} took {startup:?}"
            );
        }
    }
    assert_eq!(peers.len(), 8);
    let state = tokio::fs::read_to_string(fixture.home.path().join("startup-stress-enabled.state"))
        .await
        .unwrap();
    let (active, peak) = state.split_once(',').unwrap();
    assert_eq!(
        active.parse::<usize>().unwrap(),
        0,
        "active startups leaked: {state}"
    );
    assert!(
        peak.parse::<usize>().unwrap() <= 2,
        "startup cap exceeded: {state}"
    );
    assert!(
        peak.parse::<usize>().unwrap() >= 2,
        "stress did not overlap startups: {state}"
    );
    fixture.wait_idle(&agents).await;
    fixture.reaped().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sends_can_fill_32_process_slots_through_four_cold_start_slots() {
    let mut fixture = Fixture::with_limits(32, 4, Duration::from_secs(10)).await;
    let gate = fixture.home.path().join("finish");
    let creates: Vec<_> = (0..32)
        .map(|_| fixture.create_request("pi", false))
        .collect();
    let sends = creates
        .iter()
        .map(|create| {
            json!({
                "type":"send_agent_message_request", "requestId":uuid::Uuid::new_v4().to_string(),
                "agentId":create["agentId"], "text":format!("wait-gate:{}", gate.display())
            })
        })
        .collect();
    for response in fixture.concurrent_calls(creates).await {
        assert_eq!(response["type"], "agent.create.response", "{response}");
    }
    // Peers acknowledge the prompt but cannot complete until the gate opens.
    // This checks actual overlap, not just 32 successful serial launches.
    for response in fixture.concurrent_calls(sends).await {
        assert_eq!(response["payload"]["accepted"], true, "{response}");
    }
    let log = tokio::fs::read_to_string(fixture.home.path().join("peer.jsonl"))
        .await
        .unwrap();
    let pids: std::collections::HashSet<_> = log
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|row| row["kind"] == "spawn")
        .map(|row| row["pid"].as_u64().unwrap())
        .collect();
    assert_eq!(pids.len(), 32);
    assert!(
        pids.iter()
            .all(|pid| Path::new(&format!("/proc/{pid}")).exists())
    );
    tokio::fs::write(gate, b"done").await.unwrap();
    fixture.stop().await;
    assert!(
        pids.iter()
            .all(|pid| !Path::new(&format!("/proc/{pid}")).exists())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_admission_deadline_reports_queue_pressure() {
    let mut fixture = Fixture::with_limits(4, 1, Duration::from_millis(150)).await;
    tokio::fs::write(fixture.home.path().join("fault"), "timeout")
        .await
        .unwrap();
    let requests = (0..4)
        .map(|_| fixture.create_request("pi", true))
        .collect::<Vec<_>>();
    let responses = fixture.concurrent_calls(requests).await;
    assert_eq!(responses.len(), 4);
    assert!(
        responses
            .iter()
            .all(|response| response["type"] == "rpc_error")
    );
    let mut queued = 0;
    for response in responses {
        let correlation = response["payload"]["error"]
            .as_str()
            .unwrap()
            .strip_prefix("Provider startup failed [timeout; correlation_id=")
            .unwrap()
            .strip_suffix(']')
            .unwrap();
        let row = fixture.log_for(correlation).await;
        assert_eq!(row["provider"], "pi");
        assert_eq!(row["category"], "timeout");
        let context = row["resource_context"].as_str().unwrap();
        assert!(context.split("; ").any(|v| v == "startup_timeout_s=0"));
        assert!(context.split("; ").any(|v| v == "startup_timeout_ms=150"));
        assert_eq!(row["provider_process_limit"], 4);
        assert!((1..=4).contains(&row["active_provider_processes"].as_u64().unwrap()));
        let termination = match row["exit_code"].as_i64() {
            Some(143) => "sigterm_exit_143",
            Some(137) => "sigkill_or_oom_exit_137",
            _ => "timeout_cancellation",
        };
        assert_eq!(row["termination"], termination);
        assert!(
            (140..5_000).contains(&row["elapsed_ms"].as_u64().unwrap()),
            "{row}"
        );
        assert!(!row.to_string().contains("CANARY"));
        if row["stage"] == "startup_queue" {
            queued += 1;
            assert_eq!(row["cause"], "provider startup queue admission timed out");
            assert!(context.contains("startup_limit=1"));
        } else {
            assert_eq!(row["stage"], "handshake", "{row}");
        }
    }
    assert!(queued > 0, "expected timeout before spawn");
    fixture.reaped().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_sigkill_is_not_reported_as_a_handshake_timeout() {
    let mut fixture = Fixture::new().await;
    tokio::fs::write(fixture.home.path().join("fault"), "signal-9")
        .await
        .unwrap();
    let response = fixture.call(fixture.create_request("pi", true)).await;
    assert_eq!(response["type"], "rpc_error", "{response}");
    check_failure(&fixture, &response, "pi", "killed", "signal-9").await;
    fixture.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_sigterm_is_not_reported_as_a_handshake_timeout() {
    let mut fixture = Fixture::new().await;
    tokio::fs::write(fixture.home.path().join("fault"), "signal-15")
        .await
        .unwrap();
    let response = fixture.call(fixture.create_request("pi", true)).await;
    assert_eq!(response["type"], "rpc_error", "{response}");
    check_failure(&fixture, &response, "pi", "terminated", "signal-15").await;
    fixture.stop().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_startup_failures_keep_each_providers_exit_and_stderr_separate() {
    let mut fixture = Fixture::with_limits(3, 3, Duration::from_secs(5)).await;
    let cases = [
        ("pi", 41, "permission denied"),
        ("claude", 42, "connection refused"),
        ("codex", 43, "module not found"),
    ];
    let mut requests = Vec::new();
    for (provider, code, hint) in cases {
        let path = fixture.home.path().join(format!("{provider}-peer"));
        let peer = tokio::fs::read_to_string(&path).await.unwrap();
        let fault = format!("os.write(2, b'{hint}\\n')\nsys.exit({code})");
        executable(&path, &peer.replace("turn = None", &fault)).await;
        let mut request = fixture.create_request(provider, true);
        request["requestId"] = json!(format!("CANARY_REQUEST_{provider}"));
        requests.push(request);
    }
    let responses = fixture.concurrent_calls(requests).await;
    assert_eq!(responses.len(), cases.len());
    let mut ids = std::collections::HashSet::new();
    for (provider, code, hint) in cases {
        let request = format!("CANARY_REQUEST_{provider}");
        let response = responses
            .iter()
            .find(|r| r["payload"]["requestId"] == request)
            .unwrap();
        let id = response["payload"]["error"]
            .as_str()
            .unwrap()
            .strip_prefix("Provider startup failed [exited; correlation_id=")
            .unwrap()
            .strip_suffix(']')
            .unwrap();
        assert!(ids.insert(uuid::Uuid::parse_str(id).unwrap()));
        let row = fixture.log_for(id).await;
        assert_eq!(row["provider"], provider);
        assert_eq!(row["exit_code"], code);
        assert_eq!(row["stderr"], hint);
        assert!(!row.to_string().contains("CANARY_REQUEST_"));
    }
    fixture.reaped().await;
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_concurrent_signal_failures_release_startup_slots_and_reap_children() {
    let mut fixture = Fixture::with_limits(4, 2, Duration::from_secs(3)).await;
    tokio::fs::write(
        fixture.home.path().join("startup-stress-enabled"),
        "enabled",
    )
    .await
    .unwrap();

    // Repeated overlapping SIGKILL/SIGTERM batches must release both process
    // and startup permits and reap every guardian/descendant before recovery.
    let mut correlations = std::collections::HashSet::new();
    for (batch, (fault, category, exit_code, signal_name)) in [
        ("signal-9", "killed", 137, "sigkill"),
        ("signal-15", "terminated", 143, "sigterm"),
        ("signal-9", "killed", 137, "sigkill"),
        ("signal-15", "terminated", 143, "sigterm"),
    ]
    .into_iter()
    .enumerate()
    {
        tokio::fs::write(fixture.home.path().join("fault"), fault)
            .await
            .unwrap();
        let requests = (0..4)
            .map(|_| fixture.create_request("pi", true))
            .collect::<Vec<_>>();
        let responses = fixture.concurrent_calls(requests).await;
        assert_eq!(responses.len(), 4, "batch {batch}");
        for response in responses {
            assert_eq!(response["type"], "rpc_error", "{response}");
            let message = response["payload"]["error"].as_str().unwrap();
            assert!(
                message.starts_with(&format!(
                    "Provider startup failed [{category}; correlation_id="
                )),
                "batch {batch}: {response}"
            );
            let correlation = message
                .split("correlation_id=")
                .nth(1)
                .unwrap()
                .trim_end_matches(']')
                .to_owned();
            assert!(correlations.insert(correlation.clone()), "duplicate ID");
            let row = fixture.log_for(&correlation).await;
            assert_eq!(row["category"], category, "{row}");
            assert_eq!(row["exit_code"], exit_code, "{row}");
            assert!(
                row["cause"].as_str().unwrap().contains(signal_name),
                "{row}"
            );
            assert!(
                row["resource_context"]
                    .as_str()
                    .unwrap()
                    .contains("startup_limit=2"),
                "{row}"
            );
            assert!(
                row["resource_context"]
                    .as_str()
                    .unwrap()
                    .contains("process_limit=4"),
                "{row}"
            );
        }
        fixture.reaped().await;
    }

    tokio::fs::write(fixture.home.path().join("fault"), "normal")
        .await
        .unwrap();
    let request = fixture.create_request("pi", true);
    let agent = request["agentId"].clone();
    assert_eq!(fixture.call(request).await["type"], "agent.create.response");
    fixture.wait_idle(&[agent]).await;
    fixture.reaped().await;
    fixture.stop().await;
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
async fn first_turn_timeout_reaps_claude_before_blocked_prompt_confirmation() {
    let mut fixture = Fixture::with_limits(1, 1, Duration::from_secs(2)).await;
    let home = fixture.home.path().to_owned();
    tokio::fs::write(home.join("fault"), "turn-timeout")
        .await
        .unwrap();
    let request = fixture.create_request("claude", true);
    let agent = request["agentId"].as_str().unwrap().to_owned();
    let lock_path = home.join(format!("timelines/{agent}.txn.lock"));
    let hold_confirmation = async {
        // The fixture forks only after receiving the first native user frame.
        let pids = timeout(Duration::from_secs(5), async {
            loop {
                let log = tokio::fs::read_to_string(home.join("peer.jsonl"))
                    .await
                    .unwrap_or_default();
                let pids: Vec<_> = log
                    .lines()
                    .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                    .filter(|row| matches!(row["kind"].as_str(), Some("spawn" | "descendant")))
                    .map(|row| row["pid"].as_u64().unwrap())
                    .collect();
                if pids.len() == 2 {
                    break pids;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Claude did not receive the prompt");
        let lock = std::fs::File::open(lock_path).unwrap();
        lock.try_lock()
            .expect("prompt transaction must not have started yet");
        timeout(Duration::from_secs(5), async {
            while pids
                .iter()
                .any(|pid| Path::new(&format!("/proc/{pid}")).exists())
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("provider cleanup blocked on the prompt identity transaction");
        lock
    };
    let response = {
        let call = fixture.call(request);
        tokio::pin!(call);
        let lock = tokio::select! {
            _ = &mut call => panic!("startup completed before observing cleanup"),
            lock = hold_confirmation => lock,
        };
        assert!(
            timeout(Duration::from_millis(100), &mut call)
                .await
                .is_err()
        );
        drop(lock);
        call.await
    };
    check_failure(&fixture, &response, "claude", "timeout", "turn-timeout").await;
    tokio::fs::write(home.join("fault"), "normal")
        .await
        .unwrap();
    let retry = fixture
        .call(
            json!({"type":"send_agent_message_request","requestId":"after-stall",
        "agentId":agent,"text":"offline recovery"}),
        )
        .await;
    assert_eq!(retry["payload"]["accepted"], true, "{retry}");
    fixture.stop().await;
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
