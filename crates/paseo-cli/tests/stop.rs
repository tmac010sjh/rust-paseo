//! Isolated CLI → WS/Unix → daemon → real offline provider process regressions.
use paseo_cli::{client::Client, target::DaemonTarget};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    lifecycle::{
        log_worker::{LogWorker, LogWorkerConfig},
        metrics::RuntimeMetrics,
    },
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, process::Output, sync::Arc, time::Duration};
use tempfile::TempDir;
use tokio::time::{Instant, sleep, timeout};

struct Fixture {
    home: TempDir,
    cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
    log: LogWorker,
}
impl Fixture {
    async fn new(stubborn: bool) -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let original = include_str!("../../paseo-daemon/tests/fixtures/provider_peer.py");
        // Delay native prompt admission while send owns this agent's mutation lock.
        // SIGTERM/abort refusal exercises actual escalation, never a real model.
        let peer = original.replace("            text = message[\"message\"]", r#"            text = message["message"]
            if text == "slow-start":
                log("waiting_start", pid=os.getpid())
                while not Path(os.environ["START_GATE"]).exists(): time.sleep(0.01)
                text = "hang""#)
            .replace("turn = None", "if os.environ.get('IGNORE_STOP') == '1': signal.signal(signal.SIGTERM, signal.SIG_IGN)\nturn = None")
            .replace("        elif kind == \"abort\":", "        elif kind == \"abort\" and os.environ.get(\"IGNORE_STOP\") != \"1\":");
        for name in ["pi", "claude", "codex"] {
            let file = home.path().join(format!("{name}-peer"));
            std::fs::write(&file, &peer).unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let config = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            startup_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_millis(150),
            env: [
                (
                    "DAEMON_PEER_LOG".into(),
                    home.path()
                        .join("peer.jsonl")
                        .to_string_lossy()
                        .into_owned(),
                ),
                (
                    "START_GATE".into(),
                    home.path()
                        .join("start-gate")
                        .to_string_lossy()
                        .into_owned(),
                ),
                (
                    "IGNORE_STOP".into(),
                    if stubborn { "1" } else { "0" }.into(),
                ),
            ]
            .into(),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        let token = dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .unwrap();
        let log = LogWorker::start(
            home.path(),
            "offline-stop".into(),
            LogWorkerConfig::default(),
            Arc::new(RuntimeMetrics::default()),
        )
        .await
        .unwrap();
        dispatcher.bind_control_log(log.handle());
        let mut config = SessionServerConfig::default();
        config.transport.listen = "127.0.0.1:0".parse().unwrap();
        config.transport.unix_socket = Some(home.path().join("session.sock"));
        let server = SessionServer::bind(
            config,
            dispatcher.clone(),
            LocalCredential::from_token(&token).unwrap(),
        )
        .await
        .unwrap();
        assert_ne!(server.local_addr().port(), 6767);
        std::fs::write(home.path().join("paseo.pid"), json!({"pid":std::process::id(),"listen":format!("unix://{}",home.path().join("session.sock").display())}).to_string()).unwrap();
        Self {
            home,
            cwd,
            dispatcher,
            server,
            log,
        }
    }
    async fn create(&self, provider: &str) -> String {
        let workspace = self.dispatcher.dispatch(json!({"type":"workspace.create.request","requestId":"workspace","source":{"kind":"directory","path":self.cwd.path()}})).await;
        assert_eq!(
            workspace["type"], "workspace.create.response",
            "{workspace}"
        );
        let id = uuid::Uuid::new_v4().to_string();
        let response = self.dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":id,"workspaceId":workspace["payload"]["workspace"]["id"],"config":{"provider":provider,"cwd":self.cwd.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        id
    }
    fn command(&self, args: &[&str]) -> tokio::process::Command {
        let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        command
            .env_clear()
            .env("HOME", self.home.path())
            .env("PATH", "/usr/bin:/bin")
            .current_dir(self.cwd.path())
            .arg("--home")
            .arg(self.home.path())
            .args(args)
            .kill_on_drop(true);
        command
    }
    async fn invoke(&self, args: &[&str]) -> Output {
        timeout(Duration::from_secs(15), self.command(args).output())
            .await
            .expect("stop CLI exceeded caller's 15s deadline")
            .unwrap()
    }
    async fn records(&self, kind: &str, count: usize) -> Vec<Value> {
        timeout(Duration::from_secs(10), async {
            loop {
                let rows: Vec<Value> =
                    tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
                        .await
                        .unwrap_or_default()
                        .lines()
                        .map(|line| serde_json::from_str::<Value>(line).unwrap())
                        .filter(|v| v["kind"] == kind)
                        .collect();
                if rows.len() >= count {
                    return rows;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap()
    }
    async fn start(&self, id: &str) {
        let response = self.dispatcher.dispatch(send(id, "hang")).await;
        assert_eq!(response["payload"]["accepted"], true, "{response}");
    }
    async fn finish(self) -> Vec<Value> {
        self.server.shutdown().await.unwrap();
        self.log.shutdown().await.unwrap();
        std::fs::read_to_string(self.home.path().join("daemon.log"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}
fn send(id: &str, text: &str) -> Value {
    json!({"type":"send_agent_message_request","requestId":"send","agentId":id,"messageId":uuid::Uuid::new_v4().to_string(),"text":text})
}
fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}
fn failure(output: Output, code: &str) -> Value {
    assert!(
        !output.status.success(),
        "unexpected success: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let value: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(value["error"]["code"], code, "{value}");
    value
}
fn gone(rows: &[Value]) {
    for row in rows {
        let pid = row["pid"].as_u64().unwrap();
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}")).exists(),
            "process {pid} still exists after acknowledged stop"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_start_returns_diagnostic_before_caller_deadline_and_retry_reaps() {
    let f = Fixture::new(false).await;
    let id = f.create("pi").await;
    let dispatcher = f.dispatcher.clone();
    let request = send(&id, "slow-start");
    let sending = tokio::spawn(async move { dispatcher.dispatch(request).await });
    f.records("waiting_start", 1).await;
    let started = Instant::now();
    let mut command = f.command(&["stop", &id, "--json"]);
    let output = timeout(Duration::from_secs(15), async {
        let control = async {
            sleep(Duration::from_millis(50)).await;
            let probe = timeout(
                Duration::from_secs(2),
                f.invoke(&["inspect", &id, "--json"]),
            )
            .await
            .expect("daemon control connection stalled behind stop");
            assert_eq!(success(probe)["Status"], "running");
        };
        let (output, ()) = tokio::join!(command.output(), control);
        output
    })
    .await;
    let diagnostic_ms = started.elapsed().as_millis();
    if output.is_err() {
        // Also reap the baseline peer when demonstrating the pre-fix failure.
        tokio::fs::write(f.home.path().join("start-gate"), b"go")
            .await
            .unwrap();
        sending.await.unwrap();
        f.dispatcher
            .dispatch(
                json!({"type":"cancel_agent_request","requestId":"baseline-cleanup","agentId":id}),
            )
            .await;
        f.finish().await;
        panic!(
            "stop CLI exceeded caller deadline ({}ms) while daemon remained reachable",
            diagnostic_ms
        );
    }
    let error = failure(output.unwrap().unwrap(), "STOP_TIMEOUT");
    assert!(diagnostic_ms < 15_000);
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("agent_lock"),
        "{error}"
    );
    assert!(
        error["error"]["details"]
            .as_str()
            .unwrap()
            .contains("confirmedStopped=[]")
    );
    let ready = f.invoke(&["inspect", &id, "--json"]).await;
    assert_eq!(success(ready)["Status"], "running");
    // No late stop mutation may execute when the lock eventually opens.
    tokio::fs::write(f.home.path().join("start-gate"), b"go")
        .await
        .unwrap();
    assert_eq!(sending.await.unwrap()["payload"]["accepted"], true);
    f.records("descendant", 1).await;
    assert_eq!(
        success(f.invoke(&["inspect", &id, "--json"]).await)["Status"],
        "running"
    );
    assert_eq!(
        success(f.invoke(&["stop", &id, "--json"]).await)["stoppedCount"],
        1
    );
    gone(&f.records("spawn", 1).await);
    gone(&f.records("descendant", 1).await);
    eprintln!("slow-start stop diagnostic_ms={diagnostic_ms}");
    let logs = f.finish().await;
    assert!(logs.iter().any(|row| row["event"] == "agent_stop"
        && row["phase"] == "agent_lock"
        && row["outcome"] == "timeout"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn running_stubborn_and_already_stopped_workers_are_confirmed_and_missing_is_explicit() {
    let f = Fixture::new(true).await;
    for (index, provider) in ["pi", "claude", "codex"].into_iter().enumerate() {
        let id = f.create(provider).await;
        f.start(&id).await;
        f.records("descendant", index + 1).await;
        let started = Instant::now();
        assert_eq!(
            success(f.invoke(&["stop", &id, "--json"]).await)["agentIds"],
            json!([id])
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        gone(&f.records("spawn", index + 1).await);
        gone(&f.records("descendant", index + 1).await);
        assert_eq!(
            success(f.invoke(&["stop", &id, "--json"]).await)["stoppedCount"],
            1
        );
        eprintln!(
            "{provider} stubborn_stop_ms={}",
            started.elapsed().as_millis()
        );
    }
    failure(
        f.invoke(&["stop", "missing-offline-agent", "--json"]).await,
        "AGENT_NOT_FOUND",
    );
    let missing = f.dispatcher.dispatch(json!({"type":"cancel_agent_request","requestId":"missing","agentId":"missing-offline-agent"})).await;
    assert_eq!(missing["payload"]["code"], "NOT_FOUND", "{missing}");
    let logs = f.finish().await;
    for phase in [
        "agent_lock",
        "queue_hold",
        "timeline_cancel",
        "provider_join",
        "snapshot",
        "complete",
    ] {
        assert!(
            logs.iter().any(|row| row["phase"] == phase
                && row["request_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("cli-"))),
            "missing stage {phase}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_stops_of_ten_workers_leave_fifty_control_connections_responsive() {
    let f = Fixture::new(true).await;
    let mut ids = Vec::new();
    for i in 0..10 {
        let id = f.create(["pi", "claude", "codex"][i % 3]).await;
        f.start(&id).await;
        ids.push(id);
    }
    f.records("descendant", 10).await;
    let started = Instant::now();
    let mut stops = tokio::task::JoinSet::new();
    for id in &ids {
        for _ in 0..2 {
            let mut command = f.command(&["stop", id, "--json"]);
            stops.spawn(async move {
                success(
                    timeout(Duration::from_secs(15), command.output())
                        .await
                        .unwrap()
                        .unwrap(),
                )
            });
        }
    }
    let mut controls = tokio::task::JoinSet::new();
    for _ in 0..50 {
        let home = f.home.path().to_path_buf();
        controls.spawn(async move {
            let started = Instant::now();
            let mut client = Client::connect(&DaemonTarget::Local { home: home.clone() }, &home)
                .await
                .unwrap();
            let response = client
                .request(
                    json!({"type":"fetch_agents_request"}),
                    Duration::from_secs(2),
                )
                .await
                .unwrap();
            assert_eq!(response["entries"].as_array().unwrap().len(), 10);
            started.elapsed()
        });
    }
    while let Some(result) = stops.join_next().await {
        assert_eq!(result.unwrap()["stoppedCount"], 1);
    }
    let mut samples = Vec::new();
    while let Some(result) = controls.join_next().await {
        samples.push(result.unwrap().as_micros());
    }
    samples.sort_unstable();
    assert!(
        samples[49] < 2_000_000,
        "control request starved: {samples:?}"
    );
    gone(&f.records("spawn", 10).await);
    gone(&f.records("descendant", 10).await);
    eprintln!(
        "10 workers / 20 stop CLIs / 50 control connections: elapsed_ms={} control_p50_us={} control_max_us={}",
        started.elapsed().as_millis(),
        samples[25],
        samples[49]
    );
    f.finish().await;
}
