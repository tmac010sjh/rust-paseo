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
    async fn wait_for_control(&self, count: usize, matches: impl Fn(&Value) -> bool) {
        loop {
            let log = tokio::fs::read_to_string(self.home.path().join("daemon.log"))
                .await
                .unwrap();
            let seen = log
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .filter(&matches)
                .count();
            if seen >= count {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    }
    async fn start(&self, id: &str) {
        let response = self.dispatcher.dispatch(send(id, "hang")).await;
        assert_eq!(response["payload"]["accepted"], true, "{response}");
    }
    async fn assert_reusable_after_slow_start(&self, id: &str) {
        assert_eq!(
            success(
                self.invoke(&["send", id, "hang", "--no-wait", "--json"])
                    .await
            )["status"],
            "sent"
        );
        let children = self.records("descendant", 1).await;
        assert_eq!(
            success(self.invoke(&["stop", id, "--json"]).await)["stoppedCount"],
            1
        );
        // Read the full prompt log after stop so a late competing send cannot
        // slip past a snapshot taken at the first acknowledgement.
        let prompts = self.records("prompt", 1).await;
        assert_eq!(prompts.len(), 1);
        assert_eq!(prompts[0]["text"], "hang");
        let peers = self.records("spawn", 2).await;
        assert_eq!(peers.len(), 2);
        gone(&peers);
        gone(&children);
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

fn single_send_completion<'a>(events: &'a [Value], ack: &Value) -> &'a Value {
    let mut completions = events
        .iter()
        .filter(|row| row["event"] == "agent_send_finished");
    let finished = completions.next().unwrap();
    assert!(completions.next().is_none());
    assert_eq!(finished["agent_id"], ack["agent_id"]);
    assert_eq!(finished["request_id"], ack["request_id"]);
    assert_eq!(finished["outcome"], "accepted");
    finished
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_wait_send_during_stop_cleanup_expires_once_and_allows_a_fresh_send() {
    use std::process::Stdio;

    const CALLER_TIMEOUT: Duration = Duration::from_secs(30);

    let f = Fixture::new(true).await;
    let id = f.create("pi").await;
    let prompt = f.cwd.path().join("prompt.txt");
    let send = [
        "send",
        &id,
        "--prompt-file",
        "prompt.txt",
        "--no-wait",
        "--json",
    ];
    let stop = ["stop", &id, "--json"];
    let timed = async |args: &[&str]| {
        let start = Instant::now();
        let child = f
            .command(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // The first request resolves the full ID, the second is the mutation.
        let request = format!("cli-{}-2", child.id().unwrap());
        let output = tokio::time::timeout_at(start + CALLER_TIMEOUT, child.wait_with_output())
            .await
            .expect("CLI exceeded the caller deadline")
            .unwrap();
        let elapsed = start.elapsed();
        eprintln!(
            "{} request_id={request} elapsed_ms={}",
            args[0],
            elapsed.as_millis()
        );
        let budget = if args[0] == "stop" { 15 } else { 25 };
        assert!(
            elapsed < Duration::from_secs(budget),
            "{request} took {elapsed:?}"
        );
        (request, output)
    };

    // Establish a normal send/stop cycle before stalling the next cleanup.
    std::fs::write(&prompt, "hang").unwrap();
    assert_eq!(success(timed(&send).await.1)["status"], "sent");
    f.records("descendant", 1).await;
    assert_eq!(success(timed(&stop).await.1)["stoppedCount"], 1);
    assert_eq!(success(timed(&send).await.1)["status"], "sent");
    f.records("descendant", 2).await;

    // Hold only this agent's registry writer. Cancellation must persist idle
    // before the cleanup owner can release the per-agent mutation lock.
    let agents = f.dispatcher.storage().agents.clone();
    let target = id.clone();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel::<()>();
    let write = tokio::spawn(async move {
        agents
            .update(&target, move |_| {
                entered.send(()).unwrap();
                let _ = gate.recv_timeout(Duration::from_secs(45));
                Ok(())
            })
            .await
            .unwrap()
            .unwrap()
    });
    timeout(Duration::from_secs(5), ready)
        .await
        .unwrap()
        .unwrap();
    std::fs::write(&prompt, "must not arrive").unwrap();
    let probe_status = async || {
        let start = Instant::now();
        let probe = timeout(
            Duration::from_secs(5),
            f.invoke(&["daemon", "status", "--json"]),
        )
        .await
        .expect("daemon status stalled behind agent cleanup");
        assert_eq!(success(probe)["connectedDaemon"], "reachable");
        eprintln!(
            "daemon status reachable elapsed_ms={}",
            start.elapsed().as_millis()
        );
    };
    let blocked = async {
        timeout(
            Duration::from_secs(5),
            f.wait_for_control(2, |row| {
                row["event"] == "agent_stop"
                    && row["agent_id"] == id
                    && row["phase"] == "timeline_cancel"
                    && row["outcome"] == "started"
            }),
        )
        .await
        .expect("stop did not enter timeline cancellation");
        let watchdog = Instant::now() + CALLER_TIMEOUT;
        let result = timed(&send).await;
        // Keep the same cleanup blocked through the caller's entire window.
        // The CLI must already have exited and daemon status must still work.
        tokio::time::sleep_until(watchdog).await;
        probe_status().await;
        result
    };
    let stopping = async {
        let owner = timed(&stop).await;
        // The stop CLI has left, but cleanup and the queued send are still live.
        probe_status().await;
        (owner, timed(&stop).await)
    };
    let ((owner, follow_up), (send_id, rejected)) = tokio::join!(stopping, blocked);
    release
        .send(())
        .expect("cleanup gate expired before the probe");
    write.await.unwrap();
    let (stop_id, stopped) = owner;
    let (retry_id, retry) = follow_up;
    for (output, code, phase) in [
        (stopped, "STOP_TIMEOUT", "timeline_cancel"),
        (retry, "STOP_TIMEOUT", "agent_lock"),
        (rejected, "SEND_ADMISSION_TIMEOUT", "agent_lock"),
    ] {
        assert!(output.stdout.is_empty());
        let error = failure(output, code);
        assert!(
            error["error"]["message"].as_str().unwrap().contains(phase),
            "{error}"
        );
    }

    // A new command must get through after cleanup. The expired send must
    // never reach the provider or the durable user timeline, even later.
    std::fs::write(&prompt, "hang").unwrap();
    assert_eq!(success(timed(&send).await.1)["status"], "sent");
    f.records("descendant", 3).await;
    assert_eq!(success(timed(&stop).await.1)["stoppedCount"], 1);
    let logs = success(f.invoke(&["logs", &id, "--filter", "user", "--json"]).await);
    let messages = logs["items"].as_array().unwrap();
    let mut ids = std::collections::HashSet::new();
    assert_eq!(messages.len(), 3);
    for row in messages {
        assert_eq!(row["text"], "hang");
        assert!(ids.insert(row["messageId"].as_str().unwrap()));
    }
    let prompts = f.records("prompt", 3).await;
    assert_eq!(prompts.len(), 3);
    assert!(prompts.iter().all(|row| row["text"] == "hang"));
    gone(&f.records("spawn", 3).await);
    gone(&f.records("descendant", 3).await);
    let events = f.finish().await;
    let mut send_events = events.iter().filter(|row| row["request_id"] == send_id);
    let ack = send_events.next().unwrap();
    assert!(send_events.next().is_none());
    assert_eq!(ack["event"], "agent_send_ack");
    assert_eq!(ack["request_id"], send_id);
    assert_eq!(ack["agent_id"], id);
    assert_eq!(ack["outcome"], "admission_timeout");
    assert_eq!(ack["phase"], "agent_lock");
    assert!(ack["elapsed_ms"].as_u64().unwrap() >= 20_000);
    for (request, phase) in [(&stop_id, "timeline_cancel"), (&retry_id, "agent_lock")] {
        let expired = events
            .iter()
            .find(|row| {
                row["event"] == "agent_stop"
                    && row["request_id"] == *request
                    && row["agent_id"] == id
                    && row["outcome"] == "timeout"
            })
            .unwrap();
        assert_eq!(expired["phase"], phase);
        assert!(expired["elapsed_ms"].as_u64().unwrap() >= 8_000);
        eprintln!(
            "stop request_id={request} phase={phase} phase_ms={}",
            expired["phase_ms"]
        );
    }
    let cleanups: Vec<_> = events
        .iter()
        .filter(|row| {
            (row["request_id"] == stop_id || row["request_id"] == retry_id)
                && row["outcome"] == "cleanup_complete"
        })
        .collect();
    assert_eq!(cleanups.len(), 1);
    assert_eq!(cleanups[0]["request_id"], stop_id);
    let cleanup_ms = cleanups[0]["elapsed_ms"].as_u64().unwrap();
    assert!(Duration::from_millis(cleanup_ms) >= CALLER_TIMEOUT);
    eprintln!("stop request_id={stop_id} cleanup_complete elapsed_ms={cleanup_ms}");
    eprintln!(
        "send request_id={send_id} phase=agent_lock phase_ms={}",
        ack["phase_ms"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_wait_send_acknowledges_durable_admission_while_provider_startup_is_pending() {
    let f = Fixture::new(false).await;
    let id = f.create("pi").await;
    let other = f.create("pi").await;
    std::fs::write(f.cwd.path().join("prompt.txt"), "slow-start").unwrap();
    let mut command = f.command(&[
        "send",
        &id,
        "--prompt-file",
        "prompt.txt",
        "--no-wait",
        "--json",
    ]);
    let started = Instant::now();
    let first = async {
        let output = timeout(Duration::from_secs(30), command.output()).await;
        (output, started.elapsed())
    };
    let concurrent = async {
        f.records("waiting_start", 1).await;
        let mut blocked = f.command(&["send", &id, "second", "--no-wait", "--json"]);
        let stop = ["stop", &id, "--json"];
        let independent = ["send", &other, "hang", "--no-wait", "--json"];
        tokio::join!(
            timeout(Duration::from_secs(30), blocked.output()),
            f.invoke(&stop),
            f.invoke(&independent),
        )
    };
    let ((output, elapsed), (blocked, stop, independent)) = tokio::join!(first, concurrent);
    // A disconnected CLI does not cancel the daemon's admitted mutation.
    std::fs::write(f.home.path().join("start-gate"), b"go").unwrap();
    f.records("descendant", 2).await;
    for agent in [&id, &other] {
        assert_eq!(
            success(f.invoke(&["stop", agent, "--json"]).await)["stoppedCount"],
            1
        );
    }
    let logs = success(f.invoke(&["logs", &id, "--filter", "user", "--json"]).await);
    assert_eq!(logs["items"].as_array().unwrap().len(), 1);
    let message_id = logs["items"][0]["messageId"].as_str().unwrap();
    let workers = f.records("spawn", 2).await;
    assert_eq!(workers.len(), 2);
    gone(&workers);
    gone(&f.records("descendant", 2).await);
    let events = f.finish().await;
    let acks: Vec<_> = events
        .iter()
        .filter(|row| row["event"] == "agent_send_ack")
        .collect();
    assert_eq!(acks.len(), 2);
    for (phase, outcome) in [
        ("first_turn", "admitted"),
        ("agent_lock", "admission_timeout"),
    ] {
        assert!(acks.iter().any(|row| row["agent_id"] == id
            && row["phase"] == phase
            && row["outcome"] == outcome
            && row["elapsed_ms"].as_u64().unwrap() >= 20_000
            && row["request_id"].as_str().unwrap().starts_with("cli-")));
    }
    // Only the admitted send continues after the deadline. The lock waiter
    // was withdrawn, and the independent send finished before its deadline.
    let admitted = acks
        .iter()
        .find(|row| row["outcome"] == "admitted")
        .unwrap();
    let completion = single_send_completion(&events, admitted);
    assert_eq!(completion["phase"], "first_turn");
    assert!(
        !events
            .iter()
            .any(|row| row["event"] == "agent_send_pending")
    );
    assert!(
        !events
            .iter()
            .any(|row| row.to_string().contains("slow-start"))
    );

    assert_eq!(success(independent)["status"], "sent");
    let rejected = failure(blocked.unwrap().unwrap(), "SEND_ADMISSION_TIMEOUT");
    let stopped = failure(stop, "STOP_TIMEOUT");
    for error in [rejected, stopped] {
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .contains("agent_lock")
        );
    }
    let output = output
        .expect("send exceeded caller's 30s deadline")
        .unwrap();
    assert!(output.stderr.is_empty());
    let receipt = success(output);
    assert!(elapsed < Duration::from_secs(25));
    assert_eq!(receipt["status"], "admitted");
    assert_eq!(receipt["agentId"], id);
    assert_eq!(receipt["messageId"], message_id);
    assert!(!receipt.to_string().contains("slow-start"));
    assert!(!receipt.to_string().contains("prompt.txt"));
    eprintln!("durable send acknowledgement after {elapsed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_wait_send_after_stop_acknowledges_a_blocked_codex_resume_before_the_prompt() {
    let f = Fixture::new(false).await;
    let id = f.create("codex").await;
    f.start(&id).await;
    f.records("descendant", 1).await;
    let stop = ["stop", &id, "--json"];
    assert_eq!(success(f.invoke(&stop).await)["stoppedCount"], 1);
    gone(&f.records("spawn", 1).await);
    gone(&f.records("descendant", 1).await);

    // Hold thread/resume until the receipt, then hold turn/start through
    // the watchdog threshold. The current and longest phases must differ.
    let peer = f.home.path().join("codex-peer");
    let script = std::fs::read_to_string(&peer).unwrap().replace(
        r#"elif kind in ("thread/start", "thread/resume"):"#,
        r#"elif kind in ("thread/start", "thread/resume"):
            if kind == "thread/resume":
                log("waiting_resume")
                while not Path(os.environ["START_GATE"]).exists(): time.sleep(0.01)"#,
    ).replace(
        r#"elif kind == "turn/start":"#,
        r#"elif kind == "turn/start":
            log("waiting_turn")
            while not Path(os.environ["START_GATE"]).with_name("turn-gate").exists(): time.sleep(0.01)"#,
    );
    std::fs::write(peer, script).unwrap();
    std::fs::write(f.cwd.path().join("prompt.txt"), "await-human-steer").unwrap();
    let mut command = f.command(&[
        "send",
        &id,
        "--prompt-file",
        "prompt.txt",
        "--no-wait",
        "--json",
    ]);
    let started = Instant::now();
    let (output, _) = tokio::join!(
        timeout(Duration::from_secs(30), command.output()),
        f.records("waiting_resume", 1),
    );
    let elapsed = started.elapsed();
    let receipt = success(output.expect("send exceeded the caller deadline").unwrap());
    assert!(elapsed < Duration::from_secs(25));
    assert_eq!(receipt["status"], "admitted");
    assert_eq!(receipt["agentId"], id);
    // Verify the receipt against the timeline while thread/resume is still
    // blocked. A write after the gate opens would be too late.
    let saved = success(f.invoke(&["logs", &id, "--filter", "user", "--json"]).await);
    let items = saved["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(receipt["messageId"].is_string());
    assert!(
        items
            .iter()
            .any(|item| item["messageId"] == receipt["messageId"])
    );
    assert!(f.records("waiting_turn", 0).await.is_empty());
    std::fs::write(f.home.path().join("start-gate"), b"go").unwrap();
    f.records("waiting_turn", 1).await;
    timeout(
        Duration::from_secs(15),
        f.wait_for_control(1, |row| {
            row["event"] == "agent_send_pending" && row["agent_id"] == id
        }),
    )
    .await
    .expect("no snapshot while the disconnected send still held the lock");
    // A follow-up stop can reach the agent lock after the CLI has exited,
    // while the original send still owns it. Wait for that stop to arrive.
    let release = async {
        let waiting = timeout(
            Duration::from_secs(5),
            f.wait_for_control(2, |row| {
                row["event"] == "agent_stop"
                    && row["agent_id"] == id
                    && row["phase"] == "agent_lock"
                    && row["outcome"] == "started"
            }),
        )
        .await;
        std::fs::write(f.home.path().join("turn-gate"), b"go").unwrap();
        waiting.expect("second stop did not reach the agent lock");
    };
    let (stopped, ()) = tokio::join!(f.invoke(&stop), release);
    assert_eq!(success(stopped)["stoppedCount"], 1);
    gone(&f.records("spawn", 2).await);
    let prompts = f.records("prompt", 2).await;
    let logs = success(f.invoke(&["logs", &id, "--filter", "user", "--json"]).await);
    let events = f.finish().await;

    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[1]["text"], "await-human-steer");
    assert_eq!(logs["items"].as_array().unwrap().len(), items.len());
    let ack = events
        .iter()
        .find(|row| row["event"] == "agent_send_ack")
        .unwrap();
    assert_eq!(ack["agent_id"], id);
    assert_eq!(ack["phase"], "resume_handshake");
    assert_eq!(ack["outcome"], "admitted");
    assert!(ack["elapsed_ms"].as_u64().unwrap() >= 20_000);
    let mut samples = events
        .iter()
        .filter(|row| row["event"] == "agent_send_pending");
    let pending = samples.next().unwrap();
    assert!(samples.next().is_none());
    assert_eq!(pending["agent_id"], id);
    assert_eq!(pending["request_id"], ack["request_id"]);
    assert_eq!(pending["phase"], "first_turn");
    assert_eq!(pending["outcome"], "pending");
    assert!(pending["elapsed_ms"].as_u64().unwrap() >= 30_000);
    assert!(pending["phase_ms"].as_u64().unwrap() < ack["phase_ms"].as_u64().unwrap());
    assert!(!pending.to_string().contains("await-human-steer"));
    let lock = events
        .iter()
        .skip_while(|row| row["event"] != "agent_send_pending")
        .find(|row| {
            row["event"] == "agent_stop"
                && row["agent_id"] == id
                && row["phase"] == "agent_lock"
                && row["outcome"] == "phase_complete"
        })
        .expect("follow-up stop never acquired the agent lock");
    let finished = single_send_completion(&events, ack);
    assert_eq!(finished["phase"], "resume_handshake");
    assert!(finished["phase_ms"].as_u64().unwrap() > ack["phase_ms"].as_u64().unwrap());
    assert!(finished["elapsed_ms"].as_u64().unwrap() >= pending["elapsed_ms"].as_u64().unwrap());
    assert!(!finished.to_string().contains("await-human-steer"));
    eprintln!(
        "resume handshake acknowledgement after {elapsed:?}, resume_ms={}, first_turn_at_ms={}, stop_lock_ms={}",
        finished["phase_ms"], pending["elapsed_ms"], lock["phase_ms"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_slow_start_is_interrupted_by_stop_before_the_native_ack() {
    // Ordinary send does not negotiate sendAckTimeoutMs. The no-wait
    // receipt/continued-owner path is covered independently above.
    let f = Fixture::new(false).await;
    let id = f.create("pi").await;
    std::fs::write(f.cwd.path().join("prompt.txt"), "slow-start").unwrap();
    let mut send = f.command(&["send", &id, "--prompt-file", "prompt.txt", "--json"]);
    let sending = tokio::spawn(async move { send.output().await.unwrap() });
    let waiting = f.records("waiting_start", 1).await;
    let probe = timeout(
        Duration::from_secs(2),
        f.invoke(&["inspect", &id, "--json"]),
    )
    .await
    .expect("daemon control connection stalled behind send");
    assert_eq!(success(probe)["Status"], "running");

    // Keep the peer blocked until both CLI calls return. No retry or gate
    // release should be needed to stop an unregistered native turn.
    let started = Instant::now();
    let (stopped, sent) = timeout(Duration::from_secs(8), async {
        let stopped = f.invoke(&["stop", &id, "--json"]).await;
        gone(&waiting);
        (stopped, sending.await.unwrap())
    })
    .await
    .expect("stop waited for the blocked native prompt");
    eprintln!("slow-start stop_ms={}", started.elapsed().as_millis());
    assert_eq!(success(stopped)["stoppedCount"], 1);
    let error = failure(sent, "DAEMON_REQUEST_FAILED");
    assert!(error["error"]["message"].as_str().unwrap().contains("stop"));
    assert_eq!(
        success(f.invoke(&["inspect", &id, "--json"]).await)["Status"],
        "idle"
    );
    f.assert_reusable_after_slow_start(&id).await;
    let logs = f.finish().await;
    assert!(logs.iter().any(|row| row["event"] == "agent_stop"
        && row["phase"] == "agent_lock"
        && row["outcome"] == "phase_complete"));
    assert!(
        !logs
            .iter()
            .any(|row| row["event"] == "agent_stop" && row["outcome"] == "timeout")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_slow_start_send_returns_before_the_external_deadline_without_stop() {
    // Ordinary send does not negotiate sendAckTimeoutMs. The no-wait
    // receipt/continued-owner path is covered independently above.
    let f = Fixture::new(false).await;
    let id = f.create("pi").await;
    let started = Instant::now();
    let mut first = f.command(&["send", &id, "slow-start", "--json"]);
    let output = timeout(Duration::from_secs(30), async {
        let blocked = async {
            f.records("waiting_start", 1).await;
            let second = timeout(
                Duration::from_secs(8),
                f.invoke(&["send", &id, "must not run", "--json"]),
            )
            .await
            .expect("second send stalled on the same agent lock");
            let error = failure(second, "DAEMON_REQUEST_FAILED");
            assert!(
                error["error"]["message"]
                    .as_str()
                    .unwrap()
                    .contains("agent_lock")
            );
        };
        let (output, ()) = tokio::join!(first.output(), blocked);
        output
    })
    .await
    .expect("send exceeded the caller deadline")
    .unwrap();
    eprintln!("slow-start send_ms={}", started.elapsed().as_millis());
    let error = failure(output, "DAEMON_REQUEST_FAILED");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Send deadline expired")
    );
    gone(&f.records("waiting_start", 1).await);
    // An explicit stop here could hide a stale turn or discard a late send.
    assert_eq!(
        success(f.invoke(&["inspect", &id, "--json"]).await)["Status"],
        "error"
    );
    f.assert_reusable_after_slow_start(&id).await;
    f.finish().await;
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
