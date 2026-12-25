#![cfg(target_os = "linux")]
//! Exercises the real executable: no production home, Provider binary or port.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::lifecycle::pid::{process_identity, read_pid_lock};
use serde_json::{Value, json};
use std::{
    net::SocketAddr, os::unix::fs::PermissionsExt, path::Path, process::Stdio, time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpStream,
    process::{Child, Command},
    time::{sleep, timeout},
};
use tokio_tungstenite::{WebSocketStream, connect_async, tungstenite::Message};

const WAIT: Duration = Duration::from_secs(10);

struct Daemon {
    child: Child,
    address: SocketAddr,
}
impl Daemon {
    fn command(home: &Path) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"));
        command
            .args(["--home"])
            .arg(home)
            .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
            .arg("--pi-binary")
            .arg(home.join("pi-peer"))
            .arg("--claude-binary")
            .arg(home.join("claude-peer"))
            .arg("--codex-binary")
            .arg(home.join("codex-peer"))
            .env("HOME", home)
            .env("PASEO_HOME", home)
            .env("DAEMON_PEER_LOG", home.join("peer.jsonl"))
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        command
    }
    async fn start(home: &Path) -> Self {
        let mut child = Self::command(home).spawn().unwrap();
        let line = timeout(
            WAIT,
            BufReader::new(child.stdout.take().unwrap())
                .lines()
                .next_line(),
        )
        .await
        .unwrap()
        .unwrap()
        .expect("daemon ready line");
        let ready: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(ready["event"], "listening");
        let address: SocketAddr = ready["address"].as_str().unwrap().parse().unwrap();
        assert_ne!(address.port(), 6767);
        Self { child, address }
    }
    async fn connect(&self, home: &Path) -> Peer {
        let (mut ws, _) = connect_async(format!("ws://{}/ws", self.address))
            .await
            .unwrap();
        let token = std::fs::read_to_string(home.join("local-credential")).unwrap();
        ws.send(Message::text(json!({"type":"hello","clientId":"crash-recovery","clientType":"cli","protocolVersion":1,
            "auth":{"kind":"localCredential","token":token.trim()}}).to_string())).await.unwrap();
        let ready: Value = serde_json::from_str(
            timeout(WAIT, ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .to_text()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(ready["message"]["payload"]["status"], "server_info");
        Peer { ws, sequence: 0 }
    }
    async fn stop(&mut self, signal: i32) {
        assert_eq!(
            unsafe { libc::kill(self.child.id().unwrap() as i32, signal) },
            0
        );
        let exit = timeout(Duration::from_secs(17), self.child.wait())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exit.success(), signal != libc::SIGKILL);
    }
}
struct Peer {
    ws: WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
    sequence: usize,
}
impl Peer {
    async fn rpc(&mut self, mut message: Value) -> Value {
        self.sequence += 1;
        let id = format!("lifecycle-{}", self.sequence);
        message["requestId"] = json!(id);
        self.ws
            .send(Message::text(
                json!({"type":"session","message":message}).to_string(),
            ))
            .await
            .unwrap();
        timeout(WAIT, async {
            loop {
                let frame = self.ws.next().await.unwrap().unwrap();
                if let Message::Text(text) = frame {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["message"]["payload"]["requestId"] == id {
                        return frame["message"].clone();
                    }
                }
            }
        })
        .await
        .expect("lifecycle RPC response deadline")
    }
}

fn setup(home: &Path) {
    // This test owns only its daemon's descendants. Adopt orphan guardians so
    // the host's PID 1 reaping policy does not leave test-created zombies.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    let source = include_str!("fixtures/provider_peer.py").replace(
        "child = subprocess.Popen([sys.executable, \"-c\", \"import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)\"])",
        "child = subprocess.Popen([sys.executable, \"-c\", \"import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)\"], start_new_session=True)",
    );
    assert_ne!(source, include_str!("fixtures/provider_peer.py"));
    for name in ["pi", "claude", "codex"] {
        let path = home.join(format!("{name}-peer"));
        std::fs::write(&path, &source).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
}
async fn provider_pids(home: &Path, count: usize) -> Vec<u32> {
    timeout(WAIT, async {
        loop {
            let rows = std::fs::read_to_string(home.join("peer.jsonl")).unwrap_or_default();
            let rows: Vec<Value> = rows
                .lines()
                .filter_map(|line| serde_json::from_str(line).ok())
                .collect();
            if rows
                .iter()
                .filter(|row| row["kind"] == "descendant")
                .count()
                == count
            {
                return rows
                    .iter()
                    .filter(|row| row["kind"] == "spawn" || row["kind"] == "descendant")
                    .map(|row| row["pid"].as_u64().unwrap() as u32)
                    .collect();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
fn guardians(home: &Path) -> Vec<u32> {
    std::fs::read_dir(home.join("daemon-processes"))
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            let value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            assert_eq!(value.as_object().unwrap().len(), 5);
            value["supervisor"]["pid"].as_u64().unwrap() as u32
        })
        .collect()
}
async fn reaped(pids: &[u32]) {
    timeout(WAIT, async {
        loop {
            if pids
                .iter()
                .all(|pid| !Path::new(&format!("/proc/{pid}")).exists())
            {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("all owned user processes must be fully reaped");
}
async fn guardians_exited(pids: &[u32]) {
    timeout(WAIT, async {
        loop {
            let mut alive = false;
            for &pid in pids {
                // Only exact guardian PIDs created by this test may be waited.
                unsafe {
                    libc::waitpid(pid as i32, std::ptr::null_mut(), libc::WNOHANG);
                }
                alive |= process_identity(pid).is_ok();
            }
            if !alive {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn launch_all(home: &Path, peer: &mut Peer) -> Vec<String> {
    let mut ids = Vec::new();
    for provider in ["pi", "claude", "codex"] {
        let id = uuid::Uuid::new_v4().to_string();
        let created = peer.rpc(json!({"type":"agent.create.request","agentId":id,"config":{"provider":provider,"cwd":home}})).await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let run = peer.rpc(json!({"type":"send_agent_message_request","agentId":id,"text":"hang","messageId":format!("run-{provider}")})).await;
        assert!(run["error"].is_null(), "{run}");
        ids.push(id);
    }
    ids
}
async fn launch_pty(home: &Path, peer: &mut Peer) -> Vec<u32> {
    let workspace = peer
        .rpc(json!({"type":"workspace.create.request","source":{"kind":"directory","path":home}}))
        .await;
    let marker = home.join("pty-pids.json");
    // Escaped descendant ignores TERM and survives terminal hangup until the
    // independent PTY subreaper adopts and kills it.
    let code = "import os,signal,subprocess,time,json,sys; c=subprocess.Popen(['/usr/bin/python3','-c','import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)'],start_new_session=True); open(sys.argv[1],'w').write(json.dumps([os.getpid(),c.pid])); time.sleep(3600)";
    let created = peer.rpc(json!({"type":"create_terminal_request","cwd":home,"workspaceId":workspace["payload"]["workspace"]["id"],
        "command":"/usr/bin/python3","args":["-c",code,marker],"size":{"rows":24,"cols":80}})).await;
    assert!(created["payload"]["error"].is_null(), "{created}");
    timeout(WAIT, async {
        loop {
            if let Ok(bytes) = std::fs::read(&marker)
                && let Ok(pids) = serde_json::from_slice(&bytes)
            {
                return pids;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
fn parent_of(pid: u32) -> u32 {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    status
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigkill_reaps_all_provider_and_pty_trees_and_recovers_running_sessions() {
    let home = tempfile::tempdir().unwrap();
    setup(home.path());
    let mut daemon = Daemon::start(home.path()).await;
    let mut peer = daemon.connect(home.path()).await;
    let ids = launch_all(home.path(), &mut peer).await;
    let mut pids = provider_pids(home.path(), 3).await;
    let mut owners = guardians(home.path());
    assert_eq!(owners.len(), 3);
    let terminal = launch_pty(home.path(), &mut peer).await;
    owners.push(parent_of(terminal[0]));
    pids.extend(terminal);
    let old: Value =
        serde_json::from_slice(&std::fs::read(home.path().join("daemon-execution.json")).unwrap())
            .unwrap();
    daemon.stop(libc::SIGKILL).await;
    drop(peer);
    // Restart immediately, while the old guardians may still be cleaning up.
    let mut replacement = Daemon::start(home.path()).await;
    reaped(&pids).await;
    guardians_exited(&owners).await;
    assert!(guardians(home.path()).is_empty());
    let mut peer = replacement.connect(home.path()).await;
    for id in ids {
        let snapshot = peer
            .rpc(json!({"type":"fetch_agent_request","agentId":id}))
            .await;
        assert_eq!(
            snapshot["payload"]["agent"]["status"], "error",
            "{snapshot}"
        );
        assert_eq!(
            snapshot["payload"]["agent"]["lastError"],
            "Daemon interrupted before the session completed"
        );
    }
    let new: Value =
        serde_json::from_slice(&std::fs::read(home.path().join("daemon-execution.json")).unwrap())
            .unwrap();
    assert_ne!(old["executionId"], new["executionId"]);
    replacement.stop(libc::SIGTERM).await;
    assert!(read_pid_lock(home.path()).unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_acknowledges_only_after_guardians_reap_escaped_descendants() {
    let home = tempfile::tempdir().unwrap();
    setup(home.path());
    let mut daemon = Daemon::start(home.path()).await;
    let mut peer = daemon.connect(home.path()).await;
    let ids = launch_all(home.path(), &mut peer).await;
    let pids = provider_pids(home.path(), 3).await;
    let owners = guardians(home.path());
    assert_eq!(owners.len(), 3);
    let began = std::time::Instant::now();
    for id in &ids {
        for _ in 0..2 {
            let stopped = peer
                .rpc(json!({"type":"cancel_agent_request","agentId":id}))
                .await;
            assert_eq!(stopped["type"], "cancel_agent_response", "{stopped}");
            assert_eq!(stopped["payload"]["agent"]["status"], "idle", "{stopped}");
        }
    }
    assert!(began.elapsed() < Duration::from_secs(15));
    // Success is a termination acknowledgement, not just a signal delivery.
    for pid in pids.iter().chain(&owners) {
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "acknowledged PID {pid} is still present"
        );
    }
    assert!(guardians(home.path()).is_empty());
    daemon.stop(libc::SIGTERM).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_drains_live_providers_terminals_and_logs_inside_default_budget() {
    let home = tempfile::tempdir().unwrap();
    setup(home.path());
    let mut daemon = Daemon::start(home.path()).await;
    let mut peer = daemon.connect(home.path()).await;
    launch_all(home.path(), &mut peer).await;
    let mut pids = provider_pids(home.path(), 3).await;
    let owners = guardians(home.path());
    pids.extend(launch_pty(home.path(), &mut peer).await);
    let began = std::time::Instant::now();
    daemon.stop(libc::SIGTERM).await;
    assert!(began.elapsed() < Duration::from_secs(15));
    reaped(&pids).await;
    guardians_exited(&owners).await;
    assert!(guardians(home.path()).is_empty());
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    let log = std::fs::read_to_string(home.path().join("daemon.log")).unwrap();
    let last: Value = serde_json::from_str(log.lines().last().unwrap()).unwrap();
    assert_eq!(last["event"], "stopped");
}
