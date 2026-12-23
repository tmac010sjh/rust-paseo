#![cfg(target_os = "linux")]
//! Real EMFILE injection is isolated in a child process. The parent keeps its
//! descriptor budget and owns the clients, so accepts fail in the server only.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    transport::{LocalServer, LocalTransportConfig},
};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(5);

struct ChildServer {
    child: Child,
    input: ChildStdin,
    output: mpsc::Receiver<String>,
}

impl ChildServer {
    fn start() -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "accept_recovery_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("PASEO_ACCEPT_RECOVERY_CHILD", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (sender, output) = mpsc::sync_channel(8);
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if sender.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            input: child.stdin.take().unwrap(),
            output,
            child,
        }
    }

    fn read(&mut self, prefix: &str) -> String {
        let deadline = Instant::now() + WAIT;
        loop {
            let line = self
                .output
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| panic!("missing child marker {prefix}: {error}"));
            if let Some(value) = line.trim().strip_prefix(prefix) {
                return value.to_owned();
            }
        }
    }

    fn command(&mut self, command: &str) {
        writeln!(self.input, "{command}").unwrap();
        self.input.flush().unwrap();
    }
}

impl Drop for ChildServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

async fn send<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>, value: Value) {
    timeout(WAIT, ws.send(Message::text(value.to_string())))
        .await
        .unwrap()
        .unwrap();
}

async fn ping<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>) {
    send(ws, json!({"type":"ping"})).await;
    let frame = timeout(WAIT, ws.next())
        .await
        .unwrap()
        .expect("existing session was aborted")
        .unwrap();
    let value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(value, json!({"type":"pong"}));
}

async fn hello<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>) {
    send(ws, json!({"type":"hello","clientId":"emfile-fixture","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}})).await;
    ping(ws).await;
}

async fn scenario(unix: bool, shutdown_under_pressure: bool) {
    let mut server = ChildServer::start();
    let ready: Value = serde_json::from_str(&server.read("READY ")).unwrap();
    let address = ready["address"].as_str().unwrap();
    let path = ready["socket"].as_str().unwrap();
    let mut healthy = client_async(
        format!("ws://{address}/ws"),
        TcpStream::connect(address).await.unwrap(),
    )
    .await
    .unwrap()
    .0;
    hello(&mut healthy).await;
    server.command("exhaust");
    server.read("EXHAUSTED ");
    // A queued connection makes accept(2) hit the exhausted descriptor table.
    // Keep the trigger open until recovery rather than relying on connection reset.
    let trigger_tcp;
    let trigger_unix;
    if unix {
        trigger_unix = Some(UnixStream::connect(path).await.unwrap());
        trigger_tcp = None;
    } else {
        trigger_tcp = Some(TcpStream::connect(address).await.unwrap());
        trigger_unix = None;
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    ping(&mut healthy).await;
    if shutdown_under_pressure {
        let started = std::time::Instant::now();
        server.command("shutdown");
        server.read("STOPPED ");
        assert!(started.elapsed() < Duration::from_millis(500));
    } else {
        server.command("release");
        server.read("RELEASED ");
        ping(&mut healthy).await;
        // The exact same listeners and server process must accept again.
        let started = std::time::Instant::now();
        if unix {
            let mut fresh = timeout(WAIT, async {
                client_async(
                    "ws://localhost/ws",
                    UnixStream::connect(path).await.unwrap(),
                )
                .await
                .unwrap()
                .0
            })
            .await
            .unwrap();
            hello(&mut fresh).await;
        } else {
            let mut fresh = timeout(WAIT, async {
                client_async(
                    format!("ws://{address}/ws"),
                    TcpStream::connect(address).await.unwrap(),
                )
                .await
                .unwrap()
                .0
            })
            .await
            .unwrap();
            hello(&mut fresh).await;
        }
        assert!(started.elapsed() < Duration::from_secs(2));
        server.command("shutdown");
        server.read("STOPPED ");
    }
    drop((trigger_tcp, trigger_unix));
    assert!(
        !std::path::Path::new(path).exists(),
        "owned socket must be cleaned up"
    );
    timeout(WAIT, async {
        loop {
            if let Some(status) = server.child.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("child failed to exit after STOPPED");
}

#[tokio::test]
async fn accept_recovery_tcp_emfile_preserves_sessions_and_recovers() {
    scenario(false, false).await;
}

#[tokio::test]
async fn accept_recovery_unix_emfile_preserves_sessions_and_recovers() {
    scenario(true, false).await;
}

#[tokio::test]
async fn accept_recovery_shutdown_interrupts_pressure_cooldown() {
    scenario(false, true).await;
}

#[test]
fn accept_recovery_child() {
    if std::env::var_os("PASEO_ACCEPT_RECOVERY_CHILD").is_none() {
        return;
    }
    let (commands, mut command_rx) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            if commands.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async move {
        let home = tempfile::tempdir().unwrap();
        let path = home.path().join("daemon.sock");
        let mut server = LocalServer::bind(
            LocalTransportConfig { unix_socket: Some(path.clone()), ..Default::default() },
            LocalCredential::from_token(TOKEN).unwrap(),
        ).await.unwrap();
        // Serial libtest prints the test name without terminating the line.
        println!("\nREADY {}", json!({"address":server.local_addr().to_string(),"socket":path}));
        std::io::stdout().flush().unwrap();
        let mut held = Vec::new();
        let mut sessions = Vec::new();
        let mut original = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: a valid output pointer, and this process is a dedicated test child.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut original) }, 0);
        loop {
            tokio::select! {
                Some(session) = server.accept() => sessions.push(session),
                Some(command) = command_rx.recv() => match command.as_str() {
                    "exhaust" => {
                        let limited = libc::rlimit { rlim_cur: original.rlim_cur.min(128), ..original };
                        // SAFETY: only lower this child's soft limit, keeping the hard limit.
                        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limited) }, 0);
                        loop {
                            match File::open("/dev/null") {
                                Ok(file) => held.push(file),
                                Err(error) => {
                                    assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                                    break;
                                }
                            }
                        }
                        println!("EXHAUSTED {}", held.len());
                    }
                    "release" => {
                        held.clear();
                        // SAFETY: restore this child's previously read soft limit.
                        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &original) }, 0);
                        println!("RELEASED ok");
                    }
                    "shutdown" => {
                        server.shutdown().await.unwrap();
                        println!("STOPPED ok");
                        std::io::stdout().flush().unwrap();
                        break;
                    }
                    _ => panic!("unknown command"),
                }
            }
            std::io::stdout().flush().unwrap();
        }
    });
}
