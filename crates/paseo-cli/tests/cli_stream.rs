//! Offline wire peers for the shipped CLI. Verify both sides of each request.
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    io,
    process::{Output, Stdio},
    time::{Duration, Instant},
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
struct Peer {
    home: tempfile::TempDir,
    listener: TcpListener,
}
impl Peer {
    async fn new() -> Self {
        Self {
            home: tempfile::tempdir().unwrap(),
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        }
    }
    fn cli(&self, args: &[&str]) -> tokio::process::Command {
        let path = self.home.path();
        let mut cmd = tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        cmd.env_clear()
            .env("HOME", path)
            .env("PASEO_HOME", path)
            .env("PATH", "/usr/bin:/bin")
            .current_dir(path)
            .arg("--host")
            .arg(format!("ws://{}/ws", self.listener.local_addr().unwrap()))
            .args(args)
            .arg("--json")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        cmd
    }
    async fn hello(&self) -> Socket {
        let (stream, _) = timeout(Duration::from_secs(8), self.listener.accept())
            .await
            .expect("CLI did not connect")
            .unwrap();
        let mut ws = timeout(Duration::from_secs(8), accept_async(stream))
            .await
            .expect("CLI did not complete handshake")
            .unwrap();
        let hello = receive(&mut ws).await;
        assert_eq!(hello["type"], "hello");
        assert!(hello.get("auth").is_none());
        ws
    }
}
async fn receive(ws: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(8), ws.next())
        .await
        .expect("no request received")
        .expect("CLI disconnected")
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}
async fn send(ws: &mut Socket, kind: &str, payload: Value) {
    ws.send(Message::text(
        json!({"type":"session","message":{"type":kind,"payload":payload}}).to_string(),
    ))
    .await
    .unwrap();
}
async fn reply(ws: &mut Socket, request: &str, kind: &str, mut payload: Value) -> Value {
    let frame = receive(ws).await;
    assert_eq!(frame["type"], "session");
    let message = &frame["message"];
    assert_eq!(message["type"], request);
    assert!(message["requestId"].is_string());
    payload["requestId"] = message["requestId"].clone();
    send(ws, kind, payload).await;
    message.clone()
}
async fn wait(child: tokio::process::Child) -> Output {
    timeout(Duration::from_secs(8), child.wait_with_output())
        .await
        .expect("CLI failed to terminate")
        .unwrap()
}
fn check<'a>(doc: &'a Value, name: &str) -> &'a Value {
    doc["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn doctor_distinguishes_silent_peer_version_mismatch_and_rpc_failure() {
    for case in [
        "silent",
        "rejected",
        "malformed",
        "protocol",
        "legacy",
        "rpc",
        "connected",
        "missing",
        "disconnected",
    ] {
        let peer = Peer::new().await;
        let start = Instant::now();
        let child = peer.cli(&["doctor"]).spawn().unwrap();
        let mut ws = timeout(Duration::from_secs(5), peer.hello()).await.unwrap();
        match case {
            "silent" => {}
            "rejected" => ws
                .send(Message::text(
                    json!({"type":"hello.rejected","reason":"password_required"}).to_string(),
                ))
                .await
                .unwrap(),
            "malformed" => ws
                .send(Message::text(r#"{"type":"session","message":false}"#))
                .await
                .unwrap(),
            _ => {
                send(&mut ws, "status", json!({"status":"loading"})).await;
                send(&mut ws,"status",json!({"status":"server_info","protocolVersion":if case=="protocol"{2}else{1},"version":"1.2.3.4","features":{"daemonStatusRpc":case!="legacy"}})).await;
                if !matches!(case, "legacy" | "protocol") {
                    let response = match case {
                        "rpc" => json!({"accepted":false}),
                        "missing" => json!({}),
                        _ => {
                            json!({"relay":{"enabled":true,"connected":case=="connected","extra":"omit-me"}})
                        }
                    };
                    let req = reply(
                        &mut ws,
                        "daemon.get_status.request",
                        "daemon.get_status.response",
                        response,
                    )
                    .await;
                    assert_eq!(req["includeProviders"], false);
                }
            }
        }
        let out = wait(child).await;
        assert_eq!(
            out.status.code(),
            Some(i32::from(case == "protocol")),
            "{case}"
        );
        assert!(out.stderr.is_empty());
        assert!(!String::from_utf8_lossy(&out.stdout).contains("omit-me"));
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        let daemon = check(&doc, "daemon");
        let relay = check(&doc, "relay");
        assert_eq!(doc["ok"], case != "protocol");
        let status = match case {
            "protocol" => "error",
            "connected" | "missing" | "disconnected" => "ok",
            _ => "warning",
        };
        assert_eq!(daemon["status"], status, "{case}");
        assert_eq!(
            relay["status"],
            match case {
                "connected" => "ok",
                "disconnected" => "warning",
                _ => "skipped",
            },
            "{case}"
        );
        match case {
            "silent" => {
                assert!(start.elapsed() >= Duration::from_secs(2));
                assert!(daemon["message"].as_str().unwrap().contains("2-second"));
            }
            "rejected" => assert_eq!(daemon["details"]["category"], "authentication"),
            "malformed" => assert_eq!(daemon["details"]["category"], "unreachable"),
            "protocol" => assert!(daemon["message"].as_str().unwrap().contains("incompatible")),
            "rpc" => assert!(
                daemon["message"]
                    .as_str()
                    .unwrap()
                    .contains("status RPC failed")
            ),
            "legacy" => assert_eq!(daemon["details"]["statusRpc"], false),
            _ => assert_eq!(daemon["details"]["version"], "unknown"),
        }
        assert_eq!(std::fs::read_dir(peer.home.path()).unwrap().count(), 0);
    }
}

async fn follow(peer: &Peer, broken: bool) -> (tokio::process::Child, Socket) {
    follow_from(peer, broken, None).await
}

async fn follow_from(
    peer: &Peer,
    broken: bool,
    since: Option<&str>,
) -> (tokio::process::Child, Socket) {
    subscribe(peer, broken, false, since).await
}

async fn subscribe(
    peer: &Peer,
    broken: bool,
    broken_stderr: bool,
    since: Option<&str>,
) -> (tokio::process::Child, Socket) {
    let mut cmd = peer.cli(&["logs", "test-id", "--tail", "0", "--follow"]);
    if let Some(timestamp) = since {
        cmd.args(["--since", timestamp]);
    }
    if broken {
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        cmd.stdout(Stdio::from(writer));
    }
    if broken_stderr {
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        cmd.stderr(Stdio::from(writer));
    }
    let child = cmd.spawn().unwrap();
    let mut ws = peer.hello().await;
    send(&mut ws, "status", json!({"status":"server_info"})).await;
    let agent = json!({"id":"test-id","cwd":peer.home.path(),"provider":"pi","status":"idle","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"});
    let fetch = reply(
        &mut ws,
        "fetch_agent_request",
        "fetch_agent_response",
        json!({"agent":agent}),
    )
    .await;
    assert_eq!(fetch["agentId"], "test-id");
    let sub = reply(
        &mut ws,
        "agent.timeline.set_subscription.request",
        "agent.timeline.set_subscription.response",
        json!({}),
    )
    .await;
    assert_eq!(sub["agentIds"], json!(["test-id"]));
    let page = reply(
        &mut ws,
        "fetch_agent_timeline_request",
        "fetch_agent_timeline_response",
        json!({"epoch":"e","entries":[],"hasOlder":false,"startCursor":null,"endCursor":null}),
    )
    .await;
    assert_eq!(page["limit"], 1);
    (child, ws)
}

#[tokio::test]
async fn follow_distinguishes_broken_output_from_timeline_invalidation() {
    for broken in [true, false] {
        let peer = Peer::new().await;
        let (child, mut ws) = timeout(Duration::from_secs(5), follow(&peer, broken))
            .await
            .unwrap();
        let item = json!({"type":"assistant_message","text":"one line"});
        for (id, kind) in [
            ("other", "timeline"),
            ("test-id", "state"),
            ("test-id", "timeline"),
        ] {
            send(
                &mut ws,
                "agent_stream",
                json!({"agentId":id,"epoch":"e","seq":1,"event":{"type":kind,"item":item}}),
            )
            .await;
        }
        if !broken {
            send(
                &mut ws,
                "agent.timeline.error",
                json!({"agentId":"test-id"}),
            )
            .await;
        }
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(1));
        let stderr = String::from_utf8(out.stderr).unwrap();
        let (notice, body) = stderr.split_once('\n').unwrap();
        assert_eq!(notice, "--- Following logs; Ctrl+C to stop ---");
        let error: Value = serde_json::from_str(body).unwrap();
        if broken {
            assert_eq!(error["error"]["code"], "OUTPUT_FAILED");
            assert_eq!(error["error"]["message"], "Cannot write log output");
        } else {
            assert_eq!(error["error"]["code"], "TIMELINE_CHANGED");
            assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), item);
        }
    }
}

#[tokio::test]
async fn follow_deduplicates_events_and_stops_at_the_first_invalid_boundary() {
    for (epoch, seq, code) in [
        ("e", 4, "TIMELINE_GAP"),
        ("changed", 3, "TIMELINE_CHANGED"),
        ("e", 0, "PROTOCOL_ERROR"),
    ] {
        let peer = Peer::new().await;
        let (child, mut ws) = timeout(Duration::from_secs(5), follow(&peer, false))
            .await
            .unwrap();
        send(&mut ws, "status", json!({"status":"loading"})).await;
        for (generation, number, text) in [
            ("e", 1, "first"),
            ("e", 1, "duplicate"),
            ("e", 2, "next"),
            (epoch, seq, "invalid"),
        ] {
            send(
                &mut ws,
                "agent_stream",
                json!({
                    "agentId":"test-id", "epoch":generation, "seq":number,
                    "event":{"type":"timeline", "item":{"type":"assistant_message", "text":text}}
                }),
            )
            .await;
        }
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(1));
        let rows: Vec<_> = serde_json::Deserializer::from_slice(&out.stdout)
            .into_iter::<Value>()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            rows,
            [
                json!({"type":"assistant_message","text":"first"}),
                json!({"type":"assistant_message","text":"next"})
            ]
        );
        let stderr = String::from_utf8(out.stderr).unwrap();
        let (notice, body) = stderr.split_once('\n').unwrap();
        assert_eq!(notice, "--- Following logs; Ctrl+C to stop ---");
        assert_eq!(
            serde_json::from_str::<Value>(body).unwrap()["error"]["code"],
            code
        );
    }
}

#[path = "cli_stream/errors.rs"]
mod errors;

#[tokio::test]
async fn follow_tracks_filtered_sequences_and_exits_cleanly_on_signals() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    let since = "2026-01-01T00:00:00Z";
    for signal in [libc::SIGINT, libc::SIGTERM] {
        let peer = Peer::new().await;
        let (mut child, mut ws) = follow_from(&peer, false, Some(since)).await;
        for (seq, timestamp) in [(1, "2025-12-31T23:59:59Z"), (2, "unavailable"), (3, since)] {
            send(&mut ws,"agent_stream",json!({
                "agentId":"test-id", "epoch":"e", "seq":seq, "timestamp":timestamp,
                "event":{"type":"timeline", "item":{"type":"assistant_message", "text":seq.to_string()}}
            })).await;
        }
        // Receiving the inclusive boundary proves the handler is installed and
        // both filtered entries advanced the cursor. Never signal a process group.
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let line = timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap(),
            json!({"type":"assistant_message","text":"3"})
        );
        let pid = child.id().unwrap() as libc::pid_t;
        assert_eq!(unsafe { libc::kill(pid, signal) }, 0);
        let out = wait(child).await;
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(out.stderr, b"--- Following logs; Ctrl+C to stop ---\n");
        assert!(lines.next_line().await.unwrap().is_none());
    }
}

#[path = "cli_stream/requests.rs"]
mod requests;

#[path = "cli_stream/handshake.rs"]
mod handshake;

#[path = "cli_stream/status_recovery.rs"]
mod status_recovery;

#[path = "cli_stream/turn_failure.rs"]
mod turn_failure;

#[tokio::test]
async fn binary_handshake_frame_fails_without_forwarding_the_payload() {
    let peer = Peer::new().await;
    let child = peer.cli(&["ls"]).spawn().unwrap();
    let mut socket = peer.hello().await;
    socket
        .send(Message::Binary(vec![0xff, 0, 1].into()))
        .await
        .unwrap();
    let out = wait(child).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"error":{"code":"PROTOCOL_ERROR","message":"Unexpected daemon frame"}})
    );
    assert_eq!(std::fs::read_dir(peer.home.path()).unwrap().count(), 0);
}
