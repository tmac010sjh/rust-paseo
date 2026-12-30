#![cfg(target_os = "linux")]

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    process::Command,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

fn descriptors() -> BTreeMap<i32, PathBuf> {
    let dir = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&dir)
        .unwrap()
        .map(|item| {
            let item = item.unwrap();
            (
                item.file_name().to_str().unwrap().parse().unwrap(),
                fs::read_link(item.path()).unwrap(),
            )
        })
        .filter(|(_, path)| path != &dir)
        .collect()
}

async fn next_json(socket: &mut WebSocketStream<TcpStream>) -> Value {
    let message = socket.next().await.unwrap().unwrap();
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

async fn send(socket: &mut WebSocketStream<TcpStream>, kind: &str, payload: Value) {
    socket
        .send(Message::text(
            json!({
                "type": "session", "message": {"type": kind, "payload": payload}
            })
            .to_string(),
        ))
        .await
        .unwrap();
}

fn check<'a>(report: &'a Value, name: &str) -> &'a Value {
    report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap()
}

#[tokio::test]
async fn status_deadline_after_handshake_allows_a_fresh_diagnostic() {
    timeout(Duration::from_secs(15), async {
        let home = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let host = format!("ws://{}/ws", listener.local_addr().unwrap());
        // Initialize the process waiter before recording the descriptor baseline.
        assert_eq!(Command::new("/bin/true").env_clear().status().await.unwrap().code(), Some(0));
        let baseline = descriptors();

        for relay_reply in [false, true] {
            let child = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
                .env_clear().env("HOME", home.path()).env("PASEO_HOME", home.path())
                .current_dir(home.path())
                .args(["--host", &host, "doctor", "--json"])
                .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped())
                .kill_on_drop(true).spawn().unwrap();
            let pid = child.id().unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let hello = next_json(&mut socket).await;
            assert_eq!(hello["type"], "hello");
            assert!(hello.get("auth").is_none());
            let sent = Instant::now();
            send(&mut socket, "status", json!({
                "status": "server_info", "protocolVersion": 1, "version": "1.2.3",
                "features": {"daemonStatusRpc": true}
            })).await;
            let frame = next_json(&mut socket).await;
            let request = &frame["message"];
            assert_eq!(frame["type"], "session");
            assert_eq!(request["type"], "daemon.get_status.request");
            assert_eq!(request["includeProviders"], false);
            assert!(request["requestId"].as_str().is_some_and(|id| !id.is_empty()));
            if relay_reply {
                send(&mut socket, "daemon.get_status.response", json!({
                    "requestId": request["requestId"],
                    "relay": {"enabled": false, "connected": false, "endpoint": "omit-fixture-endpoint"}
                })).await;
            }
            let out = child.wait_with_output().await.unwrap();
            assert_eq!(out.status.code(), Some(0));
            assert!(out.stderr.is_empty());
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
            assert_eq!(socket.get_mut().read(&mut [0]).await.unwrap(), 0);
            drop(socket);
            assert!(timeout(Duration::from_millis(30), listener.accept()).await.is_err(), "unexpected reconnect");
            assert_eq!(descriptors(), baseline);
            assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);

            let report: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(report["ok"], true);
            assert_eq!(check(&report, "home")["status"], "skipped");
            if relay_reply {
                assert_eq!(check(&report, "daemon")["details"], json!({
                    "protocolVersion": 1, "version": "1.2.3", "statusRpc": true
                }));
                assert_eq!(check(&report, "relay"), &json!({
                    "name": "relay", "status": "ok", "message": "Relay is disabled in daemon configuration.",
                    "details": {"enabled": false, "connected": false}
                }));
                assert!(!String::from_utf8_lossy(&out.stdout).contains("omit-fixture-endpoint"));
            } else {
                assert!(sent.elapsed() >= Duration::from_secs(2));
                assert_eq!(check(&report, "daemon"), &json!({
                    "name": "daemon", "status": "warning", "message": "Daemon handshake succeeded, but status RPC failed or timed out."
                }));
                assert_eq!(check(&report, "relay")["status"], "skipped");
            }
        }
    }).await.expect("isolated doctor peer did not complete");
}
