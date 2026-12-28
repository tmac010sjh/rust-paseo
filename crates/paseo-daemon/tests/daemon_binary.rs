use futures_util::{SinkExt, StreamExt};
use paseo_protocol::DaemonMessage;
use serde_json::{Value, json};
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::{TcpStream, UnixStream},
    process::Command,
    time::timeout,
};
use tokio_tungstenite::{client_async, tungstenite::Message};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binary_uses_explicit_home_serves_tcp_and_unix_and_reaps_socket_on_sigterm() {
    let home = tempfile::tempdir().unwrap();
    let socket_path = home.path().join("daemon.sock");
    let mut child = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
        .arg("--home")
        .arg(home.path())
        .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
        .arg("--unix-socket")
        .arg(&socket_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready: Value = serde_json::from_str(
        &timeout(Duration::from_secs(10), output.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let token = tokio::fs::read_to_string(home.path().join("local-credential"))
        .await
        .unwrap();
    let address = ready["address"].as_str().unwrap();
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut tcp, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    tcp.send(Message::text(json!({"type":"hello","clientId":"binary-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":token.trim()}}).to_string())).await.unwrap();
    let status = timeout(Duration::from_secs(5), tcp.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(serde_json::from_str::<DaemonMessage>(status.to_text().unwrap()).is_ok());
    tcp.send(Message::text(
        json!({"type":"session","message":{"type":"project.list.request","requestId":"projects"}})
            .to_string(),
    ))
    .await
    .unwrap();
    let response: Value = serde_json::from_str(
        timeout(Duration::from_secs(5), tcp.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .to_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["message"]["type"], "project.list.response");
    let stream = UnixStream::connect(&socket_path).await.unwrap();
    let (mut unix, _) = client_async("ws://localhost", stream).await.unwrap();
    unix.send(Message::text(json!({"type":"hello","clientId":"unix-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":token.trim()}}).to_string())).await.unwrap();
    let status = timeout(Duration::from_secs(5), unix.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(serde_json::from_str::<DaemonMessage>(status.to_text().unwrap()).is_ok());
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut rejected, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    rejected.send(Message::text(json!({"type":"hello","clientId":"wrong","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"}}).to_string())).await.unwrap();
    let rejection: Value = serde_json::from_str(
        timeout(Duration::from_secs(5), rejected.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .to_text()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(rejection["type"], "hello.rejected");
    assert!(
        Command::new("/bin/kill")
            .arg("-TERM")
            .arg(child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(
        timeout(Duration::from_secs(15), child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    assert!(!tokio::fs::try_exists(socket_path).await.unwrap());
    assert!(ready.get("token").is_none());
}

#[tokio::test]
async fn mcp_listener_preserves_provider_startup_validation() {
    let home = tempfile::tempdir().unwrap();
    for (slots, seconds, address, error) in [
        ("0", "5", "127.0.0.1:0", "PASEO_MAX_PROVIDER_STARTUPS"),
        (
            "1",
            "301",
            "127.0.0.1:0",
            "PASEO_PROVIDER_STARTUP_TIMEOUT_SECS",
        ),
        (
            "256",
            "300",
            "0.0.0.0:0",
            "MCP listen address must be loopback",
        ),
    ] {
        let output = timeout(
            Duration::from_secs(5),
            Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
                .env_clear()
                .env("HOME", home.path())
                .env("PASEO_MAX_PROVIDER_STARTUPS", slots)
                .env("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS", seconds)
                .arg("--home")
                .arg(home.path())
                .args(["--mcp-listen", address])
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&output.stderr).contains(error));
        assert!(home.path().read_dir().unwrap().next().is_none());
    }
}

#[tokio::test]
async fn binary_requires_explicit_home_and_loopback_and_positive_workers() {
    for args in [
        vec![],
        vec!["--home", "relative"],
        vec!["--home", "/unused", "--listen", "0.0.0.0:0"],
        vec!["--home", "/unused", "--worker-threads", "0"],
    ] {
        let result = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"))
            .args(args)
            .output()
            .await
            .unwrap();
        assert!(!result.status.success());
    }
}

#[tokio::test]
async fn both_help_forms_exit_before_pid_and_socket_creation() {
    let home = tempfile::tempdir().unwrap();
    let mut usage = None;
    for flag in ["--help", "-h"] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"));
        command
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path())
            .arg("--home")
            .arg(home.path())
            .arg(flag)
            .kill_on_drop(true);
        let output = timeout(Duration::from_secs(5), command.output())
            .await
            .unwrap()
            .unwrap();
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.starts_with("paseo-daemon --home <absolute-path>"));
        assert!(text.contains("--listen 127.0.0.1:0"));
        assert_eq!(usage.get_or_insert_with(|| text.clone()), &text);
        assert!(home.path().read_dir().unwrap().next().is_none());
    }
}
