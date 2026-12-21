//! Regression for bug-20261217-479a10: `logs` must survive the local daemon
//! restart window instead of turning a closed old listener into a permanent
//! DAEMON_UNREACHABLE error.
use futures_util::{SinkExt, StreamExt};
use paseo_cli::{
    args::{Command, GlobalArgs, LogsArgs},
    execute,
    target::DaemonTarget,
};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

const AGENT_ID: &str = "00000000-0000-4000-8000-000000000479";

fn write_instance(home: &Path, address: std::net::SocketAddr) {
    let staged = home.join("paseo.pid.next");
    std::fs::write(
        &staged,
        json!({
            "pid": 4242,
            "startedAt": "2026-12-17T10:46:15.554Z",
            "hostname": "fixture",
            "uid": 1001,
            "listen": address.to_string(),
        })
        .to_string(),
    )
    .unwrap();
    std::fs::rename(staged, home.join("paseo.pid")).unwrap();
}

async fn serve_logs_session(listener: TcpListener) {
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    let _hello: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    socket
        .send(Message::text(
            json!({
                "type": "session",
                "message": {"type": "status", "payload": {"status": "server_info", "version": "0.21.0"}}
            })
            .to_string(),
        ))
        .await
        .unwrap();

    let request: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(request["message"]["type"], "fetch_agent_request");
    socket
        .send(Message::text(
            json!({
                "type": "session",
                "message": {
                    "type": "fetch_agent_response",
                    "payload": {
                        "requestId": request["message"]["requestId"],
                        "agent": {
                            "id": AGENT_ID,
                            "provider": "pi",
                            "status": "idle",
                            "cwd": "/tmp/bug-20261217-479a10",
                            "createdAt": "2026-12-17T10:46:00Z",
                            "updatedAt": "2026-12-17T10:46:00Z"
                        }
                    }
                }
            })
            .to_string(),
        ))
        .await
        .unwrap();

    let request: Value =
        serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
    assert_eq!(request["message"]["type"], "fetch_agent_timeline_request");
    socket
        .send(Message::text(
            json!({
                "type": "session",
                "message": {
                    "type": "fetch_agent_timeline_response",
                    "payload": {
                        "requestId": request["message"]["requestId"],
                        "epoch": "fixture",
                        "entries": [],
                        "hasOlder": false,
                        "startCursor": null
                    }
                }
            })
            .to_string(),
        ))
        .await
        .unwrap();
}

async fn logs(home: &Path) -> Result<(), paseo_cli::CliError> {
    execute::execute(
        Command::Logs(LogsArgs {
            id: AGENT_ID.to_owned(),
            follow: false,
            tail: Some(1),
            filter: None,
            since: None,
        }),
        GlobalArgs {
            json: true,
            ..GlobalArgs::default()
        },
        DaemonTarget::Local {
            home: home.to_owned(),
        },
        home,
        home,
    )
    .await
}

#[tokio::test]
async fn logs_waits_for_replacement_after_old_listener_closes() {
    let home = tempfile::tempdir().unwrap();
    let old_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = old_listener.local_addr().unwrap();
    let replacement_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replacement_address = replacement_listener.local_addr().unwrap();
    assert_ne!(old_address.port(), 6767);
    assert_ne!(replacement_address.port(), 6767);
    assert_ne!(replacement_address, old_address);
    drop(old_listener);
    // This is the exact restart window from the incident: paseo.pid still names
    // the old endpoint, but its listener is already gone.
    write_instance(home.path(), old_address);

    let home_path = home.path().to_owned();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        // Restart allocated a new ephemeral endpoint; publish it atomically
        // before accepting client sessions, as the daemon readiness path does.
        write_instance(&home_path, replacement_address);
        serve_logs_session(replacement_listener).await;
    });

    let result = logs(home.path()).await;

    if result.is_err() {
        server.abort();
        let _ = server.await;
    } else {
        server.await.unwrap();
    }
    assert!(
        result.is_ok(),
        "logs must wait for the replacement daemon, got {result:?}"
    );
}

/// The old daemon can also die *inside* the handshake: it accepts the socket and
/// closes it before replying with server_info. That surfaces as a transport
/// failure after the TCP connect already succeeded, so it must stay retryable
/// inside the readiness window as well.
#[tokio::test]
async fn logs_survives_old_daemon_closing_mid_handshake() {
    let home = tempfile::tempdir().unwrap();
    let old_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_address = old_listener.local_addr().unwrap();
    let replacement_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replacement_address = replacement_listener.local_addr().unwrap();
    assert_ne!(old_address.port(), 6767);
    assert_ne!(replacement_address.port(), 6767);
    write_instance(home.path(), old_address);

    let closing = tokio::spawn(async move {
        // Complete the WebSocket upgrade, then drop the session before any
        // server_info frame. The CLI observes this as a closed connection,
        // not as a refused TCP connect.
        let (stream, _) = old_listener.accept().await.unwrap();
        let socket = accept_async(stream).await.unwrap();
        drop(socket);
    });

    let home_path = home.path().to_owned();
    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        write_instance(&home_path, replacement_address);
        serve_logs_session(replacement_listener).await;
    });

    let result = logs(home.path()).await;

    if result.is_err() {
        server.abort();
        let _ = server.await;
    } else {
        server.await.unwrap();
    }
    let _ = closing.await;
    assert!(
        result.is_ok(),
        "logs must retry after the old daemon closed mid-handshake, got {result:?}"
    );
}

/// A home that never had a daemon must still fail immediately instead of
/// waiting out the five second readiness window.
#[tokio::test]
async fn logs_fails_fast_without_any_daemon_evidence() {
    let home = tempfile::tempdir().unwrap();
    let started = std::time::Instant::now();
    let error = logs(home.path()).await.unwrap_err();
    assert_eq!(error.code, "DAEMON_NOT_RUNNING", "{error:?}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a clean home must fail fast, waited {:?}",
        started.elapsed()
    );
}
