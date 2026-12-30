//! Discovery race and error-classification regressions (bug-20261222-4f0864).
//! All peers are real loopback sockets; no production metadata or network.
use super::discovery::{Selection, validate_local_endpoint};
use super::*;
use paseo_storage::write_json_atomic;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_tungstenite::accept_async;

async fn attempt(target: &DaemonTarget, home: &Path) -> Result<Client, CliError> {
    let selection = Selection::read(home)?;
    Client::open(target, home, false, true, Some(&selection), None)
        .await
        .map_err(|failure| failure.error)
}

fn publish(home: &Path, listen: String) -> Value {
    let instance = json!({
        "pid": std::process::id(), "listen": listen, "serverId": "same-home-server"
    });
    write_json_atomic(&home.join("paseo.pid"), &instance).unwrap();
    instance
}

async fn hello(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = accept_async(stream).await.unwrap();
    let frame = socket.next().await.unwrap().unwrap();
    let value: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(value["type"], "hello");
    socket
}

async fn info(socket: &mut WebSocketStream<TcpStream>, version: &str) {
    socket
        .send(Message::text(
            json!({
                "type": "session", "message": {"type": "status", "payload": {
                    "status": "server_info", "serverId": "same-home-server", "version": version
                }}
            })
            .to_string(),
        ))
        .await
        .unwrap();
}

fn connect_error(result: Result<Client, CliError>) -> CliError {
    match result {
        Ok(_) => panic!("connection unexpectedly succeeded"),
        Err(error) => error,
    }
}

#[tokio::test]
async fn inspect_accepting_unix_peer_cannot_redirect_a_retry_to_tcp() {
    let home = tempfile::tempdir().unwrap();
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let path = home.path().join("session.sock");
    let unix = tokio::net::UnixListener::bind(&path).unwrap();
    let mut record = publish(home.path(), tcp.local_addr().unwrap().to_string());
    record["unixSocket"] = json!(path);
    write_json_atomic(&home.path().join("paseo.pid"), &record).unwrap();
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    let server = async {
        let (stream, _) = unix.accept().await.unwrap();
        drop(unix);
        drop(stream);
    };
    let (result, ()) = tokio::join!(Client::connect_inspect(&target, home.path()), server);
    assert_eq!(connect_error(result).code, "DAEMON_UNREACHABLE");
    assert!(
        timeout(Duration::from_millis(40), tcp.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn inspect_does_not_replay_an_rpc_error_named_like_a_transport_failure() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish(home.path(), listener.local_addr().unwrap().to_string());
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    let server = async {
        let mut socket = hello(&listener).await;
        info(&mut socket, "current").await;
        let frame = socket.next().await.unwrap().unwrap();
        let request: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
        socket
            .send(Message::text(
                json!({"type":"session", "message":{
                    "type":"rpc_error", "payload": {"requestId":request["message"]["requestId"],
                    "error":"rejected", "code":"DAEMON_CONNECTION_LOST"}
                }})
                .to_string(),
            ))
            .await
            .unwrap();
    };
    let query = async {
        let mut client = Client::connect_inspect(&target, home.path()).await.unwrap();
        let result = client
            .request(
                json!({"type":"fetch_agent_request", "agentId":"test"}),
                Duration::from_secs(2),
            )
            .await;
        assert_eq!(result.unwrap_err().code, "DAEMON_CONNECTION_LOST");
        assert!(!client.request_interrupted);
    };
    tokio::join!(query, server);
}

#[tokio::test]
async fn metadata_refresh_during_hello_reselects_even_with_the_same_server_id() {
    let home = tempfile::tempdir().unwrap();
    let old = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new_address = new.local_addr().unwrap().to_string();
    publish(home.path(), old.local_addr().unwrap().to_string());
    let old_server = tokio::spawn({
        let home = home.path().to_owned();
        async move {
            let mut socket = hello(&old).await;
            // Both instances have the same persistent serverId; only checking
            // server_info's identity is insufficient to notice this restart.
            publish(&home, new_address);
            info(&mut socket, "obsolete").await;
        }
    });
    let new_server = tokio::spawn(async move {
        let mut socket = hello(&new).await;
        info(&mut socket, "current").await;
    });
    let client = Client::connect_inspect(
        &DaemonTarget::Local {
            home: home.path().to_owned(),
        },
        home.path(),
    )
    .await
    .unwrap();
    assert_eq!(client.info["version"], "current");
    old_server.await.unwrap();
    new_server.await.unwrap();
}

#[test]
fn stale_process_and_incomplete_identity_are_rejected_before_dialing() {
    let home = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = listener.local_addr().unwrap().to_string();
    let pid = std::process::id();
    let identity = paseo_daemon::lifecycle::pid::process_identity(pid).unwrap();
    let stale_ticks = (identity.start_ticks.parse::<u64>().unwrap() + 1).to_string();
    for (record, expected) in [
        (json!({"listen":listen}), "DAEMON_INVALID_INSTANCE"),
        (
            json!({"pid":pid, "listen":listen, "heartbeat":false}),
            "DAEMON_INVALID_INSTANCE",
        ),
        (
            json!({"pid":pid, "listen":listen, "uid":"wrong-type"}),
            "DAEMON_INVALID_INSTANCE",
        ),
        (
            json!({"pid":pid, "listen":listen, "bootId":false}),
            "DAEMON_INVALID_INSTANCE",
        ),
        (
            json!({"pid":pid, "listen":listen, "processStartTicks":1}),
            "DAEMON_INVALID_INSTANCE",
        ),
        (
            json!({"pid":pid, "listen":listen, "serverId":true}),
            "DAEMON_INVALID_INSTANCE",
        ),
        (
            json!({"pid":pid, "listen":listen, "processStartTicks":stale_ticks}),
            "DAEMON_STALE_SELECTION",
        ),
    ] {
        write_json_atomic(&home.path().join("paseo.pid"), &record).unwrap();
        assert_eq!(Selection::read(home.path()).unwrap_err().code, expected);
    }
    publish(home.path(), listen.clone());
    let selection = Selection::read(home.path()).unwrap();
    assert_eq!(selection.address, listen);
    assert_eq!(
        selection
            .verify_server(&json!({"serverId":"obsolete"}))
            .unwrap_err()
            .code,
        "DAEMON_STALE_SELECTION"
    );
}

#[test]
fn unchanged_record_is_stale_when_its_owner_exits_during_connect() {
    let home = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut owner = std::process::Command::new("sleep")
        .arg("10")
        .spawn()
        .unwrap();
    let record = json!({"listen":listener.local_addr().unwrap().to_string(), "pid":owner.id()});
    write_json_atomic(&home.path().join("paseo.pid"), &record).unwrap();
    let selection = Selection::read(home.path()).unwrap();
    owner.kill().unwrap();
    owner.wait().unwrap();
    assert_eq!(
        selection.ensure_current().unwrap_err().code,
        "DAEMON_STALE_SELECTION"
    );
}

#[tokio::test]
async fn partial_metadata_is_never_used_and_atomic_refresh_recovers() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    std::fs::write(home.path().join("paseo.pid"), b"{\"listen\":").unwrap();
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    assert_eq!(
        connect_error(attempt(&target, home.path()).await).code,
        "DAEMON_INVALID_INSTANCE"
    );
    let server = tokio::spawn({
        let home = home.path().to_owned();
        async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            publish(&home, address);
            let mut socket = hello(&listener).await;
            info(&mut socket, "current").await;
        }
    });
    let client = Client::connect_inspect(&target, home.path()).await.unwrap();
    assert_eq!(client.info["version"], "current");
    server.await.unwrap();
}

#[tokio::test]
async fn eof_during_upgrade_rediscovers_the_restarted_daemon() {
    let home = tempfile::tempdir().unwrap();
    let old = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new = TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish(home.path(), old.local_addr().unwrap().to_string());
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    let server = async {
        let (mut stream, _) = old.accept().await.unwrap();
        // Drain the request before closing so the client sees EOF, not RST.
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(stream.read_u8().await.unwrap());
            assert!(header.len() < 16 * 1024);
        }
        publish(home.path(), new.local_addr().unwrap().to_string());
        stream.shutdown().await.unwrap();
        let mut socket = hello(&new).await;
        info(&mut socket, "current").await;
    };
    let client = async { Client::connect_inspect(&target, home.path()).await.unwrap() };
    let (client, ()) = tokio::join!(client, server);
    assert_eq!(client.info["version"], "current");
}

#[tokio::test]
async fn refresh_during_upgrade_does_not_send_hello_to_obsolete_peer() {
    let home = tempfile::tempdir().unwrap();
    let old = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let new = TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish(home.path(), old.local_addr().unwrap().to_string());
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    let server = async {
        let (stream, _) = old.accept().await.unwrap();
        publish(home.path(), new.local_addr().unwrap().to_string());
        let mut socket = accept_async(stream).await.unwrap();
        assert!(!matches!(socket.next().await, Some(Ok(Message::Text(_)))));
    };
    let (result, ()) = tokio::join!(attempt(&target, home.path()), server);
    assert_eq!(connect_error(result).code, "DAEMON_STALE_SELECTION");
}

#[tokio::test]
async fn only_a_changed_generation_invalidates_a_hello_rejection() {
    let home = tempfile::tempdir().unwrap();
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    for (changed, expected) in [(false, "AUTH_FAILED"), (true, "DAEMON_STALE_SELECTION")] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut record = publish(home.path(), listener.local_addr().unwrap().to_string());
        let server = async {
            let mut socket = hello(&listener).await;
            if changed {
                record["startedAt"] = json!("2026-12-22T16:00:00.000Z");
                write_json_atomic(&home.path().join("paseo.pid"), &record).unwrap();
            }
            socket
                .send(Message::text(
                    json!({"type":"hello.rejected", "reason":"incorrect_password"}).to_string(),
                ))
                .await
                .unwrap();
        };
        let (result, ()) = tokio::join!(attempt(&target, home.path()), server);
        assert_eq!(connect_error(result).code, expected);
    }
}

#[tokio::test]
async fn invalid_upgrade_is_protocol_error_not_unavailable() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish(home.path(), listener.local_addr().unwrap().to_string());
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 4096];
        assert!(stream.read(&mut buffer).await.unwrap() > 0);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    });
    let error = connect_error(
        Client::connect_inspect(
            &DaemonTarget::Local {
                home: home.path().to_owned(),
            },
            home.path(),
        )
        .await,
    );
    assert_eq!(error.code, "PROTOCOL_ERROR");
    assert!(!error.message.contains("127.0.0.1"));
    server.await.unwrap();
}

#[tokio::test]
async fn current_handshake_timeout_is_not_reported_as_an_earlier_refusal() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    publish(home.path(), listener.local_addr().unwrap().to_string());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        // This first failed upgrade stores DAEMON_UNREACHABLE in the old code.
        drop(stream);
        let mut streams = Vec::new();
        loop {
            // Later attempts reach TCP but never receive an HTTP upgrade. Each
            // must have its own deadline and preserve this different diagnosis.
            streams.push(listener.accept().await.unwrap().0);
        }
    });
    let started = Instant::now();
    let error = connect_error(
        Client::connect_inspect(
            &DaemonTarget::Local {
                home: home.path().to_owned(),
            },
            home.path(),
        )
        .await,
    );
    server.abort();
    assert_eq!(error.code, "DAEMON_STALE_SELECTION");
    assert!(started.elapsed() < Duration::from_secs(7));
}

#[tokio::test]
async fn unavailable_endpoint_has_a_bounded_distinct_error() {
    let home = tempfile::tempdir().unwrap();
    publish(
        home.path(),
        format!("unix://{}", home.path().join("missing.sock").display()),
    );
    let started = Instant::now();
    let error = connect_error(
        Client::connect_inspect(
            &DaemonTarget::Local {
                home: home.path().to_owned(),
            },
            home.path(),
        )
        .await,
    );
    assert_eq!(error.code, "DAEMON_UNREACHABLE");
    assert!(started.elapsed() < Duration::from_secs(7));
}

#[test]
fn local_endpoint_validation_preserves_ipv6_and_unix_but_rejects_unpublished_ports() {
    for address in [
        "[::1]:9000",
        "ws://[::1]:9000/ws",
        "unix:///tmp/paseo-test.sock",
    ] {
        validate_local_endpoint(address).unwrap();
    }
    for address in [
        "127.0.0.1:0",
        "ws://127.0.0.1:0/ws",
        "unix://relative.sock",
        "203.0.113.1:9000",
    ] {
        assert_eq!(
            validate_local_endpoint(address).unwrap_err().code,
            "DAEMON_INVALID_INSTANCE"
        );
    }
}

#[test]
fn incomplete_and_stale_startup_records_do_not_count_as_live_evidence() {
    let home = tempfile::tempdir().unwrap();
    let id = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
    let mut instance = json!({"pid":id.pid,"uid":id.uid,"startedAt":"now","hostname":"local",
        "listen":null,"bootId":id.boot_id,"processStartTicks":id.start_ticks});
    let file = home.path().join("paseo.pid");
    write_json_atomic(&file, &instance).unwrap();
    assert!(super::local_daemon_evidence(home.path()));
    for key in ["bootId", "processStartTicks", "hostname", "uid"] {
        let mut incomplete = instance.clone();
        incomplete.as_object_mut().unwrap().remove(key);
        write_json_atomic(&file, &incomplete).unwrap();
        assert!(!super::local_daemon_evidence(home.path()), "{key}");
    }
    instance["bootId"] = json!("stale");
    assert!(!super::live_unready_owner(&instance));
    instance["listen"] = json!("127.0.0.1:0");
    assert!(!super::live_unready_owner(&instance));
}

#[test]
fn endpoint_validation_checks_local_schemes_and_legacy_identity_types() {
    let home = tempfile::tempdir().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = listener.local_addr().unwrap().to_string();
    for (key, value) in [
        ("uid", json!("wrong")),
        ("bootId", json!("")),
        ("startedAt", json!(3)),
    ] {
        let mut record = json!({"listen":listen, "pid":std::process::id()});
        record[key] = value;
        write_json_atomic(&home.path().join("paseo.pid"), &record).unwrap();
        let err = super::discovery::Selection::read(home.path()).unwrap_err();
        assert_eq!(err.code, "DAEMON_INVALID_INSTANCE");
    }
    for addr in [
        "ws://localhost:0",
        "ws://127.0.0.1/ws",
        "ws://127.0.0.1:0",
        "unix:///tmp/bad\0path",
        "unix://relative",
        "ws://example.invalid:1",
    ] {
        assert_eq!(
            super::discovery::validate_local_endpoint(addr)
                .unwrap_err()
                .code,
            "DAEMON_INVALID_INSTANCE"
        );
    }
    for addr in [
        format!(
            "ws://localhost:{}/ws",
            listener.local_addr().unwrap().port()
        ),
        format!("tcp://{listen}"),
        format!("ws://{listen}/ws"),
    ] {
        super::discovery::validate_local_endpoint(&addr).unwrap();
    }
}

#[tokio::test]
async fn stalled_probe_does_not_retry_or_pin_the_next_heartbeat_generation() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let path = home.path().join("paseo.pid");
    let mut record = publish(home.path(), address);
    record["heartbeat"] = json!(true);
    write_json_atomic(&path, &record).unwrap();
    let old = Selection::read(home.path()).unwrap();
    let target = DaemonTarget::Local {
        home: home.path().into(),
    };

    timeout(Duration::from_secs(8), async {
        let (mut stalled, result) =
            tokio::join!(hello(&listener), Client::probe(&target, home.path()));
        assert_eq!(
            connect_error(result),
            CliError::new("CONNECT_TIMEOUT", "Daemon connection timed out")
        );
        // The timed-out socket is gone. A queued retry would consume the
        // next hello and make the independent second probe fail.
        let mut byte = [0];
        assert_eq!(stalled.get_mut().read(&mut byte).await.unwrap(), 0);
        record["startedAt"] = json!("2026-12-27T00:00:00Z");
        write_json_atomic(&path, &record).unwrap();
        assert_eq!(
            old.ensure_current().unwrap_err().code,
            "DAEMON_STALE_SELECTION"
        );
        let server = async {
            let mut socket = hello(&listener).await;
            info(&mut socket, "replacement").await;
        };
        let ((), client) = tokio::join!(server, Client::probe(&target, home.path()));
        assert_eq!(client.unwrap().info["version"], "replacement");
        Selection::read(home.path())
            .unwrap()
            .ensure_current()
            .unwrap();
        assert_eq!(read_instance(home.path()).unwrap(), Some(record));
    })
    .await
    .expect("readiness probe or socket cleanup stalled");
}
