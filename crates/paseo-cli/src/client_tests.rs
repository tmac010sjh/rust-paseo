use super::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn error(code: &str) -> CliError {
    CliError::new(code, "fixture")
}

#[test]
fn restart_window_failures_are_retried_even_without_evidence_yet() {
    // A published endpoint whose listener is already closed looks exactly like
    // this: the record exists, the connect is refused.
    assert!(retryable_local(&error("DAEMON_UNREACHABLE"), false));
    assert!(retryable_local(&error("DAEMON_RECOVERING"), false));
}

#[test]
fn a_missing_record_is_only_retried_after_observing_a_daemon() {
    // Home that never had a daemon: fail immediately with DAEMON_NOT_RUNNING.
    assert!(!retryable_local(&error("DAEMON_NOT_RUNNING"), false));
    // Ownership lock held or endpoint seen earlier in this window: keep waiting.
    assert!(retryable_local(&error("DAEMON_NOT_RUNNING"), true));
}

#[test]
fn decisive_errors_are_never_retried() {
    for code in [
        "DAEMON_INVALID_INSTANCE",
        "DAEMON_INSTANCE_READ_FAILED",
        "AUTH_REQUIRED",
        "AUTH_FAILED",
        "TRANSPORT_UNSUPPORTED",
        "PROTOCOL_ERROR",
    ] {
        assert!(!retryable_local(&error(code), true), "{code} must be final");
    }
}

#[test]
fn ownership_lock_counts_as_daemon_evidence_but_a_clean_home_does_not() {
    let home = tempfile::tempdir().unwrap();
    assert!(
        !local_daemon_evidence(home.path()),
        "a clean home proves nothing is starting"
    );

    // A replacement daemon takes the sidecar lock before publishing paseo.pid.
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(home.path().join("paseo.pid.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    assert!(local_daemon_evidence(home.path()));
}

#[test]
fn published_endpoints_are_evidence_and_dead_unready_records_are_not() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":1,"startedAt":"2026-12-17T10:46:15.554Z","hostname":"fixture","uid":1001,"listen":"127.0.0.1:9"}).to_string(),
    )
    .unwrap();
    assert!(local_daemon_evidence(home.path()));

    // No endpoint, no boot identity, no ticks: a stale record, not a starting daemon.
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":4_194_303,"startedAt":"2026-12-17T10:46:15.554Z","hostname":"fixture","uid":1001,"listen":null}).to_string(),
    )
    .unwrap();
    assert!(!local_daemon_evidence(home.path()));
}

#[test]
fn unreadable_metadata_is_not_evidence() {
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("paseo.pid"), b"{not json").unwrap();
    // The connect path still surfaces DAEMON_INVALID_INSTANCE; evidence sampling
    // must not turn that into a five second retry loop.
    assert!(!local_daemon_evidence(home.path()));
}

async fn connected_peer() -> (Client, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let hello: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"test"}}}).to_string())).await.unwrap();
        while ws.next().await.is_some() {}
    });
    let home = tempfile::tempdir().unwrap();
    let target = DaemonTarget::Endpoint {
        address: format!("ws://{address}/ws"),
    };
    let client = Client::connect(&target, home.path()).await.unwrap();
    (client, task)
}

#[test]
fn read_instance_handles_missing_valid_malformed_large_and_non_regular_records() {
    let home = tempfile::tempdir().unwrap();
    assert_eq!(read_instance(home.path()).unwrap(), None);
    std::fs::write(
        home.path().join("paseo.pid"),
        r#"{"pid":1,"listen":"127.0.0.1:1"}"#,
    )
    .unwrap();
    assert_eq!(read_instance(home.path()).unwrap().unwrap()["pid"], 1);
    std::fs::write(home.path().join("paseo.pid"), "not json").unwrap();
    assert_eq!(
        read_instance(home.path()).unwrap_err().code,
        "DAEMON_INVALID_INSTANCE"
    );
    std::fs::write(home.path().join("paseo.pid"), vec![b'x'; 16 * 1024 + 1]).unwrap();
    assert_eq!(
        read_instance(home.path()).unwrap_err().code,
        "DAEMON_INVALID_INSTANCE"
    );
    std::fs::remove_file(home.path().join("paseo.pid")).unwrap();
    std::fs::create_dir(home.path().join("paseo.pid")).unwrap();
    assert_eq!(
        read_instance(home.path()).unwrap_err().code,
        "DAEMON_INVALID_INSTANCE"
    );
    std::fs::remove_dir(home.path().join("paseo.pid")).unwrap();
    std::fs::write(home.path().join("real"), "{}").unwrap();
    std::os::unix::fs::symlink(home.path().join("real"), home.path().join("paseo.pid")).unwrap();
    assert_eq!(
        read_instance(home.path()).unwrap_err().code,
        "DAEMON_INSTANCE_READ_FAILED"
    );
}

#[tokio::test]
async fn endpoint_path_equivalence_and_connection_errors_are_safe() {
    assert_eq!(unix_path("unix:///tmp/a.sock"), Some("/tmp/a.sock".into()));
    assert_eq!(unix_path("/tmp/a.sock"), Some("/tmp/a.sock".into()));
    assert_eq!(unix_path("tcp://127.0.0.1:1"), None);
    assert!(equivalent("tcp://localhost:80/ws", "127.0.0.1:80"));
    assert!(!equivalent("tcp://localhost:80/ws/", "127.0.0.1:80"));
    assert!(equivalent("ws://localhost:80/ws", "tcp://127.0.0.1:80/"));
    assert!(equivalent("unix:///tmp/a", "/tmp/a"));
    assert!(!equivalent("127.0.0.1:1", "127.0.0.1:2"));
    assert_eq!(connection_error().code, "DAEMON_UNREACHABLE");
    let home = tempfile::tempdir().unwrap();
    assert_eq!(
        endpoint(&DaemonTarget::Endpoint {
            address: "ws://example".into()
        })
        .await
        .unwrap(),
        ("ws://example".into(), None)
    );
    assert_eq!(
        endpoint(&DaemonTarget::Local {
            home: home.path().into()
        })
        .await
        .unwrap_err()
        .code,
        "DAEMON_NOT_RUNNING"
    );
    std::fs::write(home.path().join("paseo.pid"), "{}").unwrap();
    assert_eq!(
        endpoint(&DaemonTarget::Local {
            home: home.path().into()
        })
        .await
        .unwrap_err()
        .code,
        "DAEMON_NOT_RUNNING"
    );
}

#[tokio::test]
async fn connect_rejects_unsupported_transport_and_protocol_frames() {
    let home = tempfile::tempdir().unwrap();
    let unsupported = DaemonTarget::Endpoint {
        address: "ssh://user:secret@example".into(),
    };
    assert_eq!(
        Client::connect(&unsupported, home.path())
            .await
            .err()
            .unwrap()
            .code,
        "TRANSPORT_UNSUPPORTED"
    );

    for (reason, code) in [
        ("password_required", "AUTH_REQUIRED"),
        ("incorrect_password", "AUTH_FAILED"),
        ("other", "PROTOCOL_ERROR"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::text(
                json!({"type":"hello.rejected","reason":reason}).to_string(),
            ))
            .await
            .unwrap();
        });
        let target = DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        };
        assert_eq!(
            Client::connect(&target, home.path())
                .await
                .err()
                .unwrap()
                .code,
            code
        );
        task.await.unwrap();
    }
}

#[tokio::test]
async fn receive_handles_ping_pong_invalid_json_and_unexpected_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::Ping(vec![1, 2].into())).await.unwrap();
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));
        ws.send(Message::Pong(vec![3].into())).await.unwrap();
        ws.send(Message::text(json!({"type":"pong"}).to_string()))
            .await
            .unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"not_ready"}}})
                .to_string(),
        ))
        .await
        .unwrap();
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
    });
    let home = tempfile::tempdir().unwrap();
    let client = Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
    )
    .await
    .unwrap();
    assert_eq!(client.info["status"], "server_info");
    task.await.unwrap();

    for frame in [
        Message::text("not-json"),
        Message::text(json!({"type":"other"}).to_string()),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(frame).await.unwrap();
        });
        let target = DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        };
        assert_eq!(
            Client::connect(&target, home.path())
                .await
                .err()
                .unwrap()
                .code,
            "PROTOCOL_ERROR"
        );
        task.await.unwrap();
    }
}

#[tokio::test]
async fn request_correlates_events_and_maps_rpc_rejection_shapes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
        for outcome in [0, 1, 2] {
            let request: Value =
                serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
            let id = request["message"]["requestId"].clone();
            if outcome == 0 {
                ws.send(Message::text(json!({"type":"session","message":{"type":"agent_stream","payload":{"event":{"type":"timeline"}}}}).to_string())).await.unwrap();
            }
            let message = match outcome {
                0 => {
                    json!({"type":"cancel_agent_response","payload":{"requestId":id,"accepted":true}})
                }
                1 => {
                    json!({"type":"cancel_agent_response","payload":{"requestId":id,"accepted":false,"error":"denied","code":"NOPE"}})
                }
                _ => {
                    json!({"type":"rpc_error","payload":{"requestId":id,"error":{"code":"OBJECT_ERROR","message":"bad object"}}})
                }
            };
            ws.send(Message::text(
                json!({"type":"session","message":message}).to_string(),
            ))
            .await
            .unwrap();
        }
    });
    let home = tempfile::tempdir().unwrap();
    let target = DaemonTarget::Endpoint {
        address: format!("ws://{address}/ws"),
    };
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    client.retain_events = true;
    let ok = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"a"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(ok["accepted"], true);
    assert_eq!(
        client.event().await.unwrap()["payload"]["event"]["type"],
        "timeline"
    );
    let error = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"a"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("NOPE", "denied")
    );
    let error = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"a"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.message.as_str()),
        ("OBJECT_ERROR", "bad object")
    );
    task.await.unwrap();

    let (mut invalid, task) = connected_peer().await;
    let error = invalid
        .request(
            json!({"type":"not_a_protocol_request"}),
            Duration::from_millis(10),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "INVALID_REQUEST");
    task.abort();
}

async fn one_connection_hello(listener: TcpListener) -> tokio::task::JoinHandle<Value> {
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let hello: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
        ))
        .await
        .unwrap();
        hello
    })
}

#[tokio::test]
async fn unix_sockets_and_handshake_failures_are_mapped() {
    let home = tempfile::tempdir().unwrap();
    let socket = home.path().join("daemon.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let hello: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"unix"}}}).to_string(),
        ))
        .await
        .unwrap();
    });
    let client = Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("unix://{}", socket.display()),
        },
        home.path(),
    )
    .await
    .unwrap();
    assert_eq!(client.info["version"], "unix");
    server.await.unwrap();

    assert_eq!(
        Client::connect(
            &DaemonTarget::Endpoint {
                address: format!("unix://{}", home.path().join("missing.sock").display()),
            },
            home.path(),
        )
        .await
        .err()
        .unwrap()
        .code,
        "DAEMON_UNREACHABLE"
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        drop(stream);
    });
    assert_eq!(
        Client::connect(
            &DaemonTarget::Endpoint {
                address: format!("ws://{address}/ws"),
            },
            home.path(),
        )
        .await
        .err()
        .unwrap()
        .code,
        "DAEMON_UNREACHABLE"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn connect_sends_password_and_local_credential_auth() {
    let _guard = crate::test_env_lock().lock().await;
    let home = tempfile::tempdir().unwrap();
    unsafe {
        std::env::set_var("PASEO_PASSWORD", "pw-secret");
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = one_connection_hello(listener).await;
    Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
    )
    .await
    .unwrap();
    let hello = server.await.unwrap();
    assert_eq!(hello["auth"]["kind"], "password");
    assert_eq!(hello["auth"]["password"], "pw-secret");
    unsafe {
        std::env::remove_var("PASEO_PASSWORD");
    }

    // Matching endpoint + valid token sends localCredential.
    let token = "a".repeat(43);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = one_connection_hello(listener).await;
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"listen":format!("ws://{address}/ws")}).to_string(),
    )
    .unwrap();
    std::fs::write(home.path().join("local-credential"), &token).unwrap();
    Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
    )
    .await
    .unwrap();
    let hello = server.await.unwrap();
    assert_eq!(hello["auth"]["kind"], "localCredential");
    assert_eq!(hello["auth"]["token"], token);

    // prefer_local with a local target overrides a password-derived auth block.
    unsafe {
        std::env::set_var("PASEO_PASSWORD", "pw");
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = one_connection_hello(listener).await;
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"listen":format!("ws://{address}/ws")}).to_string(),
    )
    .unwrap();
    Client::connect_with_preference(
        &DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home.path(),
        true,
    )
    .await
    .unwrap();
    let hello = server.await.unwrap();
    assert_eq!(hello["auth"]["kind"], "localCredential");
    unsafe {
        std::env::remove_var("PASEO_PASSWORD");
    }

    // Invalid token shape is ignored.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = one_connection_hello(listener).await;
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"listen":format!("ws://{address}/ws")}).to_string(),
    )
    .unwrap();
    std::fs::write(home.path().join("local-credential"), "short").unwrap();
    Client::connect(
        &DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home.path(),
    )
    .await
    .unwrap();
    let hello = server.await.unwrap();
    assert!(hello.get("auth").is_none());
}

#[tokio::test]
async fn request_retains_timeline_events_and_bounds_the_buffer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
        ))
        .await
        .unwrap();
        let request: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        let id = request["message"]["requestId"].clone();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"agent.timeline.replacement","payload":{"seq":1}}}).to_string(),
        ))
        .await
        .unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"cancel_agent_response","payload":{"requestId":id,"accepted":true}}}).to_string(),
        ))
        .await
        .unwrap();
    });
    let home = tempfile::tempdir().unwrap();
    let mut client = Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
    )
    .await
    .unwrap();
    client.retain_events = true;
    let response = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"a"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(response["accepted"], true);
    assert_eq!(
        client.event().await.unwrap()["type"],
        "agent.timeline.replacement"
    );
    server.await.unwrap();

    // Buffer overflow is reported as TIMELINE_GAP.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string(),
        ))
        .await
        .unwrap();
        let _request = ws.next().await.unwrap().unwrap();
        for _ in 0..1025 {
            ws.send(Message::text(
                json!({"type":"session","message":{"type":"agent_stream","payload":{"event":{"type":"timeline"}}}}).to_string(),
            ))
            .await
            .unwrap();
        }
    });
    let mut client = Client::connect(
        &DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
        home.path(),
    )
    .await
    .unwrap();
    client.retain_events = true;
    assert_eq!(
        client
            .request(
                json!({"type":"cancel_agent_request","agentId":"a"}),
                Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .code,
        "TIMELINE_GAP"
    );
    server.abort();
}

#[tokio::test]
async fn request_timeout_maps_to_safe_daemon_timeout_error() {
    let (mut client, task) = connected_peer().await;
    let error = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"a"}),
            Duration::from_millis(30),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "DAEMON_REQUEST_TIMEOUT");
    assert_eq!(
        error.message,
        "Daemon request timed out; mutation outcome may be unknown"
    );
    task.abort();
}

#[tokio::test]
async fn late_success_cannot_complete_the_next_request_after_timeout() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = DaemonTarget::Endpoint {
        address: format!("ws://{}/ws", listener.local_addr().unwrap()),
    };
    let server = async {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let decode =
            |frame: Message| serde_json::from_str::<Value>(frame.to_text().unwrap()).unwrap();
        let hello = decode(ws.next().await.unwrap().unwrap());
        assert_eq!(hello["type"], "hello");
        assert!(hello.get("auth").is_none());
        let frame = |kind: &str, payload: Value| {
            Message::text(
                json!({"type":"session","message":{"type":kind,"payload":payload}}).to_string(),
            )
        };
        ws.send(frame("status", json!({"status":"server_info"})))
            .await
            .unwrap();
        let mut ids = Vec::new();
        // Withhold the first reply until the client has moved on. No timer in
        // the peer races the client's timeout, even on a loaded machine.
        for agent in ["first", "second"] {
            let request = decode(ws.next().await.unwrap().unwrap());
            let message = &request["message"];
            assert_eq!(message["type"], "cancel_agent_request");
            assert_eq!(message["agentId"], agent);
            ids.push(message["requestId"].as_str().unwrap().to_owned());
        }
        assert_ne!(ids[0], ids[1]);
        for (id, accepted) in ids.into_iter().zip([true, false]) {
            ws.send(frame(
                "cancel_agent_response",
                json!({"requestId":id,"accepted":accepted}),
            ))
            .await
            .unwrap();
        }
    };
    let caller = async {
        let mut client = Client::connect(&target, home.path()).await.unwrap();
        let request = |id: &str| json!({"type":"cancel_agent_request","agentId":id});
        let expired = client
            .request(request("first"), Duration::from_millis(100))
            .await
            .unwrap_err();
        assert_eq!(expired.code, "DAEMON_REQUEST_TIMEOUT");
        assert!(client.request_interrupted);
        let refused = client
            .request(request("second"), Duration::from_secs(3))
            .await
            .unwrap_err();
        assert_eq!(
            refused,
            CliError::new("DAEMON_REQUEST_FAILED", "Daemon rejected the request")
        );
        assert!(!client.request_interrupted);
        assert!(client.events.is_empty());
    };
    timeout(Duration::from_secs(8), async {
        tokio::join!(server, caller)
    })
    .await
    .expect("request or late response stalled");
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn zero_heartbeat_keeps_the_request_deadline_and_marks_interruption() {
    let (mut client, peer) = connected_peer().await;
    let mut callbacks = 0;
    let error = client
        .request_with_heartbeat_callback(
            json!({"type":"wait_for_finish_request","agentId":"idle"}),
            Duration::from_millis(50),
            Duration::ZERO,
            || callbacks += 1,
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "DAEMON_REQUEST_TIMEOUT");
    assert!(client.request_interrupted);
    assert_eq!(callbacks, 0);
    drop(client);
    timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn unpublished_endpoint_expires_without_mutating_the_live_record() {
    let home = tempfile::tempdir().unwrap();
    let id = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
    let instance = json!({"pid":id.pid,"uid":id.uid,"startedAt":"now","hostname":"local",
        "listen":null,"bootId":id.boot_id,"processStartTicks":id.start_ticks});
    let file = home.path().join("paseo.pid");
    let original = instance.to_string();
    std::fs::write(&file, &original).unwrap();
    let target = DaemonTarget::Local {
        home: home.path().to_owned(),
    };
    let start = Instant::now();
    let error = timeout(Duration::from_secs(10), endpoint(&target))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, "DAEMON_RECOVERING");
    assert!(start.elapsed() >= ENDPOINT_READINESS_TIMEOUT);
    assert_eq!(std::fs::read_to_string(file).unwrap(), original);
}

#[tokio::test]
async fn a_failed_preferred_socket_does_not_redirect_a_retry_to_tcp() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let record = json!({"listen":listener.local_addr().unwrap().to_string(),"unixSocket":home.path().join("missing.sock")});
    std::fs::write(home.path().join("paseo.pid"), record.to_string()).unwrap();
    let target = DaemonTarget::Local {
        home: home.path().into(),
    };
    let failure = timeout(
        Duration::from_secs(2),
        Client::connect_inner(&target, home.path(), false, false),
    )
    .await
    .unwrap()
    .err()
    .unwrap();
    assert_eq!(failure.error.code, "DAEMON_UNREACHABLE");
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err()
    );
    let peer = one_connection_hello(listener).await;
    let client = Client::probe(&target, home.path()).await.unwrap();
    assert_eq!(client.info["status"], "server_info");
    assert_eq!(peer.await.unwrap()["type"], "hello");
}

#[tokio::test]
async fn a_closed_socket_marks_delivery_unknown_and_invalid_local_requests_do_not() {
    let (mut client, peer) = connected_peer().await;
    client.socket.close(None).await.unwrap();
    timeout(Duration::from_secs(3), async {
        assert!(matches!(
            client.socket.next().await,
            Some(Ok(Message::Close(_)))
        ));
        assert!(client.socket.next().await.is_none());
    })
    .await
    .expect("close handshake did not finish");
    let failure = client
        .request(
            json!({"type":"cancel_agent_request","agentId":"test"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert_eq!(failure.code, "DAEMON_CONNECTION_LOST");
    assert!(client.request_interrupted);
    let failure = client
        .request(
            json!({"type":"cancel_agent_request"}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert_eq!(failure.code, "INVALID_REQUEST");
    assert!(!client.request_interrupted);
    drop(client);
    timeout(Duration::from_secs(3), peer)
        .await
        .unwrap()
        .unwrap();
}
