//! Adversarial transport peers exercise correlation, no retry after uncertain
//! mutation, bounded waits and credentials without involving any host services.
use futures_util::{SinkExt, StreamExt};
use paseo_cli::{
    args::{Command, GlobalArgs, ListArgs},
    client::Client,
    execute,
    target::DaemonTarget,
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::{accept_async, tungstenite::Message};

async fn peer() -> (TcpListener, DaemonTarget) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    assert_ne!(address.port(), 6767);
    (
        listener,
        DaemonTarget::Endpoint {
            address: format!("ws://{address}/ws"),
        },
    )
}
#[tokio::test]
async fn local_global_ls_waits_for_daemon_to_return_after_restart() {
    let home = tempfile::tempdir().unwrap();
    let reservation = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = reservation.local_addr().unwrap();
    drop(reservation);
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"pid":1,"listen":address.to_string()}).to_string(),
    )
    .unwrap();

    let server = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        let listener = TcpListener::bind(address).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _hello = ws.next().await.unwrap().unwrap();
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"0.21.0"}}}).to_string(),
        ))
        .await
        .unwrap();
        let request: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(request["message"]["type"], "fetch_agents_request");
        assert_eq!(request["message"]["scope"], Value::Null);
        ws.send(Message::text(
            json!({"type":"session","message":{"type":"fetch_agents_response","payload":{"requestId":request["message"]["requestId"],"entries":[],"pageInfo":{"hasMore":false}}}}).to_string(),
        ))
        .await
        .unwrap();
    });

    let result = execute::execute(
        Command::Ls(ListArgs {
            global: true,
            ..ListArgs::default()
        }),
        GlobalArgs {
            json: true,
            ..GlobalArgs::default()
        },
        DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home.path(),
        home.path(),
    )
    .await;
    assert!(result.is_ok(), "local paseo ls -g failed: {result:?}");
    server.await.unwrap();
}

#[tokio::test]
async fn interleaved_frames_are_correlated_and_wait_errors_remain_outcome_data() {
    let home = tempfile::tempdir().unwrap();
    let (listener, target) = peer().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let hello: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert!(hello.get("auth").is_none());
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"0.18.2"}}}).to_string())).await.unwrap();
        let req: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        for response in [
            json!({"type":"agent_stream","payload":{"agentId":"test","event":{"type":"timeline","item":{"type":"user_message","text":"retained"}}}}),
            json!({"type":"pong","payload":{"requestId":"unrelated"}}),
            json!({"type":"wait_for_finish_response","payload":{"requestId":req["message"]["requestId"],"status":"error","error":"Provider failed","final":null}}),
        ] {
            ws.send(Message::text(
                json!({"type":"session","message":response}).to_string(),
            ))
            .await
            .unwrap();
        }
    });
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    client.retain_events = true;
    let response = client
        .request(
            json!({"type":"wait_for_finish_request","agentId":"test","timeoutMs":100}),
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(response["status"], "error");
    assert_eq!(response["error"], "Provider failed");
    assert_eq!(
        client.event().await.unwrap()["payload"]["event"]["item"]["text"],
        "retained"
    );
    server.await.unwrap();
}

#[tokio::test]
async fn lost_mutation_is_not_retried_and_missing_response_has_a_deadline() {
    #[derive(Clone, Copy)]
    enum End {
        Close,
        Disconnect,
        Timeout,
    }
    for end in [End::Close, End::Disconnect, End::Timeout] {
        let home = tempfile::tempdir().unwrap();
        let (listener, target) = peer().await;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
            ws.next().await.unwrap().unwrap();
            match end {
                End::Close => ws.close(None).await.unwrap(),
                End::Disconnect => drop(ws),
                End::Timeout => tokio::time::sleep(Duration::from_millis(100)).await,
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(20), listener.accept())
                    .await
                    .is_err(),
                "must never reconnect/replay a mutation"
            );
        });
        let mut client = Client::connect(&target, home.path()).await.unwrap();
        let error = client
            .request(
                json!({"type":"cancel_agent_request","agentId":"test"}),
                Duration::from_millis(30),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.code,
            match end {
                End::Close | End::Disconnect => "DAEMON_CONNECTION_LOST",
                End::Timeout => "DAEMON_REQUEST_TIMEOUT",
            }
        );
        assert!(error.message.contains("outcome may be unknown"));
        server.await.unwrap();
    }
}

#[tokio::test]
async fn daemon_error_objects_are_not_rendered_as_success() {
    let home = tempfile::tempdir().unwrap();
    let (listener, target) = peer().await;
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap();
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
        let req: Value =
            serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        ws.send(Message::text(json!({"type":"session","message":{"type":"hosts.add.response","payload":{"requestId":req["message"]["requestId"],"error":{"code":"host_invalid","message":"Invalid connection"}}}}).to_string())).await.unwrap();
    });
    let mut client = Client::connect(&target, home.path()).await.unwrap();
    let error = client
        .request(
            json!({"type":"hosts.add.request","input":{"connection":"bad"}}),
            Duration::from_secs(1),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "host_invalid");
    assert_eq!(error.message, "Invalid connection");
    server.await.unwrap();
}

#[tokio::test]
async fn structured_run_falls_back_to_timeline_and_stops_on_permission_or_provider_error() {
    const IDLE_ERROR: &str = "WORKER_LIVENESS_TIMEOUT: workerId=w1, roundId=r1";
    for (outcome, diagnostic) in [
        ("fallback", None),
        ("permission", None),
        ("error", Some("offline provider failure")),
        ("error", Some(IDLE_ERROR)),
    ] {
        let home = tempfile::tempdir().unwrap();
        let (listener, target) = peer().await;
        let DaemonTarget::Endpoint { address } = target else {
            unreachable!()
        };
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
            let mut expected = vec![
                "workspace.create.request",
                "agent.create.request",
                "wait_for_finish_request",
            ];
            if outcome == "fallback" {
                expected.push("fetch_agent_timeline_request");
            }
            for kind in expected {
                let request: Value =
                    serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap())
                        .unwrap();
                let request = &request["message"];
                assert_eq!(
                    request["type"], kind,
                    "must not send corrections after terminal run errors"
                );
                let (response_type, mut payload) = match kind {
                    "workspace.create.request" => (
                        "workspace.create.response",
                        json!({"workspace":{"id":"wks_fixture","workspaceDirectory":request["source"]["path"]}}),
                    ),
                    "agent.create.request" => {
                        assert_eq!(
                            request["outputSchema"],
                            json!({"type":"object","required":["ok"]})
                        );
                        assert!(
                            request["initialPrompt"]
                                .as_str()
                                .unwrap()
                                .contains("You must respond with JSON only")
                        );
                        (
                            "agent.create.response",
                            json!({"agent":{"id":"00000000-0000-4000-8000-000000000001","provider":"pi","status":"running","cwd":request["config"]["cwd"],"createdAt":"2026-12-08T00:00:00Z","updatedAt":"2026-12-08T00:00:00Z"}}),
                        )
                    }
                    "wait_for_finish_request" => (
                        "wait_for_finish_response",
                        json!({"status":if outcome == "fallback" { "idle" } else { outcome },"lastMessage":null,"error":diagnostic}),
                    ),
                    "fetch_agent_timeline_request" => {
                        assert_eq!(request["limit"], 200);
                        (
                            "fetch_agent_timeline_response",
                            json!({"entries":[{"item":{"type":"assistant_message","text":"old invalid result"}},{"item":{"type":"user_message","text":"ignored"}},{"item":{"type":"assistant_message","text":"{\"ok\":true}"}}]}),
                        )
                    }
                    _ => unreachable!(),
                };
                payload["requestId"] = request["requestId"].clone();
                ws.send(Message::text(
                    json!({"type":"session","message":{"type":response_type,"payload":payload}})
                        .to_string(),
                ))
                .await
                .unwrap();
            }
        });
        let path = home.path().to_path_buf();
        let output = tokio::task::spawn_blocking(move || {
            std::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
                .env_clear()
                .env("HOME", &path)
                .current_dir(&path)
                .args([
                    "--host",
                    &address,
                    "run",
                    "fixture prompt",
                    "--provider",
                    "pi",
                    "--output-schema",
                    r#"{"type":"object","required":["ok"]}"#,
                    "--json",
                ])
                .output()
                .unwrap()
        })
        .await
        .unwrap();
        server.await.unwrap();
        if outcome == "fallback" {
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(output.stderr.is_empty());
            assert_eq!(
                serde_json::from_slice::<Value>(&output.stdout).unwrap(),
                json!({"ok":true})
            );
        } else {
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            let error: Value = serde_json::from_slice(&output.stderr).unwrap();
            let expected_code = if diagnostic == Some(IDLE_ERROR) {
                "WORKER_LIVENESS_TIMEOUT"
            } else {
                "OUTPUT_SCHEMA_FAILED"
            };
            assert_eq!(error["error"]["code"], expected_code);
            if let Some(message) = diagnostic {
                assert_eq!(error["error"]["message"], message);
            }
        }
    }
}
