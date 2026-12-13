//! Adversarial transport peers exercise correlation, no retry after uncertain
//! mutation, bounded waits and credentials without involving any host services.
use futures_util::{SinkExt, StreamExt};
use paseo_cli::{client::Client, target::DaemonTarget};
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
    for close in [true, false] {
        let home = tempfile::tempdir().unwrap();
        let (listener, target) = peer().await;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            ws.next().await.unwrap().unwrap();
            ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
            ws.next().await.unwrap().unwrap();
            if close {
                ws.close(None).await.unwrap();
            } else {
                tokio::time::sleep(Duration::from_millis(100)).await;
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
            if close {
                "DAEMON_CONNECTION_LOST"
            } else {
                "DAEMON_REQUEST_TIMEOUT"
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
    for outcome in ["fallback", "permission", "error"] {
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
                        json!({"status":if outcome == "fallback" { "idle" } else { outcome },"lastMessage":null,"error":if outcome == "error" { json!("offline provider failure") } else { Value::Null }}),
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
            assert_eq!(error["error"]["code"], "OUTPUT_SCHEMA_FAILED");
            if outcome == "error" {
                assert_eq!(error["error"]["message"], "offline provider failure");
            }
        }
    }
}
