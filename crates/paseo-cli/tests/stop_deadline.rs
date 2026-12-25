//! Stop's total budget also applies to older/unresponsive daemons and pagination.
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::TcpListener,
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

struct Step {
    kind: &'static str,
    delay: Duration,
    response: Option<(&'static str, Value)>,
}
fn step(kind: &'static str, delay: u64, response: Option<(&'static str, Value)>) -> Step {
    Step {
        kind,
        delay: Duration::from_secs(delay),
        response,
    }
}
fn agent(id: &str) -> Value {
    json!({"id":id,"provider":"pi","status":"running","cwd":"/offline",
        "createdAt":"2026-12-16T00:00:00Z","updatedAt":"2026-12-16T00:00:00Z"})
}
async fn run(args: &[&str], steps: Vec<Step>, handshake: bool) -> (Value, Duration) {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    assert_ne!(addr.port(), 6767);
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        ws.next().await.unwrap().unwrap(); // hello
        if handshake {
            ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info","version":"0.18.2"}}}).to_string())).await.unwrap();
            for step in steps {
                let frame: Value =
                    serde_json::from_str(ws.next().await.unwrap().unwrap().to_text().unwrap())
                        .unwrap();
                let request = &frame["message"];
                assert_eq!(request["type"], step.kind);
                sleep(step.delay).await;
                if let Some((kind, mut payload)) = step.response {
                    payload["requestId"] = request["requestId"].clone();
                    ws.send(Message::text(
                        json!({"type":"session","message":{"type":kind,"payload":payload}})
                            .to_string(),
                    ))
                    .await
                    .unwrap();
                }
            }
        }
        // CLI deadline closes the connection; never replay an unknown mutation.
        while let Some(Ok(message)) = ws.next().await {
            if message.is_close() {
                break;
            }
            assert!(
                !message.is_text(),
                "unexpected request after the terminal step"
            );
        }
    });
    let started = Instant::now();
    let output = timeout(
        Duration::from_secs(15),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .args(["--host", &format!("ws://{addr}/ws"), "--json", "stop"])
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("stop exceeded caller's 15s deadline")
    .unwrap();
    let elapsed = started.elapsed();
    assert!(
        !output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
    (error, elapsed)
}
fn deadline(error: &Value, elapsed: Duration, phase: &str) -> String {
    assert_eq!(error["error"]["code"], "STOP_TIMEOUT", "{error}");
    assert!(
        elapsed >= Duration::from_secs(11) && elapsed < Duration::from_secs(15),
        "{elapsed:?}"
    );
    let details = error["error"]["details"].as_str().unwrap();
    assert!(details.contains(&format!("phase={phase}")), "{error}");
    details.to_owned()
}

#[tokio::test]
async fn unresponsive_query_is_bounded_by_the_total_budget() {
    let (error, elapsed) = run(
        &["worker"],
        vec![step("fetch_agent_request", 0, None)],
        true,
    )
    .await;
    let details = deadline(&error, elapsed, "resolve_agents");
    assert!(details.contains("currentAgent=worker") && details.contains("confirmedStopped=[]"));
}

#[tokio::test]
async fn pagination_cannot_reset_the_total_budget() {
    let (error, elapsed) = run(
        &["--all"],
        vec![
            step(
                "fetch_agents_request",
                7,
                Some((
                    "fetch_agents_response",
                    json!({"entries":[],"pageInfo":{"hasMore":true,"nextCursor":"offline-page-2"}}),
                )),
            ),
            step("fetch_agents_request", 0, None),
        ],
        true,
    )
    .await;
    deadline(&error, elapsed, "resolve_agents");
}

#[tokio::test]
async fn resolution_and_cancel_share_the_same_budget() {
    let (error, elapsed) = run(
        &["worker"],
        vec![
            step(
                "fetch_agent_request",
                7,
                Some(("fetch_agent_response", json!({"agent":agent("worker")}))),
            ),
            step("cancel_agent_request", 0, None),
        ],
        true,
    )
    .await;
    let details = deadline(&error, elapsed, "cancel_agent");
    assert!(details.contains("currentAgent=worker") && details.contains("confirmedStopped=[]"));
}

#[tokio::test]
async fn batch_timeout_names_only_acknowledged_workers_as_stopped() {
    let (error, elapsed) = run(
        &["--all"],
        vec![
            step(
                "fetch_agents_request",
                0,
                Some((
                    "fetch_agents_response",
                    json!({"entries":[{"agent":agent("one")},{"agent":agent("two")}]}),
                )),
            ),
            step(
                "cancel_agent_request",
                7,
                Some((
                    "cancel_agent_response",
                    json!({"agentId":"one","agent":agent("one"),"error":null}),
                )),
            ),
            step("cancel_agent_request", 0, None),
        ],
        true,
    )
    .await;
    let details = deadline(&error, elapsed, "cancel_agent");
    assert!(
        details.contains("currentAgent=two") && details.contains("confirmedStopped=[\"one\"]"),
        "{details}"
    );
}

#[tokio::test]
async fn missing_server_info_reports_the_connect_stage() {
    let (error, elapsed) = run(&["worker"], vec![], false).await;
    assert_eq!(error["error"]["code"], "CONNECT_TIMEOUT", "{error}");
    assert!(elapsed < Duration::from_secs(8), "{elapsed:?}");
    assert!(
        error["error"]["details"]
            .as_str()
            .unwrap()
            .contains("phase=connect")
    );
}
