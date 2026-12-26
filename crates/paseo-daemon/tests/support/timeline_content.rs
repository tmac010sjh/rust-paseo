//! Served-content fetches cross actual local and encrypted relay transports.
//! All payloads are synthetic; evidence retains no body or authentication data.
use super::*;
use paseo_storage::{TimelineRow, timeline_reduce::Projection};

async fn seed_large_history(fixture: &Fixture, bytes: &[u8], expected: &Value) {
    let response = fixture
        .dispatcher
        .dispatch(json!({
            "type":"agent.create.request", "requestId":"large-create", "agentId":AGENT,
            "config":{"provider":"pi","cwd":fixture.home.path()}
        }))
        .await;
    assert_eq!(response["type"], "agent.create.response");
    let timeline = fixture.home.path().join(format!("timelines/{AGENT}.jsonl"));
    tokio::fs::create_dir_all(timeline.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&timeline, bytes).await.unwrap();

    // Keep cold JSONL replay outside the socket deadlines. Check the actual
    // served page before attributing a disconnect to either transport limit.
    let page = fixture
        .dispatcher
        .dispatch(fetch("seed-check", json!({})))
        .await;
    assert_page(&page, expected);
}

// Generate the expected page before the fixture starts its control handshake.
// Large synthetic projections can outlive the handshake deadline on a busy host.
fn large_history() -> (Vec<u8>, Value) {
    let mut bytes = Vec::new();
    let mut projection = Projection::new("pi".into());
    // Eight merged messages exceed the resident body budget. Each source row
    // fits the durable per-row limit. A two-row served page exceeds 1 MiB,
    // while a whole-turn page exceeds the independent 2 MiB response budget.
    // Replay serializes the growing prefix at every merge, and the writer can
    // evict its snapshot between RPCs. Keep the same 30 pieces and merged text
    // per message, but defer most of the body until just before the two 23,800 B
    // rows that exercise the canonical 40 KiB sliding window.
    let mut repeats = [3400; 30];
    repeats[..27].fill(100);
    repeats[27] += 27 * (3400 - 100);
    for message in 0..8 {
        for (piece, &count) in repeats.iter().enumerate() {
            let row: TimelineRow = serde_json::from_value(json!({
                "seq":message * repeats.len() + piece + 1, "provider":"pi",
                "timestamp":"2026-12-09T00:00:00Z", "turnId":"large-turn",
                "item":{"type":"assistant_message","messageId":format!("large-{message}"),
                    "text":"中🦀".repeat(count)}
            }))
            .unwrap();
            projection.append(&row).unwrap();
            bytes.extend(serde_json::to_vec(&row).unwrap());
            bytes.push(b'\n');
        }
    }
    let page = projection
        .select(
            "tail",
            None,
            2,
            false,
            240,
            paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    let entries = json!(page.entries);
    assert!(serde_json::to_vec(&entries).unwrap().len() > 1024 * 1024);
    assert!(projection.bytes() <= 4 * 1024 * 1024);
    (bytes, entries)
}

fn fetch(id: &str, options: Value) -> Value {
    let mut request =
        json!({"type":"fetch_agent_timeline_request","requestId":id,"agentId":AGENT,"limit":2});
    request
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    request
}

async fn local_call(socket: &mut Socket, request: Value) -> Value {
    let id = request["requestId"].clone();
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    timeout(WAIT, async {
        loop {
            let frame = socket.next().await.unwrap().unwrap();
            if let Message::Text(text) = frame {
                let value: Value = serde_json::from_str(&text).unwrap();
                if value["message"]["payload"]["requestId"] == id {
                    break value["message"].clone();
                }
            }
        }
    })
    .await
    .unwrap()
}

async fn large_channel(fixture: &Fixture, control: &mut Socket, id: &str, legacy: bool) -> Channel {
    let socket = fixture.announce(control, id).await;
    let (transport, endpoint) = handshake_with_limit(
        socket,
        &fixture.daemon,
        legacy,
        RelayLimits::default().max_wire_bytes.get(),
    )
    .await;
    let mut greeting = hello(Some(TOKEN));
    greeting["clientId"] = json!(id);
    let mut channel = SecureChannel::from_parts(transport, endpoint);
    channel
        .send(&Frame::text(greeting.to_string()))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut channel).await["message"]["payload"]["status"],
        "server_info"
    );
    channel
}

fn assert_page(response: &Value, entries: &Value) {
    assert_eq!(response["type"], "fetch_agent_timeline_response");
    assert_eq!(response["payload"]["entries"], *entries);
    assert_eq!(response["payload"]["startCursor"]["seq"], 181);
    assert_eq!(response["payload"]["endCursor"]["seq"], 240);
    assert_eq!(response["payload"]["window"]["maxSeq"], 240);
    assert_eq!(response["payload"]["hasOlder"], true);
    assert_eq!(response["payload"]["hasNewer"], false);
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response.clone()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn large_served_fetch_crosses_local_protected_binary_and_legacy_base64_without_mutating_history()
 {
    let (history, expected) = large_history();
    let fixture = Fixture::standard(false).await;
    let mut control = fixture.socket().await;
    // Complete control readiness before the expensive local projection. The
    // bridge otherwise counts this unrelated fetch against its ready deadline.
    pong(&mut control).await;
    seed_large_history(&fixture, &history, &expected).await;
    let (mut local, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
    assert_eq!(
        initial.unwrap()["message"]["payload"]["status"],
        "server_info"
    );
    assert_page(
        &local_call(&mut local, fetch("large-local", json!({}))).await,
        &expected,
    );
    for legacy in [false, true] {
        let mut channel = large_channel(
            &fixture,
            &mut control,
            if legacy {
                "large-legacy"
            } else {
                "large-protected"
            },
            legacy,
        )
        .await;
        let response = call(&mut channel, fetch("large-fetch", json!({}))).await;
        assert_page(&response, &expected);
        let text = response["payload"]["entries"][0]["item"]["text"]
            .as_str()
            .unwrap();
        assert!(text.encode_utf16().count() < 700000);
        assert!(text.contains("…[truncated "));
        let canonical = call(
            &mut channel,
            fetch(
                "canonical-page",
                json!({"projection":"canonical","limit":2}),
            ),
        )
        .await;
        assert_eq!(canonical["payload"]["entries"].as_array().unwrap().len(), 1);
        assert_eq!(
            canonical["payload"]["entries"][0]["item"]["text"],
            "中🦀".repeat(3400)
        );
        let oversized = call(
            &mut channel,
            fetch("whole-turn", json!({"limit":1,"wholeTurns":true})),
        )
        .await;
        assert_eq!(oversized["type"], "rpc_error");
        assert_eq!(oversized["payload"]["code"], "INTERNAL_ERROR");
        assert_eq!(
            oversized["payload"]["error"],
            "Projected timeline page exceeds response budget"
        );
        // Page admission rejection must not tear down either data or control.
        healthy_rpc(&mut channel).await;
        assert_page(
            &call(&mut channel, fetch("after-error", json!({}))).await,
            &expected,
        );
        pong(&mut control).await;
    }
    let canonical = local_call(
        &mut local,
        fetch("raw-small", json!({"projection":"canonical","limit":1})),
    )
    .await;
    assert_eq!(
        canonical["payload"]["entries"][0]["item"]["text"],
        "中🦀".repeat(3400)
    );
    assert_eq!(
        tokio::fs::read(fixture.home.path().join(format!("timelines/{AGENT}.jsonl")))
            .await
            .unwrap(),
        history
    );
    drop((local, control));
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_application_and_ciphertext_budgets_close_only_the_large_response_connection() {
    let (history, expected) = large_history();
    for small_application in [true, false] {
        let mut config = SessionServerConfig::default();
        let mut limits = RelayLimits::default();
        if small_application {
            config.transport.message_bytes = NonZeroUsize::new(96 * 1024).unwrap();
        } else {
            limits.max_wire_bytes = NonZeroUsize::new(96 * 1024).unwrap();
        }
        let fixture = Fixture::new(false, config, limits).await;
        let mut control = fixture.socket().await;
        pong(&mut control).await;
        seed_large_history(&fixture, &history, &expected).await;
        let mut healthy = fixture
            .healthy(&mut control, "healthy-small-response", false)
            .await;
        for legacy in [false, true] {
            let mut channel = large_channel(
                &fixture,
                &mut control,
                if legacy {
                    "limited-legacy"
                } else {
                    "limited-protected"
                },
                legacy,
            )
            .await;
            channel
                .send(&Frame::text(
                    json!({"type":"session","message":fetch("over-transport",json!({}))})
                        .to_string(),
                ))
                .await
                .unwrap();
            assert!(matches!(
                timeout(WAIT, channel.receive()).await.unwrap(),
                Ok(None) | Err(_)
            ));
            healthy_rpc(&mut healthy).await;
            pong(&mut control).await;
        }
        if small_application {
            let (mut local, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
            assert!(initial.is_some());
            local
                .send(Message::text(
                    json!({"type":"session","message":fetch("local-over",json!({}))}).to_string(),
                ))
                .await
                .unwrap();
            assert!(matches!(
                timeout(WAIT, local.next()).await.unwrap(),
                None | Some(Err(_)) | Some(Ok(Message::Close(_)))
            ));
        }
        healthy_rpc(&mut healthy).await;
        assert_eq!(
            tokio::fs::read(fixture.home.path().join(format!("timelines/{AGENT}.jsonl")))
                .await
                .unwrap(),
            history
        );
        drop((healthy, control));
        fixture.server.shutdown().await.unwrap();
    }
}
