use super::*;
use paseo_protocol::frame_transport::{Decoder, Frame as AppFrame, FrameOptions};

#[tokio::test]
async fn invalid_envelopes_close_only_their_session_and_leave_both_ping_paths_live() {
    let mut config = SessionServerConfig::default();
    const MAXIMUM: usize = 16 * 1024;
    config.transport.message_bytes = NonZeroUsize::new(MAXIMUM).unwrap();
    let fixture = Fixture::new(true, config, RelayLimits::default()).await;
    let mut control = fixture.socket().await;
    let mut healthy = fixture.healthy(&mut control, "healthy", false).await;
    let valid = hello(Some(TOKEN)).to_string();
    let oversized = format!("{valid:width$}", width = MAXIMUM + 1);
    for (id, frame, admitted) in [
        ("binary-hello", Frame::binary(valid.into_bytes()), false),
        ("large-hello", Frame::text(oversized), false),
        ("invalid-json", Frame::text("{"), true),
        (
            "missing-object",
            Frame::text(r#"{"type":"session","message":[]}"#),
            true,
        ),
    ] {
        let mut rejected = if admitted {
            fixture.healthy(&mut control, id, false).await
        } else {
            fixture.channel(&mut control, id, false).await
        };
        rejected.send(&frame).await.unwrap();
        assert!(
            timeout(WAIT, rejected.receive())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        healthy
            .send(&Frame::text(r#"{"type":"ping"}"#))
            .await
            .unwrap();
        assert_eq!(recv(&mut healthy).await, json!({"type":"pong"}));
        healthy_rpc(&mut healthy).await;
        pong(&mut control).await;
    }
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test]
async fn oversized_live_update_closes_plain_subscriber_but_chunked_peer_keeps_its_cursor() {
    let limits = RelayLimits {
        max_wire_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
        ..Default::default()
    };
    let fixture = Fixture::new(true, SessionServerConfig::default(), limits).await;
    let mut control = fixture.socket().await;
    let created = fixture
        .dispatcher
        .dispatch(json!({"type":"agent.create.request",
        "requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":fixture.home.path()}}))
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let mut plain = fixture.healthy(&mut control, "plain", false).await;
    let mut chunked = fixture.channel(&mut control, "chunked", false).await;
    let mut greeting = hello(Some(TOKEN));
    greeting["capabilities"] = json!({"binary_chunking_v1":true});
    chunked
        .send(&Frame::text(greeting.to_string()))
        .await
        .unwrap();
    assert_eq!(
        recv(&mut chunked).await["message"]["payload"]["status"],
        "server_info"
    );
    let subscribe = json!({"type":"agent.timeline.set_subscription.request",
        "requestId":"watch","agentIds":[AGENT]});
    let first = call(&mut plain, subscribe.clone()).await;
    let second = call(&mut chunked, subscribe).await;
    assert_eq!(first["type"], "agent.timeline.set_subscription.response");
    assert_eq!(second["type"], first["type"]);
    let id = second["payload"]["subscriptionId"].as_str().unwrap();
    let data = "x".repeat(22 * 1024);
    let receipt = fixture
        .dispatcher
        .dispatch(json!({"type":"agent.timeline.append.request",
        "requestId":"big","agentId":AGENT,
        "item":{"type":"plugin","id":"big","kind":"relay-test","version":1,"data":{"body":data}}}))
        .await;
    assert_eq!(receipt["payload"]["seq"], 1);
    assert!(
        timeout(WAIT, plain.receive())
            .await
            .unwrap()
            .unwrap()
            .is_none()
    );
    let mut decoder = Decoder::new(
        FrameOptions {
            chunking: true,
            deflate_raw: false,
        },
        64 * 1024,
    );
    let mut count = 0;
    let event = timeout(WAIT, async {
        loop {
            let frame = chunked.receive().await.unwrap().unwrap();
            assert_eq!(frame.kind, FrameKind::Binary);
            count += 1;
            if let Some(value) = decoder.receive(AppFrame::Binary(frame.data)).unwrap() {
                let AppFrame::Text(text) = value.decode().unwrap() else {
                    panic!("expected JSON update")
                };
                break serde_json::from_str::<Value>(&text).unwrap();
            }
        }
    })
    .await
    .unwrap();
    assert!(count >= 2);
    let p = &event["message"]["payload"];
    assert_eq!(p["subscriptionId"], id);
    assert_eq!(p["seq"], 1);
    assert_eq!(p["epoch"], receipt["payload"]["epoch"]);
    assert_eq!(p["event"]["item"]["data"]["body"], data);
    fixture.append(2).await;
    let next = recv(&mut chunked).await;
    assert_eq!(next["message"]["payload"]["subscriptionId"], id);
    assert_eq!(next["message"]["payload"]["seq"], 2);
    healthy_rpc(&mut chunked).await;
    fixture.server.shutdown().await.unwrap();
}
