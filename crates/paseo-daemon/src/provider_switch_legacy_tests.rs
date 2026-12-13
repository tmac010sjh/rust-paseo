//! Real wire gates: marker capability is independent of subscription ownership.
use super::*;
use crate::{
    auth::LocalCredential,
    server::{SessionServer, SessionServerConfig},
};
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
const CREDENTIAL: &str = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFG";

async fn receive(socket: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(10), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Text(text) = frame else {
        panic!("expected JSON response");
    };
    let value: Value = serde_json::from_str(&text).unwrap();
    let message = value["message"].clone();
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(message.clone()).unwrap();
    message
}
async fn send(socket: &mut Socket, request: Value) {
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
}
async fn response(socket: &mut Socket, request: Value) -> Value {
    let id = request["requestId"].clone();
    send(socket, request).await;
    loop {
        let value = receive(socket).await;
        if value["payload"]["requestId"] == id {
            return value;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_marker_only_pages_advance_and_live_filtering_preserves_real_sequences() {
    let mut fixture = Fixture::new("").await;
    // Ingress, live subscriptions and the switch must use the same writer actor.
    fixture.runs = fixture.dispatcher.provider_runs();
    source_turn(&fixture).await;
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        fixture.dispatcher.clone(),
        LocalCredential::from_token(CREDENTIAL).unwrap(),
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let mut sockets = Vec::new();
    for owned in [false, true] {
        for markers in [false, true] {
            let (mut socket, _) = client_async(
                format!("ws://{address}"),
                TcpStream::connect(address).await.unwrap(),
            )
            .await
            .unwrap();
            socket.send(Message::text(json!({"type":"hello","clientId":format!("offline-{owned}-{markers}"),"clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":CREDENTIAL},"capabilities":{"owned_subscriptions":owned,"timeline_provider_switches":markers}}).to_string())).await.unwrap();
            assert_eq!(receive(&mut socket).await["type"], "status");
            let ack = response(&mut socket, json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":[fixture.agent]})).await;
            assert_eq!(ack["type"], "agent.timeline.set_subscription.response");
            sockets.push((markers, socket));
        }
    }
    switch(&fixture, &turn("codex", "switched", "target text"))
        .await
        .unwrap();
    settled(&fixture).await;
    let stored = rows(&fixture).await;
    let marker_seq = stored
        .iter()
        .find(|row| row.entry.item["type"] == "provider_switch")
        .unwrap()
        .seq;
    let user_seq = stored
        .iter()
        .find(|row| row.entry.item["clientMessageId"] == "switched")
        .unwrap()
        .seq;
    for (markers, socket) in &mut sockets {
        let mut live_markers = 0;
        let mut live_user = None;
        loop {
            let wire = receive(socket).await;
            if wire["type"] != "agent_stream" {
                continue;
            }
            let event = &wire["payload"]["event"];
            if event["item"]["type"] == "provider_switch" {
                live_markers += 1;
                assert_eq!(wire["payload"]["seq"], marker_seq);
            }
            if event["item"]["clientMessageId"] == "switched" {
                live_user = wire["payload"]["seq"].as_u64();
            }
            if event["type"] == "turn_completed" {
                break;
            }
        }
        assert_eq!(live_markers, usize::from(*markers));
        assert_eq!(live_user, Some(user_seq));
        let all = response(socket, json!({"type":"fetch_agent_timeline_request","requestId":"all","agentId":fixture.agent,"limit":0})).await;
        assert_eq!(all["type"], "fetch_agent_timeline_response", "{all}");
        let payload = &all["payload"];
        assert_eq!(payload["activeSegmentStartSeq"], marker_seq);
        let epoch = &payload["epoch"];
        for projection in ["canonical", "projected"] {
            let page = response(socket, json!({"type":"fetch_agent_timeline_request","requestId":projection,"agentId":fixture.agent,"direction":"after","projection":projection,"limit":1,"cursor":{"epoch":epoch,"seq":marker_seq-1}})).await;
            assert_eq!(page["type"], "fetch_agent_timeline_response", "{page}");
            let page = &page["payload"];
            assert_eq!(
                page["entries"].as_array().unwrap().len(),
                usize::from(*markers)
            );
            assert_eq!(page["startCursor"]["seq"], marker_seq);
            assert_eq!(page["endCursor"]["seq"], marker_seq);
            assert_eq!(page["hasOlder"], true);
            assert_eq!(page["hasNewer"], true);
            assert_eq!(page["activeSegmentStartSeq"], marker_seq);
            let next = response(socket, json!({"type":"fetch_agent_timeline_request","requestId":format!("next-{projection}"),"agentId":fixture.agent,"direction":"after","projection":projection,"limit":1,"cursor":page["endCursor"]})).await;
            assert_eq!(next["payload"]["entries"][0]["seqStart"], user_seq);
            assert_eq!(next["payload"]["reset"], false);
        }
        socket.close(None).await.unwrap();
    }
    server.shutdown().await.unwrap();
    fixture.dispatcher.shutdown().await;
}
