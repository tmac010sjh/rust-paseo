use futures_util::{SinkExt, StreamExt};
use paseo_client::{Client, Config, Event, Events, Gap, protocol};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Peer = WebSocketStream<TcpStream>;

async fn receive(peer: &mut Peer) -> Value {
    let text = peer.next().await.unwrap().unwrap().into_text().unwrap();
    assert!(protocol::decode_client(text.as_bytes()).is_ok());
    serde_json::from_str(&text).unwrap()
}

async fn send(peer: &mut Peer, message: Value) {
    let frame = json!({"type": "session", "message": message});
    peer.send(Message::text(frame.to_string())).await.unwrap();
}

async fn handshake(listener: TcpListener) -> Peer {
    let (stream, _) = listener.accept().await.unwrap();
    let mut peer = accept_async(stream).await.unwrap();
    let hello = receive(&mut peer).await;
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["protocolVersion"], 1);
    send(
        &mut peer,
        json!({
            "type": "status",
            "payload": {"status": "server_info", "protocolVersion": 1, "serverId": "lag-test"}
        }),
    )
    .await;
    peer
}

fn update(seq: usize) -> Value {
    json!({
        "type": "workspace_update",
        "payload": {"kind": "remove", "id": format!("w{seq}"), "seq": seq}
    })
}

async fn expect_update(events: &mut Events, seq: usize) {
    match events.recv().await {
        Some(Event::Message(message)) => assert_eq!(*message, update(seq)),
        other => panic!("expected update {seq}, got {other:?}"),
    }
}

async fn check_rpc(client: &Client, peer: &mut Peer) {
    let call = client.rpc(
        json!({"type": "project.list.request"}),
        Duration::from_secs(5),
    );
    let (reply, expected) = tokio::join!(call, async {
        let frame = receive(peer).await;
        assert_eq!(frame["type"], "session");
        let request = &frame["message"];
        assert_eq!(request["type"], "project.list.request");
        let payload = json!({"requestId": request["requestId"], "projects": []});
        send(
            peer,
            json!({"type": "project.list.response", "payload": payload}),
        )
        .await;
        payload
    });
    assert_eq!(reply.unwrap(), expected);
}

#[tokio::test]
async fn slow_subscriber_catches_up_without_blocking_fast_subscriber_or_rpc() {
    const CAPACITY: usize = 4;
    const SENT: usize = 11;

    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = Config::new(listener.local_addr().unwrap());
        config.event_capacity = CAPACITY;
        let (client, mut peer) = tokio::join!(Client::connect(config), handshake(listener));
        let client = client.unwrap();

        // The handshake is consumed before either live subscription starts.
        assert_eq!(client.server_info().unwrap()["serverId"], "lag-test");
        let mut fast = client.subscribe();
        let mut slow = client.subscribe();

        // Each fast read proves the driver published this item before we send another.
        for seq in 1..=SENT {
            send(&mut peer, update(seq)).await;
            expect_update(&mut fast, seq).await;
            if seq == CAPACITY + 1 {
                check_rpc(&client, &mut peer).await;
            }
        }

        let missed = SENT - CAPACITY;
        match slow.recv().await {
            Some(Event::Gap(Gap::Lagged(n))) => assert_eq!(n, missed as u64),
            other => panic!("expected a lag gap, got {other:?}"),
        }
        for seq in missed + 1..=SENT {
            expect_update(&mut slow, seq).await;
        }

        send(&mut peer, update(SENT + 1)).await;
        expect_update(&mut fast, SENT + 1).await;
        expect_update(&mut slow, SENT + 1).await;

        client.close().await;
        assert!(matches!(peer.next().await, Some(Ok(Message::Close(_)))));
        assert!(fast.recv().await.is_none());
        assert!(slow.recv().await.is_none());
    })
    .await
    .expect("subscriber lag test timed out");
}
