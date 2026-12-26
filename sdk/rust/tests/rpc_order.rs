//! Exercise request correlation and timeout cleanup with the real SDK client.
use futures_util::{SinkExt, StreamExt};
use paseo_client::{Client, Config, Error, protocol};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

type Peer = WebSocketStream<TcpStream>;

async fn receive(ws: &mut Peer) -> Value {
    let frame = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert!(protocol::decode_client(frame.as_bytes()).is_ok());
    serde_json::from_str(&frame).unwrap()
}

async fn send(ws: &mut Peer, message: Value) {
    let text = json!({"type":"session","message":message}).to_string();
    assert!(protocol::decode_daemon(text.as_bytes()).is_ok());
    ws.send(Message::text(text)).await.unwrap();
}

async fn handshake(listener: &TcpListener) -> Peer {
    let mut ws = accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
    let hello = receive(&mut ws).await;
    assert_eq!(hello["type"], "hello");
    send(&mut ws, json!({"type":"status","payload":{"status":"server_info","protocolVersion":1,"serverId":"rpc-order-peer","features":{"ownedSubscriptions":true,"directorySync":false}}})).await;
    ws
}

fn request_id(frame: &Value) -> &str {
    frame["message"]["requestId"].as_str().unwrap()
}

fn response(id: &str, marker: &str) -> Value {
    json!({"type":"project.list.response","payload":{"requestId":id,"projects":[{"projectId":marker,"projectKey":marker,"projectDisplayName":marker,"projectRootPath":marker,"projectKind":"git"}]}})
}

#[tokio::test]
async fn concurrent_rpc_responses_are_correlated_and_late_timeout_is_ignored() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (first_batch_tx, first_batch_rx) = oneshot::channel();
        let (reuse_tx, reuse_rx) = oneshot::channel();
        let peer = tokio::spawn(async move {
            let mut ws = handshake(&listener).await;
            let first = receive(&mut ws).await;
            let second = receive(&mut ws).await;
            let timed = receive(&mut ws).await;
            let first_id = request_id(&first).to_owned();
            let second_id = request_id(&second).to_owned();
            let timed_id = request_id(&timed).to_owned();
            let _ = first_batch_tx.send((first, second, timed));
            let fourth = receive(&mut ws).await;
            let fourth_id = request_id(&fourth).to_owned();
            let _ = reuse_tx.send(fourth_id.clone());
            send(&mut ws, response(&second_id, "second")).await;
            send(&mut ws, response(&first_id, "first")).await;
            send(&mut ws, response(&timed_id, "late-timeout")).await;
            send(&mut ws, response(&fourth_id, "fourth")).await;
        });

        let mut config = Config::new(addr);
        config.max_in_flight = 3;
        let client = Client::connect(config).await.unwrap();
        let start = |client: Client, limit| {
            tokio::spawn(async move {
                client
                    .rpc(json!({"type":"project.list.request"}), limit)
                    .await
            })
        };
        let first_call = start(client.clone(), Duration::from_secs(3));
        let second_call = start(client.clone(), Duration::from_secs(3));
        let timed_call = start(client.clone(), Duration::from_millis(350));
        let (first, second, timed) = first_batch_rx.await.unwrap();
        let first_id = request_id(&first).to_owned();
        let second_id = request_id(&second).to_owned();
        let timed_id = request_id(&timed).to_owned();
        for frame in [&first, &second, &timed] {
            assert_eq!(frame["message"]["type"], "project.list.request");
        }
        assert_ne!(first_id, second_id);
        assert_ne!(first_id, timed_id);
        assert_ne!(second_id, timed_id);

        assert_eq!(timed_call.await.unwrap(), Err(Error::Timeout));
        let fourth_call = start(client.clone(), Duration::from_secs(3));
        let fourth_id = timeout(Duration::from_secs(2), reuse_rx)
            .await
            .unwrap()
            .unwrap();
        assert!(
            ![first_id.as_str(), second_id.as_str(), timed_id.as_str()]
                .contains(&fourth_id.as_str())
        );

        let second_result = second_call.await.unwrap().unwrap();
        let first_result = first_call.await.unwrap().unwrap();
        let fourth_result = fourth_call.await.unwrap().unwrap();
        assert_eq!(second_result["requestId"], second_id);
        assert_eq!(second_result["projects"][0]["projectId"], "second");
        assert_eq!(first_result["requestId"], first_id);
        assert_eq!(first_result["projects"][0]["projectId"], "first");
        assert_eq!(fourth_result["requestId"], fourth_id);
        assert_eq!(fourth_result["projects"][0]["projectId"], "fourth");

        client.close().await;
        peer.await.unwrap();
    })
    .await
    .expect("RPC ordering scenario timed out");
}
