//! Additional v0.21.0 peer for capabilities not advertised by the Rust daemon.
//! The production daemon path is mandatory and separate (daemon.rs).
use futures_util::{SinkExt, StreamExt};
use paseo_client::{Client, Config, Directory, Error, Event, Gap, protocol};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

#[path = "contract/correlation.rs"]
mod correlation;
#[path = "contract/lifecycle.rs"]
mod lifecycle;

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

async fn handshake(listener: &TcpListener, server: &str, sync: bool) -> Peer {
    let mut ws = accept_async(listener.accept().await.unwrap().0)
        .await
        .unwrap();
    let hello = receive(&mut ws).await;
    assert_eq!(hello["type"], "hello");
    assert_eq!(hello["capabilities"]["owned_subscriptions"], true);
    send(
        &mut ws,
        json!({"type":"status","payload":{"status":"server_info","protocolVersion":1,
        "serverId":server,"features":{"ownedSubscriptions":true,"directorySync":sync}}}),
    )
    .await;
    ws
}

async fn subscribe(listener: &TcpListener, expected: Value, id: &str, meta: Value) -> Peer {
    let mut ws = handshake(listener, "host", !expected.is_null()).await;
    let frame = receive(&mut ws).await;
    let req = &frame["message"];
    assert_eq!(req["type"], "fetch_workspaces_request");
    assert!(req.get("scope").is_none());
    assert_eq!(req["subscribe"], json!({}));
    assert_eq!(req["sync"], expected);
    let mut payload = json!({"requestId":req["requestId"],"subscriptionId":id,"entries":[],
        "emptyProjects":[],"pageInfo":{"hasMore":false,"nextCursor":null,"prevCursor":null}});
    if !meta.is_null() {
        payload["sync"] = meta;
    }
    send(
        &mut ws,
        json!({"type":"fetch_workspaces_response","payload":payload}),
    )
    .await;
    ws
}

#[tokio::test]
async fn directory_resume_then_expiry_downgrade_and_identity_change() {
    timeout(Duration::from_secs(10), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let mut ws = subscribe(&listener, json!({}), "first",
                json!({"mode":"snapshot","generation":"g","headSeq":7,"reason":"no_cursor","removals":[]})).await;
            send(&mut ws,json!({"type":"workspace_update","payload":{"kind":"remove","id":"w1","seq":8,"generation":"g","subscriptionId":"first"}})).await;
            drop(ws);
            let mut ws = subscribe(&listener, json!({"generation":"g","afterSeq":8}), "second",
                json!({"mode":"changes","generation":"g","headSeq":9,"removals":[{"id":"w2","seq":9}]})).await;
            send(&mut ws,json!({"type":"workspace_update","payload":{"kind":"remove","id":"w3","seq":10,"generation":"g","subscriptionId":"second"}})).await;
            drop(ws);
            drop(subscribe(&listener, json!({"generation":"g","afterSeq":10}), "third",
                json!({"mode":"snapshot","generation":"g","headSeq":100,"reason":"cursor_expired","removals":[]})).await);
            drop(subscribe(&listener, Value::Null, "fourth", Value::Null).await);
            drop(handshake(&listener, "other-host", true).await);
        });
        let (client, mut events) = Client::connect_watching(Config::new(addr),Directory::Workspaces).await.unwrap();
        assert!(matches!(events.recv().await, Some(Event::Snapshot(_))));
        assert!(matches!(events.recv().await, Some(Event::Update(p)) if p["id"]=="w1"));
        for round in 0..3 {
            assert!(matches!(events.recv().await,Some(Event::Disconnected)));
            assert!(matches!(events.recv().await,Some(Event::Reconnected)));
            match round {
                0 => {
                    assert!(matches!(events.recv().await,Some(Event::Changes(p)) if p["sync"]["removals"][0]["id"]=="w2"));
                    assert!(matches!(events.recv().await, Some(Event::Update(p)) if p["id"]=="w3"));
                }
                1 => {
                    assert!(matches!(events.recv().await,Some(Event::Gap(Gap::Snapshot{reason})) if reason=="cursor_expired"));
                    assert!(matches!(events.recv().await,Some(Event::Snapshot(_))));
                }
                _ => {
                    assert!(matches!(events.recv().await,Some(Event::Gap(Gap::NoDirectorySync))));
                    assert!(matches!(events.recv().await,Some(Event::Snapshot(_))));
                }
            }
        }
        assert!(matches!(events.recv().await,Some(Event::Disconnected)));
        assert!(matches!(events.recv().await,Some(Event::Gap(Gap::RecoveryFailed))));
        assert!(matches!(events.recv().await,Some(Event::Stopped(Error::IdentityChanged))));
        assert!(events.recv().await.is_none());
        client.close().await;
        peer.await.unwrap();
    }).await.unwrap();
}

#[tokio::test]
async fn early_agent_update_is_applied_after_ack_and_bad_delta_stops_recovery() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        for reconnect in [false, true] {
            let mut ws = handshake(&listener, "host", true).await;
            let frame = receive(&mut ws).await;
            let request = &frame["message"];
            assert_eq!(request["type"], "fetch_agents_request");
            assert_eq!(request["scope"], "active");
            assert!(request.get("filter").is_none());
            let sync = if reconnect {
                assert_eq!(request["sync"], json!({"generation":"g","afterSeq":4}));
                json!({"mode":"changes","generation":"other","headSeq":5,"removals":[]})
            } else {
                assert_eq!(request["sync"], json!({}));
                send(
                    &mut ws,
                    json!({"type":"rpc_error","payload":{"requestId":"old","error":"late"}}),
                )
                .await;
                // Fill the entire pre-ACK allowance. The baseline must not be
                // displaced before the caller has had a chance to poll Events.
                for (id, seq) in [("a", 3), ("b", 4)] {
                    send(
                        &mut ws,
                        json!({"type":"agent_update","payload":{"subscriptionId":"active",
                        "kind":"remove","agentId":id,"generation":"g","seq":seq}}),
                    )
                    .await;
                }
                json!({"mode":"snapshot","generation":"g","headSeq":2,"removals":[]})
            };
            send(
                &mut ws,
                json!({"type":"fetch_agents_response","payload":{
                "requestId":request["requestId"],"subscriptionId":"active","entries":[],"sync":sync,
                "pageInfo":{"hasMore":false,"nextCursor":null,"prevCursor":null}}}),
            )
            .await;
        }
    });
    let mut config = Config::new(addr);
    config.event_capacity = 2;
    let (client, mut events) = Client::connect_watching(config, Directory::Agents)
        .await
        .unwrap();
    let mut later = client.subscribe();
    assert!(matches!(events.recv().await, Some(Event::Snapshot(_))));
    for id in ["a", "b"] {
        assert!(matches!(events.recv().await, Some(Event::Update(p)) if p["agentId"] == id));
    }
    assert!(matches!(events.recv().await, Some(Event::Disconnected)));
    assert!(matches!(later.recv().await, Some(Event::Disconnected)));
    assert!(matches!(
        events.recv().await,
        Some(Event::Gap(Gap::RecoveryFailed))
    ));
    assert!(matches!(
        events.recv().await,
        Some(Event::Stopped(Error::Protocol))
    ));
    assert!(events.recv().await.is_none());
    client.close().await;
    peer.await.unwrap();
}

#[tokio::test]
async fn rejection_and_invalid_configuration_fail_before_rpc() {
    let mut invalid = Config::new("127.0.0.1:0".parse().unwrap());
    invalid.max_in_flight = 0;
    assert!(matches!(Client::connect(invalid).await, Err(Error::Config)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let reject = async {
        let mut ws = accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert_eq!(receive(&mut ws).await["type"], "hello");
        ws.send(Message::text(
            json!({"type":"hello.rejected","reason":"password_required"}).to_string(),
        ))
        .await
        .unwrap();
    };
    let (client, ()) = tokio::join!(Client::connect(Config::new(addr)), reject);
    assert!(matches!(client, Err(Error::Rejected)));
}

#[tokio::test]
async fn cancellation_releases_capacity_and_last_drop_closes_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config::new(listener.local_addr().unwrap());
    config.max_in_flight = 1;
    let (client, mut ws) =
        tokio::join!(Client::connect(config), handshake(&listener, "host", false));
    let client = client.unwrap();
    let mut events = client.subscribe();
    let call = || {
        let client = client.clone();
        tokio::spawn(async move {
            client
                .rpc(
                    json!({"type":"project.list.request"}),
                    Duration::from_secs(4),
                )
                .await
        })
    };
    let abandoned = call();
    let old = receive(&mut ws).await;
    assert_eq!(call().await.unwrap(), Err(Error::Busy));
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());
    let current = call();
    let new = receive(&mut ws).await;
    assert_ne!(old["message"]["requestId"], new["message"]["requestId"]);
    send(&mut ws, json!({"type":"rpc_error","payload":{"requestId":old["message"]["requestId"],"error":"late"}})).await;
    send(&mut ws, json!({"type":"project.list.response","payload":{"requestId":new["message"]["requestId"],"projects":[]}})).await;
    assert_eq!(
        current.await.unwrap().unwrap()["requestId"],
        new["message"]["requestId"]
    );
    drop(client);
    assert!(matches!(ws.next().await, Some(Ok(Message::Close(_)))));
    assert!(events.recv().await.is_none());
}

#[tokio::test]
async fn close_interrupts_a_stalled_reconnect() {
    timeout(Duration::from_secs(5), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, ws) = tokio::join!(
            Client::connect(Config::new(addr)),
            handshake(&listener, "host", false)
        );
        let client = client.unwrap();
        let mut events = client.subscribe();
        drop(ws);
        assert!(matches!(events.recv().await, Some(Event::Disconnected)));
        let _stalled = listener.accept().await.unwrap();
        let result = client
            .rpc(
                json!({"type":"project.list.request"}),
                Duration::from_secs(1),
            )
            .await;
        assert_eq!(result, Err(Error::Disconnected));
        timeout(Duration::from_secs(1), client.close())
            .await
            .unwrap();
        assert!(events.recv().await.is_none());
    })
    .await
    .unwrap();
}
