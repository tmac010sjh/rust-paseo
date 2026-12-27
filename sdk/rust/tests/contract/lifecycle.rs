use super::*;
use futures_util::poll;
use std::pin::pin;

const LIMIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn invalid_limits_are_rejected_before_dial() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut invalid = addr;
    invalid.set_ip(std::net::Ipv4Addr::UNSPECIFIED.into());
    assert!(matches!(
        Client::connect(Config::new(invalid)).await,
        Err(Error::Config)
    ));
    for (connect, event, calls) in [
        (0, 1, 1),
        (1, 0, 1),
        (1, 65537, 1),
        (1, 1, 0),
        (1, 1, 65537),
    ] {
        let mut config = Config::new(addr);
        config.connect_timeout = Duration::from_secs(connect);
        config.max_in_flight = calls;
        config.event_capacity = event;
        assert!(matches!(Client::connect(config).await, Err(Error::Config)));
    }
    assert!(poll!(pin!(listener.accept())).is_pending());
    let mut config = Config::new(addr);
    config.connect_timeout = Duration::from_millis(100);
    config.max_in_flight = 65536;
    config.event_capacity = 65536;
    // The listener stays open but no upgrade response is sent.
    assert!(matches!(Client::connect(config).await, Err(Error::Timeout)));
}

#[tokio::test]
async fn wrong_first_message_or_version_stops_the_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for message in [
        json!({"type":"rpc_error","payload":{"requestId":"a","error":"late"}}),
        json!({"type":"status","payload":{"status":"ready"}}),
        json!({"type":"status","payload":{"status":"server_info","protocolVersion":2,"serverId":"host"}}),
        json!({"type":"status","payload":{"status":"server_info","protocolVersion":1,"serverId":""}}),
    ] {
        let peer = async {
            let mut ws = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let hello = receive(&mut ws).await;
            assert_eq!(hello["auth"]["kind"], "password");
            ws.send(Message::Ping(vec![1].into())).await.unwrap();
            ws.send(Message::text(r#"{"type":"pong"}"#)).await.unwrap();
            send(&mut ws, message).await;
            assert!(matches!(ws.next().await,Some(Ok(Message::Pong(data))) if data.as_ref()==[1]));
        };
        let config = Config::new(listener.local_addr().unwrap()).with_password("fixture");
        let (result, sent) = tokio::join!(Client::connect(config), timeout(LIMIT, peer));
        sent.unwrap();
        assert!(matches!(result, Err(Error::Protocol)));
    }
}

#[tokio::test]
async fn reset_during_setup_cannot_publish_a_partial_session() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        // Drive both sides on one task. The peer resets TCP in the same poll
        // that finishes the upgrade or sends server_info, before the next
        // client write. No sleep or scheduling race with a detached peer.
        let reset_after_upgrade = async {
            let ws = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            ws.get_ref().set_zero_linger().unwrap();
        };
        let ((), result) = tokio::join!(reset_after_upgrade, Client::connect(Config::new(addr)));
        assert!(matches!(result, Err(Error::Disconnected)));

        let reset_after_info = async {
            let ws = handshake(&listener, "host", true).await;
            ws.get_ref().set_zero_linger().unwrap();
        };
        let ((), result) = tokio::join!(
            reset_after_info,
            Client::connect_watching(Config::new(addr), Directory::Agents)
        );
        assert!(matches!(result, Err(Error::Disconnected)));
    })
    .await
    .expect("connection did not terminate after the peer reset");
}

#[tokio::test]
async fn pre_ack_pushes_cannot_overrun_the_event_limit() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = Config::new(listener.local_addr().unwrap());
    config.event_capacity = 1;
    let peer = async {
        let mut ws = handshake(&listener, "host", true).await;
        let msg = receive(&mut ws).await;
        assert_eq!(msg["message"]["type"], "fetch_workspaces_request");
        for seq in [1, 2] {
            let event = json!({"type":"workspace_update","payload":{
                "subscriptionId":"w","kind":"remove","id":"a","seq":seq,"generation":"g"
            }});
            send(&mut ws, event).await;
        }
    };
    let (result, sent) = tokio::join!(
        Client::connect_watching(config, Directory::Workspaces),
        timeout(LIMIT, peer)
    );
    sent.unwrap();
    assert!(matches!(result, Err(Error::Busy)));
}

#[tokio::test]
async fn plain_connection_forwards_pushes_and_stops_on_binary_data() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, mut ws) = tokio::join!(
            Client::connect(Config::new(listener.local_addr().unwrap())),
            handshake(&listener, "host", false)
        );
        let client = client.unwrap();
        let mut events = client.subscribe();
        let status = json!({"type":"status","payload":{"status":"ready"}});
        send(&mut ws, status.clone()).await;
        ws.send(Message::Binary(vec![0].into())).await.unwrap();
        assert!(matches!(events.recv().await,Some(Event::Message(v)) if *v==status));
        assert!(matches!(
            events.recv().await,
            Some(Event::Stopped(Error::Protocol))
        ));
        assert!(events.recv().await.is_none());
        assert_eq!(client.server_info(), Err(Error::Closed));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn shutdown_rejects_new_and_inflight_calls_across_clones() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, mut ws) = tokio::join!(
            Client::connect(Config::new(listener.local_addr().unwrap())),
            handshake(&listener, "host", false)
        );
        let client = client.unwrap();
        let other = client.clone();
        let request = || json!({"type":"project.list.request"});
        assert_eq!(
            client.rpc(request(), Duration::ZERO).await,
            Err(Error::Timeout)
        );
        let mut waiter = pin!(client.rpc(request(), LIMIT));
        assert!(poll!(&mut waiter).is_pending());
        let sent = receive(&mut ws).await;
        assert_eq!(sent["message"]["type"], "project.list.request");
        let mut close = pin!(other.close());
        assert!(poll!(&mut close).is_pending());
        assert_eq!(client.server_info(), Err(Error::Closed));
        assert_eq!(waiter.await, Err(Error::Closed));
        close.await;
        assert!(matches!(ws.next().await, Some(Ok(Message::Close(_)))));
        assert_eq!(client.rpc(request(), LIMIT).await, Err(Error::Closed));
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_drops_old_requests_and_stops_on_identity_change_without_a_watch() {
    timeout(LIMIT, async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, mut ws) = tokio::join!(
            Client::connect(Config::new(listener.local_addr().unwrap())),
            handshake(&listener, "host", false)
        );
        let client = client.unwrap();
        let mut events = client.subscribe();
        let mut old =
            pin!(client.rpc(json!({"type":"project.add.request","cwd":"fixture"}), LIMIT,));
        assert!(poll!(&mut old).is_pending());
        let previous = receive(&mut ws).await;
        assert_eq!(previous["message"]["type"], "project.add.request");
        drop(ws);
        assert_eq!(old.await, Err(Error::Disconnected));
        assert!(matches!(events.recv().await, Some(Event::Disconnected)));
        // Fail the first WebSocket upgrade before accepting the reconnect.
        drop(listener.accept().await.unwrap());
        let mut ws = handshake(&listener, "host", false).await;
        assert!(matches!(events.recv().await, Some(Event::Reconnected)));
        let mut new = pin!(client.rpc(json!({"type":"project.list.request"}), LIMIT));
        assert!(poll!(&mut new).is_pending());
        let current = receive(&mut ws).await;
        assert_eq!(current["message"]["type"], "project.list.request");
        let id = &current["message"]["requestId"];
        let stale = &previous["message"]["requestId"];
        assert_ne!(id, stale);
        send(
            &mut ws,
            json!({"type":"rpc_error","payload":{"requestId":stale,"error":"late"}}),
        )
        .await;
        let expected = json!({"requestId":id,"projects":[]});
        send(
            &mut ws,
            json!({"type":"project.list.response","payload":expected}),
        )
        .await;
        assert_eq!(new.await, Ok(expected));
        drop(ws);
        assert!(matches!(events.recv().await, Some(Event::Disconnected)));
        drop(handshake(&listener, "other", false).await);
        assert!(matches!(
            events.recv().await,
            Some(Event::Stopped(Error::IdentityChanged))
        ));
        assert!(events.recv().await.is_none());
        client.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_reserved_non_listening_loopback_port_is_disconnected() {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let config = Config::new(socket.local_addr().unwrap());
    assert!(matches!(
        Client::connect(config).await,
        Err(Error::Disconnected)
    ));
}
