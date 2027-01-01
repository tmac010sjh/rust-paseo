use super::*;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

async fn connect(address: SocketAddr, token: &str) -> WebSocketStream<TcpStream> {
    let (mut socket, _) = client_async(
        format!("ws://{address}"),
        TcpStream::connect(address).await.unwrap(),
    )
    .await
    .unwrap();
    let hello = json!({"type":"hello","clientId":"draining","clientType":"cli",
        "protocolVersion":1,"auth":{"kind":"localCredential","token":token}});
    socket.send(Message::text(hello.to_string())).await.unwrap();
    socket
}

#[tokio::test]
async fn disconnected_waiter_occupies_one_session_until_bounded_shutdown() {
    timeout(Duration::from_secs(10), async {
        let home = tempfile::tempdir().unwrap();
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let created = d.dispatch(json!({"type":"agent.create.request","requestId":"create",
            "config":{"provider":"pi","cwd":home.path()}})).await;
        let id = created["payload"]["agent"]["id"].as_str().unwrap();
        let timeline = d.timeline_for_test();
        let user = json!({"type":"timeline","provider":"pi","turnId":"running",
            "item":{"type":"user_message","text":"offline","clientMessageId":"start"}});
        let run = timeline.begin_run(id, user, "fp".into()).await.unwrap();
        let running = d.manager().get(id).await.unwrap();
        let mut live = timeline.subscribe(id, None).await.unwrap();
        let metrics = Arc::new(RuntimeMetrics::default());
        let mut config = SessionServerConfig {
            shutdown_timeout: Duration::from_millis(25),
            ..Default::default()
        };
        config.transport.max_connections = NonZeroUsize::new(1).unwrap();
        let token = "s".repeat(43);
        let server = SessionServer::bind_with_metrics(config, d.clone(),
            LocalCredential::from_token(&token).unwrap(), Some(metrics.clone())).await.unwrap();
        let address = server.local_addr();
        let mut socket = connect(address, &token).await;
        let greeting = socket.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(serde_json::from_str::<serde_json::Value>(&greeting).unwrap()["message"]["payload"]["status"], "server_info");
        socket.send(Message::text(json!({"type":"session","message":{
            "type":"wait_for_finish_request","requestId":"wait","agentId":id
        }}).to_string())).await.unwrap();
        while metrics.diagnostics_response().1.runtime.queue_depth != 1 {
            tokio::task::yield_now().await;
        }
        socket.close(None).await.unwrap();
        // Transport capacity has returned, but the detached request still
        // owns its session. Do not admit a second request owner in its place.
        loop {
            let info = metrics.diagnostics_response().1;
            if info.health.active_connections == 0 && info.runtime.queue_depth == 0 {
                assert_eq!(info.health.active_sessions, 1);
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(d.connected_clients.snapshot("", true)[0]["socketCount"], 0);
        let mut retry = connect(address, &token).await;
        assert!(matches!(retry.next().await, Some(Ok(Message::Close(_)))));
        let started = tokio::time::Instant::now();
        server.shutdown().await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(25));
        let info = metrics.diagnostics_response().1;
        assert_eq!(info.health.active_connections, 0);
        assert_eq!(info.health.active_sessions, 0);
        assert_eq!(info.runtime.queue_depth, 0);
        assert_eq!(info.runtime.requests.count, 0);
        drop(tokio::net::TcpListener::bind(address).await.unwrap());

        // Only the run owner, never a timed-out waiter, can publish the terminal event.
        assert_eq!(d.manager().get(id).await.unwrap(), running);
        assert_eq!(d.storage().agents.get(id).unwrap().last_status, "running");
        timeline.cancel_run(id).await.unwrap();
        assert_eq!(live.recv().await.unwrap()["payload"]["event"]["type"], "turn_canceled");
        let stale = timeline.finish_run(id, run, json!({"type":"turn_completed","provider":"pi","turnId":"running"})).await.unwrap_err();
        assert_eq!((stale.code, stale.message.as_ref()), ("STALE_RUN", "Provider run is no longer current"));
        assert_eq!(d.manager().get(id).await.unwrap().revision, running.revision + 1);
        assert_eq!(d.storage().agents.get(id).unwrap().last_status, "idle");
        timeline.retire(id).await;
        assert!(matches!(live.recv().await, Err(tokio::sync::broadcast::error::RecvError::Closed)));
    }).await.unwrap();
}

#[tokio::test]
async fn ordered_lane_drains_accepted_messages_before_clean_eof() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let context = SessionContext::new(out, false);
    let (tx, input) = mpsc::channel(2);
    for id in ["one", "two"] {
        assert!(
            tx.try_send(OrderedRequest::new(
                json!({"type":"ping","requestId":id}),
                None
            ))
            .is_ok()
        );
    }
    drop(tx);
    serve_ordered_requests(
        input,
        d.clone(),
        context.clone(),
        Duration::from_secs(5),
        None,
    )
    .await;
    for id in ["one", "two"] {
        let SessionFrame::Json(frame) = rx.try_recv().unwrap() else {
            panic!("JSON expected")
        };
        assert_eq!(frame["type"], "pong");
        assert_eq!(frame["payload"]["requestId"], id);
    }
    assert!(!*context.stopping.borrow());
    context.shutdown();
    drop(context);
    assert!(rx.recv().await.is_none());
    d.shutdown().await;
}
