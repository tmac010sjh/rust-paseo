//! Transport integration uses isolated sockets and a fixture dispatcher, not a
//! provider or an assertion of complete Node-client compatibility.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    manager::{AgentManager, NewAgent},
    timeline::TimelineCursor,
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};
use serde_json::{Value, json};
use std::{net::SocketAddr, num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::{TcpStream, UnixStream},
    sync::{Barrier, oneshot},
    task::JoinSet,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(5);

fn hello() -> Value {
    json!({"type":"hello","clientId":"fixture","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}})
}
async fn tcp(address: SocketAddr) -> WebSocketStream<TcpStream> {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    client_async(format!("ws://{address}/ws"), stream)
        .await
        .unwrap()
        .0
}
async fn send<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>, message: Value) {
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}
async fn receive<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) -> Value {
    let frame = timeout(WAIT, socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(frame.to_text().unwrap()).unwrap()
}
async fn authenticate<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) {
    send(socket, hello()).await;
    // A ping round trip is only admitted after authentication, without inventing
    // a hello.ok message that the real protocol does not define.
    send(socket, json!({"type":"ping"})).await;
    assert_eq!(receive(socket).await, json!({"type":"pong"}));
}
async fn closed<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) {
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
}

async fn exchange_project_response<S: AsyncRead + AsyncWrite + Unpin>(
    server: &mut LocalServer,
    socket: &mut WebSocketStream<S>,
) {
    let session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    assert_eq!(session.hello.client_id, "fixture");
    session
        .outbound
        .send(json!({"type":"project.list.response","payload":{"requestId":"p","projects":[]}}))
        .await
        .unwrap();
    let response = receive(socket).await;
    assert_eq!(response["type"], "session");
    assert_eq!(response["message"]["payload"]["projects"], json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_and_unix_share_hello_auth_and_bounded_session_envelopes() {
    let home = tempfile::tempdir().unwrap();
    tokio::fs::write(home.path().join("local-credential"), format!("{TOKEN}\n"))
        .await
        .unwrap();
    let socket_path = home.path().join("daemon.sock");
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            unix_socket: Some(socket_path.clone()),
            ..Default::default()
        },
        LocalCredential::load(home.path()).await.unwrap(),
    )
    .await
    .unwrap();
    let stream = UnixStream::connect(&socket_path).await.unwrap();
    let mut unix = client_async("ws://localhost/ws", stream).await.unwrap().0;
    let mut tcp = tcp(server.local_addr()).await;
    authenticate(&mut unix).await;
    exchange_project_response(&mut server, &mut unix).await;
    authenticate(&mut tcp).await;
    exchange_project_response(&mut server, &mut tcp).await;
    server.shutdown().await.unwrap();
    assert!(!tokio::fs::try_exists(socket_path).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unauthenticated_requests_and_wrong_credentials_never_reach_dispatcher() {
    let mut server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    for (auth, reason) in [
        (None, "password_required"),
        (
            Some(json!({"kind":"localCredential","token":"wrong"})),
            "incorrect_password",
        ),
        (
            Some(json!({"kind":"password","password":TOKEN})),
            "incorrect_password",
        ),
    ] {
        let mut socket = tcp(server.local_addr()).await;
        let mut message = hello();
        match auth {
            Some(auth) => {
                message["auth"] = auth;
            }
            None => {
                message.as_object_mut().unwrap().remove("auth");
            }
        }
        send(&mut socket, message).await;
        let rejected = receive(&mut socket).await;
        assert_eq!(
            rejected,
            json!({"type":"hello.rejected","reason":reason,"accepts":[]})
        );
    }
    let mut socket = tcp(server.local_addr()).await;
    send(
        &mut socket,
        json!({"type":"session","message":{"type":"project.list.request","requestId":"p"}}),
    )
    .await;
    closed(&mut socket).await;
    assert!(
        timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_request_queue_closes_overloaded_connection_without_stalling_healthy_peer() {
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            channel_capacity: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut overloaded = tcp(server.local_addr()).await;
    authenticate(&mut overloaded).await;
    let _unread = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let mut healthy = tcp(server.local_addr()).await;
    authenticate(&mut healthy).await;
    let mut session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    for request_id in ["first", "overflow"] {
        send(&mut overloaded, json!({"type":"session","message":{"type":"project.list.request","requestId":request_id}})).await;
    }
    closed(&mut overloaded).await;
    send(&mut healthy, json!({"type":"ping"})).await;
    assert_eq!(receive(&mut healthy).await, json!({"type":"pong"}));
    send(
        &mut healthy,
        json!({"type":"session","message":{"type":"project.list.request","requestId":"healthy"}}),
    )
    .await;
    assert_eq!(
        timeout(WAIT, session.inbound.recv())
            .await
            .unwrap()
            .unwrap()["requestId"],
        "healthy"
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_handshake_times_out_and_shutdown_drains_connections_and_removes_owned_socket() {
    let home = tempfile::tempdir().unwrap();
    let socket_path = home.path().join("daemon.sock");
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            unix_socket: Some(socket_path.clone()),
            handshake_timeout: Duration::from_millis(200),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut stalled = TcpStream::connect(server.local_addr()).await.unwrap();
    let mut healthy = tcp(server.local_addr()).await;
    authenticate(&mut healthy).await;
    let _session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    assert_eq!(
        timeout(WAIT, stalled.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
    closed(&mut healthy).await;
    assert!(!tokio::fs::try_exists(socket_path).await.unwrap());
}

#[tokio::test]
async fn bind_rejects_non_loopback_and_does_not_replace_existing_socket_path() {
    let credential = LocalCredential::from_token(TOKEN).unwrap();
    assert!(
        LocalServer::bind(
            LocalTransportConfig {
                listen: "0.0.0.0:0".parse().unwrap(),
                ..Default::default()
            },
            credential.clone()
        )
        .await
        .is_err()
    );
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("existing");
    tokio::fs::write(&path, b"keep me").await.unwrap();
    assert!(
        LocalServer::bind(
            LocalTransportConfig {
                unix_socket: Some(path.clone()),
                ..Default::default()
            },
            credential
        )
        .await
        .is_err()
    );
    assert_eq!(tokio::fs::read(path).await.unwrap(), b"keep me");
}

// Minimal fixture-only timeline dispatcher; no production request handlers.
async fn fixture_subscription(mut session: LocalSession, manager: Arc<AgentManager>) {
    let Some(request) = session.inbound.recv().await else {
        return;
    };
    assert_eq!(request["type"], "fixture.subscribe");
    let cursor: Option<TimelineCursor> = request
        .get("cursor")
        .map(|c| serde_json::from_value(c.clone()).unwrap());
    let mut sub = manager.subscribe("a", cursor.as_ref()).await.unwrap();
    let snapshot = json!({"type":"fixture.snapshot", "sequences":sub.snapshot.entries.iter().map(|e| e.seq).collect::<Vec<_>>(), "cursor":sub.snapshot.cursor,"gap":sub.snapshot.gap,"reset":sub.snapshot.reset});
    if session.outbound.send(snapshot).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            _ = session.inbound.recv() => break,
            event = sub.recv() => {
                let Ok(event) = event else { break; };
                if session.outbound.send(json!({"type":"fixture.event","seq":event.seq})).await.is_err() { break; }
            },
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_websocket_subscribers_disconnect_and_reconnect_without_gaps() {
    const CLIENTS: usize = 50;
    timeout(Duration::from_secs(30), async {
        let manager = Arc::new(AgentManager::default());
        manager
            .create(NewAgent {
                id: "a".into(),
                provider: "fixture".into(),
                cwd: "/isolated/fixture".into(),
                workspace_id: None,
                title: None,
            })
            .await
            .unwrap();
        let mut server = LocalServer::bind(
            LocalTransportConfig {
                pending_sessions: NonZeroUsize::new(CLIENTS).unwrap(),
                ..Default::default()
            },
            LocalCredential::from_token(TOKEN).unwrap(),
        )
        .await
        .unwrap();
        let address = server.local_addr();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let dispatcher = {
            let manager = manager.clone();
            tokio::spawn(async move {
                let mut sessions = JoinSet::new();
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        Some(_) = sessions.join_next(), if !sessions.is_empty() => {},
                        session = server.accept() => {
                            let Some(session) = session else { break; };
                            sessions.spawn(fixture_subscription(session, manager.clone()));
                        },
                    }
                }
                server.shutdown().await.unwrap();
                sessions.abort_all();
                while let Some(result) = sessions.join_next().await {
                    if let Err(error) = result {
                        assert!(error.is_cancelled());
                    }
                }
            })
        };
        let barrier = Arc::new(Barrier::new(CLIENTS + 1));
        let mut clients = JoinSet::new();
        for _ in 0..CLIENTS {
            let barrier = barrier.clone();
            clients.spawn(async move {
                let mut socket = tcp(address).await;
                authenticate(&mut socket).await;
                send(
                    &mut socket,
                    json!({"type":"session","message":{"type":"fixture.subscribe"}}),
                )
                .await;
                let snapshot = receive(&mut socket).await;
                assert_eq!(snapshot["message"]["sequences"], json!([]));
                let mut cursor: TimelineCursor =
                    serde_json::from_value(snapshot["message"]["cursor"].clone()).unwrap();
                barrier.wait().await;
                for seq in 1..=64 {
                    assert_eq!(receive(&mut socket).await["message"]["seq"], seq);
                    cursor.seq = seq;
                }
                socket.close(None).await.unwrap();
                drop(socket);
                barrier.wait().await; // All clients have disconnected.
                barrier.wait().await; // Offline output is now available.
                let mut reconnected = tcp(address).await;
                authenticate(&mut reconnected).await;
                send(
                    &mut reconnected,
                    json!({"type":"session","message":{"type":"fixture.subscribe","cursor":cursor}}),
                )
                .await;
                let replay = receive(&mut reconnected).await;
                assert_eq!(
                    replay["message"]["sequences"],
                    json!((65..=80).collect::<Vec<_>>())
                );
                assert_eq!(replay["message"]["gap"], false);
                assert_eq!(replay["message"]["reset"], false);
                barrier.wait().await; // All clients have consumed their replay.
                assert_eq!(receive(&mut reconnected).await["message"]["seq"], 81);
                reconnected.close(None).await.unwrap();
            });
        }
        barrier.wait().await;
        for seq in 1..=64 {
            manager.append("a", None, json!(seq)).await.unwrap();
            tokio::task::yield_now().await;
        }
        barrier.wait().await;
        for seq in 65..=80 {
            manager.append("a", None, json!(seq)).await.unwrap();
        }
        barrier.wait().await;
        barrier.wait().await;
        manager.append("a", None, json!(81)).await.unwrap();
        while let Some(result) = clients.join_next().await {
            result.unwrap();
        }
        stop_tx.send(()).unwrap();
        dispatcher.await.unwrap();
    })
    .await
    .unwrap();
}
