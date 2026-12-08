use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    transport::{LocalServer, LocalTransportConfig},
};
use serde_json::{Value, json};
use std::{num::NonZeroUsize, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite},
    net::{TcpStream, UnixStream},
    time::{interval, timeout},
};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const WAIT: Duration = Duration::from_secs(5);

async fn connect(server: &LocalServer) -> WebSocketStream<TcpStream> {
    client_async(
        format!("ws://{}/ws", server.local_addr()),
        TcpStream::connect(server.local_addr()).await.unwrap(),
    )
    .await
    .unwrap()
    .0
}
async fn send<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>, value: Value) {
    socket.send(Message::text(value.to_string())).await.unwrap();
}
async fn hello<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) {
    send(socket, json!({"type":"hello","clientId":"limits","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}})).await;
}
async fn ping<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) {
    send(socket, json!({"type":"ping"})).await;
    assert_eq!(
        timeout(WAIT, socket.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .to_text()
            .unwrap(),
        "{\"type\":\"pong\"}"
    );
}
async fn closed<S: AsyncRead + AsyncWrite + Unpin>(socket: &mut WebSocketStream<S>) {
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        None | Some(Err(_)) | Some(Ok(Message::Close(_)))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connection_limit_rejects_excess_socket_and_dropped_dispatcher_closes_session() {
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            max_connections: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut socket = connect(&server).await;
    hello(&mut socket).await;
    ping(&mut socket).await;
    let session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let mut excess = TcpStream::connect(server.local_addr()).await.unwrap();
    let read = timeout(WAIT, excess.read(&mut [0])).await.unwrap();
    assert!(matches!(read, Ok(0)) || read.is_err());
    ping(&mut socket).await;
    drop(session);
    closed(&mut socket).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_session_queue_is_bounded_and_existing_session_keeps_responding() {
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            pending_sessions: NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut first = connect(&server).await;
    hello(&mut first).await;
    ping(&mut first).await;
    let mut overflow = connect(&server).await;
    hello(&mut overflow).await;
    closed(&mut overflow).await;
    let _session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    ping(&mut first).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn oversized_incoming_and_outgoing_messages_close_only_their_session() {
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            message_bytes: NonZeroUsize::new(512).unwrap(),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut incoming = connect(&server).await;
    hello(&mut incoming).await;
    ping(&mut incoming).await;
    let _incoming_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    send(
        &mut incoming,
        json!({"type":"session","message":{"text":"x".repeat(1024)}}),
    )
    .await;
    closed(&mut incoming).await;
    let mut outgoing = connect(&server).await;
    hello(&mut outgoing).await;
    ping(&mut outgoing).await;
    let outgoing_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    outgoing_session
        .outbound
        .send(json!({"text":"x".repeat(1024)}))
        .await
        .unwrap();
    closed(&mut outgoing).await;
    let mut healthy = connect(&server).await;
    hello(&mut healthy).await;
    ping(&mut healthy).await;
    let _healthy_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_does_not_delete_a_replacement_at_the_original_socket_path() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("daemon.sock");
    let server = LocalServer::bind(
        LocalTransportConfig {
            unix_socket: Some(path.clone()),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::write(&path, b"replacement").await.unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(tokio::fs::read(&path).await.unwrap(), b"replacement");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nonreading_unix_peer_times_out_and_releases_slot_without_stalling_tcp_peer() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("daemon.sock");
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            unix_socket: Some(path.clone()),
            max_connections: NonZeroUsize::new(2).unwrap(),
            channel_capacity: NonZeroUsize::new(1).unwrap(),
            message_bytes: NonZeroUsize::new(512 * 1024).unwrap(),
            write_timeout: Duration::from_millis(150),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let stream = UnixStream::connect(path).await.unwrap();
    let mut nonreading = client_async("ws://localhost/ws", stream).await.unwrap().0;
    hello(&mut nonreading).await;
    ping(&mut nonreading).await;
    let mut session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let mut healthy = connect(&server).await;
    hello(&mut healthy).await;
    ping(&mut healthy).await;
    let _healthy_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    // Do not read nonreading again. Await bounded sends rather than deliberately
    // overflowing the application queue, so closure must come from the writer.
    let mut writer = tokio::spawn(async move {
        let message = json!({"type":"fixture.output","text":"x".repeat(256 * 1024)});
        for sent in 0..128 {
            if session.outbound.send(message.clone()).await.is_err() {
                assert!(session.inbound.recv().await.is_none());
                return sent;
            }
        }
        panic!("nonreading socket never applied backpressure");
    });
    let pings = timeout(WAIT, async {
        let mut tick = interval(Duration::from_millis(10));
        let mut pings = 0;
        loop {
            tokio::select! {
                result = &mut writer => {
                    assert!(result.unwrap() > 0);
                    break pings;
                },
                _ = tick.tick() => {
                    ping(&mut healthy).await;
                    pings += 1;
                },
            }
        }
    })
    .await
    .unwrap();
    assert!(
        pings > 0,
        "healthy peer must progress during the blocked write"
    );
    // The stalled connection released its permit; an additional client can now
    // authenticate while the original healthy connection is still alive.
    let mut replacement = connect(&server).await;
    hello(&mut replacement).await;
    ping(&mut replacement).await;
    let _replacement_session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    ping(&mut healthy).await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_aborts_a_blocked_socket_write_before_its_long_deadline() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("daemon.sock");
    let mut server = LocalServer::bind(
        LocalTransportConfig {
            unix_socket: Some(path.clone()),
            channel_capacity: NonZeroUsize::new(1).unwrap(),
            message_bytes: NonZeroUsize::new(512 * 1024).unwrap(),
            write_timeout: Duration::from_secs(30),
            ..Default::default()
        },
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let stream = UnixStream::connect(&path).await.unwrap();
    let mut nonreading = client_async("ws://localhost/ws", stream).await.unwrap().0;
    hello(&mut nonreading).await;
    ping(&mut nonreading).await;
    let mut session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let message = json!({"type":"fixture.output","text":"x".repeat(256 * 1024)});
    let mut blocked = false;
    for _ in 0..128 {
        if let Ok(sent) = timeout(
            Duration::from_millis(50),
            session.outbound.send(message.clone()),
        )
        .await
        {
            sent.unwrap();
        } else {
            blocked = true;
            break;
        }
    }
    assert!(
        blocked,
        "test must reach a backpressured writer before shutdown"
    );
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
    assert!(session.inbound.recv().await.is_none());
    assert!(session.outbound.is_closed());
    assert!(!tokio::fs::try_exists(path).await.unwrap());
}
