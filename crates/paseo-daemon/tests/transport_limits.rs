use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    transport::{LocalServer, LocalTransportConfig},
};
use serde_json::{Value, json};
use std::{num::NonZeroUsize, time::Duration};
use tokio::{io::AsyncReadExt, net::TcpStream, time::timeout};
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
async fn send(socket: &mut WebSocketStream<TcpStream>, value: Value) {
    socket.send(Message::text(value.to_string())).await.unwrap();
}
async fn hello(socket: &mut WebSocketStream<TcpStream>) {
    send(socket, json!({"type":"hello","clientId":"limits","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}})).await;
}
async fn ping(socket: &mut WebSocketStream<TcpStream>) {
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
async fn closed(socket: &mut WebSocketStream<TcpStream>) {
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
