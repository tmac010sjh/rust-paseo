#![cfg(target_os = "linux")]

use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    lifecycle::metrics::{Phase, RuntimeMetrics},
    transport::{LocalServer, LocalTransportConfig},
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tokio_tungstenite::{client_async, tungstenite::Message};

// Synthetic public fixture, never a real credential.
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

async fn server(metrics: Arc<RuntimeMetrics>) -> LocalServer {
    LocalServer::bind_with_metrics(
        LocalTransportConfig::default(),
        LocalCredential::from_token(TOKEN).unwrap(),
        Some(metrics),
    )
    .await
    .unwrap()
}

async fn request(address: SocketAddr, headers: &str, fragmented: bool) -> (u16, Value) {
    let mut stream = TcpStream::connect(address).await.unwrap();
    let bytes = format!("GET /health HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n");
    let chunk_size = if fragmented { 3 } else { bytes.len() };
    for chunk in bytes.as_bytes().chunks(chunk_size) {
        stream.write_all(chunk).await.unwrap();
        if fragmented {
            tokio::task::yield_now().await;
        }
    }
    let mut bytes = Vec::new();
    timeout(Duration::from_secs(3), stream.read_to_end(&mut bytes))
        .await
        .unwrap()
        .unwrap();
    let response = String::from_utf8(bytes).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    assert!(head.contains("Cache-Control: no-store"));
    assert!(head.contains("Content-Type: application/json"));
    (status, serde_json::from_str(body).unwrap())
}

#[tokio::test]
async fn ordinary_fragmented_http_health_reuses_auth_and_reports_all_runtime_phases() {
    let metrics = Arc::new(RuntimeMetrics::default());
    let server = server(metrics.clone()).await;
    let auth = format!("Authorization: Bearer {TOKEN}\r\n");
    let address = server.local_addr();
    for phase in [
        Phase::Starting,
        Phase::Recovering,
        Phase::Ready,
        Phase::Draining,
    ] {
        if phase != Phase::Starting {
            assert!(metrics.advance(phase));
        }
        let (status, body) = request(address, &auth, true).await;
        assert_eq!(status, if phase == Phase::Ready { 200 } else { 503 });
        assert_eq!(body["phase"], serde_json::to_value(phase).unwrap());
        assert_eq!(body["activeSessions"], 0);
        assert_eq!(body["schemaVersion"], 1);
        assert!(body["activeConnections"].as_u64().unwrap() >= 1);
        assert_eq!(body.as_object().unwrap().len(), 8);
    }
    for headers in [
        String::new(),
        "Authorization: Bearer wrong\r\n".to_owned(),
        format!("Authorization: Bearer {TOKEN}\r\nAuthorization: Bearer {TOKEN}\r\n"),
        format!("Authorization: {TOKEN}\r\n"),
    ] {
        let (status, body) = request(address, &headers, false).await;
        assert_eq!(status, 401);
        assert_eq!(body, json!({"error":"unauthorized"}));
    }
    server.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.active_connections, 0);
}

#[tokio::test]
async fn health_never_upgrades_and_preserves_normal_websocket_admission_and_counters() {
    let metrics = Arc::new(RuntimeMetrics::default());
    let mut server = server(metrics.clone()).await;
    let address = server.local_addr();
    let (status, _) = request(
        address,
        &format!("Authorization: Bearer {TOKEN}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"),
        false,
    )
    .await;
    assert_eq!(status, 503);
    // The WS path still authenticates hello and emits the same inner messages.
    let stream = TcpStream::connect(address).await.unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}/ws"), stream)
        .await
        .unwrap();
    socket
        .send(Message::text(
            json!({"type":"hello", "clientId":"health-test", "clientType":"cli", "protocolVersion":1, "auth":{"kind":"localCredential","token":TOKEN}}).to_string(),
        ))
        .await
        .unwrap();
    let session = timeout(Duration::from_secs(3), server.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.hello.client_id, "health-test");
    session
        .outbound
        .send(json!({"type":"health-test"}))
        .await
        .unwrap();
    let frame = socket.next().await.unwrap().unwrap();
    let message: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
    assert_eq!(message["message"]["type"], "health-test");
    let (_, body) = request(
        address,
        &format!("Authorization: Bearer {TOKEN}\r\n"),
        false,
    )
    .await;
    assert!(body["activeConnections"].as_u64().unwrap() >= 2);
    drop(session);
    server.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.active_connections, 0);
}

#[tokio::test]
async fn websocket_header_and_pipelined_masked_hello_preserve_all_prefetched_bytes() {
    let metrics = Arc::new(RuntimeMetrics::default());
    let mut server = server(metrics.clone()).await;
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    let mut bytes = b"GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n".to_vec();
    let hello = json!({"type":"hello", "clientId":"pipelined-test", "clientType":"cli", "protocolVersion":1, "auth":{"kind":"localCredential","token":TOKEN}}).to_string();
    assert!(hello.len() > 125 && hello.len() < 1024);
    bytes.extend_from_slice(&[0x81, 0x80 | 126]);
    bytes.extend_from_slice(&(hello.len() as u16).to_be_bytes());
    let mask = [0x12, 0x34, 0x56, 0x78];
    bytes.extend_from_slice(&mask);
    bytes.extend(
        hello
            .bytes()
            .enumerate()
            .map(|(index, byte)| byte ^ mask[index % 4]),
    );
    // One write deliberately puts an authenticated first frame in the pre-read
    // buffer along with the upgrade request, before any handshake response.
    stream.write_all(&bytes).await.unwrap();
    let session = timeout(Duration::from_secs(3), server.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(session.hello.client_id, "pipelined-test");
    let mut response = [0; 256];
    let count = stream.read(&mut response).await.unwrap();
    assert!(response[..count].starts_with(b"HTTP/1.1 101"));
    drop(session);
    server.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.active_connections, 0);
}

#[tokio::test]
async fn oversized_http_headers_are_bounded_and_do_not_prevent_other_connections() {
    let metrics = Arc::new(RuntimeMetrics::default());
    let server = server(metrics.clone()).await;
    let mut stream = TcpStream::connect(server.local_addr()).await.unwrap();
    // Exactly the header budget with no final CRLF; the peer closes immediately
    // instead of allocating without bound or holding the handshake until timeout.
    let mut bytes = b"GET /health HTTP/1.1\r\nHost: localhost\r\nX-Large: ".to_vec();
    bytes.resize(16 * 1024, b'a');
    stream.write_all(&bytes).await.unwrap();
    let mut output = Vec::new();
    let read = timeout(Duration::from_secs(2), stream.read_to_end(&mut output))
        .await
        .unwrap();
    if let Err(error) = read {
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }
    assert!(output.is_empty());
    let (status, _) = request(server.local_addr(), "", false).await;
    assert_eq!(status, 401);
    server.shutdown().await.unwrap();
    assert_eq!(metrics.health_response().1.active_connections, 0);
}
