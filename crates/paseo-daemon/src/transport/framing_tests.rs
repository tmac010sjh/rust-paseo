use super::*;
use crate::{
    auth::LocalCredential,
    stream_capsule::{PreparedStream, StreamCapsule, SubscriptionId},
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};
use futures_util::{SinkExt, StreamExt};
use std::{io, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
const WAIT: Duration = Duration::from_secs(5);
const BOTH: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: true,
};

async fn connect() -> (LocalServer, LocalSession, Socket) {
    connect_bound(
        LocalServer::bind(
            LocalTransportConfig::default(),
            LocalCredential::from_token(&"A".repeat(43)).unwrap(),
        )
        .await
        .unwrap(),
        "A".repeat(43).as_str(),
    )
    .await
}

/// Admit one real session on an already bound server, so a regression can keep
/// the returned server and interleave injected admission faults with a client.
async fn connect_bound(
    mut server: LocalServer,
    token: &str,
) -> (LocalServer, LocalSession, Socket) {
    let address = server.local_addr();
    let (mut socket, _) = client_async(
        format!("ws://{address}/ws"),
        TcpStream::connect(address).await.unwrap(),
    )
    .await
    .unwrap();
    socket
        .send(Message::text(
            json!({
                "type":"hello", "clientId":"binary", "clientType":"cli", "protocolVersion":1,
                "auth":{"kind":"localCredential", "token":token},
                "capabilities":{"frame_codecs":["deflate-raw"],"binary_chunking_v1":true}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let session = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    (server, session, socket)
}

async fn ready(session: &LocalSession, socket: &mut Socket) {
    let status = json!({"type":"status","payload":{"status":"server_info", "pad":"a".repeat(2048), "features":{"frameCodecs":["deflate-raw"],"binaryChunkingV1":true}}});
    session.outbound.send(status).await.unwrap();
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        Some(Ok(Message::Text(_)))
    ));
}

#[tokio::test]
async fn binary_json_stays_binary_and_prepared_stream_follows_it_in_order() {
    let (server, mut session, mut socket) = connect().await;
    ready(&session, &mut socket).await;
    let binary = json!({"type":"session","message":{"type":"opaque","pad":"x".repeat(4096)}})
        .to_string()
        .into_bytes();
    let parts = BOTH
        .encode(Frame::Binary(binary.clone()), 13, 8192)
        .unwrap();
    for part in parts {
        socket
            .send(Message::binary(part.as_bytes().to_vec()))
            .await
            .unwrap();
    }
    let received = timeout(WAIT, session.binary_inbound.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, binary);
    assert!(session.inbound.try_recv().is_err());
    session.outbound.try_send_binary(received).unwrap();
    let stream = PreparedStream {
        capsule: Arc::new(StreamCapsule::from_wire(
            &json!({"type":"agent_stream","payload":{"text":"中".repeat(2048)}}),
        )),
        subscription: Arc::new(SubscriptionId::new("synthetic")),
    };
    let text = stream.render(8192).unwrap();
    session.outbound.try_send_prepared(stream).unwrap();
    session.outbound.send(json!({"type":"tail"})).await.unwrap();
    let mut decoder = Decoder::new(BOTH, 8192);
    for (kind, expected) in [(1, Frame::Binary(binary)), (0, Frame::Text(text))] {
        let Some(Ok(Message::Binary(bytes))) = timeout(WAIT, socket.next()).await.unwrap() else {
            panic!("expected encoded message")
        };
        assert_eq!(&bytes[..4], &[0x31, 1, kind, 7]);
        assert_eq!(
            decoder
                .receive(Frame::Binary(bytes.to_vec()))
                .unwrap()
                .unwrap()
                .decode()
                .unwrap(),
            expected
        );
    }
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        Some(Ok(Message::Text(_)))
    ));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn omitted_or_unknown_server_offers_cannot_enable_client_capabilities() {
    for features in [
        json!({}),
        json!({"frameCodecs":["other"],"binaryChunkingV1":false}),
    ] {
        let mut framing = Framing::new(BOTH, 8192, 64);
        let info = json!({"type":"status","payload":{"status":"server_info", "features":features}});
        let mut first = framing.encode(SessionFrame::Json(info)).await.unwrap();
        assert!(matches!(first.next(), Some(Frame::Text(_))));
        let mut output = framing
            .encode(SessionFrame::Binary(vec![7; 2048]))
            .await
            .unwrap();
        assert_eq!(output.next(), Some(Frame::Binary(vec![7; 2048])));
        assert_eq!(
            framing
                .receive(Frame::Binary(vec![0x31, 1, 0, 7, 3, 0]))
                .await,
            Err(FrameError::NotNegotiated)
        );
    }
}

#[tokio::test]
async fn premature_envelope_is_rejected_before_server_info() {
    let (server, mut session, mut socket) = connect().await;
    socket
        .send(Message::binary(vec![0x31, 1, 1, 3, 42]))
        .await
        .unwrap();
    let Some(Ok(Message::Close(Some(close)))) = timeout(WAIT, socket.next()).await.unwrap() else {
        panic!("expected protocol close")
    };
    assert_eq!(u16::from(close.code), 1002);
    assert!(session.binary_inbound.recv().await.is_none());
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_a_queued_encode_and_drops_partial_inbound_state() {
    let (server, mut session, mut socket) = connect().await;
    ready(&session, &mut socket).await;
    socket
        .send(Message::binary(vec![0x31, 1, 1, 5, 1]))
        .await
        .unwrap();
    // A WebSocket control frame can pass between application chunks.
    socket.send(Message::Ping(vec![9].into())).await.unwrap();
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        Some(Ok(Message::Pong(_)))
    ));
    let permits = timeout(WAIT, CODEC_JOBS.acquire_many(JOB_LIMIT))
        .await
        .unwrap()
        .unwrap();
    let capacity = session.outbound.capacity();
    session.outbound.try_send_binary(vec![1; 8192]).unwrap();
    timeout(WAIT, async {
        while session.outbound.capacity() != capacity {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
    drop(permits);
    assert!(session.outbound.is_closed());
    assert!(session.binary_inbound.recv().await.is_none());
    assert!(!matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        Some(Ok(Message::Binary(_)))
    ));
}

/// Regression for a plausible failure path behind the oracle-db `shutdown_failed`
/// symptom: one transient `accept()` error used to break admission and kill the
/// listener while existing clients stayed connected. The supplied incident log
/// has no failure stage or OS error, so it does not establish that this path was
/// the actual trigger; this test verifies that it can no longer strand admission.
#[tokio::test]
async fn transient_accept_errors_do_not_close_admission_for_other_clients() {
    let token = "A".repeat(43);
    let server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    // Every transient kind a real host can produce under load.
    for code in [
        libc::ECONNABORTED,
        libc::EMFILE,
        libc::ENFILE,
        libc::ENOBUFS,
        libc::ENOMEM,
        libc::EINTR,
    ] {
        server.inject_accept_fault(io::Error::from_raw_os_error(code));
    }
    server.inject_accept_fault(io::Error::from(io::ErrorKind::ConnectionReset));
    // A real client must still be admitted after all injected faults.
    let (server, session, mut socket) = connect_bound(server, &token).await;
    ready(&session, &mut socket).await;
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
}

/// A genuinely fatal listener error must still fail fast, so the fix cannot be
/// mistaken for swallowing every `accept()` error.
#[tokio::test]
async fn fatal_accept_errors_still_end_admission() {
    let token = "A".repeat(43);
    let mut server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    server.inject_accept_fault(io::Error::from_raw_os_error(libc::EBADF));
    // Await the supervisor directly: calling shutdown() first would legitimately
    // win the race and report a clean stop, hiding the fatal listener error.
    let error = timeout(WAIT, server.wait_supervisor())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::EBADF));
}

/// Shutdown requested while the listener is backing off must be reported as a
/// clean stop, not as an admission failure.
#[tokio::test]
async fn shutdown_during_accept_backoff_is_a_clean_stop() {
    let token = "A".repeat(43);
    let server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    server.inject_accept_fault(io::Error::from_raw_os_error(libc::EMFILE));
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
}

#[tokio::test]
async fn shutdown_boundary_tests_dropped_output_closes_connection_and_reopens_admission() {
    let secret = "A".repeat(43);
    let config = LocalTransportConfig {
        max_connections: 1.try_into().unwrap(),
        ..Default::default()
    };
    let server = LocalServer::bind(config, LocalCredential::from_token(&secret).unwrap())
        .await
        .unwrap();
    let (server, mut session, mut socket) = connect_bound(server, &secret).await;
    ready(&session, &mut socket).await;
    drop(session.outbound);
    assert!(matches!(
        timeout(WAIT, socket.next()).await.unwrap(),
        Some(Ok(Message::Close(None)))
    ));
    assert!(
        timeout(WAIT, session.inbound.recv())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        timeout(WAIT, session.binary_inbound.recv())
            .await
            .unwrap()
            .is_none()
    );
    server.inject_accept_fault(io::Error::from_raw_os_error(libc::EMFILE));
    let (server, next, mut socket) = connect_bound(server, &secret).await;
    ready(&next, &mut socket).await;
    timeout(WAIT, server.shutdown()).await.unwrap().unwrap();
    assert!(next.outbound.is_closed());
}
