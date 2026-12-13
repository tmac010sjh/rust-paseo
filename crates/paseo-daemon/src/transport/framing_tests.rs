use super::*;
use crate::{
    auth::LocalCredential,
    stream_capsule::{PreparedStream, StreamCapsule, SubscriptionId},
    transport::{LocalServer, LocalSession, LocalTransportConfig},
};
use futures_util::{SinkExt, StreamExt};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

type Socket = WebSocketStream<TcpStream>;
const WAIT: Duration = Duration::from_secs(5);
const BOTH: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: true,
};

async fn connect() -> (LocalServer, LocalSession, Socket) {
    let token = "A".repeat(43);
    let mut server = LocalServer::bind(
        LocalTransportConfig::default(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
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
    let capacity = session.outbound.0.capacity();
    session.outbound.try_send_binary(vec![1; 8192]).unwrap();
    timeout(WAIT, async {
        while session.outbound.0.capacity() != capacity {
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
