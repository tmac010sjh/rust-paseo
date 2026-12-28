use super::*;
use tokio::io::{AsyncReadExt, DuplexStream, duplex};
use tokio_tungstenite::tungstenite::protocol::Role;

const WRITE_TIMEOUT: Duration = Duration::from_millis(250);
async fn pair(
    capacity: usize,
    limit: usize,
) -> (
    WebSocketTransport<DuplexStream>,
    WebSocketStream<DuplexStream>,
) {
    let (server, client) = duplex(capacity);
    let ws = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    (
        WebSocketTransport::new(ws, limit, WRITE_TIMEOUT),
        WebSocketStream::from_raw_socket(client, Role::Client, None).await,
    )
}

fn assert_io(error: paseo_relay::Error) {
    assert_eq!(error.to_string(), "transport I/O failed");
    let paseo_relay::Error::Io(cause) = error else {
        panic!("unexpected error classification")
    };
    assert_eq!(cause.to_string(), "relay websocket I/O failed");
}

#[tokio::test(start_paused = true)]
async fn rejected_frames_do_not_consume_the_next_message_and_close_has_a_public_reason() {
    let (mut transport, mut peer) = pair(512, 4).await;
    for large in [WireFrame::Text("éé!".into()), WireFrame::Binary(vec![0; 5])] {
        assert_io(transport.send(large).await.unwrap_err());
    }
    transport.send(WireFrame::Text("éé".into())).await.unwrap();
    assert_eq!(peer.next().await.unwrap().unwrap(), Message::text("éé"));
    for large in [Message::text("éé!"), Message::binary(vec![0; 5])] {
        peer.send(large).await.unwrap();
        assert_io(transport.receive().await.unwrap_err());
    }
    peer.send(Message::Ping(vec![42].into())).await.unwrap();
    peer.send(Message::Pong(vec![7].into())).await.unwrap();
    peer.send(Message::binary(vec![7; 4])).await.unwrap();
    assert_eq!(
        transport.receive().await.unwrap(),
        Some(WireFrame::Binary(vec![7; 4]))
    );
    assert_eq!(
        peer.next().await.unwrap().unwrap(),
        Message::Pong(vec![42].into())
    );
    transport.close(1000, "internal diagnostic").await.unwrap();
    let Message::Close(Some(frame)) = peer.next().await.unwrap().unwrap() else {
        panic!("expected a single close frame")
    };
    assert_eq!(frame.code, CloseCode::Normal);
    assert_eq!(frame.reason.as_str(), "relay session closed");
    peer.flush().await.unwrap();
    assert_eq!(transport.receive().await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn stalled_writer_times_out_and_releases_the_underlying_pipe() {
    let (mut transport, peer) = pair(4, 32).await;
    let started = tokio::time::Instant::now();
    assert_io(
        transport
            .send(WireFrame::Binary(vec![1; 32]))
            .await
            .unwrap_err(),
    );
    assert_eq!(started.elapsed(), WRITE_TIMEOUT);
    drop(transport);
    let mut prefix = Vec::new();
    let mut pipe = peer.into_inner();
    timeout(WRITE_TIMEOUT, pipe.read_to_end(&mut prefix))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(prefix.len(), 4);
    let (mut transport, peer) = pair(128, 32).await;
    drop(peer);
    assert_io(transport.receive().await.unwrap_err());
}
