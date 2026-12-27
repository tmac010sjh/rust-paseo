use super::*;

#[tokio::test]
async fn invalid_hello_and_failed_retry_reply_signal_transport_close() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _) = pair();
    b.send(WireFrame::Binary(vec![])).await.unwrap();
    assert!(matches!(
        open_daemon_secure_channel(a, &key, SecurityMode::Protected).await,
        Err(Error::Protocol("Invalid hello message (binary frame)"))
    ));
    assert_eq!(
        closes.try_recv().unwrap(),
        (1011, "Invalid hello message (binary frame)".into())
    );

    let (a, mut b, mut closes, _) = pair();
    let handshake = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    b.send(handshake.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    assert!(matches!(b.rx.try_recv(), Ok(WireFrame::Text(_))));
    b.rx.close();
    b.send(handshake.hello().clone()).await.unwrap();
    assert!(matches!(
        daemon.receive().await,
        Err(Error::TransportClosed)
    ));
    assert!(!daemon.is_open());
    assert_eq!(
        closes.try_recv().unwrap(),
        (1011, "transport send failed".into())
    );
}

#[tokio::test]
async fn rejected_text_never_reaches_the_peer() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _) = pair();
    let mut handshake = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    let (mut daemon, ready) =
        accept_daemon_hello(&key, SecurityMode::Protected, handshake.hello()).unwrap();
    let mut client =
        SecureChannel::from_parts(a, handshake.receive_ready(&ready).unwrap().unwrap());
    let text = "a".repeat(MAX_CHUNK_DATA_BYTES - 1) + "🦀";
    let frame = Frame::text(&text);
    let expected = client.outbound_wire_byte_length(&frame);
    client.send_text(&text).await.unwrap();
    let wire = b.rx.try_recv().unwrap();
    assert_eq!(expected, wire.byte_length() as u64);
    assert_eq!(daemon.receive(&wire).unwrap(), ChannelEvent::Frame(frame));
    let invalid = Frame {
        kind: FrameKind::Text,
        data: vec![0xff],
    };
    assert!(matches!(
        client.send(&invalid).await,
        Err(Error::Protocol("invalid UTF-8 text frame"))
    ));
    assert_eq!(
        closes.try_recv().unwrap(),
        (4003, "invalid UTF-8 text frame".into())
    );
    assert!(!client.is_open());
    assert!(matches!(
        b.rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

// Some adapters report a broken input as an I/O error instead of clean EOF.
struct StrictPipe(Pipe);
impl Transport for StrictPipe {
    async fn receive(&mut self) -> Result<Option<WireFrame>> {
        self.0
            .rx
            .recv()
            .await
            .map(Some)
            .ok_or_else(|| Error::Io(std::io::ErrorKind::BrokenPipe.into()))
    }
    async fn send(&mut self, message: WireFrame) -> Result<()> {
        self.0.send(message).await
    }
    async fn close(&mut self, code: u16, reason: &str) -> Result<()> {
        self.0.close(code, reason).await
    }
}

#[tokio::test]
async fn broken_input_preserves_the_io_error_and_closes_the_endpoint() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _) = pair();
    let handshake = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    b.send(handshake.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(StrictPipe(a), &key, SecurityMode::Protected)
        .await
        .unwrap();
    drop(b);
    assert!(
        matches!(daemon.receive().await,Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::BrokenPipe)
    );
    assert!(!daemon.is_open());
    assert_eq!(
        closes.try_recv().unwrap(),
        (1011, "transport receive failed".into())
    );
}
