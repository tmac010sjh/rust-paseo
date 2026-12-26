use std::time::Duration;

use paseo_relay::{
    channel::ChannelEvent, crypto::export_public_key, protected_records::MAX_CHUNK_DATA_BYTES, *,
};
use tokio::sync::mpsc;

type Close = (u16, String);
struct Pipe {
    tx: mpsc::Sender<WireFrame>,
    rx: mpsc::Receiver<WireFrame>,
    closes: mpsc::Sender<Close>,
}
impl Transport for Pipe {
    async fn send(&mut self, frame: WireFrame) -> Result<()> {
        self.tx
            .send(frame)
            .await
            .map_err(|_| Error::TransportClosed)
    }
    async fn receive(&mut self) -> Result<Option<WireFrame>> {
        Ok(self.rx.recv().await)
    }
    async fn close(&mut self, code: u16, reason: &str) -> Result<()> {
        self.closes
            .send((code, reason.into()))
            .await
            .map_err(|_| Error::TransportClosed)
    }
}
fn pair() -> (Pipe, Pipe, mpsc::Receiver<Close>, mpsc::Receiver<Close>) {
    let (a_tx, b_rx) = mpsc::channel(16);
    let (b_tx, a_rx) = mpsc::channel(16);
    let (a_close_tx, a_close_rx) = mpsc::channel(16);
    let (b_close_tx, b_close_rx) = mpsc::channel(16);
    (
        Pipe {
            tx: a_tx,
            rx: a_rx,
            closes: a_close_tx,
        },
        Pipe {
            tx: b_tx,
            rx: b_rx,
            closes: b_close_tx,
        },
        a_close_rx,
        b_close_rx,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fifty_connections_have_independent_counters_and_async_open() {
    let mut tasks = tokio::task::JoinSet::new();
    for id in 0..50 {
        tasks.spawn(async move {
            let key = KeyPair::generate();
            let public = export_public_key(&key.public_key);
            let (a, b, _a_closes, _b_closes) = pair();
            let (client, daemon) = tokio::join!(
                open_client_secure_channel(a, &public, SecurityMode::Protected),
                open_daemon_secure_channel(b, &key, SecurityMode::Protected)
            );
            let mut client = client.unwrap();
            let mut daemon = daemon.unwrap();
            assert!(client.is_open());
            assert_eq!(client.security_mode(), SecurityMode::Protected);
            for seq in 0..5 {
                let frame = Frame::text(format!("connection {id} message {seq}"));
                client.send(&frame).await.unwrap();
                assert_eq!(daemon.receive().await.unwrap(), Some(frame.clone()));
                daemon.send(&frame).await.unwrap();
                assert_eq!(client.receive().await.unwrap(), Some(frame));
            }
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn client_retries_exact_hello_ignores_unrelated_traffic_and_stops_after_open() {
    let key = KeyPair::generate();
    let public = export_public_key(&key.public_key);
    let (a, mut b, _a_closes, _b_closes) = pair();
    let client = tokio::spawn(async move {
        open_client_secure_channel(a, &public, SecurityMode::Protected).await
    });
    let first = b.receive().await.unwrap().unwrap();
    b.send(WireFrame::Text("not ready".into())).await.unwrap();
    b.send(WireFrame::Binary(vec![])).await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    let retry = b.receive().await.unwrap().unwrap();
    assert_eq!(first, retry);
    let (mut daemon, ready) = accept_daemon_hello(&key, SecurityMode::Protected, &retry).unwrap();
    b.send(ready.clone()).await.unwrap();
    let mut client = client.await.unwrap().unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(matches!(
        b.rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    // A duplicate ready is ignored after opening, then an app frame is delivered.
    b.send(ready).await.unwrap();
    let frame = Frame::binary(b"bytes".to_vec());
    b.send(daemon.encode(&frame).unwrap()).await.unwrap();
    assert_eq!(client.receive().await.unwrap(), Some(frame));
}

#[tokio::test]
async fn early_records_and_retry_remain_ordered_after_daemon_ready() {
    let key = KeyPair::generate();
    let (a, mut b, _a_closes, _b_closes) = pair();
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    b.send(client.hello().clone()).await.unwrap();
    b.send(client.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    let ready = b.receive().await.unwrap().unwrap();
    let mut endpoint = client.receive_ready(&ready).unwrap().unwrap();
    let frame = Frame::text("already waiting in transport queue");
    b.send(endpoint.encode(&frame).unwrap()).await.unwrap();
    assert_eq!(daemon.receive().await.unwrap(), Some(frame));
    assert_eq!(b.receive().await.unwrap(), Some(ready));
}

#[tokio::test]
async fn io_errors_eof_and_crypto_failures_clear_channel_and_propagate_close() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _b_closes) = pair();
    let client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    b.send(client.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    b.send(WireFrame::Binary(vec![0; 24])).await.unwrap();
    assert!(daemon.receive().await.is_err());
    assert_eq!(closes.recv().await.unwrap().0, 1011);
    assert!(!daemon.is_open());
    assert!(daemon.send(&Frame::text("closed")).await.is_err());

    let (a, mut b, _closes, _b_closes) = pair();
    b.send(client.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    drop(b);
    assert!(daemon.receive().await.unwrap().is_none());
    assert!(!daemon.is_open());
    assert!(daemon.send(&Frame::text("closed")).await.is_err());

    let (a, mut b, mut closes, _b_closes) = pair();
    b.send(client.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    b.rx.close();
    assert!(daemon.send(&Frame::text("transport fails")).await.is_err());
    assert!(!daemon.is_open());
    assert_eq!(closes.recv().await.unwrap().0, 1011);
}

#[tokio::test(start_paused = true)]
async fn cancelled_send_cannot_leave_a_channel_with_a_skipped_nonce() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _b_closes) = pair();
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    b.send(client.hello().clone()).await.unwrap();
    let mut daemon = open_daemon_secure_channel(a, &key, SecurityMode::Protected)
        .await
        .unwrap();
    let ready = b.receive().await.unwrap().unwrap();
    let mut client = client.receive_ready(&ready).unwrap().unwrap();
    let frame = Frame::binary(vec![0x5a; MAX_CHUNK_DATA_BYTES + 1]);
    // Dropping an unpolled future must reserve no nonces.
    drop(daemon.send(&frame));
    let capacity = b.rx.max_capacity();
    for i in 0..capacity {
        daemon.send(&Frame::text(i.to_string())).await.unwrap();
    }
    // Once polled, both chunks are encoded before the blocked transport write.
    let result = tokio::time::timeout(Duration::from_secs(1), daemon.send(&frame)).await;
    assert!(result.is_err());
    assert!(!daemon.is_open());
    for i in 0..capacity {
        let wire = b.rx.try_recv().unwrap();
        assert!(
            matches!(client.receive(&wire), Ok(ChannelEvent::Frame(got)) if got == Frame::text(i.to_string()))
        );
    }
    assert!(matches!(daemon.send(&frame).await, Err(Error::Closed)));
    assert_eq!(
        closes.try_recv().unwrap(),
        (1011, "transport send cancelled".into())
    );
    assert!(matches!(
        b.rx.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test(start_paused = true)]
async fn cancelled_receive_preserves_a_pending_record_but_cannot_undo_a_bad_tail() {
    for to_client in [false, true] {
        let key = KeyPair::generate();
        let mut handshake = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
        let (daemon, ready) =
            accept_daemon_hello(&key, SecurityMode::Protected, handshake.hello()).unwrap();
        let client = handshake.receive_ready(&ready).unwrap().unwrap();
        let (mut tx, endpoint, code) = if to_client {
            (daemon, client, 4003)
        } else {
            (client, daemon, 1011)
        };
        let (a, mut b, mut closes, _b_closes) = pair();
        let close_tx = a.closes.clone();
        let mut rx = SecureChannel::from_parts(a, endpoint);

        // Cancel between records. The next record splits a UTF-8 scalar across
        // chunks and must be validated only after complete reassembly.
        b.send(tx.encode_text("").unwrap()).await.unwrap();
        assert_eq!(rx.receive().await.unwrap(), Some(Frame::text("")));
        let split = Frame::text("a".repeat(MAX_CHUNK_DATA_BYTES - 1) + "🦀");
        let pending = tx.encode(&split).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), rx.receive())
                .await
                .is_err()
        );
        b.send(pending).await.unwrap();
        assert!(rx.receive().await.unwrap().is_some_and(|got| got == split));

        // A bad final tag follows an authenticated prefix. Block notification
        // of the close so we can cancel exactly after the endpoint rejects it.
        let WireFrame::Binary(mut bad) = tx.encode(&split).unwrap() else {
            panic!()
        };
        *bad.last_mut().unwrap() ^= 1;
        b.send(WireFrame::Binary(bad)).await.unwrap();
        b.send(tx.encode_text("next").unwrap()).await.unwrap();
        let reserved = close_tx.try_reserve_many(close_tx.max_capacity()).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), rx.receive())
                .await
                .is_err()
        );
        drop(reserved);

        assert!(!rx.is_open());
        let close = rx.endpoint().close_info().unwrap();
        assert_eq!(
            (close.code, close.reason.as_str()),
            (code, "authentication failed")
        );
        assert!(matches!(rx.receive().await, Err(Error::Closed)));
        assert_eq!(
            closes.try_recv().unwrap(),
            (code, "authentication failed".into())
        );
        assert!(matches!(rx.send(&split).await, Err(Error::Closed)));
        // The following genuine record must still be waiting in the transport.
        assert_eq!(b.tx.capacity(), b.tx.max_capacity() - 1);
    }
}

#[tokio::test]
async fn handshake_rejections_close_transport() {
    let key = KeyPair::generate();
    let (a, mut b, mut closes, _b_closes) = pair();
    let legacy = ClientHandshake::legacy(key.public_key).unwrap();
    b.send(legacy.hello().clone()).await.unwrap();
    assert!(
        open_daemon_secure_channel(a, &key, SecurityMode::Protected)
            .await
            .is_err()
    );
    assert_eq!(closes.recv().await.unwrap().0, 1008);

    let public = export_public_key(&key.public_key);
    let (a, mut b, mut closes, _b_closes) = pair();
    let client = tokio::spawn(async move {
        open_client_secure_channel(a, &public, SecurityMode::Protected).await
    });
    b.receive().await.unwrap().unwrap();
    b.send(WireFrame::Text(
        r#"{"type":"e2ee_ready","protected":null}"#.into(),
    ))
    .await
    .unwrap();
    assert!(client.await.unwrap().is_err());
    assert_eq!(closes.recv().await.unwrap().0, 4002);
}

#[test]
fn raw_endpoint_handles_duplicate_ready_without_application_delivery() {
    let key = KeyPair::generate();
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    let (mut daemon, ready) =
        accept_daemon_hello(&key, SecurityMode::Protected, client.hello()).unwrap();
    let mut client = client.receive_ready(&ready).unwrap().unwrap();
    assert_eq!(client.receive(&ready).unwrap(), ChannelEvent::Ignored);
    assert_eq!(daemon.receive(&ready).unwrap(), ChannelEvent::Ignored);
}
