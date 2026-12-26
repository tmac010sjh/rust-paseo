use std::time::Duration;

use paseo_relay::{
    ClientHandshake, Error, Frame, KeyPair, Result, SecureChannel, SecurityMode, Transport,
    WireFrame, accept_daemon_hello, crypto::export_public_key, open_client_secure_channel,
    open_daemon_secure_channel,
};
use tokio::{
    sync::mpsc::{
        self,
        error::{TryRecvError, TrySendError},
    },
    task::JoinHandle,
    time::{advance, timeout},
};

const MODE: SecurityMode = SecurityMode::Protected;
const RETRY: Duration = Duration::from_secs(1);

enum Wait {
    Receive,
    Full(WireFrame),
}

struct Pipe {
    tx: mpsc::Sender<WireFrame>,
    rx: mpsc::Receiver<WireFrame>,
    waits: Option<mpsc::Sender<Wait>>,
}

fn pipe_pair() -> (Pipe, Pipe) {
    let (a_tx, b_rx) = mpsc::channel(1);
    let (b_tx, a_rx) = mpsc::channel(1);
    (
        Pipe {
            tx: a_tx,
            rx: a_rx,
            waits: None,
        },
        Pipe {
            tx: b_tx,
            rx: b_rx,
            waits: None,
        },
    )
}

impl Transport for Pipe {
    async fn send(&mut self, frame: WireFrame) -> Result<()> {
        match self.tx.try_send(frame) {
            Ok(()) => Ok(()),
            Err(TrySendError::Closed(_)) => Err(Error::TransportClosed),
            Err(TrySendError::Full(frame)) => {
                if let Some(waits) = &self.waits {
                    waits.try_send(Wait::Full(frame.clone())).unwrap();
                }
                self.tx
                    .send(frame)
                    .await
                    .map_err(|_| Error::TransportClosed)
            }
        }
    }

    async fn receive(&mut self) -> Result<Option<WireFrame>> {
        if let Some(waits) = &self.waits {
            waits.try_send(Wait::Receive).unwrap();
        }
        Ok(self.rx.recv().await)
    }

    async fn close(&mut self, _code: u16, _reason: &str) -> Result<()> {
        panic!("unexpected protocol close during handshake or reconnect")
    }
}

type Open = JoinHandle<Result<SecureChannel<Pipe>>>;

struct Peer {
    pipe: Pipe,
    waits: mpsc::Receiver<Wait>,
}

fn observed_pair() -> (Pipe, Peer) {
    let (mut opening, pipe) = pipe_pair();
    let (tx, waits) = mpsc::channel(1);
    opening.waits = Some(tx);
    (opening, Peer { pipe, waits })
}

fn start_client(pipe: Pipe, key: &KeyPair) -> Open {
    let public = export_public_key(&key.public_key);
    tokio::spawn(async move { open_client_secure_channel(pipe, &public, MODE).await })
}

impl Peer {
    // Nonblocking notifications on the current-thread runtime let the open task
    // reach its actual I/O wait before the test resumes. Don't skip a retry tick.
    async fn next_wait(&mut self) -> Wait {
        timeout(RETRY / 2, self.waits.recv())
            .await
            .expect("handshake did not reach the expected I/O wait")
            .expect("handshake exited early")
    }

    async fn cancel_and_reconnect(
        mut self,
        open: Open,
        key: &KeyPair,
        queued: Option<WireFrame>,
        late: WireFrame,
    ) {
        open.abort();
        assert!(open.await.is_err_and(|err| err.is_cancelled()));
        assert!(self.pipe.tx.is_closed(), "open retained its receiver");
        assert!(self.pipe.rx.is_closed(), "open retained its sender");
        if let Some(expected) = queued {
            assert!(
                self.pipe.rx.try_recv().is_ok_and(|frame| frame == expected),
                "cancellation changed the already queued frame"
            );
        }
        // Freeing the only slot must not let a cancelled send or timer resume.
        advance(5 * RETRY).await;
        assert!(matches!(
            self.waits.try_recv(),
            Err(TryRecvError::Disconnected)
        ));
        assert!(matches!(
            self.pipe.rx.try_recv(),
            Err(TryRecvError::Disconnected)
        ));

        timeout(5 * RETRY, self.check_reconnect(key, late))
            .await
            .expect("fresh connection stalled");
    }

    async fn check_reconnect(&mut self, key: &KeyPair, late: WireFrame) {
        let public = export_public_key(&key.public_key);
        let (client, daemon) = pipe_pair();
        let (mut client, mut daemon) = tokio::try_join!(
            open_client_secure_channel(client, &public, MODE),
            open_daemon_secure_channel(daemon, key, MODE),
        )
        .unwrap();

        // Keep the old peer alive and try its delayed hello/ready while both
        // directions of the replacement connection have a frame in flight.
        let request = Frame::text("fresh client payload");
        let reply = Frame::binary([0, 0xff, 1]);
        client.send(&request).await.unwrap();
        daemon.send(&reply).await.unwrap();
        assert!(matches!(
            self.pipe.tx.try_send(late),
            Err(TrySendError::Closed(_))
        ));
        assert!(matches!(
            self.pipe.rx.try_recv(),
            Err(TryRecvError::Disconnected)
        ));
        assert_eq!(daemon.receive().await.unwrap(), Some(request));
        assert_eq!(client.receive().await.unwrap(), Some(reply));
        let extra = async {
            tokio::select! {
                frame = client.receive() => frame,
                frame = daemon.receive() => frame,
            }
        };
        assert!(
            timeout(2 * RETRY, extra).await.is_err(),
            "unexpected delivery or disconnect"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn cancel_daemon_waiting_for_first_hello() {
    let key = KeyPair::generate();
    let daemon_key = key.clone();
    let (daemon, mut peer) = observed_pair();
    let open =
        tokio::spawn(async move { open_daemon_secure_channel(daemon, &daemon_key, MODE).await });
    assert!(matches!(peer.next_wait().await, Wait::Receive));
    let client = ClientHandshake::new(key.public_key, MODE).unwrap();
    peer.cancel_and_reconnect(open, &key, None, client.hello().clone())
        .await;
}

#[tokio::test(start_paused = true)]
async fn cancel_client_waiting_for_ready_stops_retries() {
    let key = KeyPair::generate();
    let (client, mut peer) = observed_pair();
    let open = start_client(client, &key);
    assert!(matches!(peer.next_wait().await, Wait::Receive));
    let hello = peer.pipe.rx.try_recv().unwrap();
    let (_, ready) = accept_daemon_hello(&key, MODE, &hello).unwrap();
    advance(RETRY).await;
    assert!(matches!(peer.next_wait().await, Wait::Receive));
    assert!(peer.pipe.rx.try_recv().is_ok_and(|retry| retry == hello));
    peer.cancel_and_reconnect(open, &key, None, ready).await;
}

#[tokio::test(start_paused = true)]
async fn cancel_client_blocked_on_retry_leaves_only_the_original_hello() {
    let key = KeyPair::generate();
    let (client, mut peer) = observed_pair();
    let open = start_client(client, &key);
    assert!(matches!(peer.next_wait().await, Wait::Receive));
    // Leave the first hello in the only outbound slot until after cancellation.
    advance(RETRY).await;
    let Wait::Full(retry) = peer.next_wait().await else {
        panic!("expected a backpressured retry");
    };
    let (_, ready) = accept_daemon_hello(&key, MODE, &retry).unwrap();
    peer.cancel_and_reconnect(open, &key, Some(retry), ready)
        .await;
}

#[tokio::test(start_paused = true)]
async fn cancel_client_blocked_on_initial_hello() {
    let key = KeyPair::generate();
    let (client, mut peer) = observed_pair();
    let occupied = WireFrame::Binary(vec![1]);
    client.tx.try_send(occupied.clone()).unwrap();
    let open = start_client(client, &key);
    let Wait::Full(hello) = peer.next_wait().await else {
        panic!("expected a backpressured initial hello");
    };
    let (_, ready) = accept_daemon_hello(&key, MODE, &hello).unwrap();
    peer.cancel_and_reconnect(open, &key, Some(occupied), ready)
        .await;
}
