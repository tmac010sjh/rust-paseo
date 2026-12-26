//! Exercise the socket writer and its test-only quota counters together.
//! Deadlines guard against hangs. All transitions use channel or socket state.
use super::*;
use crate::stream_capsule::{PreparedStream, StreamCapsule, SubscriptionId};
use futures_util::poll;
use paseo_storage::HomeStorage;
use tokio::{
    net::TcpSocket,
    sync::{mpsc::error::TrySendError, oneshot},
};
use tokio_tungstenite::client_async;

const SLOTS: usize = 6;
const FAST_EVENTS: usize = 32;
const IN_FLIGHT: usize = 512 * 1024;
const LIVE_BYTES: usize = 2 * 1024 * 1024;
const TOTAL_BYTES: usize = 4 * 1024 * 1024;
const WAIT: Duration = Duration::from_secs(10);
type Client = WebSocketStream<TcpStream>;

struct Fixture {
    _home: tempfile::TempDir,
    token: String,
    server: LocalServer,
    permits: Arc<Semaphore>,
}

impl Fixture {
    async fn start() -> Self {
        let home = tempfile::tempdir().unwrap();
        let token = HomeStorage::new(home.path())
            .rotate_local_credential()
            .await
            .unwrap();
        let credential = LocalCredential::load(home.path()).await.unwrap();
        let config = LocalTransportConfig {
            channel_capacity: NonZeroUsize::new(SLOTS).unwrap(),
            max_connections: NonZeroUsize::new(2).unwrap(),
            write_timeout: Duration::from_secs(30),
            ..Default::default()
        };
        // Bind the listener ourselves so accepted sockets inherit a small
        // SO_SNDBUF. Run the same supervisor, admission and writer as LocalServer.
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_send_buffer_size(16 * 1024).unwrap();
        socket.bind(config.listen).unwrap();
        let listener = socket.listen(8).unwrap();
        let address = listener.local_addr().unwrap();
        let permits = Arc::new(Semaphore::new(config.max_connections.get()));
        let (session_tx, sessions) = mpsc::channel(config.pending_sessions.get());
        let (shutdown, stop) = watch::channel(false);
        let gate = AcceptGate::new();
        let admission = AdmissionState {
            permits: permits.clone(),
            health_reserve: Arc::new(Semaphore::new(0)),
            config: Arc::new(config),
            credential: Arc::new(ConnectionAdmission {
                policy: Arc::new(SessionAdmission::LocalCredential(credential)),
                ingress: None,
                health_credential: None,
            }),
            sessions: session_tx,
            shutdown: stop,
            socket_identity: None,
            metrics: None,
            gate: gate.clone(),
        };
        let server = LocalServer {
            address,
            sessions,
            shutdown,
            gate,
            supervisor: Some(tokio::spawn(supervise(listener, None, admission))),
        };
        Self {
            _home: home,
            token,
            server,
            permits,
        }
    }

    async fn connect(&mut self, id: &str) -> (Client, LocalSession) {
        let address = self.server.local_addr();
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(16 * 1024).unwrap();
        let stream = socket.connect(address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        let (mut client, _) = client_async(format!("ws://{address}/ws"), stream)
            .await
            .unwrap();
        let hello = json!({"type":"hello", "clientId":id,"clientType":"cli","protocolVersion":1,
            "auth":{"kind":"localCredential","token":self.token}});
        client.send(Message::text(hello.to_string())).await.unwrap();
        let session = self.server.accept().await.unwrap();
        assert_eq!(session.hello.client_id, id);
        (client, session)
    }

    async fn stalled(&mut self) -> (Client, LocalSession) {
        let (client, session) = self.connect("slow").await;
        assert!(session.outbound.try_send_binary(vec![7; IN_FLIGHT]).is_ok());
        // Peek without freeing window space. The first frame exceeds both
        // socket buffers together. It is already in flight and uncharged.
        assert_eq!(client.get_ref().peek(&mut [0]).await.unwrap(), 1);
        quota(&session.outbound, 0, 0, 0);
        (client, session)
    }
}

#[track_caller]
fn quota(output: &SessionOutput, frames: usize, live: usize, bytes: usize) {
    assert_eq!(output.capacity(), SLOTS - frames);
    assert_eq!(output.queued_stream_frames(), live);
    assert_eq!(output.queued_bytes(), bytes);
}

fn event(seq: usize) -> Value {
    json!({"type":"agent_stream","payload":{
        "agentId":"shared", "seq":seq, "timestamp":"2026-01-01T00:00:00Z",
        "event":{"type":"turn_started","provider":"pi","turnId":format!("turn-{seq}")}
    }})
}

fn ack(id: usize) -> Value {
    json!({"type":"session.events.set_subscription.response",
        "payload":{"requestId":format!("request-{id}"),"subscriptionId":format!("sub-{id}")}})
}

async fn receive(client: &mut Client, expected: Value) {
    let Some(Ok(Message::Text(text))) = client.next().await else {
        panic!("expected text frame")
    };
    assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), expected);
}

async fn ping(client: &mut Client) {
    client
        .send(Message::text(r#"{"type":"ping"}"#))
        .await
        .unwrap();
    receive(client, json!({"type":"pong"})).await;
}

async fn verify_fast_peer(client: &mut Client, output: &SessionOutput) {
    let send = async {
        for seq in 1..=FAST_EVENTS {
            output.send(event(seq)).await.unwrap();
        }
    };
    let read = async {
        for seq in 1..=FAST_EVENTS {
            receive(client, json!({"type":"session","message":event(seq)})).await;
        }
        ping(client).await;
    };
    tokio::join!(send, read);
    quota(output, 0, 0, 0);
}

async fn read_binary(client: &mut Client, len: usize, fill: u8) {
    let Some(Ok(Message::Binary(bytes))) = client.next().await else {
        panic!("expected {len}-byte binary frame")
    };
    assert_eq!(bytes.len(), len);
    assert!(bytes.iter().all(|&byte| byte == fill));
}

// Give each waiter its own waker. Polling both on the test task could let a
// wakeup for the channel slot mask a missed wakeup for the realtime lane.
async fn park<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (ready, parked) = oneshot::channel();
    let task = tokio::spawn(async move {
        let mut future = std::pin::pin!(future);
        assert!(poll!(future.as_mut()).is_pending());
        ready.send(()).unwrap();
        future.await
    });
    parked.await.unwrap();
    task
}

#[tokio::test]
async fn cancelled_sends_leave_mixed_fifo_intact_when_slow_reader_resumes() {
    timeout(WAIT, async {
        let mut fixture = Fixture::start().await;
        let (mut slow, session) = fixture.stalled().await;
        let (mut fast, peer) = fixture.connect("fast").await;
        let output = &session.outbound;
        let stream = PreparedStream {
            capsule: Arc::new(StreamCapsule::from_wire(&event(1))),
            subscription: Arc::new(SubscriptionId::new("slow")),
        };
        let mut first = event(1);
        first["payload"]["subscriptionId"] = json!("slow");
        let expected = json!({"type":"session","message":first});
        let mut bytes = expected.to_string().len() + 3;
        output.try_send_prepared(stream).unwrap();
        output.try_send_binary(vec![0, 255, 1]).unwrap();
        quota(output, 2, 2, bytes);
        {
            let mut cancelled = std::pin::pin!(output.send(event(99)));
            assert!(poll!(cancelled.as_mut()).is_pending());
        }
        quota(output, 2, 2, bytes);
        for id in 1..=4 {
            bytes += ack(id).to_string().len();
            output.try_send(ack(id)).unwrap();
            quota(output, 2 + id, 2, bytes);
        }
        assert!(matches!(
            output.try_send(ack(5)),
            Err(TrySendError::Full(_))
        ));
        {
            let mut cancelled = std::pin::pin!(output.send(ack(99)));
            assert!(poll!(cancelled.as_mut()).is_pending());
            verify_fast_peer(&mut fast, &peer.outbound).await;
            assert!(poll!(cancelled.as_mut()).is_pending());
        }
        quota(output, SLOTS, 2, bytes);
        let mut tail = std::pin::pin!(output.send(event(2)));
        assert!(poll!(tail.as_mut()).is_pending());
        read_binary(&mut slow, IN_FLIGHT, 7).await;
        tail.await.unwrap();
        receive(&mut slow, expected).await;
        assert_eq!(
            slow.next().await.unwrap().unwrap(),
            Message::binary(vec![0, 255, 1])
        );
        for id in 1..=4 {
            receive(&mut slow, json!({"type":"session","message":ack(id)})).await;
        }
        receive(&mut slow, json!({"type":"session","message":event(2)})).await;
        ping(&mut slow).await;
        quota(output, 0, 0, 0);
        fixture.server.shutdown().await.unwrap();
    })
    .await
    .expect("mixed FIFO failed to resume");
}

#[tokio::test]
async fn disconnect_wakes_both_waiters_and_releases_the_connection_slot() {
    timeout(WAIT, async {
        let mut fixture = Fixture::start().await;
        let (slow, mut session) = fixture.stalled().await;
        let (mut fast, peer) = fixture.connect("fast").await;
        assert_eq!(fixture.permits.available_permits(), 0);
        let output = &session.outbound;
        // Leave one lane permit free, but no channel slots. A reservation
        // holds the last permit while the next stream waits on the lane.
        output.try_send(event(1)).unwrap();
        let mut bytes = event(1).to_string().len();
        for id in 1..SLOTS {
            bytes += ack(id).to_string().len();
            output.try_send(ack(id)).unwrap();
        }
        quota(output, SLOTS, 1, bytes);
        {
            let mut cancelled = std::pin::pin!(output.reserve());
            assert!(poll!(cancelled.as_mut()).is_pending());
            quota(output, SLOTS, 2, bytes);
        }
        quota(output, SLOTS, 1, bytes);
        let reserving = output.clone();
        let slot = park(async move { reserving.reserve().await }).await;
        let sending = output.clone();
        let lane = park(async move { sending.send(event(2)).await }).await;
        quota(output, SLOTS, 2, bytes);
        verify_fast_peer(&mut fast, &peer.outbound).await;
        quota(output, SLOTS, 2, bytes);
        assert!(!slot.is_finished() && !lane.is_finished());
        drop(slow);
        let (reserved, sent) = tokio::join!(slot, lane);
        assert!(reserved.unwrap().is_err());
        assert!(sent.unwrap().is_err());
        assert!(session.inbound.recv().await.is_none());
        assert!(session.binary_inbound.recv().await.is_none());
        assert!(output.is_closed());
        assert!(matches!(
            output.try_send(event(3)),
            Err(TrySendError::Closed(_))
        ));
        quota(output, 0, 0, 0);
        assert_eq!(fixture.permits.available_permits(), 1);
        let (mut replacement, fresh) = fixture.connect("replacement").await;
        quota(&fresh.outbound, 0, 0, 0);
        fresh.outbound.try_send(event(1)).unwrap();
        receive(
            &mut replacement,
            json!({"type":"session","message":event(1)}),
        )
        .await;
        ping(&mut replacement).await;
        ping(&mut fast).await;
        fixture.server.shutdown().await.unwrap();
        assert_eq!(fixture.permits.available_permits(), 2);
    })
    .await
    .expect("disconnect left a sender or connection slot blocked");
}

fn sized_ack(bytes: usize) -> Value {
    let mut response = ack(1);
    response["payload"]["subscriptionId"] = json!("");
    let padding = bytes - response.to_string().len();
    response["payload"]["subscriptionId"] = Value::String("x".repeat(padding));
    response
}

#[tokio::test]
async fn control_reserve_fills_the_byte_budget_and_drains_without_overload() {
    timeout(WAIT, async {
        let mut fixture = Fixture::start().await;
        let (mut slow, session) = fixture.stalled().await;
        let (mut fast, peer) = fixture.connect("fast").await;
        let output = &session.outbound;
        assert!(output.try_send_binary(vec![8; LIVE_BYTES]).is_ok());
        quota(output, 1, 1, LIVE_BYTES);
        // A control response one byte too large must leave the reserve intact.
        let reserve = TOTAL_BYTES - LIVE_BYTES;
        assert!(matches!(
            output.try_send(sized_ack(reserve + 1)),
            Err(TrySendError::Full(_))
        ));
        quota(output, 1, 1, LIVE_BYTES);
        assert!(output.try_send(sized_ack(reserve)).is_ok());
        quota(output, 2, 1, TOTAL_BYTES);
        assert!(matches!(
            output.try_send(ack(2)),
            Err(TrySendError::Full(_))
        ));
        assert!(!*output.overloaded.borrow());
        verify_fast_peer(&mut fast, &peer.outbound).await;
        quota(output, 2, 1, TOTAL_BYTES);

        read_binary(&mut slow, IN_FLIGHT, 7).await;
        read_binary(&mut slow, LIVE_BYTES, 8).await;
        receive(
            &mut slow,
            json!({"type":"session","message":sized_ack(reserve)}),
        )
        .await;
        ping(&mut slow).await;
        quota(output, 0, 0, 0);
        fixture.server.shutdown().await.unwrap();
    })
    .await
    .expect("full byte budget prevented recovery");
}

async fn verify_realtime_overload(sizes: &[usize]) {
    timeout(WAIT, async {
        let mut fixture = Fixture::start().await;
        let (mut slow, session) = fixture.stalled().await;
        let (mut fast, peer) = fixture.connect("fast").await;
        let output = &session.outbound;
        for &len in sizes {
            assert!(output.try_send_binary(vec![8; len]).is_ok());
        }
        let bytes = sizes.iter().sum();
        quota(output, sizes.len(), sizes.len(), bytes);
        assert!(!*output.overloaded.borrow());
        // Exceed exactly one limit. Channel slots are still available.
        assert!(matches!(
            output.try_send_binary(vec![9]),
            Err(TrySendError::Full(_))
        ));
        assert!(*output.overloaded.borrow());
        quota(output, sizes.len(), sizes.len(), bytes);
        verify_fast_peer(&mut fast, &peer.outbound).await;
        read_binary(&mut slow, IN_FLIGHT, 7).await;
        let Some(Ok(Message::Close(Some(close)))) = slow.next().await else {
            panic!("expected overload close directly after in-flight frame")
        };
        assert_eq!(u16::from(close.code), 1013);
        assert_eq!(close.reason.as_str(), "Outbound queue overloaded");
        output.closed().await;
        quota(output, 0, 0, 0);
        ping(&mut fast).await;
        fixture.server.shutdown().await.unwrap();
    })
    .await
    .expect("overloaded reader prevented progress");
}

#[tokio::test]
async fn third_realtime_frame_closes_only_the_slow_peer() {
    verify_realtime_overload(&[1, 1]).await;
}

#[tokio::test]
async fn one_byte_over_the_realtime_budget_closes_only_the_slow_peer() {
    verify_realtime_overload(&[LIVE_BYTES]).await;
}
