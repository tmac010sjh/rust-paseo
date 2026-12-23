//! Authenticated local WebSocket transport with bounded session channels.
//!
//! The session dispatcher supplies initial status and validates business messages.

pub(crate) mod framing;

use self::framing::{Action, Framing};
use crate::auth::{LocalCredential, SessionAdmission, authenticate_hello};
use crate::lifecycle::metrics::RuntimeMetrics;
use crate::relay_bridge::ingress::RequestIngress;
use paseo_protocol::frame_transport::{DIRECT_FRAME_BYTES, Frame};

struct ConnectionAdmission {
    policy: Arc<SessionAdmission>,
    health_credential: Option<LocalCredential>,
    ingress: Option<RequestIngress>,
}
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
#[cfg(test)]
use std::sync::Mutex;
use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, protocol::WebSocketConfig},
};

#[derive(Clone, Debug)]
pub struct LocalTransportConfig {
    pub listen: SocketAddr,
    pub unix_socket: Option<PathBuf>,
    pub protocol_version: i64,
    pub max_connections: NonZeroUsize,
    pub pending_sessions: NonZeroUsize,
    pub channel_capacity: NonZeroUsize,
    pub message_bytes: NonZeroUsize,
    pub handshake_timeout: Duration,
    pub write_timeout: Duration,
}

impl Default for LocalTransportConfig {
    fn default() -> Self {
        Self {
            // Port zero intentionally prevents a pre-research default production bind.
            listen: (Ipv4Addr::LOCALHOST, 0).into(),
            unix_socket: None,
            protocol_version: 1,
            max_connections: NonZeroUsize::new(128).unwrap(),
            pending_sessions: NonZeroUsize::new(16).unwrap(),
            channel_capacity: NonZeroUsize::new(32).unwrap(),
            message_bytes: NonZeroUsize::new(2 * paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)
                .unwrap(),
            handshake_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(2),
        }
    }
}

/// Maximum estimated resident payload bytes in one session's outbound queue.
/// The channel frame count and streaming lane reserve impose independent limits.
pub(crate) const SESSION_QUEUE_BYTE_BUDGET: usize = 4 * 1024 * 1024;
/// Reserve one maximum-sized projected response for request/control traffic.
pub(crate) const SESSION_QUEUE_CONTROL_BYTE_RESERVE: usize =
    paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES;
const SESSION_QUEUE_CONTROL_FRAME_RESERVE: usize = 4;

/// Ordered application output. JSON and binary frames share one bounded FIFO.
#[derive(Debug)]
pub enum SessionFrame {
    Json(Value),
    Stream(crate::stream_capsule::PreparedStream),
    Binary(Vec<u8>),
}

impl SessionFrame {
    fn estimated_bytes(&self) -> usize {
        match self {
            Self::Json(value) => json_encoded_size(value),
            Self::Stream(stream) => stream
                .capsule
                .encoded_len(&stream.subscription)
                .unwrap_or(usize::MAX),
            Self::Binary(bytes) => bytes.len(),
        }
    }

    fn is_realtime_stream(&self) -> bool {
        match self {
            Self::Stream(_) | Self::Binary(_) => true,
            Self::Json(value) => value["type"].as_str().is_some_and(|kind| {
                // Request acknowledgements are control traffic even when a
                // protocol namespace otherwise looks like a live event stream.
                if kind.ends_with(".response") || kind.ends_with("_response") {
                    return false;
                }
                kind == "agent_stream"
                    || kind == "agent.timeline.replacement"
                    || kind.ends_with("_update")
                    || kind.ends_with(".update")
                    || kind.starts_with("session.events.")
            }),
        }
    }
}

/// A frame and its one-time accounting charge travel together through the
/// channel. This avoids serializing JSON merely to release the queue budget.
struct QueuedSessionFrame {
    frame: SessionFrame,
    _charge: QueueCharge,
}

/// The sole owner of an admitted frame's quota. Dropping a dequeued or
/// discarded frame releases exactly the reservation it acquired: its bytes
/// and, for realtime frames, one realtime lane slot.
struct QueueCharge {
    queued_bytes: Arc<std::sync::atomic::AtomicUsize>,
    bytes: usize,
    _stream_slot: Option<OwnedSemaphorePermit>,
}

impl QueueCharge {
    /// Reserve `bytes` against `limit`; the charge then owns their release.
    fn reserve(
        queued_bytes: &Arc<std::sync::atomic::AtomicUsize>,
        bytes: usize,
        limit: usize,
    ) -> Option<Self> {
        reserve_queue_bytes(queued_bytes, bytes, limit).then(|| Self {
            queued_bytes: queued_bytes.clone(),
            bytes,
            _stream_slot: None,
        })
    }
}

impl Drop for QueueCharge {
    fn drop(&mut self) {
        self.queued_bytes
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::AcqRel);
    }
}

fn byte_limit(realtime_stream: bool) -> usize {
    if realtime_stream {
        SESSION_QUEUE_BYTE_BUDGET - SESSION_QUEUE_CONTROL_BYTE_RESERVE
    } else {
        SESSION_QUEUE_BYTE_BUDGET
    }
}

#[derive(Clone)]
pub struct SessionOutput {
    sender: mpsc::Sender<QueuedSessionFrame>,
    queued_bytes: Arc<std::sync::atomic::AtomicUsize>,
    /// Realtime frames may hold at most these channel slots; the rest stay
    /// available to request responses and control acknowledgements.
    stream_lane: Arc<Semaphore>,
    #[cfg(test)]
    stream_frame_limit: usize,
    overloaded: watch::Sender<bool>,
}

/// Receiver paired with `SessionOutput`; dequeuing drops the quota charge
/// before encoding or socket I/O, so slow writes cannot retain queue permits.
pub(crate) struct SessionOutputReceiver {
    receiver: mpsc::Receiver<QueuedSessionFrame>,
    overloaded: watch::Receiver<bool>,
}

/// WebSocket close code sent when realtime output can no longer be admitted
/// without a gap. RFC 6455 1013 ("Try Again Later") tells the client to
/// reconnect and resynchronize from a fresh snapshot.
pub(crate) const OVERLOAD_CLOSE_CODE: u16 = 1013;
pub(crate) const OVERLOAD_CLOSE_REASON: &str = "Outbound queue overloaded";
const WRITE_TIMEOUT_CLOSE_REASON: &str = "Outbound write timed out";

impl SessionOutputReceiver {
    /// Independent view of the latched overload flag. The socket writer selects
    /// on it alongside `recv`, so it must not borrow the receiver itself.
    pub(crate) fn overload_signal(&self) -> watch::Receiver<bool> {
        self.overloaded.clone()
    }

    pub async fn recv(&mut self) -> Option<SessionFrame> {
        let queued = self.receiver.recv().await?;
        let QueuedSessionFrame { frame, _charge } = queued;
        drop(_charge);
        Some(frame)
    }

    #[cfg(test)]
    pub fn try_recv(&mut self) -> Result<SessionFrame, mpsc::error::TryRecvError> {
        let queued = self.receiver.try_recv()?;
        let QueuedSessionFrame { frame, _charge } = queued;
        drop(_charge);
        Ok(frame)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.receiver.len()
    }
}

/// A paced producer's admission: one channel slot plus one realtime lane slot.
/// Holding both before `send` lets a replay wait for a slow reader instead of
/// overflowing the realtime lane and tearing the connection down.
pub(crate) struct SessionOutputPermit {
    permit: mpsc::OwnedPermit<QueuedSessionFrame>,
    stream_slot: Option<OwnedSemaphorePermit>,
    queued_bytes: Arc<std::sync::atomic::AtomicUsize>,
    overloaded: watch::Sender<bool>,
}

impl SessionOutputPermit {
    pub(crate) fn send(self, frame: SessionFrame) -> bool {
        let realtime_stream = frame.is_realtime_stream();
        let Some(mut charge) = QueueCharge::reserve(
            &self.queued_bytes,
            frame.estimated_bytes(),
            byte_limit(realtime_stream),
        ) else {
            if realtime_stream {
                self.overloaded.send_replace(true);
            }
            return false;
        };
        if realtime_stream {
            // Producers that skipped the lane wait must not exceed it here.
            let Some(slot) = self.stream_slot else {
                self.overloaded.send_replace(true);
                return false;
            };
            charge._stream_slot = Some(slot);
        }
        self.permit.send(QueuedSessionFrame {
            frame,
            _charge: charge,
        });
        true
    }
}

/// Count exact JSON wire bytes without allocating a temporary serialized copy.
fn json_encoded_size(value: &Value) -> usize {
    struct Counter(usize);
    impl std::io::Write for Counter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| std::io::Error::other("encoded size overflow"))?;
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let mut counter = Counter(0);
    serde_json::to_writer(&mut counter, value).map_or(usize::MAX, |_| counter.0)
}

fn reserve_queue_bytes(
    queued: &std::sync::atomic::AtomicUsize,
    bytes: usize,
    limit: usize,
) -> bool {
    use std::sync::atomic::Ordering;
    if bytes > limit {
        return false;
    }
    let mut current = queued.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(bytes) else {
            return false;
        };
        if next > limit {
            return false;
        }
        match queued.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(observed) => current = observed,
        }
    }
}

impl SessionOutput {
    pub(crate) fn channel(capacity: usize) -> (Self, SessionOutputReceiver) {
        let (sender, receiver) = mpsc::channel(capacity);
        let (overloaded, overload_signal) = watch::channel(false);
        let stream_frame_limit = capacity
            .saturating_sub(SESSION_QUEUE_CONTROL_FRAME_RESERVE.min(capacity.saturating_sub(1)));
        (
            Self {
                sender,
                queued_bytes: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                stream_lane: Arc::new(Semaphore::new(stream_frame_limit)),
                #[cfg(test)]
                stream_frame_limit,
                overloaded,
            },
            SessionOutputReceiver {
                receiver,
                overloaded: overload_signal,
            },
        )
    }

    /// Wait for queue space like `mpsc::Sender::send`: realtime frames first
    /// wait for their lane, so a waiting producer cannot starve control
    /// output. Only the byte budget, which no dequeue wakes, fails fast.
    pub async fn send(&self, message: Value) -> Result<(), mpsc::error::SendError<SessionFrame>> {
        let frame = SessionFrame::Json(message);
        let permit = match self.reserve_lane(frame.is_realtime_stream()).await {
            Ok(permit) => permit,
            Err(_) => return Err(mpsc::error::SendError(frame)),
        };
        let realtime_stream = frame.is_realtime_stream();
        let Some(mut charge) = QueueCharge::reserve(
            &self.queued_bytes,
            frame.estimated_bytes(),
            byte_limit(realtime_stream),
        ) else {
            if realtime_stream {
                self.overloaded.send_replace(true);
            }
            return Err(mpsc::error::SendError(frame));
        };
        charge._stream_slot = permit.stream_slot;
        permit.permit.send(QueuedSessionFrame {
            frame,
            _charge: charge,
        });
        Ok(())
    }

    pub fn try_send(&self, message: Value) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.try_send_frame(SessionFrame::Json(message))
    }

    pub fn try_send_prepared(
        &self,
        stream: crate::stream_capsule::PreparedStream,
    ) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.try_send_frame(SessionFrame::Stream(stream))
    }

    pub(crate) fn try_send_binary(
        &self,
        bytes: Vec<u8>,
    ) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.try_send_frame(SessionFrame::Binary(bytes))
    }

    fn try_send_frame(
        &self,
        frame: SessionFrame,
    ) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        let realtime_stream = frame.is_realtime_stream();
        let Some(mut charge) = QueueCharge::reserve(
            &self.queued_bytes,
            frame.estimated_bytes(),
            byte_limit(realtime_stream),
        ) else {
            if realtime_stream {
                self.overloaded.send_replace(true);
            }
            return Err(mpsc::error::TrySendError::Full(frame));
        };
        if realtime_stream {
            let Ok(slot) = self.stream_lane.clone().try_acquire_owned() else {
                self.overloaded.send_replace(true);
                return Err(mpsc::error::TrySendError::Full(frame));
            };
            charge._stream_slot = Some(slot);
        }
        // On failure the returned item, and with it the charge, is dropped here.
        self.sender
            .try_send(QueuedSessionFrame {
                frame,
                _charge: charge,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(QueuedSessionFrame { frame, .. }) => {
                    if realtime_stream {
                        self.overloaded.send_replace(true);
                    }
                    mpsc::error::TrySendError::Full(frame)
                }
                mpsc::error::TrySendError::Closed(QueuedSessionFrame { frame, .. }) => {
                    mpsc::error::TrySendError::Closed(frame)
                }
            })
    }

    /// Wait for a realtime lane slot, then a channel slot. Both are released if
    /// the caller drops the future or the permit, and the lane slot is freed by
    /// dequeue or discard of the frame, so a stalled receiver paces the caller.
    pub(crate) async fn reserve(&self) -> Result<SessionOutputPermit, mpsc::error::SendError<()>> {
        self.reserve_lane(true).await
    }

    async fn reserve_lane(
        &self,
        realtime_stream: bool,
    ) -> Result<SessionOutputPermit, mpsc::error::SendError<()>> {
        let stream_slot = if realtime_stream {
            Some(tokio::select! {
                slot = self.stream_lane.clone().acquire_owned() => {
                    slot.map_err(|_| mpsc::error::SendError(()))?
                }
                _ = self.sender.closed() => return Err(mpsc::error::SendError(())),
            })
        } else {
            None
        };
        Ok(SessionOutputPermit {
            permit: self.sender.clone().reserve_owned().await?,
            stream_slot,
            queued_bytes: self.queued_bytes.clone(),
            overloaded: self.overloaded.clone(),
        })
    }

    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    /// Wait until realtime output cannot be admitted without losing continuity.
    /// The flag is latched so overloads occurring before this future is polled
    /// still force the session actor to close and allow the client to resync.
    pub(crate) async fn wait_overloaded(&self) {
        let mut overloaded = self.overloaded.subscribe();
        if *overloaded.borrow() {
            return;
        }
        let _ = overloaded.changed().await;
    }

    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    #[cfg(test)]
    fn queued_bytes(&self) -> usize {
        self.queued_bytes.load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    fn queued_stream_frames(&self) -> usize {
        self.stream_frame_limit - self.stream_lane.available_permits()
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.sender.capacity()
    }
}

/// `inbound` / `outbound` carry the inner session.message, not the WS envelope.
/// The hello identity is sanitized; no credential is retained in the session.
pub struct LocalSession {
    pub peer: crate::connected_clients::PeerIdentity,
    pub hello: crate::auth::Hello,
    pub inbound: mpsc::Receiver<Value>,
    pub binary_inbound: mpsc::Receiver<Vec<u8>>,
    pub outbound: SessionOutput,
    pub(crate) password_store: Option<crate::daemon_password::DaemonPasswordStore>,
    pub(crate) revocation: watch::Sender<Option<&'static str>>,
}

pub struct LocalServer {
    address: SocketAddr,
    sessions: mpsc::Receiver<LocalSession>,
    shutdown: watch::Sender<bool>,
    supervisor: Option<JoinHandle<io::Result<()>>>,
    #[cfg(test)]
    gate: AcceptGate,
}

/// Injectable admission seam. Production has no state; the test build lets a
/// regression test deliver an exact `accept()` error without exhausting real
/// host descriptors, which would damage the shared runner.
#[cfg(not(test))]
#[derive(Clone)]
struct AcceptGate;

#[cfg(not(test))]
impl AcceptGate {
    fn new() -> Self {
        Self
    }

    /// Never resolves: production admission is purely kernel driven.
    async fn fault(&self) -> Option<io::Error> {
        std::future::pending().await
    }
}

#[cfg(test)]
#[derive(Clone, Default)]
struct AcceptGate {
    faults: Arc<Mutex<std::collections::VecDeque<io::Error>>>,
    wake: Arc<tokio::sync::Notify>,
}

#[cfg(test)]
impl AcceptGate {
    fn new() -> Self {
        Self::default()
    }

    /// Resolves as soon as a fault is queued so admission reacts immediately
    /// instead of waiting for traffic that the regression never sends.
    async fn fault(&self) -> Option<io::Error> {
        loop {
            // Register before draining so a concurrent push is not missed.
            let notified = self.wake.notified();
            if let Some(error) = self
                .faults
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .pop_front()
            {
                return Some(error);
            }
            notified.await;
        }
    }

    fn push(&self, error: io::Error) {
        self.faults
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .push_back(error);
        self.wake.notify_one();
    }
}

impl LocalServer {
    pub async fn bind(
        config: LocalTransportConfig,
        credential: LocalCredential,
    ) -> io::Result<Self> {
        Self::bind_with_metrics(config, credential, None).await
    }

    pub async fn bind_with_metrics(
        config: LocalTransportConfig,
        credential: LocalCredential,
        metrics: Option<Arc<RuntimeMetrics>>,
    ) -> io::Result<Self> {
        Self::bind_with_ingress_and_gate(
            config,
            Arc::new(SessionAdmission::LocalCredential(credential.clone())),
            None,
            Some(credential),
            metrics,
            AcceptGate::new(),
        )
        .await
    }

    pub(crate) async fn bind_with_ingress(
        config: LocalTransportConfig,
        policy: Arc<SessionAdmission>,
        ingress: Option<RequestIngress>,
        health_credential: Option<LocalCredential>,
        metrics: Option<Arc<RuntimeMetrics>>,
    ) -> io::Result<Self> {
        Self::bind_with_ingress_and_gate(
            config,
            policy,
            ingress,
            health_credential,
            metrics,
            AcceptGate::new(),
        )
        .await
    }

    async fn bind_with_ingress_and_gate(
        config: LocalTransportConfig,
        policy: Arc<SessionAdmission>,
        ingress: Option<RequestIngress>,
        health_credential: Option<LocalCredential>,
        metrics: Option<Arc<RuntimeMetrics>>,
        gate: AcceptGate,
    ) -> io::Result<Self> {
        if !config.listen.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "local transport requires a loopback address",
            ));
        }
        if config.message_bytes.get() > 16 * 1024 * 1024
            || config.handshake_timeout.is_zero()
            || config.write_timeout.is_zero()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid local transport limits",
            ));
        }
        let tcp = TcpListener::bind(config.listen).await?;
        let address = tcp.local_addr()?;
        // Never remove an existing socket: bind must fail instead of stealing it.
        let unix = if let Some(path) = config.unix_socket.clone() {
            Some(
                tokio::task::spawn_blocking(move || UnixListener::bind(path))
                    .await
                    .map_err(|_| io::Error::other("Unix listener bind task failed"))??,
            )
        } else {
            None
        };
        let socket_identity = if let Some(path) = &config.unix_socket {
            use std::os::unix::fs::MetadataExt;
            let metadata = tokio::fs::symlink_metadata(path).await?;
            Some((metadata.dev(), metadata.ino()))
        } else {
            None
        };
        let (session_tx, sessions) = mpsc::channel(config.pending_sessions.get());
        let (shutdown, stop) = watch::channel(false);
        let admission = AdmissionState {
            permits: Arc::new(Semaphore::new(config.max_connections.get())),
            health_reserve: Arc::new(Semaphore::new(4)),
            config: Arc::new(config),
            credential: Arc::new(ConnectionAdmission {
                policy,
                ingress,
                health_credential,
            }),
            sessions: session_tx,
            shutdown: stop,
            socket_identity,
            metrics,
            gate: gate.clone(),
        };
        let supervisor = tokio::spawn(supervise(tcp, unix, admission));
        Ok(Self {
            address,
            sessions,
            shutdown,
            supervisor: Some(supervisor),
            #[cfg(test)]
            gate,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Deliver one exact `accept()` error on the next admission poll. Test-only:
    /// exhausting real descriptors would damage the shared runner.
    #[cfg(test)]
    pub(crate) fn inject_accept_fault(&self, error: io::Error) {
        self.gate.push(error);
    }

    pub async fn accept(&mut self) -> Option<LocalSession> {
        self.sessions.recv().await
    }

    /// Observe the admission supervisor without first requesting shutdown, so a
    /// test can prove a fatal listener error propagates instead of racing the
    /// shutdown signal (an explicit stop legitimately wins and reports Ok).
    #[cfg(test)]
    pub(crate) async fn wait_supervisor(&mut self) -> io::Result<()> {
        let Some(supervisor) = self.supervisor.take() else {
            return Ok(());
        };
        supervisor
            .await
            .map_err(|_| io::Error::other("local transport supervisor failed"))?
    }

    pub async fn shutdown(mut self) -> io::Result<()> {
        let _ = self.shutdown.send(true);
        if let Some(supervisor) = self.supervisor.take() {
            supervisor
                .await
                .map_err(|_| io::Error::other("local transport supervisor failed"))??;
        }
        Ok(())
    }
}

impl Drop for LocalServer {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

struct AdmissionState {
    permits: Arc<Semaphore>,
    health_reserve: Arc<Semaphore>,
    config: Arc<LocalTransportConfig>,
    credential: Arc<ConnectionAdmission>,
    sessions: mpsc::Sender<LocalSession>,
    shutdown: watch::Receiver<bool>,
    socket_identity: Option<(u64, u64)>,
    metrics: Option<Arc<RuntimeMetrics>>,
    gate: AcceptGate,
}

impl AdmissionState {
    fn spawn<S>(
        &self,
        connections: &mut JoinSet<()>,
        stream: S,
        peer: crate::connected_clients::PeerIdentity,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if let Ok(permit) = self.permits.clone().try_acquire_owned() {
            let session = connection(
                stream,
                self.config.clone(),
                self.credential.clone(),
                self.sessions.clone(),
                self.shutdown.clone(),
                self.metrics.clone(),
                peer,
            );
            connections.spawn(async move {
                let _permit = permit;
                session.await;
            });
        } else if let (Some(metrics), Some(credential)) =
            (&self.metrics, &self.credential.health_credential)
            && let Ok(permit) = self.health_reserve.clone().try_acquire_owned()
        {
            // Long-lived sessions must not starve health checks. The reserve
            // handles one bounded HTTP header only, never a WebSocket or hello.
            let metrics = metrics.clone();
            let credential = credential.clone();
            let budget = self.config.handshake_timeout.min(Duration::from_secs(1));
            connections.spawn(async move {
                let _permit = permit;
                let _connection = metrics.connection();
                let http = crate::transport_http::accept(
                    stream,
                    None,
                    Some(&credential),
                    false,
                    Some(&metrics),
                );
                let _ = timeout(budget, http).await;
            });
        }
    }
}

async fn supervise(
    tcp: TcpListener,
    unix: Option<UnixListener>,
    admission: AdmissionState,
) -> io::Result<()> {
    let mut shutdown = admission.shutdown.clone();
    let gate = &admission.gate;
    let mut connections = JoinSet::new();
    // Independent probe so an accept error handler never aliases the select arm.
    let mut stop_probe = shutdown.clone();
    let result = loop {
        tokio::select! {
            _ = shutdown.changed() => break Ok(()),
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = accept_tcp(&tcp, gate) => match accepted {
                Ok((stream, address)) => {
                    // Status and timeline updates often arrive as separate small
                    // frames; Nagle plus delayed ACKs otherwise adds ~40 ms.
                    if stream.set_nodelay(true).is_err() {
                        continue;
                    }
                    admission.spawn(&mut connections, stream, crate::connected_clients::PeerIdentity {
                        transport: "local", ip: Some(address.ip()), user_agent: None,
                    });
                }
                // A per-connection abort or a transient kernel condition must not
                // end admission for every other client.
                Err(error) if is_transient_accept_error(&error) => {
                    if pause_after_accept_error(&error, &mut stop_probe).await {
                        break Ok(());
                    }
                }
                Err(error) => break Err(error),
            },
            accepted = accept_unix(unix.as_ref(), gate) => match accepted {
                Ok((stream, _)) => {
                    admission.spawn(&mut connections, stream, crate::connected_clients::PeerIdentity {
                        transport: "local_ipc", ip: None, user_agent: None,
                    });
                }
                Err(error) if is_transient_accept_error(&error) => {
                    if pause_after_accept_error(&error, &mut stop_probe).await {
                        break Ok(());
                    }
                }
                Err(error) => break Err(error),
            },
        }
    };
    // Each connection also observes shutdown. Abort handshakes immediately and
    // drain tasks so shutdown cannot detach workers or leave channels alive.
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    drop((tcp, unix));
    if let (Some(path), Some(identity)) = (&admission.config.unix_socket, admission.socket_identity)
    {
        use std::os::unix::fs::MetadataExt;
        match tokio::fs::symlink_metadata(path).await {
            Ok(metadata) if (metadata.dev(), metadata.ino()) == identity => {
                tokio::fs::remove_file(path).await?;
            }
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            _ => {}
        }
    }
    result
}

/// Single admission poll. An injected fault takes precedence so the transient
/// error path is reachable on a real listener without host-wide descriptor
/// pressure; production builds always poll the kernel.
async fn accept_tcp(tcp: &TcpListener, gate: &AcceptGate) -> io::Result<(TcpStream, SocketAddr)> {
    tokio::select! {
        biased;
        // An injected fault takes precedence so the transient error path is
        // reachable on a real listener without host-wide descriptor pressure.
        Some(error) = gate.fault() => Err(error),
        accepted = tcp.accept() => accepted,
    }
}

async fn accept_unix(
    unix: Option<&UnixListener>,
    gate: &AcceptGate,
) -> io::Result<(UnixStream, ())> {
    let Some(unix) = unix else {
        return std::future::pending().await;
    };
    tokio::select! {
        biased;
        Some(error) = gate.fault() => Err(error),
        accepted = unix.accept() => accepted.map(|(stream, _)| (stream, ())),
    }
}

/// A single aborted inbound connection, an interrupted syscall or a per-process
/// file-descriptor ceiling surfaces as an `accept()` error. Treating those as
/// fatal used to end admission for every other client while the process stayed
/// alive, which only became visible later as an unexplained `shutdown_failed`.
fn is_transient_accept_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::PermissionDenied
    ) || matches!(
        error.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM | libc::ECONNABORTED)
    )
}

/// Back off before retrying so a persistent limit cannot spin a hot loop.
/// Returns true when shutdown was requested while waiting; the caller must then
/// exit as a clean stop instead of reporting a listener failure.
async fn pause_after_accept_error(error: &io::Error, stopping: &mut watch::Receiver<bool>) -> bool {
    // A descriptor or buffer ceiling needs a wider window than a single aborted
    // peer, whose slot is released as soon as its connection task is reaped.
    let delay = if matches!(
        error.raw_os_error(),
        Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
    ) {
        Duration::from_millis(250)
    } else {
        Duration::from_millis(20)
    };
    // Two independent receivers: the waiter owns the mutable borrow, while the
    // sleep arm re-reads the shared value without aliasing it.
    let mut waiter = stopping.clone();
    let probe = stopping.clone();
    tokio::select! {
        biased;
        _ = waiter.wait_for(|value| *value) => true,
        _ = tokio::time::sleep(delay) => *probe.borrow(),
    }
}

async fn connection<S>(
    stream: S,
    config: Arc<LocalTransportConfig>,
    credential: Arc<ConnectionAdmission>,
    sessions: mpsc::Sender<LocalSession>,
    mut shutdown: watch::Receiver<bool>,
    metrics: Option<Arc<RuntimeMetrics>>,
    mut peer: crate::connected_clients::PeerIdentity,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let _connection = metrics.as_ref().map(|metrics| metrics.connection());
    let ws_config = WebSocketConfig::default()
        .read_buffer_size(4096)
        .write_buffer_size(4096)
        .max_message_size(Some(config.message_bytes.get()))
        .max_frame_size(Some(config.message_bytes.get()));
    let handshake = async {
        let (mut socket, user_agent) = crate::transport_http::accept(
            stream,
            Some(ws_config),
            credential.health_credential.as_ref(),
            credential.policy.has_password(),
            metrics.as_ref(),
        )
        .await?;
        peer.user_agent = user_agent;
        let mut changes = credential
            .policy
            .password_store()
            .map(|store| store.changes());
        let authentication = async {
            let Some(Ok(Message::Text(text))) = socket.next().await else {
                return Err(None);
            };
            authenticate_hello(text.as_bytes(), &credential.policy, config.protocol_version).await
        };
        let result = tokio::select! {
            biased;
            reason = crate::auth::wait_for_password_rotation(&mut changes) => {
                close_auth(&mut socket, reason, config.write_timeout).await;
                return None;
            }
            result = authentication => result,
        };
        match result {
            Ok(hello) => Some((socket, hello)),
            Err(Some(rejection)) => {
                let _ = socket
                    .send(Message::text(
                        json!({"type":"hello.rejected","reason":rejection.reason(),"accepts":credential.policy.accepts()})
                            .to_string(),
                    ))
                    .await;
                let _ = socket.close(None).await;
                None
            }
            Err(None) => None,
        }
    };
    let Ok(Some((mut socket, hello))) = timeout(config.handshake_timeout, handshake).await else {
        return;
    };
    let mut framing = Framing::new(
        hello.frame_options,
        config.message_bytes.get(),
        DIRECT_FRAME_BYTES,
    );
    let (request_tx, inbound) = mpsc::channel(config.channel_capacity.get());
    let (binary_tx, binary_inbound) = mpsc::channel(config.channel_capacity.get());
    let (outbound, mut response_rx) = SessionOutput::channel(config.channel_capacity.get());
    let (revocation, mut revoked) = watch::channel(None);
    let mut overloaded = response_rx.overload_signal();
    if sessions
        .try_send(LocalSession {
            peer,
            hello,
            inbound,
            binary_inbound,
            outbound,
            password_store: credential.policy.password_store().cloned(),
            revocation,
        })
        .is_err()
    {
        let _ = timeout(config.write_timeout, socket.close(None)).await;
        return;
    }
    'connection: loop {
        let reason = *revoked.borrow_and_update();
        if let Some(reason) = reason {
            close_auth(&mut socket, reason, config.write_timeout).await;
            return;
        }
        tokio::select! {
            biased;
            changed = revoked.changed() => if changed.is_err() { break; },
            _ = shutdown.changed() => break,
            // Ahead of `request_tx.closed()`: the session actor also stops on
            // overload, and the client must see why instead of a bare close.
            true = overload_latched(&mut overloaded) => {
                close_overloaded(&mut socket, OVERLOAD_CLOSE_REASON, config.write_timeout).await;
                return;
            }
            _ = request_tx.closed() => break,
            message = response_rx.recv() => {
                let Some(message) = message else { break; };
                let Ok(frames) = framing.encode(message).await else { break; };
                for frame in frames {
                    if revoked.has_changed().unwrap_or(true) || request_tx.is_closed() || *overloaded.borrow() { break; }
                    let message = match frame {
                        Frame::Text(text) => Message::text(text),
                        Frame::Binary(bytes) => Message::Binary(bytes.into()),
                    };
                    // A peer that stopped reading parks this write while its
                    // queue overflows; the overload must still win so the close
                    // reason reaches the client once it drains.
                    let sent = tokio::select! {
                        biased;
                        true = overload_latched(&mut overloaded) => None,
                        sent = timeout(config.write_timeout, socket.send(message)) => Some(sent),
                    };
                    match sent {
                        None => {
                            close_overloaded(&mut socket, OVERLOAD_CLOSE_REASON, config.write_timeout).await;
                            return;
                        }
                        Some(Ok(Ok(()))) => {}
                        // Same slow-consumer condition seen from the socket side:
                        // the peer still owns an open connection, so say why.
                        Some(Err(_)) => {
                            close_overloaded(&mut socket, WRITE_TIMEOUT_CLOSE_REASON, config.write_timeout).await;
                            return;
                        }
                        Some(Ok(Err(_))) => break 'connection,
                    }
                }
            },
            frame = socket.next() => {
                let frame = match frame {
                    Some(Ok(Message::Text(text))) => Frame::Text(text.to_string()),
                    Some(Ok(Message::Binary(bytes))) => Frame::Binary(bytes.to_vec()),
                    Some(Ok(Message::Ping(payload))) => {
                        if !matches!(timeout(config.write_timeout, socket.send(Message::Pong(payload))).await, Ok(Ok(()))) { break; }
                        continue;
                    }
                    Some(Ok(Message::Pong(_))) => continue,
                    _ => break,
                };
                let frame = match framing.receive(frame).await {
                    Ok(Some(frame)) => frame,
                    Ok(None) => continue,
                    Err(_) => {
                        use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
                        let _ = timeout(config.write_timeout, socket.close(Some(CloseFrame {
                            code: CloseCode::Protocol, reason: "Invalid frame transport".into(),
                        }))).await;
                        return;
                    }
                };
                if revoked.has_changed().unwrap_or(true) { continue; }
                match framing::deliver(frame, &request_tx, &binary_tx, credential.ingress.as_ref()) {
                    Action::Delivered => {}
                    Action::Pong => {
                        if !matches!(timeout(config.write_timeout, socket.send(Message::text("{\"type\":\"pong\"}"))).await, Ok(Ok(()))) { break; }
                    }
                    Action::Close => break,
                }
            },
        }
    }
    let _ = timeout(config.write_timeout, socket.close(None)).await;
}

/// Resolves only once realtime output has overflowed. A dropped sender means the
/// session ended normally, which other select arms report.
pub(crate) async fn overload_latched(signal: &mut watch::Receiver<bool>) -> bool {
    signal.wait_for(|overloaded| *overloaded).await.is_ok()
}

async fn close_overloaded<S>(
    socket: &mut WebSocketStream<S>,
    reason: &'static str,
    deadline: Duration,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
    let _ = timeout(
        deadline,
        socket.close(Some(CloseFrame {
            code: CloseCode::from(OVERLOAD_CLOSE_CODE),
            reason: reason.into(),
        })),
    )
    .await;
}

async fn close_auth<S>(socket: &mut WebSocketStream<S>, reason: &'static str, deadline: Duration)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};
    let _ = timeout(
        deadline,
        socket.close(Some(CloseFrame {
            code: CloseCode::Library(4401),
            reason: reason.into(),
        })),
    )
    .await;
}

#[cfg(test)]
mod queue_budget_tests {
    use super::{
        SESSION_QUEUE_BYTE_BUDGET, SESSION_QUEUE_CONTROL_BYTE_RESERVE, SessionFrame, SessionOutput,
    };
    use serde_json::json;

    #[tokio::test]
    async fn one_slow_session_does_not_block_one_hundred_streaming_sessions() {
        const CLIENTS: usize = 101;
        let mut sessions = (0..CLIENTS)
            .map(|_| SessionOutput::channel(16))
            .collect::<Vec<_>>();
        let (slow, mut slow_rx) = sessions.remove(0);

        // One hundred flowing clients make progress concurrently while the
        // first consumer is deliberately paused with sizeable frames in its queue.
        let mut healthy = tokio::task::JoinSet::new();
        for (output, mut receiver) in sessions {
            healthy.spawn(async move {
                for sequence in 0..8 {
                    output
                        .try_send(json!({"type":"agent_stream", "sequence":sequence}))
                        .unwrap();
                    assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
                }
                assert_eq!(output.queued_bytes(), 0);
            });
        }
        while let Some(result) = healthy.join_next().await {
            result.unwrap();
        }

        let payload = "x".repeat(512 * 1024);
        let mut admitted = 0;
        while slow
            .try_send(json!({"type":"agent_stream", "payload":payload}))
            .is_ok()
        {
            admitted += 1;
        }
        assert!(
            admitted > 0 && admitted < 16,
            "byte budget must bound the slow queue before its frame limit"
        );
        assert!(slow.queued_bytes() <= SESSION_QUEUE_BYTE_BUDGET);
        let bytes_before = slow.queued_bytes();
        assert!(bytes_before <= SESSION_QUEUE_BYTE_BUDGET - SESSION_QUEUE_CONTROL_BYTE_RESERVE);
        assert!(bytes_before > SESSION_QUEUE_BYTE_BUDGET / 4);

        // Dequeue releases the exact frame charge; healthy queues above were
        // unaffected and the stalled queue never exceeds its per-session cap.
        assert!(matches!(slow_rx.recv().await, Some(SessionFrame::Json(_))));
        assert!(slow.queued_bytes() < bytes_before);
        slow.try_send(json!({"type":"agent_stream", "payload":payload}))
            .unwrap();
        assert!(
            slow.queued_bytes() <= SESSION_QUEUE_BYTE_BUDGET - SESSION_QUEUE_CONTROL_BYTE_RESERVE
        );

        // A control response still enters after realtime data reaches its lane
        // limit. The unified FIFO keeps its order, and the frame reservation
        // prevents the realtime stream from consuming every channel slot.
        let (qos, mut qos_rx) = SessionOutput::channel(4);
        let payload = "d".repeat(1024 * 1024);
        qos.try_send(json!({"type":"agent_stream", "payload":payload}))
            .unwrap();
        assert!(
            qos.try_send(json!({"type":"agent_stream", "payload":"d".repeat(1024 * 1024)}))
                .is_err()
        );
        qos.wait_overloaded().await;
        qos.try_send(
            json!({"type":"fetch_agent_timeline_response", "payload":"c".repeat(1024 * 1024)}),
        )
        .expect("control response can use its reserved lane");
        assert_eq!(qos_rx.len(), 2);
        for _ in 0..2 {
            assert!(matches!(qos_rx.recv().await, Some(SessionFrame::Json(_))));
        }
        assert_eq!(qos.queued_bytes(), 0);
        assert_eq!(qos.queued_stream_frames(), 0);
    }

    #[tokio::test]
    async fn response_suffixes_use_control_admission_in_all_send_paths() {
        let (output, mut receiver) = SessionOutput::channel(2);
        output
            .try_send(json!({"type":"agent_stream", "payload":"live"}))
            .unwrap();
        output
            .try_send(json!({"type":"session.events.subscription.response"}))
            .expect("response suffix must not consume the full realtime lane");
        assert_eq!(output.queued_stream_frames(), 1);
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert_eq!(output.queued_stream_frames(), 0);

        // Awaiting send must bypass a saturated realtime lane and use its
        // reserved control slot instead of waiting for a stream dequeue.
        output
            .try_send(json!({"type":"agent_stream", "payload":"live"}))
            .unwrap();
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            output.send(json!({"type":"session.events.subscription_response"})),
        )
        .await
        .expect("control send waited on the realtime lane")
        .unwrap();
        assert_eq!(output.queued_stream_frames(), 1);
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);

        // A pre-reserved realtime permit can carry a response without
        // transferring its realtime slot into the queued response's charge.
        let permit = output.reserve().await.unwrap();
        assert!(permit.send(SessionFrame::Json(json!({
            "type":"session.events.subscription.response"
        }))));
        assert_eq!(output.queued_stream_frames(), 0);
        output
            .try_send(json!({"type":"agent_stream", "payload":"after-response"}))
            .expect("response incorrectly retained a realtime lane slot");
        assert_eq!(output.queued_stream_frames(), 1);
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);
    }

    #[tokio::test]
    async fn cancelled_waiters_and_receiver_drop_release_exactly_owned_quota() {
        use futures_util::poll;
        use std::time::Duration;

        let (output, mut receiver) = SessionOutput::channel(1);
        output.try_send(json!({"type":"ack"})).unwrap();
        let charged_bytes = output.queued_bytes();
        {
            let mut waiting = Box::pin(output.send(json!({"type":"ack"})));
            assert!(poll!(waiting.as_mut()).is_pending());
            assert_eq!(output.queued_bytes(), charged_bytes);
        }
        assert_eq!(output.queued_bytes(), charged_bytes);
        assert_eq!(output.queued_stream_frames(), 0);

        // reserve has acquired a realtime permit but cannot yet acquire the
        // channel slot occupied by the control frame. Cancellation must return
        // that permit without releasing the control frame's byte charge.
        {
            let mut waiting = Box::pin(output.reserve());
            assert!(poll!(waiting.as_mut()).is_pending());
            assert_eq!(output.queued_stream_frames(), 1);
            assert_eq!(output.queued_bytes(), charged_bytes);
        }
        assert_eq!(output.queued_stream_frames(), 0);
        assert_eq!(output.queued_bytes(), charged_bytes);
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert_eq!(output.queued_bytes(), 0);

        output
            .try_send(json!({"type":"agent_stream", "payload":"queued"}))
            .unwrap();
        let stream_bytes = output.queued_bytes();
        // This time both reserve and send are parked before acquiring the
        // realtime permit, not merely waiting to be scheduled by Tokio.
        {
            let mut waiting = Box::pin(output.reserve());
            assert!(poll!(waiting.as_mut()).is_pending());
        }
        {
            let mut waiting = Box::pin(output.send(json!({"type":"agent_stream"})));
            assert!(poll!(waiting.as_mut()).is_pending());
        }
        assert_eq!(output.queued_stream_frames(), 1);
        assert_eq!(output.queued_bytes(), stream_bytes);

        let mut waiting = Box::pin(output.reserve());
        assert!(poll!(waiting.as_mut()).is_pending());
        drop(receiver);
        assert!(tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("receiver drop did not wake realtime waiter")
            .is_err());
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);
    }

    #[tokio::test]
    async fn receiver_drop_wakes_waiter_already_holding_realtime_permit() {
        let (output, receiver) = SessionOutput::channel(1);
        output.try_send(json!({"type":"ack"})).unwrap();
        let mut waiting = Box::pin(output.reserve());
        assert!(futures_util::poll!(waiting.as_mut()).is_pending());
        assert_eq!(output.queued_stream_frames(), 1);
        drop(receiver);
        assert!(tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("receiver drop did not wake channel-slot waiter")
            .is_err());
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);
    }

    #[tokio::test]
    async fn quota_is_released_when_receiver_is_dropped_or_queue_send_fails() {
        let (output, receiver) = SessionOutput::channel(1);
        output
            .try_send(json!({"type":"agent_stream", "payload":"queued"}))
            .unwrap();
        assert!(output.queued_bytes() > 0);
        assert_eq!(output.queued_stream_frames(), 1);

        // The second realtime frame is refused by the frame quota. The failed
        // reservation must be rolled back while the first charge stays owned.
        assert!(
            output
                .try_send(json!({"type":"agent_stream", "payload":"rejected"}))
                .is_err()
        );
        let charged = output.queued_bytes();
        assert_eq!(output.queued_stream_frames(), 1);
        drop(receiver);
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);
        assert!(matches!(
            output.try_send(json!({"type":"agent_stream", "payload":"closed"})),
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_))
        ));
        assert_eq!(output.queued_bytes(), 0);
        assert!(charged > 0);

        // Control output can fill the actual bounded channel. A failed channel
        // send must drop its just-created RAII charge without touching queued items.
        let (controls, _control_rx) = SessionOutput::channel(2);
        controls.try_send(json!({"type":"ack"})).unwrap();
        controls.try_send(json!({"type":"ack"})).unwrap();
        let full_bytes = controls.queued_bytes();
        assert!(controls.try_send(json!({"type":"ack"})).is_err());
        assert_eq!(controls.queued_bytes(), full_bytes);
    }

    #[tokio::test]
    async fn canceled_reserved_output_does_not_charge_quota() {
        let (output, mut receiver) = SessionOutput::channel(2);
        let permit = output.reserve().await.unwrap();
        drop(permit);
        assert_eq!(output.queued_bytes(), 0);
        assert_eq!(output.queued_stream_frames(), 0);

        output
            .reserve()
            .await
            .unwrap()
            .send(SessionFrame::Json(json!({"type":"agent_stream"})));
        assert_eq!(
            output.queued_bytes(),
            json!({"type":"agent_stream"}).to_string().len()
        );
        assert!(matches!(receiver.recv().await, Some(SessionFrame::Json(_))));
        assert_eq!(output.queued_bytes(), 0);
    }
}
