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
    sync::{Semaphore, mpsc, watch},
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

/// Ordered application output. JSON and binary frames share one bounded FIFO.
#[derive(Debug)]
pub enum SessionFrame {
    Json(Value),
    Stream(crate::stream_capsule::PreparedStream),
    Binary(Vec<u8>),
}

#[derive(Clone)]
pub struct SessionOutput(mpsc::Sender<SessionFrame>);

impl SessionOutput {
    pub(crate) fn channel(capacity: usize) -> (Self, mpsc::Receiver<SessionFrame>) {
        let (sender, receiver) = mpsc::channel(capacity);
        (Self(sender), receiver)
    }

    pub async fn send(&self, message: Value) -> Result<(), mpsc::error::SendError<SessionFrame>> {
        self.0.send(SessionFrame::Json(message)).await
    }

    pub fn try_send(&self, message: Value) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.0.try_send(SessionFrame::Json(message))
    }

    pub fn try_send_prepared(
        &self,
        stream: crate::stream_capsule::PreparedStream,
    ) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.0.try_send(SessionFrame::Stream(stream))
    }

    pub(crate) fn try_send_binary(
        &self,
        bytes: Vec<u8>,
    ) -> Result<(), mpsc::error::TrySendError<SessionFrame>> {
        self.0.try_send(SessionFrame::Binary(bytes))
    }

    pub(crate) async fn reserve(
        &self,
    ) -> Result<mpsc::OwnedPermit<SessionFrame>, mpsc::error::SendError<()>> {
        self.0.clone().reserve_owned().await
    }

    pub async fn closed(&self) {
        self.0.closed().await;
    }

    pub fn is_closed(&self) -> bool {
        self.0.is_closed()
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
            config,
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
    config: LocalTransportConfig,
    credential: Arc<ConnectionAdmission>,
    sessions: mpsc::Sender<LocalSession>,
    shutdown: watch::Receiver<bool>,
    socket_identity: Option<(u64, u64)>,
    metrics: Option<Arc<RuntimeMetrics>>,
    gate: AcceptGate,
}

async fn supervise(
    tcp: TcpListener,
    unix: Option<UnixListener>,
    admission: AdmissionState,
) -> io::Result<()> {
    let AdmissionState {
        config,
        credential,
        sessions,
        mut shutdown,
        socket_identity,
        metrics,
        gate,
    } = admission;
    let permits = Arc::new(Semaphore::new(config.max_connections.get()));
    let mut connections = JoinSet::new();
    let config = Arc::new(config);
    // Independent probe so an accept error handler never aliases the select arm.
    let mut stop_probe = shutdown.clone();
    let result = loop {
        tokio::select! {
            _ = shutdown.changed() => break Ok(()),
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = accept_tcp(&tcp, &gate) => match accepted {
                Ok((stream, address)) => {
                    // Status and timeline updates often arrive as separate small
                    // frames; Nagle plus delayed ACKs otherwise adds ~40 ms.
                    if stream.set_nodelay(true).is_err() {
                        continue;
                    }
                    if let Ok(permit) = permits.clone().try_acquire_owned() {
                        let (config, credential, sessions, shutdown, metrics) = (config.clone(), credential.clone(), sessions.clone(), shutdown.clone(), metrics.clone());
                        connections.spawn(async move { let _permit = permit; connection(stream, config, credential, sessions, shutdown, metrics, crate::connected_clients::PeerIdentity {transport:"local",ip:Some(address.ip()),user_agent:None}).await; });
                    }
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
            accepted = accept_unix(unix.as_ref(), &gate) => match accepted {
                Ok((stream, _)) => {
                    if let Ok(permit) = permits.clone().try_acquire_owned() {
                        let (config, credential, sessions, shutdown, metrics) = (config.clone(), credential.clone(), sessions.clone(), shutdown.clone(), metrics.clone());
                        connections.spawn(async move { let _permit = permit; connection(stream, config, credential, sessions, shutdown, metrics, crate::connected_clients::PeerIdentity {transport:"local_ipc",ip:None,user_agent:None}).await; });
                    }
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
    if let (Some(path), Some(identity)) = (&config.unix_socket, socket_identity) {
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
            ws_config,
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
            _ = request_tx.closed() => break,
            message = response_rx.recv() => {
                let Some(message) = message else { break; };
                let Ok(frames) = framing.encode(message).await else { break; };
                for frame in frames {
                    if revoked.has_changed().unwrap_or(true) || request_tx.is_closed() { break; }
                    let message = match frame {
                        Frame::Text(text) => Message::text(text),
                        Frame::Binary(bytes) => Message::Binary(bytes.into()),
                    };
                    if !matches!(timeout(config.write_timeout, socket.send(message)).await, Ok(Ok(()))) {
                        break 'connection;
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
