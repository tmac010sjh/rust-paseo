//! Authenticated local WebSocket transport with bounded session channels.
//!
//! The session dispatcher supplies initial status and validates business messages.

use crate::auth::{LocalCredential, SessionAdmission, authenticate_hello};
use crate::lifecycle::metrics::RuntimeMetrics;
use crate::relay_bridge::ingress::RequestIngress;

struct ConnectionAdmission {
    policy: Arc<SessionAdmission>,
    health_credential: Option<LocalCredential>,
    ingress: Option<RequestIngress>,
}
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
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
    net::{TcpListener, UnixListener},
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
        Self::bind_with_ingress(
            config,
            Arc::new(SessionAdmission::LocalCredential(credential.clone())),
            None,
            Some(credential),
            metrics,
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
        };
        let supervisor = tokio::spawn(supervise(tcp, unix, admission));
        Ok(Self {
            address,
            sessions,
            shutdown,
            supervisor: Some(supervisor),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub async fn accept(&mut self) -> Option<LocalSession> {
        self.sessions.recv().await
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
    } = admission;
    let permits = Arc::new(Semaphore::new(config.max_connections.get()));
    let mut connections = JoinSet::new();
    let config = Arc::new(config);
    let result = loop {
        tokio::select! {
            _ = shutdown.changed() => break Ok(()),
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = tcp.accept() => match accepted {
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
                Err(error) => break Err(error),
            },
            accepted = async {
                match &unix {
                    Some(unix) => unix.accept().await,
                    None => std::future::pending().await,
                }
            } => match accepted {
                Ok((stream, _)) => {
                    if let Ok(permit) = permits.clone().try_acquire_owned() {
                        let (config, credential, sessions, shutdown, metrics) = (config.clone(), credential.clone(), sessions.clone(), shutdown.clone(), metrics.clone());
                        connections.spawn(async move { let _permit = permit; connection(stream, config, credential, sessions, shutdown, metrics, crate::connected_clients::PeerIdentity {transport:"local_ipc",ip:None,user_agent:None}).await; });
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
    loop {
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
                match message {
                    SessionFrame::Json(message) => {
                        let wrapped = json!({"type":"session","message":message});
                        if !send_json(&mut socket, wrapped, &config).await { break; }
                    }
                    SessionFrame::Stream(stream) => {
                        let Some(text) = stream.render(config.message_bytes.get()) else { break; };
                        if !matches!(
                            timeout(config.write_timeout, socket.send(Message::text(text))).await,
                            Ok(Ok(()))
                        ) { break; }
                    }
                    SessionFrame::Binary(bytes) => {
                        if bytes.len() > config.message_bytes.get() || !matches!(
                            timeout(config.write_timeout, socket.send(Message::Binary(bytes.into()))).await,
                            Ok(Ok(()))
                        ) { break; }
                    }
                }
            },
            frame = socket.next() => match frame {
                Some(Ok(Message::Text(text))) => {
                    let Ok(mut value) = serde_json::from_str::<Value>(&text) else { break; };
                    match value.get("type").and_then(Value::as_str) {
                        Some("ping") => {
                            if !send_json(&mut socket, json!({"type":"pong"}), &config).await { break; }
                        },
                        Some("session") if value.get("message").is_some_and(Value::is_object) => {
                            // A busy dispatcher closes this connection instead of blocking a worker.
                            let message = value.get_mut("message").expect("checked above").take();
                            let delivered = match &credential.ingress {
                                Some(ingress) => ingress.deliver(&request_tx, message),
                                None => request_tx.try_send(message).is_ok(),
                            };
                            if !delivered { break; }
                        },
                        _ => break,
                    }
                },
                Some(Ok(Message::Binary(bytes))) => {
                    if binary_tx.try_send(bytes.to_vec()).is_err() { break; }
                },
                Some(Ok(Message::Ping(payload))) => {
                    if !matches!(timeout(config.write_timeout, socket.send(Message::Pong(payload))).await, Ok(Ok(()))) { break; }
                },
                Some(Ok(Message::Pong(_))) => {},
                _ => break,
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

async fn send_json<S>(
    socket: &mut WebSocketStream<S>,
    value: Value,
    config: &LocalTransportConfig,
) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let Ok(size) = crate::timeline::encoded_size(&value, config.message_bytes.get()) else {
        return false;
    };
    // Only serialize bounded output; avoid unbounded tungstenite write buffers.
    let mut text = Vec::with_capacity(size);
    if serde_json::to_writer(&mut text, &value).is_err() {
        return false;
    }
    let Ok(text) = String::from_utf8(text) else {
        return false;
    };
    matches!(
        timeout(config.write_timeout, socket.send(Message::text(text))).await,
        Ok(Ok(()))
    )
}
