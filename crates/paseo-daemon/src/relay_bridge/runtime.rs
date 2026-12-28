use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    hash::{BuildHasher, Hasher},
    num::NonZeroUsize,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::{SinkExt, StreamExt};
use tokio::{
    net::TcpStream,
    sync::watch,
    task::{AbortHandle, Id, JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval_at, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use url::Url;

use super::{
    BridgeError, ControlAction, ControlHealth, ControlMessage, ControlState, ReconnectBackoff,
    ResolvedRelayConfig, Result, SessionToken,
};

pub type RelayWebSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Clone, Debug)]
pub struct RelayLimits {
    pub max_sessions: NonZeroUsize,
    pub max_wire_bytes: NonZeroUsize,
    pub max_control_ids: NonZeroUsize,
    pub connect_timeout: Duration,
    pub data_connect_timeout: Duration,
    pub handshake_timeout: Duration,
    pub write_timeout: Duration,
    pub ready_timeout: Duration,
    pub ping_interval: Duration,
    pub stale_timeout: Duration,
    pub reconnect_initial: Duration,
    pub reconnect_max: Duration,
}

impl Default for RelayLimits {
    fn default() -> Self {
        Self {
            max_sessions: NonZeroUsize::new(128).unwrap(),
            // Reserve Base64 and record overhead for the default application frame.
            max_wire_bytes: NonZeroUsize::new(4 * paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)
                .unwrap(),
            max_control_ids: NonZeroUsize::new(256).unwrap(),
            connect_timeout: Duration::from_secs(10),
            data_connect_timeout: Duration::from_secs(15),
            handshake_timeout: Duration::from_secs(15),
            write_timeout: Duration::from_secs(2),
            ready_timeout: Duration::from_secs(8),
            ping_interval: Duration::from_secs(10),
            stale_timeout: Duration::from_secs(30),
            reconnect_initial: Duration::from_secs(1),
            reconnect_max: Duration::from_secs(30),
        }
    }
}

impl RelayLimits {
    fn validate(&self) -> Result<()> {
        if self.max_sessions.get() > 4096
            || self.max_control_ids.get() > 4096
            || self.max_wire_bytes.get() > 16 * 1024 * 1024
            || self.reconnect_initial > self.reconnect_max
            || self.ping_interval >= self.stale_timeout
            || [
                self.connect_timeout,
                self.data_connect_timeout,
                self.handshake_timeout,
                self.write_timeout,
                self.ready_timeout,
                self.ping_interval,
                self.stale_timeout,
                self.reconnect_initial,
                self.reconnect_max,
            ]
            .iter()
            .any(|d| d.is_zero() || *d > Duration::from_secs(86400))
        {
            return Err(BridgeError::Config("invalid relay limits"));
        }
        Ok(())
    }
}

/// Trusted security boundary, not a plaintext daemon session. The implementor
/// must open a separate secure channel within handshake_timeout, enforce the
/// required mode, then pass authenticated messages to shared session admission.
/// The bridge owns/aborts this future on control disconnect, stop or Drop.
/// The daemon's implementation uses a distinct SecureChannel for each socket.
pub trait RelayDataHandler: Send + Sync + 'static {
    fn serve(
        &self,
        context: RelaySessionContext,
        socket: RelayWebSocket,
    ) -> impl Future<Output = ()> + Send;
}

#[derive(Clone, Debug)]
pub struct RelaySessionContext {
    pub token: SessionToken,
    pub require_protected_security: bool,
    pub handshake_timeout: Duration,
    pub write_timeout: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BridgePhase {
    Connecting,
    AwaitingReady,
    Ready,
    Backoff,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BridgeStatus {
    pub phase: BridgePhase,
    pub active_sessions: usize,
    pub reconnect_attempt: u32,
}

/// A single control owner supervises independent, bounded data tasks. The
/// SessionServer owns this bridge alongside the local transport and dispatcher.
pub struct RelayBridge {
    stop: watch::Sender<bool>,
    status: watch::Receiver<BridgeStatus>,
    supervisor: Option<JoinHandle<()>>,
}

impl RelayBridge {
    pub fn start<H: RelayDataHandler>(
        config: ResolvedRelayConfig,
        server_id: String,
        limits: RelayLimits,
        handler: H,
    ) -> Result<Option<Self>> {
        if !config.enabled {
            return Ok(None);
        }
        limits.validate()?;
        config.websocket_url(&server_id, None)?;
        let (stop, stopping) = watch::channel(false);
        let (status_tx, status) = watch::channel(BridgeStatus {
            phase: BridgePhase::Connecting,
            active_sessions: 0,
            reconnect_attempt: 0,
        });
        // RandomState supplies per-runtime retry entropy without reading any
        // daemon identity, key file or production configuration.
        let seed = std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish();
        let supervisor = tokio::spawn(supervise(
            config,
            server_id,
            limits,
            Arc::new(handler),
            stopping,
            status_tx,
            seed,
        ));
        Ok(Some(Self {
            stop,
            status,
            supervisor: Some(supervisor),
        }))
    }

    pub fn status(&self) -> watch::Receiver<BridgeStatus> {
        self.status.clone()
    }

    pub async fn stop(mut self) -> Result<()> {
        self.stop.send_replace(true);
        if let Some(supervisor) = self.supervisor.take() {
            supervisor.await.map_err(|_| BridgeError::Supervisor)?;
        }
        Ok(())
    }
}

impl Drop for RelayBridge {
    fn drop(&mut self) {
        self.stop.send_replace(true);
        if let Some(supervisor) = self.supervisor.take() {
            supervisor.abort();
        }
    }
}

async fn connect(
    url: Url,
    max_bytes: usize,
    deadline: Duration,
    connector: Option<Connector>,
) -> Result<RelayWebSocket> {
    let config = WebSocketConfig::default()
        .max_message_size(Some(max_bytes))
        .max_frame_size(Some(max_bytes))
        .write_buffer_size(0)
        .max_write_buffer_size(max_bytes.saturating_add(1024));
    // rustls/webpki validates the target certificate and hostname for wss. No
    // insecure connector or plaintext fallback is provided.
    timeout(
        deadline,
        connect_async_tls_with_config(url.as_str(), Some(config), true, connector),
    )
    .await
    .map_err(|_| BridgeError::Timeout)?
    .map(|(socket, _)| socket)
    .map_err(|_| BridgeError::Transport)
}

async fn send(socket: &mut RelayWebSocket, message: Message, deadline: Duration) -> Result<()> {
    timeout(deadline, socket.send(message))
        .await
        .map_err(|_| BridgeError::Timeout)?
        .map_err(|_| BridgeError::Transport)
}

#[derive(Default)]
struct DataTasks {
    jobs: JoinSet<()>,
    tokens: HashMap<Id, SessionToken>,
    aborts: HashMap<SessionToken, AbortHandle>,
    pending: VecDeque<(SessionToken, Url)>,
}

impl DataTasks {
    fn cancel(&mut self, token: &SessionToken) {
        self.pending.retain(|(queued, _)| queued != token);
        if let Some(abort) = self.aborts.remove(token) {
            abort.abort();
        }
    }

    fn complete(&mut self, id: Id) -> Option<SessionToken> {
        let token = self.tokens.remove(&id)?;
        self.aborts.remove(&token);
        Some(token)
    }

    fn pump<H: RelayDataHandler>(
        &mut self,
        limits: &RelayLimits,
        handler: &Arc<H>,
        config: &ResolvedRelayConfig,
    ) {
        // Include cancelled-but-not-yet-reaped jobs in the task bound. New
        // generations retain admission while waiting for their predecessors.
        while self.jobs.len() < limits.max_sessions.get() {
            let Some((token, url)) = self.pending.pop_front() else {
                break;
            };
            let context = RelaySessionContext {
                token: token.clone(),
                require_protected_security: config.require_protected_security,
                handshake_timeout: limits.handshake_timeout,
                write_timeout: limits.write_timeout,
            };
            let handler = handler.clone();
            let max_bytes = limits.max_wire_bytes.get();
            let deadline = limits.data_connect_timeout;
            let connector = config.connector();
            let abort = self.jobs.spawn(async move {
                if let Ok(socket) = connect(url, max_bytes, deadline, connector).await {
                    handler.serve(context, socket).await;
                }
            });
            self.tokens.insert(abort.id(), token.clone());
            self.aborts.insert(token, abort);
        }
    }

    async fn clear(&mut self) {
        self.pending.clear();
        self.jobs.abort_all();
        while self.jobs.join_next().await.is_some() {}
        self.tokens.clear();
        self.aborts.clear();
    }
}

async fn supervise<H: RelayDataHandler>(
    config: ResolvedRelayConfig,
    server_id: String,
    limits: RelayLimits,
    handler: Arc<H>,
    mut stopping: watch::Receiver<bool>,
    status: watch::Sender<BridgeStatus>,
    seed: u64,
) {
    let mut backoff = ReconnectBackoff::new(limits.reconnect_initial, limits.reconnect_max, seed);
    let mut state = ControlState::new(limits.max_sessions);
    let mut data = DataTasks::default();
    let mut snapshot = *status.borrow();
    loop {
        if *stopping.borrow() {
            break;
        }
        snapshot.phase = BridgePhase::Connecting;
        status.send_replace(snapshot);
        let url = config
            .websocket_url(&server_id, None)
            .expect("validated identity");
        let dialed = tokio::select! {
            biased;
            _ = stopping.changed() => break,
            result = connect(url, limits.max_wire_bytes.get(), limits.connect_timeout, config.connector()) => result,
        };
        if let Ok(mut socket) = dialed {
            snapshot.phase = BridgePhase::AwaitingReady;
            status.send_replace(snapshot);
            let mut health =
                ControlHealth::new(Instant::now(), limits.ready_timeout, limits.stale_timeout);
            let mut ping = interval_at(Instant::now() + limits.ping_interval, limits.ping_interval);
            ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
            if send(
                &mut socket,
                Message::Ping(Vec::new().into()),
                limits.write_timeout,
            )
            .await
            .is_ok()
            {
                loop {
                    tokio::select! {
                        biased;
                        _ = stopping.changed() => break,
                        completed = data.jobs.join_next_with_id(), if !data.jobs.is_empty() => {
                            let id = match completed.expect("nonempty job set") {
                                Ok((id, ())) => id,
                                Err(error) => error.id(),
                            };
                            if let Some(token) = data.complete(id) {
                                state.complete(&token);
                                data.pump(&limits, &handler, &config);
                                snapshot.active_sessions = state.active_sessions();
                                status.send_replace(snapshot);
                            }
                        }
                        _ = sleep_until(health.next_deadline()) => {
                            if health.expired(Instant::now()) { break; }
                        }
                        _ = ping.tick() => {
                            if send(&mut socket, Message::Ping(Vec::new().into()), limits.write_timeout).await.is_err() { break; }
                        }
                        message = socket.next() => {
                            let raw = match message {
                                Some(Ok(Message::Text(text))) => text.as_bytes().to_vec(),
                                Some(Ok(Message::Binary(bytes))) => bytes.to_vec(),
                                Some(Ok(Message::Pong(_))) => {
                                    health.observe_transport(Instant::now());
                                    continue;
                                }
                                Some(Ok(Message::Ping(_))) => {
                                    health.observe_transport(Instant::now());
                                    // tungstenite queues the protocol Pong automatically.
                                    if !matches!(timeout(limits.write_timeout, socket.flush()).await, Ok(Ok(()))) { break; }
                                    continue;
                                }
                                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                                _ => continue,
                            };
                            health.observe_transport(Instant::now());
                            let Some(message) = ControlMessage::parse(&raw, limits.max_wire_bytes.get(), limits.max_control_ids.get()) else { continue; };
                            if health.observe_control(Instant::now()) {
                                backoff.reset();
                                snapshot.phase = BridgePhase::Ready;
                                snapshot.reconnect_attempt = 0;
                            }
                            let mut failed = false;
                            for action in state.apply(message) {
                                match action {
                                    ControlAction::ReplyPong => {
                                        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis();
                                        let reply = serde_json::json!({"type": "pong", "ts": ts}).to_string();
                                        if send(&mut socket, Message::Text(reply.into()), limits.write_timeout).await.is_err() { failed = true; break; }
                                    }
                                    ControlAction::Close(token) => data.cancel(&token),
                                    ControlAction::Open(token) => {
                                        let Ok(url) = config.websocket_url(&server_id, Some(&token.connection_id)) else { state.complete(&token); continue; };
                                        data.pending.push_back((token, url));
                                    }
                                }
                            }
                            data.pump(&limits, &handler, &config);
                            snapshot.active_sessions = state.active_sessions();
                            status.send_replace(snapshot);
                            if failed { break; }
                        }
                    }
                }
            }
            // Drop the control socket before any backoff; data tasks never
            // survive an untrusted control generation.
            drop(socket);
        }
        state.reset();
        data.clear().await;
        snapshot.active_sessions = 0;
        if *stopping.borrow() {
            break;
        }
        let delay = backoff.next_delay();
        snapshot.phase = BridgePhase::Backoff;
        snapshot.reconnect_attempt = backoff.attempt();
        status.send_replace(snapshot);
        tokio::select! {
            biased;
            _ = stopping.changed() => break,
            _ = sleep(delay) => {}
        }
    }
    data.clear().await;
    snapshot.phase = BridgePhase::Stopped;
    snapshot.active_sessions = 0;
    status.send_replace(snapshot);
}

#[cfg(test)]
#[path = "relay_boundary_tests.rs"]
mod relay_boundary_tests;

#[cfg(test)]
#[path = "reconnect_drain_tests.rs"]
mod reconnect_drain_tests;
