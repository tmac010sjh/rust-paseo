//! Authenticated, bounded session transport. Never include endpoints or credentials in errors.
use crate::{CliError, target::DaemonTarget};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::{TcpStream, UnixStream},
    time::{Instant, sleep, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{Error as WebSocketError, Message, protocol::WebSocketConfig},
};

#[path = "client_discovery.rs"]
mod discovery;
#[cfg(test)]
#[path = "client_discovery_tests.rs"]
mod discovery_regressions;
#[path = "terminal_identity.rs"]
mod terminal_identity;

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
type Socket = WebSocketStream<Box<dyn Io>>;

struct ConnectFailure {
    error: CliError,
    retryable: bool,
}

impl From<CliError> for ConnectFailure {
    fn from(error: CliError) -> Self {
        Self {
            error,
            retryable: true,
        }
    }
}

pub const RPC_TIMEOUT: Duration = Duration::from_secs(30);
/// Extended budget for RPCs that wait on provider startup admission, handshake, and first turn.
pub const AGENT_START_RPC_TIMEOUT: Duration = Duration::from_secs(105);
/// Upper bound for one non-retrying readiness probe.
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);

pub struct Client {
    socket: Socket,
    pub info: Value,
    counter: u64,
    events: VecDeque<Value>,
    pub retain_events: bool,
    // A peer's rpc_error can have the same code as a local transport error.
    pub(crate) request_interrupted: bool,
}

pub fn read_instance(home: &Path) -> Result<Option<Value>, CliError> {
    // Bound untrusted metadata and never follow a replacement symlink/FIFO.
    use std::{io::Read, os::unix::fs::OpenOptionsExt};
    match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(home.join("paseo.pid"))
    {
        Ok(file) => {
            if !file.metadata().is_ok_and(|metadata| metadata.is_file()) {
                return Err(CliError::new(
                    "DAEMON_INVALID_INSTANCE",
                    "Daemon instance must be a regular file",
                ));
            }
            let mut bytes = Vec::new();
            file.take(16 * 1024 + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| {
                    CliError::new(
                        "DAEMON_INSTANCE_READ_FAILED",
                        "Cannot read daemon instance record",
                    )
                })?;
            if bytes.len() > 16 * 1024 {
                return Err(CliError::new(
                    "DAEMON_INVALID_INSTANCE",
                    "Daemon instance record exceeds size limit",
                ));
            }
            serde_json::from_slice(&bytes).map(Some).map_err(|_| {
                CliError::new("DAEMON_INVALID_INSTANCE", "Invalid daemon instance record")
            })
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(CliError::new(
            "DAEMON_INSTANCE_READ_FAILED",
            "Cannot read daemon instance record",
        )),
    }
}

fn published_unix_path(instance: &Value) -> Option<PathBuf> {
    instance["unixSocket"]
        .as_str()
        .filter(|path| !path.contains('\0'))
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
}

const ENDPOINT_READINESS_TIMEOUT: Duration = Duration::from_secs(4);
const ENDPOINT_POLL_INTERVAL: Duration = Duration::from_millis(10);

fn daemon_not_running() -> CliError {
    CliError::new(
        "DAEMON_NOT_RUNNING",
        "Daemon has no published endpoint; start it with daemon start --home",
    )
}

fn daemon_recovering() -> CliError {
    CliError::new(
        "DAEMON_RECOVERING",
        "Daemon is starting or recovering; retry after it is ready",
    )
}

fn live_unready_owner(instance: &Value) -> bool {
    let Ok(owner) =
        serde_json::from_value::<paseo_daemon::lifecycle::pid::PidLockInfo>(instance.clone())
    else {
        return false;
    };
    // A null endpoint is only a retryable startup state when the record carries
    // the Rust ownership identity. This keeps stale or foreign PID files fail-closed.
    owner.listen.is_none()
        && owner.boot_id.is_some()
        && owner.process_start_ticks.is_some()
        && owner.owner_running().unwrap_or(false)
}

/// Whether a failed local attempt may be retried inside the connect window.
/// Only evidence observed for this home converts "not running right now" into
/// "not ready yet"; otherwise a clean or stale home fails on the first pass.
/// A connection lost before server_info is safe to retry because no request was
/// issued and replaying the connection cannot duplicate a mutation.
fn retryable_local(error: &CliError, observed_evidence: bool) -> bool {
    matches!(
        error.code.as_str(),
        "DAEMON_RECOVERING"
            | "DAEMON_UNREACHABLE"
            | "DAEMON_CONNECTION_LOST"
            | "DAEMON_CONNECTION_REFUSED"
            | "DAEMON_BUSY"
    ) || (observed_evidence && error.code == "DAEMON_NOT_RUNNING")
}

/// Evidence that a local daemon may become reachable during this connect window.
/// The ownership lock covers startup before the PID record is published.
fn local_daemon_evidence(home: &Path) -> bool {
    if crate::lifecycle::home_locked(home).unwrap_or(false) {
        return true;
    }
    read_instance(home)
        .ok()
        .flatten()
        .is_some_and(|instance| instance["listen"].is_string() || live_unready_owner(&instance))
}

async fn endpoint(target: &DaemonTarget) -> Result<(String, Option<PathBuf>), CliError> {
    match target {
        DaemonTarget::Endpoint { address } => Ok((address.clone(), None)),
        DaemonTarget::Local { home } => {
            let deadline = Instant::now() + ENDPOINT_READINESS_TIMEOUT;
            loop {
                let Some(instance) = read_instance(home)? else {
                    return Err(daemon_not_running());
                };
                if let Some(address) = instance["listen"].as_str() {
                    return Ok((address.to_owned(), published_unix_path(&instance)));
                }
                if !live_unready_owner(&instance) {
                    return Err(daemon_not_running());
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(daemon_recovering());
                }
                sleep(ENDPOINT_POLL_INTERVAL.min(remaining)).await;
            }
        }
    }
}

fn unix_path(address: &str) -> Option<PathBuf> {
    address
        .strip_prefix("unix://")
        .or_else(|| address.starts_with('/').then_some(address))
        .map(PathBuf::from)
}

fn equivalent(a: &str, b: &str) -> bool {
    fn normalized(s: &str) -> String {
        if let Some(path) = unix_path(s) {
            return format!("unix://{}", path.display());
        }
        s.trim_start_matches("tcp://")
            .trim_start_matches("ws://")
            .trim_end_matches("/ws")
            .trim_end_matches('/')
            .replace("localhost:", "127.0.0.1:")
    }
    normalized(a) == normalized(b)
}

impl Client {
    pub async fn connect(target: &DaemonTarget, auth_home: &Path) -> Result<Self, CliError> {
        Self::connect_with_preference(target, auth_home, false).await
    }

    /// Single readiness probe used by callers that already run their own poll
    /// loop (`daemon start`). It must not consume the local retry window.
    pub async fn probe(target: &DaemonTarget, auth_home: &Path) -> Result<Self, CliError> {
        timeout(
            PROBE_TIMEOUT,
            Self::connect_inner(target, auth_home, false, true),
        )
        .await
        .map_err(|_| connect_timeout_error())?
        .map_err(|failure| failure.error)
    }

    pub(crate) async fn connect_with_preference(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
    ) -> Result<Self, CliError> {
        Self::connect_session(target, auth_home, prefer_local, None).await
    }

    pub(crate) async fn connect_with_local_identity(
        target: &DaemonTarget,
        auth_home: &Path,
    ) -> Result<Self, CliError> {
        let identity_home = match target {
            DaemonTarget::Local { home } => Some(home.as_path()),
            DaemonTarget::Endpoint { .. } => None,
        };
        Self::connect_session(target, auth_home, false, identity_home).await
    }

    pub(crate) async fn terminal_input(&mut self, id: &str, data: &str) -> Result<(), CliError> {
        if data.len() > 64 * 1024 {
            return Err(CliError::new(
                "TERMINAL_SEND_KEYS_FAILED",
                "Terminal input exceeds chunk limit",
            ));
        }
        let msg =
            json!({"type":"terminal_input","terminalId":id,"message":{"type":"input","data":data}});
        timeout(
            RPC_TIMEOUT,
            self.send(json!({"type":"session","message":msg})),
        )
        .await
        .map_err(|_| CliError::new("TERMINAL_SEND_KEYS_FAILED", "Timed out writing keys"))??;
        // Terminal input has no reply. A collection subscription on the same
        // FIFO confirms dispatch before this short-lived connection closes.
        // Unlike subscribing to the PTY it also works for an immediate exit.
        self.request(json!({"type":"subscribe_terminals_request"}), RPC_TIMEOUT)
            .await?;
        Ok(())
    }

    async fn connect_session(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
        identity_home: Option<&Path>,
    ) -> Result<Self, CliError> {
        const CONNECT_WINDOW: Duration = Duration::from_secs(5);
        const FIRST_ATTEMPT: Duration = Duration::from_secs(1);
        const RETRY_INTERVAL: Duration = Duration::from_millis(100);
        let retry_local = matches!(target, DaemonTarget::Local { .. });
        let mut observed_local_daemon = false;
        let deadline = Instant::now() + CONNECT_WINDOW;
        let mut last_retryable = None;
        let mut retry_on_stall = retry_local;
        // A home that publishes a Unix socket has an authoritative local
        // endpoint: a retry must never fall back to the legacy TCP listener,
        // otherwise a dropped accepted peer silently redirects the retry.
        let published_unix = match target {
            DaemonTarget::Local { home } => read_instance(home)
                .ok()
                .flatten()
                .is_some_and(|instance| published_unix_path(&instance).is_some()),
            _ => false,
        };
        let mut allow_tcp_fallback = true;
        loop {
            if let DaemonTarget::Local { home } = target {
                observed_local_daemon |= local_daemon_evidence(home);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(last_retryable.unwrap_or_else(connect_timeout_error));
            }
            // Retry one stalled local hello early, but don't keep cancelling
            // a responsive peer that consistently takes more than a second.
            let budget = if retry_on_stall {
                FIRST_ATTEMPT.min(remaining)
            } else {
                remaining
            };
            match timeout(
                budget,
                Self::open(
                    target,
                    auth_home,
                    prefer_local,
                    allow_tcp_fallback,
                    None,
                    identity_home,
                ),
            )
            .await
            {
                Ok(Ok(client)) => return Ok(client),
                Ok(Err(failure)) => {
                    if retry_local && let DaemonTarget::Local { home } = target {
                        observed_local_daemon |= local_daemon_evidence(home);
                    }
                    if !retry_local
                        || !failure.retryable
                        || !retryable_local(&failure.error, observed_local_daemon)
                    {
                        return Err(failure.error);
                    }
                    last_retryable = Some(failure.error);
                }
                // A final, shortened retry can expire before a consistently
                // busy listener replies. Prefer its last completed response.
                Err(_) if budget < FIRST_ATTEMPT => {
                    return Err(last_retryable.unwrap_or_else(connect_timeout_error));
                }
                Err(_) if retry_on_stall && observed_local_daemon => {
                    retry_on_stall = false;
                    last_retryable = Some(connect_timeout_error());
                }
                Err(_) => return Err(connect_timeout_error()),
            }
            allow_tcp_fallback = !published_unix;
            let remaining = deadline.saturating_duration_since(Instant::now());
            sleep(RETRY_INTERVAL.min(remaining)).await;
        }
    }

    async fn connect_inner(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
        allow_tcp_fallback: bool,
    ) -> Result<Self, ConnectFailure> {
        Self::open(
            target,
            auth_home,
            prefer_local,
            allow_tcp_fallback,
            None,
            None,
        )
        .await
    }

    async fn open(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
        allow_tcp_fallback: bool,
        selection: Option<&discovery::Selection<'_>>,
        identity_home: Option<&Path>,
    ) -> Result<Self, ConnectFailure> {
        let (address, preferred_unix) = match selection {
            Some(selected) => (
                selected.address.clone(),
                published_unix_path(&selected.instance),
            ),
            None => endpoint(target).await?,
        };
        // Only a failed raw Unix connect may fall back. Once a peer accepts,
        // handshake/authentication errors must never cause retries or replay.
        let preferred_stream = if let Some(path) = preferred_unix {
            match UnixStream::connect(path).await {
                Ok(stream) => Some(stream),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    if !allow_tcp_fallback {
                        return Err(connection_error().into());
                    }
                    None
                }
                Err(_) => return Err(connection_error().into()),
            }
        } else {
            None
        };
        let preferred_unix_connected = preferred_stream.is_some();
        let (url, stream): (String, Box<dyn Io>) = if let Some(stream) = preferred_stream {
            ("ws://localhost/ws".into(), Box::new(stream))
        } else if let Some(path) = unix_path(&address) {
            (
                "ws://localhost/ws".into(),
                Box::new(
                    UnixStream::connect(path)
                        .await
                        .map_err(|_| connection_error())?,
                ),
            )
        } else {
            // Explicit unsupported transports fail before any connection or credential read.
            if address.contains("://")
                && !address.starts_with("ws://")
                && !address.starts_with("tcp://")
            {
                return Err(CliError::new(
                    "TRANSPORT_UNSUPPORTED",
                    "This build supports Unix sockets and plaintext WebSocket endpoints",
                )
                .into());
            }
            let url = if address.starts_with("ws://") {
                address.clone()
            } else {
                format!("ws://{}/ws", address.trim_start_matches("tcp://"))
            };
            let uri: tokio_tungstenite::tungstenite::http::Uri =
                url.parse().map_err(|_| connection_error())?;
            let host = uri
                .host()
                .ok_or_else(connection_error)?
                .trim_start_matches('[')
                .trim_end_matches(']');
            let port = uri.port_u16().unwrap_or(80);
            let tcp = TcpStream::connect((host, port)).await.map_err(|error| {
                if matches!(target, DaemonTarget::Local { .. })
                    && error.kind() == std::io::ErrorKind::ConnectionRefused
                {
                    CliError::new(
                        "DAEMON_CONNECTION_REFUSED",
                        "Local daemon refused the connection",
                    )
                } else {
                    connection_error()
                }
            })?;
            tcp.set_nodelay(true).map_err(|_| connection_error())?;
            (url, Box::new(tcp))
        };
        let config = WebSocketConfig::default()
            .read_buffer_size(4096)
            .write_buffer_size(4096)
            .max_message_size(Some(16 * 1024 * 1024))
            .max_frame_size(Some(16 * 1024 * 1024));
        let (socket, _) = client_async_with_config(url, stream, Some(config))
            .await
            .map_err(|error| ConnectFailure {
                error: match error {
                    tokio_tungstenite::tungstenite::Error::Http(response)
                        if matches!(target, DaemonTarget::Local { .. })
                            && response.status() == 503 =>
                    {
                        CliError::new("DAEMON_BUSY", "Local daemon cannot accept another session")
                    }
                    other if selection.is_some() => websocket_error(other, connection_error),
                    _ => connection_error(),
                },
                retryable: !preferred_unix_connected,
            })?;
        let mut client = Self {
            socket,
            info: Value::Null,
            counter: 0,
            events: VecDeque::new(),
            retain_events: false,
            request_interrupted: false,
        };
        // Endpoint discovery and a failed WebSocket upgrade are read-only.
        // Publish the private identity only when a local hello can be sent.
        let client_id = match identity_home {
            Some(home) => terminal_identity::load(home).map_err(|_| ConnectFailure {
                error: CliError::new("CLIENT_ID_ERROR", "Cannot load private CLI identity"),
                retryable: false,
            })?,
            None => format!("rust-cli-{}", std::process::id()),
        };
        let mut hello = json!({
            "type": "hello",
            "clientId": client_id,
            "clientType": "cli",
            "protocolVersion": 1,
            "capabilities": {
                "selective_agent_timeline": true,
                "owned_subscriptions": true,
                "agent_active_turn_behaviors": true,
            }
        });
        if let Ok(password) = std::env::var("PASEO_PASSWORD")
            && !password.is_empty()
        {
            hello["auth"] = json!({"kind":"password","password":password});
        }
        if hello.get("auth").is_none() || prefer_local {
            let home = match target {
                DaemonTarget::Local { home } => home.as_path(),
                _ => auth_home,
            };
            // Never send a local credential to an unrelated explicit endpoint.
            let matches_home = matches!(target, DaemonTarget::Local { .. })
                || read_instance(home)?.is_some_and(|v| {
                    v["listen"]
                        .as_str()
                        .is_some_and(|s| equivalent(&address, s))
                        || published_unix_path(&v)
                            .is_some_and(|path| unix_path(&address).as_ref() == Some(&path))
                });
            if matches_home
                && let Ok(token) = std::fs::read_to_string(home.join("local-credential"))
            {
                let token = token.trim();
                if token.len() == 43
                    && token
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                {
                    hello["auth"] = json!({"kind":"localCredential","token":token});
                }
            }
        }
        let failed = |error| ConnectFailure {
            error,
            retryable: !preferred_unix_connected,
        };
        if let Some(selected) = selection {
            selected.ensure_current().map_err(failed)?;
        }
        client.send(hello).await.map_err(failed)?;
        loop {
            let mut frame = match client.receive().await {
                Ok(frame) => frame,
                Err(error) => {
                    if let Some(selected) = selection
                        && matches!(error.code.as_str(), "AUTH_REQUIRED" | "AUTH_FAILED")
                    {
                        selected.ensure_current().map_err(failed)?;
                    }
                    return Err(failed(error));
                }
            };
            if frame["type"] == "status" && frame["payload"]["status"] == "server_info" {
                if let Some(selected) = selection {
                    selected.verify_server(&frame["payload"]).map_err(failed)?;
                }
                client.info = frame["payload"].take();
                return Ok(client);
            }
        }
    }

    async fn send(&mut self, value: Value) -> Result<(), CliError> {
        self.socket
            .send(Message::text(value.to_string()))
            .await
            .map_err(|error| websocket_error(error, connection_lost))
    }

    async fn receive(&mut self) -> Result<Value, CliError> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    let mut value: Value = serde_json::from_str(&text).map_err(|_| {
                        CliError::new("PROTOCOL_ERROR", "Invalid daemon JSON frame")
                    })?;
                    if value["type"] == "hello.rejected" {
                        return Err(match value["reason"].as_str() {
                            Some("password_required") => {
                                CliError::new("AUTH_REQUIRED", "Daemon authentication is required")
                            }
                            Some("incorrect_password") => {
                                CliError::new("AUTH_FAILED", "Daemon authentication failed")
                            }
                            _ => CliError::new(
                                "PROTOCOL_ERROR",
                                "Daemon rejected the protocol version",
                            ),
                        });
                    }
                    if value["type"] == "session" && value["message"].is_object() {
                        return Ok(value["message"].take());
                    }
                    if value["type"] == "pong" {
                        continue;
                    }
                    return Err(CliError::new("PROTOCOL_ERROR", "Unexpected daemon frame"));
                }
                Some(Ok(Message::Ping(data))) => self
                    .socket
                    .send(Message::Pong(data))
                    .await
                    .map_err(|error| websocket_error(error, connection_lost))?,
                Some(Ok(Message::Pong(_))) => {}
                Some(Err(error)) => return Err(websocket_error(error, connection_lost)),
                Some(Ok(Message::Close(_))) | None => return Err(connection_lost()),
                _ => return Err(CliError::new("PROTOCOL_ERROR", "Unexpected daemon frame")),
            }
        }
    }

    pub async fn request(
        &mut self,
        mut request: Value,
        deadline: Duration,
    ) -> Result<Value, CliError> {
        self.request_interrupted = false;
        self.counter += 1;
        let id = format!("cli-{}-{}", std::process::id(), self.counter);
        request["requestId"] = json!(id);
        // Validate official request contracts before writing; keep original JSON for extension preservation.
        serde_json::from_value::<paseo_protocol::ClientSessionMessage>(request.clone()).map_err(
            |_| {
                CliError::new(
                    "INVALID_REQUEST",
                    "Command produced an invalid protocol request",
                )
            },
        )?;
        let result = timeout(deadline, async {
            if let Err(error) = self.send(json!({"type":"session","message":request})).await {
                self.request_interrupted = error.code == "DAEMON_CONNECTION_LOST";
                return Err(error);
            }
            loop {
                let mut response = self.receive().await.inspect_err(|error| {
                    self.request_interrupted = error.code == "DAEMON_CONNECTION_LOST";
                })?;
                if response["payload"]["requestId"] == id {
                    let payload = response["payload"].take();
                    // A completed wait carries its outcome (including a provider
                    // error) as data. It is not an RPC admission failure.
                    if response["type"] == "rpc_error"
                        || (response["type"] != "wait_for_finish_response"
                            && payload["error"].is_string())
                        || payload["error"].is_object()
                        || payload["accepted"] == false
                    {
                        return Err(CliError::new(
                            payload["code"]
                                .as_str()
                                .or(payload["error"]["code"].as_str())
                                .unwrap_or("DAEMON_REQUEST_FAILED"),
                            payload["error"]
                                .as_str()
                                .or(payload["error"]["message"].as_str())
                                .unwrap_or("Daemon rejected the request"),
                        ));
                    }
                    return Ok(payload);
                }
                if self.retain_events
                    && (response["type"] == "agent_stream"
                        || response["type"]
                            .as_str()
                            .is_some_and(|s| s.starts_with("agent.timeline.")))
                {
                    if self.events.len() >= 1024 {
                        return Err(CliError::new(
                            "TIMELINE_GAP",
                            "Timeline event buffer exceeded; retry the command",
                        ));
                    }
                    self.events.push_back(response);
                }
            }
        })
        .await;
        result.map_err(|_| {
            self.request_interrupted = true;
            CliError::new(
                "DAEMON_REQUEST_TIMEOUT",
                "Daemon request timed out; mutation outcome may be unknown",
            )
        })?
    }

    pub async fn request_with_heartbeat(
        &mut self,
        request: Value,
        deadline: Duration,
        heartbeat: Duration,
        context: &str,
    ) -> Result<Value, CliError> {
        self.request_with_heartbeat_callback(request, deadline, heartbeat, || {
            use std::io::Write as _;
            let _ = writeln!(
                std::io::stderr().lock(),
                "paseo: still waiting ({context}, waitingPhase=wait_for_finish)"
            );
        })
        .await
    }

    async fn request_with_heartbeat_callback<F>(
        &mut self,
        request: Value,
        deadline: Duration,
        heartbeat: Duration,
        mut on_heartbeat: F,
    ) -> Result<Value, CliError>
    where
        F: FnMut(),
    {
        if heartbeat.is_zero() {
            return self.request(request, deadline).await;
        }
        let mut pending = Box::pin(self.request(request, deadline));
        let mut ticker =
            tokio::time::interval_at(tokio::time::Instant::now() + heartbeat, heartbeat);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                result = &mut pending => return result,
                _ = ticker.tick() => on_heartbeat(),
            }
        }
    }

    pub async fn event(&mut self) -> Result<Value, CliError> {
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        self.receive().await
    }
}
fn connect_timeout_error() -> CliError {
    CliError::new("CONNECT_TIMEOUT", "Daemon connection timed out")
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;

// After upgrade the peer may already have received a request. Preserve
// that distinction even if the transport never sent a WebSocket close.
fn websocket_error(error: WebSocketError, disconnected: fn() -> CliError) -> CliError {
    match error {
        WebSocketError::Io(_)
        | WebSocketError::ConnectionClosed
        | WebSocketError::AlreadyClosed
        | WebSocketError::Protocol(
            tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
            | tokio_tungstenite::tungstenite::error::ProtocolError::HandshakeIncomplete,
        ) => disconnected(),
        _ => CliError::new("PROTOCOL_ERROR", "Invalid daemon WebSocket response"),
    }
}

fn connection_lost() -> CliError {
    CliError::new(
        "DAEMON_CONNECTION_LOST",
        "Daemon connection closed; mutation outcome may be unknown",
    )
}

fn connection_error() -> CliError {
    CliError::new(
        "DAEMON_UNREACHABLE",
        "Cannot connect to the selected daemon",
    )
}
#[cfg(test)]
mod startup_tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::{net::TcpListener, time::sleep};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    async fn connect_after_startup(initial_listen: Option<String>) {
        let home = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let expected_error = if initial_listen.is_some() {
            "DAEMON_UNREACHABLE"
        } else {
            "DAEMON_NOT_RUNNING"
        };
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({"pid": std::process::id(), "listen": initial_listen}).to_string(),
        )
        .unwrap();
        let target = DaemonTarget::Local {
            home: home.path().to_owned(),
        };
        // A single connection attempt reproduces the former CLI behavior and the
        // incident's startup errors; the public connect path below must recover.
        let first_attempt = match Client::connect_inner(&target, home.path(), false, true).await {
            Ok(_) => panic!("single connection attempt unexpectedly succeeded"),
            Err(error) => error,
        };
        assert_eq!(first_attempt.error.code, expected_error);

        // The public retry path only waits on a null endpoint when the record
        // identifies a live local owner; keep the first probe above as a stale
        // PID-file case, then model the daemon's actual startup record here.
        let identity = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({
                "pid": identity.pid,
                "listen": initial_listen,
                "uid": identity.uid,
                "bootId": identity.boot_id,
                "processStartTicks": identity.start_ticks,
                "startedAt": "2026-01-01T00:00:00Z",
                "hostname": "test-host"
            })
            .to_string(),
        )
        .unwrap();

        let server = tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let _hello = socket.next().await.unwrap().unwrap();
            socket
                .send(Message::text(
                    json!({
                        "type": "session",
                        "message": {"type": "status", "payload": {"status": "server_info"}}
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
        });
        let publish = tokio::spawn({
            let path = home.path().join("paseo.pid");
            async move {
                sleep(Duration::from_millis(50)).await;
                let staged = path.with_extension("pid.next");
                tokio::fs::write(
                    &staged,
                    json!({"pid": std::process::id(), "listen": address.to_string()}).to_string(),
                )
                .await
                .unwrap();
                tokio::fs::rename(staged, path).await.unwrap();
            }
        });

        let result = Client::connect(&target, home.path()).await;
        publish.await.unwrap();
        if result.is_err() {
            server.abort();
        } else {
            server.await.unwrap();
        }
        let client = result.expect("local connection should wait for daemon readiness");
        assert_eq!(client.info["status"], "server_info");
    }

    #[tokio::test]
    async fn request_with_heartbeat_ticks_until_the_daemon_reply_arrives() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            let _hello = socket.next().await.unwrap().unwrap();
            socket
                .send(Message::text(
                    json!({
                        "type":"session",
                        "message":{"type":"status","payload":{"status":"server_info"}}
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
            let request = socket.next().await.unwrap().unwrap();
            let request: Value = serde_json::from_str(request.to_text().unwrap()).unwrap();
            let request_id = request["message"]["requestId"].clone();
            sleep(Duration::from_millis(40)).await;
            socket
                .send(Message::text(
                    json!({
                        "type":"session",
                        "message":{
                            "type":"wait_for_finish_response",
                            "payload":{"requestId":request_id,"status":"idle","final":null,"error":null,"lastMessage":null}
                        }
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
        });
        let home = tempfile::tempdir().unwrap();
        let target = DaemonTarget::Endpoint {
            address: address.to_string(),
        };
        let mut client = Client::connect(&target, home.path()).await.unwrap();
        let heartbeat_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = heartbeat_count.clone();
        let response = client
            .request_with_heartbeat_callback(
                json!({"type":"wait_for_finish_request","agentId":"worker-123","timeoutMs":1000}),
                Duration::from_secs(1),
                Duration::from_millis(5),
                move || {
                    observed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                },
            )
            .await
            .unwrap();
        assert_eq!(response["status"], "idle");
        assert!(heartbeat_count.load(std::sync::atomic::Ordering::Relaxed) >= 2);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn local_connect_waits_for_endpoint_published_during_startup() {
        connect_after_startup(None).await;
    }

    #[tokio::test]
    async fn local_connect_retries_after_a_server_stalls_during_initial_server_info() {
        let home = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let identity = paseo_daemon::lifecycle::pid::process_identity(std::process::id()).unwrap();
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({
                "pid": identity.pid,
                "listen": address.to_string(),
                "uid": identity.uid,
                "bootId": identity.boot_id,
                "processStartTicks": identity.start_ticks,
                "startedAt": "2026-01-01T00:00:00Z",
                "hostname": "test-host"
            })
            .to_string(),
        )
        .unwrap();
        let target = DaemonTarget::Local {
            home: home.path().to_owned(),
        };

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut first = accept_async(stream).await.unwrap();
            let _hello = first.next().await.unwrap().unwrap();
            // Keep the first socket open but never send server_info. A fresh
            // connection must succeed without weakening the overall deadline.
            let _stalled_socket = first;

            let (stream, _) = listener.accept().await.unwrap();
            let mut second = accept_async(stream).await.unwrap();
            let _hello = second.next().await.unwrap().unwrap();
            second
                .send(Message::text(
                    json!({
                        "type": "session",
                        "message": {"type": "status", "payload": {"status": "server_info"}}
                    })
                    .to_string(),
                ))
                .await
                .unwrap();
        });

        let result = Client::connect(&target, home.path()).await;
        if result.is_err() {
            server.abort();
        } else {
            server.await.unwrap();
        }
        let client = result.expect("local connect should retry after a stalled daemon response");
        assert_eq!(client.info["status"], "server_info");
    }
}
