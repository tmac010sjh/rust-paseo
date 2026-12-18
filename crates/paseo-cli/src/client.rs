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
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}
type Socket = WebSocketStream<Box<dyn Io>>;
pub const RPC_TIMEOUT: Duration = Duration::from_secs(30);

pub struct Client {
    socket: Socket,
    pub info: Value,
    counter: u64,
    events: VecDeque<Value>,
    pub retain_events: bool,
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

fn endpoint(target: &DaemonTarget) -> Result<String, CliError> {
    match target {
        DaemonTarget::Endpoint { address } => Ok(address.clone()),
        DaemonTarget::Local { home } => read_instance(home)?
            .and_then(|v| v["listen"].as_str().map(str::to_owned))
            .ok_or_else(|| {
                CliError::new(
                    "DAEMON_NOT_RUNNING",
                    "Daemon has no published endpoint; start it with daemon start --home",
                )
            }),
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

    pub(crate) async fn connect_with_preference(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
    ) -> Result<Self, CliError> {
        let mut last_startup_error = None;
        match timeout(Duration::from_secs(5), async {
            loop {
                match Self::connect_inner(target, auth_home, prefer_local).await {
                    Ok(client) => return Ok(client),
                    Err(error)
                        if matches!(target, DaemonTarget::Local { .. })
                            && matches!(
                                error.code.as_str(),
                                "DAEMON_NOT_RUNNING"
                                    | "DAEMON_UNREACHABLE"
                                    | "DAEMON_CONNECTION_LOST"
                            ) =>
                    {
                        // A restarted daemon may briefly have no published endpoint,
                        // or still be replacing the listener behind its PID record.
                        last_startup_error = Some(error);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    Err(error) => return Err(error),
                }
            }
        })
        .await
        {
            Ok(result) => result,
            Err(_) => Err(last_startup_error.unwrap_or_else(|| {
                CliError::new("CONNECT_TIMEOUT", "Daemon connection timed out")
            })),
        }
    }

    async fn connect_inner(
        target: &DaemonTarget,
        auth_home: &Path,
        prefer_local: bool,
    ) -> Result<Self, CliError> {
        let address = endpoint(target)?;
        let (url, stream): (String, Box<dyn Io>) = if let Some(path) = unix_path(&address) {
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
                ));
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
            let tcp = TcpStream::connect((host, port))
                .await
                .map_err(|_| connection_error())?;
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
            .map_err(|_| connection_error())?;
        let mut client = Self {
            socket,
            info: Value::Null,
            counter: 0,
            events: VecDeque::new(),
            retain_events: false,
        };
        let mut hello = json!({"type":"hello","clientId":format!("rust-cli-{}",std::process::id()),"clientType":"cli","protocolVersion":1,
            "capabilities":{"selective_agent_timeline":true,"owned_subscriptions":true}});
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
        client.send(hello).await?;
        loop {
            let frame = client.receive().await?;
            if frame["type"] == "status" && frame["payload"]["status"] == "server_info" {
                client.info = frame["payload"].clone();
                return Ok(client);
            }
        }
    }

    async fn send(&mut self, value: Value) -> Result<(), CliError> {
        self.socket
            .send(Message::text(value.to_string()))
            .await
            .map_err(|_| connection_error())
    }

    async fn receive(&mut self) -> Result<Value, CliError> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    let value: Value = serde_json::from_str(&text).map_err(|_| {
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
                        return Ok(value["message"].clone());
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
                    .map_err(|_| connection_error())?,
                Some(Ok(Message::Pong(_))) => {}
                _ => {
                    return Err(CliError::new(
                        "DAEMON_CONNECTION_LOST",
                        "Daemon connection closed; mutation outcome may be unknown",
                    ));
                }
            }
        }
    }

    pub async fn request(
        &mut self,
        mut request: Value,
        deadline: Duration,
    ) -> Result<Value, CliError> {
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
            self.send(json!({"type":"session","message":request}))
                .await?;
            loop {
                let response = self.receive().await?;
                if response["payload"]["requestId"] == id {
                    let payload = response["payload"].clone();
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
            CliError::new(
                "DAEMON_REQUEST_TIMEOUT",
                "Daemon request timed out; mutation outcome may be unknown",
            )
        })?
    }

    pub async fn event(&mut self) -> Result<Value, CliError> {
        if let Some(event) = self.events.pop_front() {
            return Ok(event);
        }
        self.receive().await
    }
}
fn connection_error() -> CliError {
    CliError::new(
        "DAEMON_UNREACHABLE",
        "Cannot connect to the selected daemon",
    )
}

#[cfg(test)]
mod tests {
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
        let first_attempt = match Client::connect_inner(&target, home.path(), false).await {
            Ok(_) => panic!("single connection attempt unexpectedly succeeded"),
            Err(error) => error,
        };
        assert_eq!(first_attempt.code, expected_error);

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
    async fn local_connect_waits_for_endpoint_published_during_startup() {
        connect_after_startup(None).await;
    }

    #[tokio::test]
    async fn local_connect_retries_an_unreachable_endpoint_during_restart() {
        connect_after_startup(Some("127.0.0.1:0".to_owned())).await;
    }
}
