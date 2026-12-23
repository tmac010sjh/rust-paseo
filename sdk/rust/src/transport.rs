use crate::{Error, Event, Result, directory::Watch, protocol, wire};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{
    WebSocketStream, client_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use uuid::Uuid;

pub(crate) type Socket = WebSocketStream<TcpStream>;

/// A numeric loopback endpoint. No credential or address discovery is performed.
pub struct Config {
    address: SocketAddr,
    client_id: String,
    auth: Option<Value>,
    /// Includes WebSocket upgrade, server_info and any managed subscription ACK.
    pub connect_timeout: Duration,
    /// Tokio broadcast capacity (rounded up to the next power of two).
    pub event_capacity: usize,
    /// Maximum unanswered RPCs and capacity of the bounded submission queue.
    pub max_in_flight: usize,
}

impl Config {
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            client_id: format!("rust-sdk-{}", Uuid::new_v4()),
            auth: None,
            connect_timeout: Duration::from_secs(10),
            event_capacity: 128,
            max_in_flight: 128,
        }
    }

    pub fn with_local_credential(mut self, token: &str) -> Self {
        self.auth = Some(json!({"kind":"localCredential","token":token}));
        self
    }

    pub fn with_password(mut self, password: &str) -> Self {
        self.auth = Some(json!({"kind":"password","password":password}));
        self
    }

    fn hello(&self) -> Result<String> {
        if !self.address.ip().is_loopback()
            || self.address.port() == 0
            || self.connect_timeout.is_zero()
            || !(1..=65536).contains(&self.event_capacity)
            || !(1..=65536).contains(&self.max_in_flight)
        {
            return Err(Error::Config);
        }
        let mut hello = json!({"type":"hello","clientId":self.client_id,"clientType":"cli","protocolVersion":1,
            "capabilities":{"owned_subscriptions":true,"selective_agent_timeline":true,"hello_rejection":true,"evolvable_hello_rejection":true}});
        if let Some(auth) = &self.auth {
            hello["auth"] = auth.clone();
        }
        let text = hello.to_string();
        protocol::decode_client(text.as_bytes()).map_err(|_| Error::Config)?;
        Ok(text)
    }
}

pub(crate) struct Session {
    pub socket: Socket,
    pub info: Arc<Value>,
    pub initial: Vec<Event>,
}

pub(crate) async fn dial(
    config: &Config,
    watch: Option<&mut Watch>,
    previous_id: Option<&str>,
) -> Result<Session> {
    let hello = config.hello()?;
    timeout(config.connect_timeout, async {
        // Use the already-connected socket; never follow an upgrade redirect.
        let tcp = TcpStream::connect(config.address)
            .await
            .map_err(|_| Error::Disconnected)?;
        tcp.set_nodelay(true).map_err(|_| Error::Disconnected)?;
        let ws_config = WebSocketConfig::default()
            .read_buffer_size(4096)
            .write_buffer_size(4096)
            .max_frame_size(Some(16 << 20))
            .max_message_size(Some(16 << 20));
        let (mut socket, _) =
            client_async_with_config(format!("ws://{}/ws", config.address), tcp, Some(ws_config))
                .await
                .map_err(|_| Error::Disconnected)?;
        socket
            .send(Message::text(hello))
            .await
            .map_err(|_| Error::Disconnected)?;
        let mut status = receive(&mut socket).await?;
        let info = status["payload"].take();
        if status["type"] != "status"
            || info["status"] != "server_info"
            || info["protocolVersion"] != 1
        {
            return Err(Error::Protocol);
        }
        let id = info["serverId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(Error::Protocol)?;
        if previous_id.is_some_and(|previous| previous != id) {
            return Err(Error::IdentityChanged);
        }
        let mut initial = vec![];
        if let Some(watch) = watch {
            let features = &info["features"];
            let request = watch.request(features)?;
            socket
                .send(Message::text(request.frame))
                .await
                .map_err(|_| Error::Disconnected)?;
            let mut prelude = Vec::new();
            loop {
                let message = receive(&mut socket).await?;
                if wire::is_reply(&message) {
                    if message["payload"]["requestId"] != request.id {
                        continue;
                    }
                    let payload = wire::reply(message, &request.expected)?;
                    initial = watch.bind(features, payload)?;
                    break;
                }
                if prelude.len() >= config.event_capacity {
                    return Err(Error::Busy);
                }
                prelude.push(message);
            }
            // The ACK supplies both the new subscription ID and the baseline.
            // Apply racing pushes only after it, using the live sequencing rules.
            for message in prelude {
                watch.route(message, |event| initial.push(event));
            }
        }
        Ok(Session {
            socket,
            info: info.into(),
            initial,
        })
    })
    .await
    .map_err(|_| Error::Timeout)?
}

pub(crate) async fn receive(socket: &mut Socket) -> Result<Value> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(text))) => {
                match protocol::decode_daemon(text.as_bytes()).map_err(|_| Error::Protocol)? {
                    protocol::DaemonMessage::HelloRejected(_) => return Err(Error::Rejected),
                    protocol::DaemonMessage::Pong(_) => continue,
                    protocol::DaemonMessage::Session(frame) => {
                        return serde_json::to_value(frame.message).map_err(|_| Error::Protocol);
                    }
                }
            }
            // Tungstenite queues the matching pong and flushes it on the next poll.
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return Err(Error::Disconnected),
            _ => return Err(Error::Protocol),
        }
    }
}
