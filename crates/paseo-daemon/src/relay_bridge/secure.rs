//! One endpoint/nonce owner per relay data socket. No plaintext fallbacks.
use std::{io, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_relay::{
    Frame, FrameKind, KeyPair, SecurityMode, Transport, WireFrame, open_daemon_secure_channel,
};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        Message,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

use super::{RelayDataHandler, RelaySessionContext, RelayWebSocket, ingress::RequestIngress};
use crate::{
    auth::{SessionAdmission, authenticate_relay_hello},
    transport::{LocalSession, LocalTransportConfig, SessionFrame, SessionOutput},
};

/// Message-preserving adapter with bounded writes and physical frame sizes.
/// The WebSocket must also have its read frame/message limits set by the dialer.
pub struct WebSocketTransport<S> {
    socket: WebSocketStream<S>,
    max_wire_bytes: usize,
    write_timeout: Duration,
}

fn io_error() -> paseo_relay::Error {
    io::Error::other("relay websocket I/O failed").into()
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> WebSocketTransport<S> {
    pub fn new(socket: WebSocketStream<S>, max_wire_bytes: usize, write_timeout: Duration) -> Self {
        Self {
            socket,
            max_wire_bytes,
            write_timeout,
        }
    }

    async fn send_message(&mut self, message: Message) -> paseo_relay::Result<()> {
        timeout(self.write_timeout, self.socket.send(message))
            .await
            .map_err(|_| io_error())?
            .map_err(|_| io_error())
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> Transport for WebSocketTransport<S> {
    async fn send(&mut self, message: WireFrame) -> paseo_relay::Result<()> {
        if message.byte_length() > self.max_wire_bytes {
            return Err(io_error());
        }
        self.send_message(match message {
            WireFrame::Text(text) => Message::text(text),
            WireFrame::Binary(bytes) => Message::Binary(bytes.into()),
        })
        .await
    }

    async fn receive(&mut self) -> paseo_relay::Result<Option<WireFrame>> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) if text.len() <= self.max_wire_bytes => {
                    return Ok(Some(WireFrame::Text(text.to_string())));
                }
                Some(Ok(Message::Binary(bytes))) if bytes.len() <= self.max_wire_bytes => {
                    return Ok(Some(WireFrame::Binary(bytes.to_vec())));
                }
                Some(Ok(Message::Ping(bytes))) => self.send_message(Message::Pong(bytes)).await?,
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None => return Ok(None),
                _ => return Err(io_error()),
            }
        }
    }

    async fn close(&mut self, code: u16, _reason: &str) -> paseo_relay::Result<()> {
        // Keep peer-provided contents and cryptographic diagnostics off the wire.
        self.send_message(Message::Close(Some(CloseFrame {
            code: CloseCode::from(code),
            reason: "relay session closed".into(),
        })))
        .await
    }
}

pub(crate) struct SecureRelayHandler {
    pub keypair: Arc<KeyPair>,
    pub admission: Arc<SessionAdmission>,
    pub config: LocalTransportConfig,
    pub max_wire_bytes: usize,
    pub sessions: mpsc::Sender<LocalSession>,
    pub ingress: RequestIngress,
}

impl RelayDataHandler for SecureRelayHandler {
    async fn serve(&self, context: RelaySessionContext, socket: RelayWebSocket) {
        let minimum = if context.require_protected_security {
            SecurityMode::Protected
        } else {
            SecurityMode::Legacy
        };
        let transport = WebSocketTransport::new(socket, self.max_wire_bytes, context.write_timeout);
        let Ok(Ok(mut channel)) = timeout(
            context.handshake_timeout,
            open_daemon_secure_channel(transport, &self.keypair, minimum),
        )
        .await
        else {
            return;
        };
        let maximum = self.config.message_bytes.get();
        // Keep receive, budget wait and bcrypt inside one hello deadline, just
        // like local ingress. Timed-out blocking checks keep their policy permit
        // until completion, rather than allowing reconnects to multiply CPU work.
        let hello = timeout(self.config.handshake_timeout, async {
            let mut changes = self.admission.password_store().map(|store| store.changes());
            let authentication = async {
                let frame = channel.receive().await.ok().flatten().ok_or(None)?;
                if frame.kind != FrameKind::Text || frame.data.len() > maximum {
                    return Err(None);
                }
                authenticate_relay_hello(&frame.data, &self.admission, self.config.protocol_version)
                    .await
            };
            tokio::select! {
                biased;
                reason = crate::auth::wait_for_password_rotation(&mut changes) => {
                    let _ = channel.close(4401, reason).await;
                    Err(None)
                }
                result = authentication => result,
            }
        })
        .await;
        let Ok(hello) = hello else {
            return;
        };
        let hello = match hello {
            Ok(hello) => hello,
            Err(rejection) => {
                if let Some(rejection) = rejection {
                    let rejected = json!({"type":"hello.rejected","reason":rejection.reason(),"accepts":self.admission.accepts()});
                    let _ = channel.send(&Frame::text(rejected.to_string())).await;
                }
                let _ = channel.close(1008, "hello rejected").await;
                return;
            }
        };
        let (requests, inbound) = mpsc::channel(self.config.channel_capacity.get());
        let (binary, binary_inbound) = mpsc::channel(self.config.channel_capacity.get());
        let (outbound, mut responses) = SessionOutput::channel(self.config.channel_capacity.get());
        let (revocation, mut revoked) = tokio::sync::watch::channel(None);
        if self
            .sessions
            .try_send(LocalSession {
                peer: crate::connected_clients::PeerIdentity {
                    transport: "relay",
                    ip: None,
                    user_agent: None,
                },
                hello,
                inbound,
                binary_inbound,
                outbound,
                password_store: self.admission.password_store().cloned(),
                revocation,
            })
            .is_err()
        {
            let _ = channel.close(1013, "admission full").await;
            return;
        }
        loop {
            let reason = *revoked.borrow_and_update();
            if let Some(reason) = reason {
                let _ = channel.close(4401, reason).await;
                return;
            }
            tokio::select! {
                biased;
                changed = revoked.changed() => if changed.is_err() { break; },
                _ = requests.closed() => break,
                response = responses.recv() => {
                    let Some(response) = response else { break; };
                    let frame = match response {
                        SessionFrame::Json(message) => {
                            let value = json!({"type":"session","message":message});
                            let Ok(size) = crate::timeline::encoded_size(&value, maximum) else { break; };
                            let mut bytes = Vec::with_capacity(size);
                            if serde_json::to_writer(&mut bytes, &value).is_err() { break; }
                            Frame { kind: FrameKind::Text, data: bytes }
                        }
                        SessionFrame::Stream(stream) => {
                            let Some(size) = stream.capsule.encoded_len(&stream.subscription) else { break; };
                            // Keep mode, opcode and base64 expansion identical to
                            // the old budget, but reject before allocating a body.
                            if size > maximum || channel.endpoint().outbound_wire_byte_length_for(FrameKind::Text, size) > self.max_wire_bytes as u64 { break; }
                            let Some(text) = stream.render(maximum) else { break; };
                            if channel.send_text(&text).await.is_err() { break; }
                            continue;
                        }
                        SessionFrame::Binary(bytes) => Frame::binary(bytes),
                    };
                    if frame.data.len() > maximum || channel.outbound_wire_byte_length(&frame) > self.max_wire_bytes as u64 {
                        break;
                    }
                    if channel.send(&frame).await.is_err() { break; }
                }
                frame = channel.receive() => {
                    let Ok(Some(frame)) = frame else { break; };
                    if frame.data.len() > maximum { break; }
                    match frame.kind {
                        FrameKind::Text => {
                            let Ok(mut value) = serde_json::from_slice::<Value>(&frame.data) else { break; };
                            match value["type"].as_str() {
                                Some("ping") => {
                                    if channel.send(&Frame::text("{\"type\":\"pong\"}")).await.is_err() { break; }
                                }
                                Some("session") if value.get("message").is_some_and(Value::is_object) => {
                                    let message = value.get_mut("message").expect("checked above").take();
                                    if !self.ingress.deliver(&requests, message) { break; }
                                }
                                _ => break,
                            }
                        }
                        FrameKind::Binary => if binary.try_send(frame.data).is_err() { break; },
                    }
                }
            }
        }
        let _ = channel.close(1000, "session closed").await;
    }
}
