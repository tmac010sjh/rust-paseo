//! One endpoint/nonce owner per relay data socket. No plaintext fallbacks.
use std::{io, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_protocol::frame_transport::Frame as AppFrame;
use paseo_relay::{
    Frame, FrameKind, KeyPair, SecurityMode, Transport, WireFrame, open_daemon_secure_channel,
};
use serde_json::json;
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
    transport::{
        LocalSession, LocalTransportConfig, SessionFrame, SessionOutput,
        framing::{self, Action, Framing},
    },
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
        // Each application envelope becomes a distinct authenticated record.
        let frame_bytes =
            paseo_relay::channel::max_secured_plaintext_byte_length(self.max_wire_bytes as u64)
                as usize;
        let mut framing = Framing::new(hello.frame_options, maximum, frame_bytes);
        let (requests, inbound) = mpsc::channel(self.config.channel_capacity.get());
        let (binary, binary_inbound) = mpsc::channel(self.config.channel_capacity.get());
        let (outbound, mut responses) = SessionOutput::channel(self.config.channel_capacity.get());
        let (revocation, mut revoked) = tokio::sync::watch::channel(None);
        let mut overloaded = responses.overload_signal();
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
        'connection: loop {
            let reason = *revoked.borrow_and_update();
            if let Some(reason) = reason {
                let _ = channel.close(4401, reason).await;
                return;
            }
            tokio::select! {
                biased;
                changed = revoked.changed() => if changed.is_err() { break; },
                true = crate::transport::overload_latched(&mut overloaded) => {
                    let _ = channel
                        .close(
                            crate::transport::OVERLOAD_CLOSE_CODE,
                            crate::transport::OVERLOAD_CLOSE_REASON,
                        )
                        .await;
                    return;
                }
                _ = requests.closed() => break,
                response = responses.recv() => {
                    let Some(response) = response else { break; };
                    // Keep the pre-allocation ciphertext guard for plain streams.
                    if let SessionFrame::Stream(stream) = &response && !framing.can_reduce_wire_size() {
                        let Some(size) = stream.capsule.encoded_len(&stream.subscription) else { break; };
                        if channel.endpoint().outbound_wire_byte_length_for(FrameKind::Text, size) > self.max_wire_bytes as u64 { break; }
                    }
                    let Ok(frames) = framing.encode(response).await else { break; };
                    for frame in frames {
                        if revoked.has_changed().unwrap_or(true) || requests.is_closed() || *overloaded.borrow() { break; }
                        let kind = match frame {
                            AppFrame::Text(_) => FrameKind::Text,
                            AppFrame::Binary(_) => FrameKind::Binary,
                        };
                        if channel.endpoint().outbound_wire_byte_length_for(kind, frame.as_bytes().len()) > self.max_wire_bytes as u64 {
                            break 'connection;
                        }
                        let send = async {
                            match frame {
                                AppFrame::Text(text) => channel.send_text(&text).await,
                                AppFrame::Binary(bytes) => channel.send(&Frame::binary(bytes)).await,
                            }
                        };
                        let sent = tokio::select! {
                            biased;
                            true = crate::transport::overload_latched(&mut overloaded) => None,
                            sent = send => Some(sent),
                        };
                        match sent {
                            None => {
                                let _ = channel
                                    .close(
                                        crate::transport::OVERLOAD_CLOSE_CODE,
                                        crate::transport::OVERLOAD_CLOSE_REASON,
                                    )
                                    .await;
                                return;
                            }
                            Some(Ok(_)) => {}
                            Some(Err(_)) => break 'connection,
                        }
                    }
                }
                frame = channel.receive() => {
                    let Ok(Some(frame)) = frame else { break; };
                    let frame = match frame.kind {
                        FrameKind::Text => {
                            let Ok(text) = String::from_utf8(frame.data) else { break; };
                            AppFrame::Text(text)
                        }
                        FrameKind::Binary => AppFrame::Binary(frame.data),
                    };
                    let frame = match framing.receive(frame).await {
                        Ok(Some(frame)) => frame,
                        Ok(None) => continue,
                        Err(_) => {
                            let _ = channel.close(1002, "Invalid frame transport").await;
                            return;
                        }
                    };
                    if revoked.has_changed().unwrap_or(true) { continue; }
                    match framing::deliver(frame, &requests, &binary, Some(&self.ingress)) {
                        Action::Delivered => {}
                        Action::Pong => if channel.send_text("{\"type\":\"pong\"}").await.is_err() { break; },
                        Action::Close => break,
                    }
                }
            }
        }
        let _ = channel.close(1000, "session closed").await;
    }
}

#[cfg(test)]
#[path = "wire_boundary_tests.rs"]
mod wire_boundary_tests;
