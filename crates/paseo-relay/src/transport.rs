//! Tokio transport adapters for the endpoint state machine.
//!
//! A Transport must preserve WebSocket message boundaries and opcode, provide
//! ordered writes, and implement cancellation-safe receive (like mpsc or a WS
//! stream). Apply deployment-specific frame-size limits at the physical adapter.
use std::{future::Future, time::Duration};

use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::{
    Error, Result,
    channel::{
        ChannelEvent, ClientHandshake, EncryptedChannel, PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE,
        SecurityMode, WireFrame, accept_daemon_hello,
    },
    crypto::{KeyPair, import_public_key},
    protected_records::Frame,
};

pub trait Transport: Send {
    fn send(&mut self, message: WireFrame) -> impl Future<Output = Result<()>> + Send;
    fn receive(&mut self) -> impl Future<Output = Result<Option<WireFrame>>> + Send;
    fn close(&mut self, code: u16, reason: &str) -> impl Future<Output = Result<()>> + Send;
}

/// Owns one transport and one endpoint, so send/receive cannot reuse nonces.
/// Adapters that need separate tasks can drive this from a single Tokio select
/// loop with a bounded outbound mpsc queue; no global synchronization is needed.
pub struct SecureChannel<T: Transport> {
    transport: T,
    endpoint: EncryptedChannel,
}
// Cancellation after nonce reservation must poison the endpoint; otherwise the
// next send could silently skip an undelivered transport counter.
struct PendingSend<'a> {
    endpoint: &'a mut EncryptedChannel,
    completed: bool,
}
impl Drop for PendingSend<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.endpoint.close(1011, "transport send cancelled");
        }
    }
}

impl<T: Transport> SecureChannel<T> {
    pub fn from_parts(transport: T, endpoint: EncryptedChannel) -> Self {
        Self {
            transport,
            endpoint,
        }
    }

    pub fn is_open(&self) -> bool {
        self.endpoint.is_open()
    }
    pub fn security_mode(&self) -> SecurityMode {
        self.endpoint.security_mode()
    }
    pub fn outbound_wire_byte_length(&self, frame: &Frame) -> u64 {
        self.endpoint.outbound_wire_byte_length(frame)
    }
    pub fn endpoint(&self) -> &EncryptedChannel {
        &self.endpoint
    }
    pub async fn send(&mut self, frame: &Frame) -> Result<()> {
        let wire = self.endpoint.encode(frame);
        self.send_encoded(wire).await
    }
    /// Send a typed UTF-8 plaintext without revalidating or copying it into a Frame.
    pub async fn send_text(&mut self, text: &str) -> Result<()> {
        let wire = self.endpoint.encode_text(text);
        self.send_encoded(wire).await
    }
    async fn send_encoded(&mut self, wire: Result<WireFrame>) -> Result<()> {
        let wire = match wire {
            Ok(wire) => wire,
            Err(error) => {
                self.propagate_close().await;
                return Err(error);
            }
        };
        let sent = {
            let mut pending = PendingSend {
                endpoint: &mut self.endpoint,
                completed: false,
            };
            let sent = self.transport.send(wire).await;
            pending.completed = true;
            sent
        };
        if let Err(error) = sent {
            self.endpoint.close(1011, "transport send failed");
            self.propagate_close().await;
            return Err(error);
        }
        Ok(())
    }
    /// Returns only complete authenticated application frames, answering retries
    /// internally. EOF closes and clears the endpoint; errors never return data.
    pub async fn receive(&mut self) -> Result<Option<Frame>> {
        if !self.endpoint.is_open() {
            self.propagate_close().await;
            return Err(Error::Closed);
        }
        loop {
            let wire = match self.transport.receive().await {
                Ok(Some(wire)) => wire,
                Ok(None) => {
                    self.endpoint.close(1006, "transport closed");
                    return Ok(None);
                }
                Err(error) => {
                    self.endpoint.close(1011, "transport receive failed");
                    self.propagate_close().await;
                    return Err(error);
                }
            };
            match self.endpoint.receive(&wire) {
                Ok(ChannelEvent::Frame(frame)) => return Ok(Some(frame)),
                Ok(ChannelEvent::Ignored) => {}
                Ok(ChannelEvent::Reply(reply)) => {
                    if let Err(error) = self.transport.send(reply).await {
                        self.endpoint.close(1011, "transport send failed");
                        self.propagate_close().await;
                        return Err(error);
                    }
                }
                Err(error) => {
                    self.propagate_close().await;
                    return Err(error);
                }
            }
        }
    }
    pub async fn close(&mut self, code: u16, reason: &str) -> Result<()> {
        self.endpoint.close(code, reason);
        self.transport.close(code, reason).await
    }
    async fn propagate_close(&mut self) {
        if let Some(close) = self.endpoint.close_info() {
            if close.code == 1006 {
                return;
            } // an abnormal EOF is never sent on the wire
            let _ = self.transport.close(close.code, &close.reason).await;
        }
    }
}

/// Sends a protected hello immediately and repeats that exact text every second
/// until ready. Unrelated traffic is ignored. To impose a handshake deadline,
/// wrap this future with tokio::time::timeout; dropping it also drops the keys.
pub async fn open_client_secure_channel<T: Transport>(
    mut transport: T,
    daemon_public_key_b64: &str,
    minimum_mode: SecurityMode,
) -> Result<SecureChannel<T>> {
    let public = import_public_key(daemon_public_key_b64)?;
    let mut handshake = ClientHandshake::new(public, minimum_mode)?;
    transport.send(handshake.hello().clone()).await?;
    let mut retry = interval_at(
        Instant::now() + Duration::from_secs(1),
        Duration::from_secs(1),
    );
    retry.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let wire = tokio::select! {
            message = transport.receive() => message?.ok_or(Error::TransportClosed)?,
            _ = retry.tick() => {
                transport.send(handshake.hello().clone()).await?;
                continue;
            }
        };
        match handshake.receive_ready(&wire) {
            Ok(Some(endpoint)) => {
                return Ok(SecureChannel {
                    transport,
                    endpoint,
                });
            }
            Ok(None) => {}
            Err(error) => {
                let _ = transport
                    .close(PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE, &error.to_string())
                    .await;
                return Err(error);
            }
        }
    }
}

/// Pull-based I/O leaves early records in the transport queue until ready has
/// been sent. There is no callback replacement race and no unbounded app queue.
pub async fn open_daemon_secure_channel<T: Transport>(
    mut transport: T,
    keypair: &KeyPair,
    minimum_mode: SecurityMode,
) -> Result<SecureChannel<T>> {
    let hello = transport.receive().await?.ok_or(Error::TransportClosed)?;
    let (endpoint, ready) = match accept_daemon_hello(keypair, minimum_mode, &hello) {
        Ok(accepted) => accepted,
        Err(error) => {
            let code = if let Error::Rejected { code, .. } = &error {
                *code
            } else {
                1011
            };
            let _ = transport.close(code, &error.to_string()).await;
            return Err(error);
        }
    };
    transport.send(ready).await?;
    Ok(SecureChannel {
        transport,
        endpoint,
    })
}
