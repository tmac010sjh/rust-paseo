//! Wire-compatible secure endpoint state, independent of the physical transport.
use serde_json::{Value, json};
use subtle::ConstantTimeEq;

use crate::{
    Error, Result, base64,
    crypto::{self, KeyPair, SharedKey},
    noise::{HandshakeState, TransportKeys},
    protected_records::{self, Frame, FrameKind},
};

pub const NOISE_PROLOGUE: &[u8] = b"paseo-relay-e2ee/1";
pub const PROTECTED_MODE_REQUIRED_CLOSE_CODE: u16 = 1008;
pub const PROTECTED_MODE_REQUIRED_CLOSE_REASON: &str = "protected endpoint security required";
pub const PROTECTED_HANDSHAKE_FAILED_CLOSE_CODE: u16 = 4002;
pub const PROTECTED_RECORD_FAILED_CLOSE_CODE: u16 = 4003;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SecurityMode {
    #[default]
    Legacy,
    Protected,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WireFrame {
    Text(String),
    Binary(Vec<u8>),
}
impl WireFrame {
    pub fn byte_length(&self) -> usize {
        match self {
            Self::Text(t) => t.len(),
            Self::Binary(b) => b.len(),
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CloseInfo {
    pub code: u16,
    pub reason: String,
}
#[derive(Debug, Eq, PartialEq)]
pub enum ChannelEvent {
    Frame(Frame),
    Reply(WireFrame),
    Ignored,
}

#[derive(Clone, Copy)]
enum Role {
    Client,
    Daemon,
}
enum Protection {
    Protected(TransportKeys),
    Legacy(SharedKey),
}
enum Retry {
    Protected { hello: String, ready: String },
    Legacy { keypair: KeyPair, ready: String },
}

/// An opened endpoint. Mutable methods serialize nonce use per connection.
/// Any receive failure permanently closes this endpoint and clears its keys.
pub struct EncryptedChannel {
    protection: Protection,
    binary_ciphertext: bool,
    role: Role,
    retry: Option<Retry>,
    closed: Option<CloseInfo>,
}

impl EncryptedChannel {
    fn new(
        protection: Protection,
        binary_ciphertext: bool,
        role: Role,
        retry: Option<Retry>,
    ) -> Self {
        Self {
            protection,
            binary_ciphertext,
            role,
            retry,
            closed: None,
        }
    }
    pub fn is_open(&self) -> bool {
        self.closed.is_none()
    }
    pub fn security_mode(&self) -> SecurityMode {
        match self.protection {
            Protection::Protected(_) => SecurityMode::Protected,
            Protection::Legacy(_) => SecurityMode::Legacy,
        }
    }
    pub fn binary_ciphertext(&self) -> bool {
        self.binary_ciphertext
    }
    pub fn close_info(&self) -> Option<&CloseInfo> {
        self.closed.as_ref()
    }
    pub fn close(&mut self, code: u16, reason: impl Into<String>) {
        if self.closed.is_some() {
            return;
        }
        match &mut self.protection {
            Protection::Protected(keys) => {
                keys.send.clear();
                keys.receive.clear();
            }
            Protection::Legacy(shared) => shared.clear(),
        }
        self.retry = None;
        self.closed = Some(CloseInfo {
            code,
            reason: reason.into(),
        });
    }
    fn failure_code(&self) -> u16 {
        match (&self.protection, self.role) {
            (Protection::Protected(_), Role::Client) => PROTECTED_RECORD_FAILED_CLOSE_CODE,
            _ => 1011,
        }
    }
    pub fn outbound_wire_byte_length(&self, frame: &Frame) -> u64 {
        self.outbound_wire_byte_length_for(frame.kind, frame.data.len())
    }
    /// Apply the exact existing mode/opcode budget before materializing plaintext.
    pub fn outbound_wire_byte_length_for(&self, kind: FrameKind, plain_bytes: usize) -> u64 {
        let plain = plain_bytes as u64;
        let encrypted = match self.protection {
            Protection::Protected(_) => protected_records::protected_record_byte_length(plain),
            Protection::Legacy(_) => plain.saturating_add(40),
        };
        if self.uses_binary_wire(kind) {
            encrypted
        } else {
            base64_byte_length(encrypted)
        }
    }
    // v0.21 sends every protected record as binary when negotiated. Legacy
    // ciphertext has no authenticated kind header, so text must stay Base64.
    fn uses_binary_wire(&self, kind: FrameKind) -> bool {
        self.binary_ciphertext
            && (matches!(self.protection, Protection::Protected(_)) || kind == FrameKind::Binary)
    }
    pub fn encode(&mut self, frame: &Frame) -> Result<WireFrame> {
        if !self.is_open() {
            return Err(Error::Closed);
        }
        let result = self.encode_inner(frame);
        if let Err(error) = &result {
            self.close(self.failure_code(), error.to_string());
        }
        result
    }
    /// A typed string carries Rust's UTF-8 invariant; skip rescanning its body.
    pub fn encode_text(&mut self, text: &str) -> Result<WireFrame> {
        if !self.is_open() {
            return Err(Error::Closed);
        }
        let result = self.encode_validated(FrameKind::Text, text.as_bytes());
        if let Err(error) = &result {
            self.close(self.failure_code(), error.to_string());
        }
        result
    }
    fn encode_inner(&mut self, frame: &Frame) -> Result<WireFrame> {
        if frame.kind == FrameKind::Text {
            frame.as_text()?;
        }
        self.encode_validated(frame.kind, &frame.data)
    }
    fn encode_validated(&mut self, kind: FrameKind, data: &[u8]) -> Result<WireFrame> {
        let encrypted = match &mut self.protection {
            Protection::Protected(keys) => {
                protected_records::encode_protected_record(kind, data, &mut keys.send)?
            }
            Protection::Legacy(shared) => crypto::encrypt(shared, data)?,
        };
        Ok(if self.uses_binary_wire(kind) {
            WireFrame::Binary(encrypted)
        } else {
            WireFrame::Text(base64::encode(&encrypted))
        })
    }
    pub fn receive(&mut self, wire: &WireFrame) -> Result<ChannelEvent> {
        if !self.is_open() {
            return Err(Error::Closed);
        }
        let result = self.receive_inner(wire);
        if let Err(error) = &result {
            self.close(self.failure_code(), error.to_string());
        }
        result
    }
    fn receive_inner(&mut self, wire: &WireFrame) -> Result<ChannelEvent> {
        if let WireFrame::Text(text) = wire
            && text.trim_start().starts_with('{')
        {
            let value: Value = serde_json::from_str(text)
                .map_err(|_| Error::Protocol("Received plaintext frame on encrypted channel"))?;
            match value.get("type").and_then(Value::as_str) {
                Some("e2ee_ready") => return Ok(ChannelEvent::Ignored),
                Some("e2ee_hello") => return self.handle_rehello(text, &value),
                _ => {
                    return Err(Error::Protocol(
                        "Received plaintext frame on encrypted channel",
                    ));
                }
            }
        }
        let record: std::borrow::Cow<'_, [u8]> = match wire {
            WireFrame::Text(text) => base64::decode(text)?.into(),
            WireFrame::Binary(bytes) => {
                // Old adapters sometimes lost the opcode. Only legacy without
                // negotiation retains the former base64-first interpretation.
                if matches!(self.protection, Protection::Legacy(_)) && !self.binary_ciphertext {
                    match std::str::from_utf8(bytes)
                        .ok()
                        .and_then(|t| base64::decode(t).ok())
                    {
                        Some(decoded) => decoded.into(),
                        None => bytes.as_slice().into(),
                    }
                } else {
                    bytes.as_slice().into()
                }
            }
        };
        let frame = match &mut self.protection {
            Protection::Protected(keys) => {
                protected_records::decode_protected_record(&record, &mut keys.receive)?
            }
            Protection::Legacy(shared) => {
                let data = crypto::decrypt(shared, &record)?;
                let kind = if self.binary_ciphertext {
                    if matches!(wire, WireFrame::Binary(_)) {
                        FrameKind::Binary
                    } else {
                        FrameKind::Text
                    }
                } else if std::str::from_utf8(&data).is_ok() {
                    FrameKind::Text
                } else {
                    FrameKind::Binary
                };
                Frame { kind, data }
            }
        };
        if frame.kind == FrameKind::Text {
            frame.as_text()?;
        }
        Ok(ChannelEvent::Frame(frame))
    }
    fn handle_rehello(&mut self, text: &str, value: &Value) -> Result<ChannelEvent> {
        match &self.retry {
            None => Ok(ChannelEvent::Ignored),
            Some(Retry::Protected { hello, ready }) => {
                if text == hello {
                    return Ok(ChannelEvent::Reply(WireFrame::Text(ready.clone())));
                }
                self.close(1008, "E2EE re-handshake transcript mismatch");
                Err(Error::Protocol("E2EE re-handshake transcript mismatch"))
            }
            Some(Retry::Legacy { keypair, ready }) => {
                validate_envelope(value, "e2ee_hello")?;
                let public = crypto::import_public_key(value["key"].as_str().unwrap())?;
                let derived = crypto::derive_shared_key(keypair.secret_key(), &public)?;
                let Protection::Legacy(shared) = &self.protection else {
                    unreachable!()
                };
                if bool::from(derived.as_bytes().ct_eq(shared.as_bytes())) {
                    return Ok(ChannelEvent::Reply(WireFrame::Text(ready.clone())));
                }
                self.close(1008, "E2EE re-handshake key mismatch");
                Err(Error::Protocol("E2EE re-handshake key mismatch"))
            }
        }
    }
}

/// Client handshake. Retries must resend `hello()` verbatim, never regenerate it.
/// Unrelated traffic is ignored until a recognizable ready envelope arrives.
pub struct ClientHandshake {
    noise: Option<HandshakeState>,
    legacy_shared: Option<SharedKey>,
    minimum_mode: SecurityMode,
    hello: WireFrame,
    finished: bool,
}
impl ClientHandshake {
    pub fn new(daemon_public: [u8; 32], minimum_mode: SecurityMode) -> Result<Self> {
        Self::build(daemon_public, minimum_mode, true)
    }
    /// Compatibility adapter for peers that predate protected endpoint security.
    pub fn legacy(daemon_public: [u8; 32]) -> Result<Self> {
        Self::build(daemon_public, SecurityMode::Legacy, false)
    }
    fn build(daemon_public: [u8; 32], minimum_mode: SecurityMode, protected: bool) -> Result<Self> {
        let legacy_key = KeyPair::generate();
        let shared = crypto::derive_shared_key(legacy_key.secret_key(), &daemon_public)?;
        let mut hello = json!({"type":"e2ee_hello", "key":crypto::export_public_key(&legacy_key.public_key), "capabilities":{"binaryCiphertext":true}});
        let noise = if protected {
            let mut noise = HandshakeState::initiator(daemon_public, NOISE_PROLOGUE, None);
            let message = noise.write_message(&[1, 1])?;
            hello["protected"] = json!({"v":1,"message":base64::encode(&message)});
            Some(noise)
        } else {
            None
        };
        Ok(Self {
            noise,
            legacy_shared: Some(shared),
            minimum_mode,
            hello: WireFrame::Text(hello.to_string()),
            finished: false,
        })
    }
    pub fn hello(&self) -> &WireFrame {
        &self.hello
    }
    pub fn receive_ready(&mut self, wire: &WireFrame) -> Result<Option<EncryptedChannel>> {
        if self.finished {
            return Err(Error::Protocol("handshake complete"));
        }
        let WireFrame::Text(text) = wire else {
            return Ok(None);
        };
        let Ok(value) = serde_json::from_str::<Value>(text) else {
            return Ok(None);
        };
        if value.get("type").and_then(Value::as_str) != Some("e2ee_ready") {
            return Ok(None);
        }
        let result = self.finish(&value);
        // A recognized but malformed response terminates, rather than downgrades.
        self.finished = true;
        self.noise = None;
        self.legacy_shared = None;
        result.map(Some)
    }
    fn finish(&mut self, value: &Value) -> Result<EncryptedChannel> {
        validate_envelope(value, "e2ee_ready")?;
        if let Some(protected) = value.get("protected") {
            let message = protected_message(protected)?;
            let noise = self
                .noise
                .as_mut()
                .ok_or(Error::Protocol("unsolicited protected handshake"))?;
            let selected = decode_params(&noise.read_message(&message)?)?;
            let keys = noise.split()?;
            Ok(EncryptedChannel::new(
                Protection::Protected(keys),
                selected,
                Role::Client,
                None,
            ))
        } else {
            if self.minimum_mode == SecurityMode::Protected {
                return Err(Error::Protocol(
                    "daemon offered only legacy endpoint security",
                ));
            }
            let shared = self
                .legacy_shared
                .take()
                .ok_or(Error::Protocol("missing legacy key"))?;
            Ok(EncryptedChannel::new(
                Protection::Legacy(shared),
                binary_capability(value),
                Role::Client,
                None,
            ))
        }
    }
}

/// Accept exactly one initial hello; the reply is sent before reading app records.
/// No external I/O is performed here; async wrappers live in `transport`.
pub fn accept_daemon_hello(
    keypair: &KeyPair,
    minimum_mode: SecurityMode,
    wire: &WireFrame,
) -> Result<(EncryptedChannel, WireFrame)> {
    let WireFrame::Text(hello_text) = wire else {
        return Err(Error::Protocol("Invalid hello message (binary frame)"));
    };
    let value: Value =
        serde_json::from_str(hello_text).map_err(|_| Error::Protocol("Invalid hello message"))?;
    validate_envelope(&value, "e2ee_hello")?;
    if let Some(protected) = value.get("protected") {
        let message = protected_message(protected)?;
        let mut noise = HandshakeState::responder(keypair.clone(), NOISE_PROLOGUE, None);
        let selected = decode_params(&noise.read_message(&message)?)?;
        let message = noise.write_message(&[1, u8::from(selected)])?;
        let ready =
            json!({"type":"e2ee_ready","protected":{"v":1,"message":base64::encode(&message)}})
                .to_string();
        let retry = Some(Retry::Protected {
            hello: hello_text.clone(),
            ready: ready.clone(),
        });
        Ok((
            EncryptedChannel::new(
                Protection::Protected(noise.split()?),
                selected,
                Role::Daemon,
                retry,
            ),
            WireFrame::Text(ready),
        ))
    } else {
        if minimum_mode == SecurityMode::Protected {
            return Err(Error::Rejected {
                code: PROTECTED_MODE_REQUIRED_CLOSE_CODE,
                reason: PROTECTED_MODE_REQUIRED_CLOSE_REASON,
            });
        }
        let public = crypto::import_public_key(value["key"].as_str().unwrap())?;
        let shared = crypto::derive_shared_key(keypair.secret_key(), &public)?;
        let binary = binary_capability(&value);
        let mut ready = json!({"type":"e2ee_ready"});
        if binary {
            ready["capabilities"] = json!({"binaryCiphertext":true});
        }
        let ready = ready.to_string();
        let retry = Some(Retry::Legacy {
            keypair: keypair.clone(),
            ready: ready.clone(),
        });
        Ok((
            EncryptedChannel::new(Protection::Legacy(shared), binary, Role::Daemon, retry),
            WireFrame::Text(ready),
        ))
    }
}

fn validate_envelope(value: &Value, kind: &str) -> Result<()> {
    if !value.is_object() || value["type"].as_str() != Some(kind) {
        return Err(Error::Protocol("malformed handshake envelope"));
    }
    if kind == "e2ee_hello" && value["key"].as_str().is_none_or(|s| s.trim().is_empty()) {
        return Err(Error::Protocol("malformed hello key"));
    }
    if let Some(caps) = value.get("capabilities")
        && (!caps.is_object()
            || caps
                .get("binaryCiphertext")
                .is_some_and(|b| !b.is_boolean()))
    {
        return Err(Error::Protocol("malformed capabilities"));
    }
    // Presence is significant: even null must not trigger legacy fallback.
    if let Some(envelope) = value.get("protected")
        && (!envelope.is_object()
            || !envelope["v"].is_number()
            || envelope["message"].as_str().is_none_or(str::is_empty))
    {
        return Err(Error::Protocol("malformed protected envelope"));
    }
    Ok(())
}
fn binary_capability(value: &Value) -> bool {
    value["capabilities"]["binaryCiphertext"].as_bool() == Some(true)
}
fn protected_message(value: &Value) -> Result<Vec<u8>> {
    if value["v"].as_f64() != Some(1.0) {
        return Err(Error::Protocol("unsupported protected envelope version"));
    }
    // Bound before base64 decoding: a Noise message cannot exceed 65535 bytes.
    let text = value["message"]
        .as_str()
        .ok_or(Error::Protocol("malformed protected message"))?;
    if text.trim().len() > base64_byte_length(crate::noise::NOISE_MAX_MESSAGE_BYTES as u64) as usize
    {
        return Err(Error::Protocol("handshake message too large"));
    }
    base64::decode(text)
}
fn decode_params(payload: &[u8]) -> Result<bool> {
    if payload.len() != 2 {
        return Err(Error::Protocol("invalid parameter payload"));
    }
    if payload[0] != 1 {
        return Err(Error::Protocol("unsupported parameter version"));
    }
    if payload[1] & !1 != 0 {
        return Err(Error::Protocol("reserved parameter flag set"));
    }
    Ok(payload[1] & 1 != 0)
}
pub fn base64_byte_length(bytes: u64) -> u64 {
    bytes.div_ceil(3).saturating_mul(4)
}
pub fn base64_encrypted_wire_byte_length(plaintext_bytes: u64) -> u64 {
    base64_byte_length(plaintext_bytes.saturating_add(40))
}
pub fn max_base64_encrypted_plaintext_byte_length(wire_bytes: u64) -> i64 {
    i64::try_from(wire_bytes / 4 * 3).unwrap_or(i64::MAX) - 40
}
/// Tighter common bound for either security mode; zero means even an empty
/// frame may not fit (use outbound_wire_byte_length to check that case).
pub fn max_secured_plaintext_byte_length(wire_bytes: u64) -> u64 {
    let capacity = wire_bytes / 4 * 3;
    let legacy = capacity.saturating_sub(40);
    let mut protected_bound = capacity;
    // Preserve the reference's conservative fixed-point bound, including its
    // slightly smaller answer just above a chunk boundary.
    while protected_bound > 0
        && protected_records::protected_record_byte_length(protected_bound) > capacity
    {
        let overhead =
            protected_records::protected_record_byte_length(protected_bound) - protected_bound;
        protected_bound = capacity.saturating_sub(overhead);
    }
    protected_bound
        .min(legacy)
        .min(protected_records::MAX_FRAME_BYTES)
}

#[cfg(test)]
mod send_limits;
