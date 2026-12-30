//! Core wire protocol compatible with `@getpaseo/protocol` v0.21.0.
//!
//! [`ClientMessage`] / [`DaemonMessage`] are WebSocket frames. Requests and events
//! live inside their `Session` variants. JSON names, defaults and compatibility
//! transforms are extracted from the upstream Zod schemas, not Rust conventions.
//! See the crate README and `docs/prd/rust-paseo-core.md`, section W1.1.

mod presence;
#[macro_use]
mod macros;
pub mod federation;
pub mod file;
pub mod frame_transport;
mod generated;
pub mod host_operator;
mod raw;
mod schema;

pub use generated::*;
pub use presence::{False, Nullable, Optional, True};
pub use schema::ValidationError;

pub const PROTOCOL_BASELINE_VERSION: &str = "0.21.0";
pub const PROTOCOL_LEGACY_VERSION: &str = "0.18.2";

/// Decode a complete inbound WebSocket frame, including Hello/Auth and session envelopes.
pub fn decode_client(bytes: &[u8]) -> Result<ClientMessage, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// Decode a complete outbound WebSocket frame.
pub fn decode_daemon(bytes: &[u8]) -> Result<DaemonMessage, serde_json::Error> {
    serde_json::from_slice(bytes)
}

/// Serialize and validate a daemon frame. Validation also canonicalizes defaults
/// and compatibility fields on values constructed directly by Rust callers.
pub fn encode_daemon(message: &DaemonMessage) -> Result<Vec<u8>, serde_json::Error> {
    encode_checked("DaemonMessage", message)
}

/// Serialize and validate a client frame.
pub fn encode_client(message: &ClientMessage) -> Result<Vec<u8>, serde_json::Error> {
    encode_checked("ClientMessage", message)
}

fn encode_checked<T: serde::Serialize>(
    name: &str,
    message: &T,
) -> Result<Vec<u8>, serde_json::Error> {
    let value = serde_json::to_value(message)?;
    let value = schema::normalize_named(name, value).map_err(serde::ser::Error::custom)?;
    serde_json::to_vec(&value)
}

impl ClientMessage {
    /// Wrap a core session request in the real WebSocket envelope.
    pub fn session(message: ClientSessionMessage) -> Self {
        Self::Session(Box::new(ClientSessionEnvelope {
            r#type: ClientSessionEnvelopeType::Session,
            message,
        }))
    }

    pub fn as_session(&self) -> Option<&ClientSessionMessage> {
        match self {
            Self::Session(envelope) => Some(&envelope.message),
            _ => None,
        }
    }
}

impl DaemonMessage {
    /// Wrap a core session event or response in the real WebSocket envelope.
    pub fn session(message: DaemonSessionMessage) -> Self {
        Self::Session(Box::new(DaemonSessionEnvelope {
            r#type: ClientSessionEnvelopeType::Session,
            message,
        }))
    }

    pub fn as_session(&self) -> Option<&DaemonSessionMessage> {
        match self {
            Self::Session(envelope) => Some(&envelope.message),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
