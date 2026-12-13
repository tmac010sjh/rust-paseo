//! Noise E2EE and legacy relay channels compatible with `@getpaseo/relay` v0.21.0
//! and v0.18.2 peers.
//!
//! Each channel owns its keys and counters. Drive one channel per connection;
//! there is no shared lock or global protocol state. See `README.md` for adapters.

#![forbid(unsafe_code)]

pub mod base64;
pub mod channel;
pub mod crypto;
pub mod noise;
pub mod protected_records;
pub mod transport;

pub use channel::{
    ClientHandshake, EncryptedChannel, SecurityMode, WireFrame, accept_daemon_hello,
};
pub use crypto::KeyPair;
pub use protected_records::{Frame, FrameKind};
pub use transport::{
    SecureChannel, Transport, open_client_secure_channel, open_daemon_secure_channel,
};

use thiserror::Error;

pub const RELAY_MODULE: &str = "paseo-relay";
pub type Result<T> = std::result::Result<T, Error>;

/// Errors intentionally contain no received payloads, secret keys or credentials.
#[derive(Debug, Error)]
pub enum Error {
    #[error("{0}")]
    Protocol(&'static str),
    #[error("authentication failed")]
    Authentication,
    #[error("invalid base64 encoding")]
    Base64,
    #[error("invalid key length (expected 32 bytes)")]
    KeyLength,
    #[error("invalid peer public key")]
    InvalidPublicKey,
    #[error("invalid daemon keypair document")]
    KeyDocument,
    #[error("channel not open")]
    Closed,
    #[error("{reason}")]
    Rejected { code: u16, reason: &'static str },
    #[error("transport closed")]
    TransportClosed,
    #[error("transport I/O failed")]
    Io(#[from] std::io::Error),
}
