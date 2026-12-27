//! A local Tokio client for the v0.21.0 Paseo WebSocket protocol.

mod client;
mod directory;
mod transport;
mod wire;

pub use client::{Client, Events};
pub use transport::Config;

pub use directory::Directory;
pub use paseo_protocol as protocol;
use serde_json::Value;
use std::sync::Arc;

pub type Result<T> = std::result::Result<T, Error>;

/// Never includes the original frame, credentials, or server error text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid local endpoint or client configuration")]
    Config,
    #[error("invalid v0.21.0 RPC request")]
    InvalidRequest,
    #[error("daemon rejected hello")]
    Rejected,
    #[error("invalid daemon message or unsupported protocol version")]
    Protocol,
    #[error("daemon identity changed")]
    IdentityChanged,
    #[error("daemon lacks owned subscriptions")]
    Unsupported,
    #[error("daemon rejected request: {code}")]
    Remote { code: String },
    #[error("RPC capacity exhausted")]
    Busy,
    #[error("deadline elapsed; remote outcome may be unknown")]
    Timeout,
    #[error("connection lost; remote outcome may be unknown")]
    Disconnected,
    #[error("client closed")]
    Closed,
}

/// A consumer must resync after lag. A fallback snapshot follows a reconnect gap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gap {
    Lagged(u64),
    NoDirectorySync,
    Snapshot { reason: String },
    Sequence,
    RecoveryFailed,
}

#[derive(Clone, Debug)]
pub enum Event {
    /// Unmanaged session message, including its `type` and `payload`.
    Message(Arc<Value>),
    /// Ordinary messages have no recovery cursor across disconnects.
    Disconnected,
    Reconnected,
    /// Managed directory response payload. Check `pageInfo.hasMore`.
    Snapshot(Arc<Value>),
    /// Latest-state delta, including `sync.removals`.
    Changes(Arc<Value>),
    /// An upsert or removal payload for the managed subscription only.
    Update(Arc<Value>),
    Gap(Gap),
    /// Terminal failure (e.g., authentication rejected on reconnect).
    Stopped(Error),
}

#[cfg(test)]
mod response_tests;
