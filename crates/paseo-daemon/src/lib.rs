//! Multi-threaded high-concurrency Paseo daemon core.
//!
//! Pre-research internals; protocol/storage/provider adapters are integrated later.

pub mod auth;
pub mod directory;
pub mod manager;
mod sharded;
pub mod singleflight;
pub mod timeline;
pub mod transport;

pub const DAEMON_NAME: &str = "rust-paseo-daemon";
