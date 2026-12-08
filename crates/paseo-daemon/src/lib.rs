//! Multi-threaded high-concurrency Paseo daemon core.
//!
//! Local transport, sharded state and validated persistent session dispatch.

pub mod auth;
pub mod directory;
pub mod dispatch;
mod git_routes;
pub mod manager;
mod persistent_directory;
mod resource_locks;
pub mod server;
mod sharded;
pub mod singleflight;
pub mod timeline;
pub mod transport;

pub const DAEMON_NAME: &str = "rust-paseo-daemon";
