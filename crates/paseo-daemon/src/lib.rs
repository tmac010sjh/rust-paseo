//! Multi-threaded high-concurrency Paseo daemon core.
//!
//! Local transport, sharded state and validated persistent session dispatch.

pub mod auth;
mod checkout_events;
pub mod checkout_pipeline;
mod diff_subscriptions;
pub mod directory;
pub mod dispatch;
mod durable_timeline;
pub mod git_execution;
mod git_mutations;
mod git_routes;
pub mod manager;
mod persistent_directory;
pub mod provider_runs;
mod resource_locks;
pub mod server;
mod session_context;
mod sharded;
pub mod singleflight;
mod terminal_collections;
mod terminal_model;
mod terminal_screen;
mod terminal_service;
mod terminal_streams;
mod terminal_wrap;
pub mod timeline;
mod timeline_projection;
pub mod transport;

pub const DAEMON_NAME: &str = "rust-paseo-daemon";

/// Standalone lifecycle primitives; service/CLI integration follows W3.1 and W3.3.
#[cfg(target_os = "linux")]
pub mod lifecycle;
