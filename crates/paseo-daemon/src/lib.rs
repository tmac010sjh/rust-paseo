//! Multi-threaded high-concurrency Paseo daemon core.

pub const DAEMON_NAME: &str = "rust-paseo-daemon";

/// Standalone lifecycle primitives; service/CLI integration follows W3.1 and W3.3.
#[cfg(target_os = "linux")]
pub mod lifecycle;
