//! Linux-native PTY sessions with bounded streaming, replay, and process-tree cleanup.
//!
//! Each session has an independent Rust supervisor process. It is a subreaper only
//! for that terminal, so reaping grandchildren never changes the daemon's process
//! semantics. PTY I/O uses Tokio readiness, without a thread per terminal.
//!
//! Output is binary. [`Session::attach`] atomically captures replay and subscribes
//! to subsequent chunks. Slow subscribers receive Tokio's explicit `Lagged` error;
//! they can recover using [`Session::replay_from`] or attach again. Dropping a
//! subscription never affects the process or other subscribers.

#![cfg(target_os = "linux")]

mod manager;
mod native;
mod replay;
mod session;

pub use manager::TerminalManager;
pub use replay::{OutputChunk, Replay};
pub use session::{Session, SessionExit, SessionOptions, Subscription, TerminalSize};

/// Kept for callers which used the initial crate marker.
pub const PTY_MODULE: &str = "paseo-pty";
