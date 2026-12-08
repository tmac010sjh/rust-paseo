//! Agent provider adapters and a shared bounded session actor.
pub mod claude;
pub mod codex;
pub mod contract;
pub mod registry;
pub mod runtime;
pub use claude::ClaudeCodec;
pub use codex::{CodexCodec, CodexState};
pub use contract::*;
pub use registry::ProviderRegistry;
pub use runtime::{ExitReport, SessionHandle, spawn_session};
pub const PROVIDERS_MODULE: &str = "paseo-providers";
