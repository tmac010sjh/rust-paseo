//! Pi, Claude, Codex, Antigravity and OpenCode adapters with bounded per-session runtimes.
//!
//! Pi's event/error types live at the crate root. Other provider codecs use
//! [`contract`], also exported as [`CodecEvent`] and [`CodecError`]. Their
//! session contracts differ; see the core PRD §5.2/§6 for the integration boundary.

mod catalog;
mod catalog_probe;
mod images;
mod launch;
mod native_catalog;
mod pi;
mod pi_history;
mod process;
mod protocol;
mod session;
pub mod startup;
mod supervisor;
mod translate;
mod types;

use async_trait::async_trait;
use std::sync::Arc;

pub use catalog::Singleflight;
pub use launch::PiLaunch;
pub use native_catalog::discover_native_catalog;
pub use pi::{PiProvider, ProviderSession};
pub use pi_history::read as read_pi_prompt_history;
pub use protocol::PiProtocolAdapter;
pub use session::{PiSession, PiSessionControl, PiTurn};
pub use supervisor::ProcessSupervisor;
pub use translate::PiEventTranslator;
pub use types::*;

pub mod antigravity;
pub mod antigravity_catalog;
pub mod claude;
mod claude_child_search;
mod claude_child_tools;
mod claude_children;
mod claude_history;
mod claude_metadata;
mod claude_native;
mod claude_sidechain;
mod claude_topology;
pub mod claude_transcript;
pub mod codex;
pub mod contract;
pub mod opencode;
pub mod registry;
pub mod runtime;
pub use antigravity::{AntigravityCapabilities, AntigravityCodec};
pub use antigravity_catalog::AntigravityCatalog;
pub use claude::ClaudeCodec;
pub use codex::{CodexCodec, CodexState};
pub use contract::{
    Action, Codec, Command, Event, PermissionDecision, PermissionMode, PersistenceHandle,
    ProviderError as CodecError, ProviderEvent as CodecEvent, ProviderKind, Result as CodecResult,
    ResumeHandle, SessionSpec, TurnOutcome,
};
pub use opencode::OpenCodeCodec;
pub use registry::ProviderRegistry;
pub use runtime::{ExitReport, SessionHandle, spawn_session};
pub const PROVIDERS_MODULE: &str = "paseo-providers";

#[async_trait]
pub trait AgentProvider: Send + Sync {
    fn id(&self) -> &'static str;
    async fn start_session(&self, config: SessionConfig) -> Result<ProviderSession, ProviderError>;
    async fn open_session(&self, _config: SessionConfig) -> Result<PiSession, ProviderError> {
        Err(ProviderError::Config(
            "persistent sessions are not supported by this provider".into(),
        ))
    }
    async fn catalog(&self) -> Result<Arc<ProviderCatalog>, ProviderError>;
}
