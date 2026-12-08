//! Agent provider adapters and per-provider singleflight catalog refresh.
//!
//! Pi's core is deliberately independent of wire schema during W2.1 pre-research.
//! See docs/prd/rp-2a-provider-pi.md before exposing these internal events to clients.

mod catalog;
mod launch;
mod pi;
mod process;
mod translate;
mod types;

use async_trait::async_trait;
use std::sync::Arc;

pub use catalog::Singleflight;
pub use launch::PiLaunch;
pub use pi::{PiProvider, ProviderSession};
pub use translate::PiEventTranslator;
pub use types::*;

pub const PROVIDERS_MODULE: &str = "paseo-providers";

#[async_trait]
pub trait AgentProvider: Send + Sync {
    fn id(&self) -> &'static str;
    async fn start_session(&self, config: SessionConfig) -> Result<ProviderSession, ProviderError>;
    async fn catalog(&self) -> Result<Arc<ProviderCatalog>, ProviderError>;
}
