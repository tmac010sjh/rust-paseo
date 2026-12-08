//! Agent provider adapters and per-provider singleflight catalog refresh.
//!
//! Standard Paseo stream events and isolated Pi RPC sessions.
//! See docs/prd/rp-2a-provider-pi.md for the implementation contract.

mod catalog;
mod images;
mod launch;
mod pi;
mod process;
mod protocol;
mod session;
mod translate;
mod types;

use async_trait::async_trait;
use std::sync::Arc;

pub use catalog::Singleflight;
pub use launch::PiLaunch;
pub use pi::{PiProvider, ProviderSession};
pub use protocol::PiProtocolAdapter;
pub use session::{PiSession, PiSessionControl, PiTurn};
pub use translate::PiEventTranslator;
pub use types::*;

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
