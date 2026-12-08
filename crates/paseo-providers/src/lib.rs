//! Agent provider adapters and a shared bounded session actor.
pub mod contract;
pub mod registry;
pub mod runtime;
pub use contract::*;
pub use registry::ProviderRegistry;
pub use runtime::{ExitReport, SessionHandle, spawn_session};
pub const PROVIDERS_MODULE: &str = "paseo-providers";
