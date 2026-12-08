//! Dependency-independent relay bridge prototype; see the W3.2 PRD.
//!
//! There is deliberately no default data handler or daemon startup hook. A
//! trusted adapter must secure each data socket before session admission.

mod config;
mod control;
mod runtime;
mod scheduler;

pub use config::{RelayConfig, ResolvedRelayConfig};
pub use control::{
    ControlAction, ControlHealth, ControlMessage, ControlState, ReconnectBackoff, SessionToken,
};
pub use runtime::{
    BridgePhase, BridgeStatus, RelayBridge, RelayDataHandler, RelayLimits, RelaySessionContext,
    RelayWebSocket,
};
pub use scheduler::{PriorityReceiver, PrioritySender, RequestPriority, priority_channel};

#[derive(Debug, thiserror::Error)]
pub enum BridgeError {
    #[error("invalid relay configuration: {0}")]
    Config(&'static str),
    #[error("relay transport I/O failed")]
    Transport,
    #[error("relay operation timed out")]
    Timeout,
    #[error("relay supervisor failed")]
    Supervisor,
}

pub type Result<T> = std::result::Result<T, BridgeError>;
