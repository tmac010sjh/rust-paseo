//! Outbound relay lifecycle, isolated E2EE sessions and priority admission.

mod config;
mod control;
pub(crate) mod ingress;
mod runtime;
mod scheduler;
mod secure;

pub(crate) use secure::SecureRelayHandler;
pub use secure::WebSocketTransport;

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
