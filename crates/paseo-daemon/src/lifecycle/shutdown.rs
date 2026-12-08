//! First-request-wins shutdown notification, independent of OS signal registration.

use std::time::Duration;
use tokio::{sync::watch, time::Instant};

pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(15);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownReason {
    Sigterm,
    Sigint,
    Rpc,
    Internal,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShutdownRequest {
    pub reason: ShutdownReason,
    pub deadline: Instant,
}

#[derive(Clone)]
pub struct ShutdownCoordinator {
    sender: watch::Sender<Option<ShutdownRequest>>,
    grace: Duration,
}

impl Default for ShutdownCoordinator {
    fn default() -> Self {
        Self::new(DEFAULT_SHUTDOWN_GRACE).expect("valid default grace")
    }
}

impl ShutdownCoordinator {
    pub fn new(grace: Duration) -> Result<Self, &'static str> {
        if grace.is_zero() || grace > Duration::from_secs(300) {
            return Err("shutdown grace must be within 0..=300 seconds");
        }
        let (sender, _) = watch::channel(None);
        Ok(Self { sender, grace })
    }

    /// Existing and late subscribers both see the first request, even if no worker
    /// was subscribed when the request arrived. Later signals cannot move its deadline.
    pub fn request(&self, reason: ShutdownReason) -> bool {
        self.sender.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(ShutdownRequest {
                reason,
                deadline: Instant::now() + self.grace,
            });
            true
        })
    }

    pub fn subscribe(&self) -> watch::Receiver<Option<ShutdownRequest>> {
        self.sender.subscribe()
    }
}
