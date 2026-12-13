use std::num::NonZeroUsize;

use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestPriority {
    RemoteInteractive,
    Local,
}

pub struct PrioritySender<T> {
    remote: mpsc::Sender<T>,
    local: mpsc::Sender<T>,
}

impl<T> Clone for PrioritySender<T> {
    fn clone(&self) -> Self {
        Self {
            remote: self.remote.clone(),
            local: self.local.clone(),
        }
    }
}

impl<T> PrioritySender<T> {
    pub async fn send(
        &self,
        priority: RequestPriority,
        message: T,
    ) -> Result<(), mpsc::error::SendError<T>> {
        self.sender(priority).send(message).await
    }

    pub fn try_send(
        &self,
        priority: RequestPriority,
        message: T,
    ) -> Result<(), mpsc::error::TrySendError<T>> {
        self.sender(priority).try_send(message)
    }

    fn sender(&self, priority: RequestPriority) -> &mpsc::Sender<T> {
        match priority {
            RequestPriority::RemoteInteractive => &self.remote,
            RequestPriority::Local => &self.local,
        }
    }
}

/// Separate bounded queues isolate admission pressure. The receiver is a single
/// dispatcher admission point, not an executor: long requests must be spawned
/// into independently bounded services by the upstream daemon core.
pub struct PriorityReceiver<T> {
    remote: mpsc::Receiver<T>,
    local: mpsc::Receiver<T>,
    remote_streak: usize,
    remote_burst: NonZeroUsize,
}

pub fn priority_channel<T>(
    remote_capacity: NonZeroUsize,
    local_capacity: NonZeroUsize,
    remote_burst: NonZeroUsize,
) -> (PrioritySender<T>, PriorityReceiver<T>) {
    let (remote_tx, remote) = mpsc::channel(remote_capacity.get());
    let (local_tx, local) = mpsc::channel(local_capacity.get());
    (
        PrioritySender {
            remote: remote_tx,
            local: local_tx,
        },
        PriorityReceiver {
            remote,
            local,
            remote_streak: 0,
            remote_burst,
        },
    )
}

impl<T> PriorityReceiver<T> {
    /// Cancellation safe: a message is removed only when this returns Ready.
    pub async fn recv(&mut self) -> Option<(RequestPriority, T)> {
        loop {
            let prefer_local = self.remote_streak >= self.remote_burst.get();
            if prefer_local && let Ok(message) = self.local.try_recv() {
                self.remote_streak = 0;
                return Some((RequestPriority::Local, message));
            }
            if let Ok(message) = self.remote.try_recv() {
                self.remote_streak = self.remote_streak.saturating_add(1);
                return Some((RequestPriority::RemoteInteractive, message));
            }
            if let Ok(message) = self.local.try_recv() {
                self.remote_streak = 0;
                return Some((RequestPriority::Local, message));
            }
            let remote_open = !(self.remote.is_closed() && self.remote.is_empty());
            let local_open = !(self.local.is_closed() && self.local.is_empty());
            if !remote_open && !local_open {
                return None;
            }
            // Check the preferred queue first on a simultaneous wake. Disabling
            // drained closed queues prevents an always-ready None busy loop.
            let received = if prefer_local {
                tokio::select! {
                    biased;
                    message = self.local.recv(), if local_open => message.map(|m| (RequestPriority::Local, m)),
                    message = self.remote.recv(), if remote_open => message.map(|m| (RequestPriority::RemoteInteractive, m)),
                }
            } else {
                tokio::select! {
                    biased;
                    message = self.remote.recv(), if remote_open => message.map(|m| (RequestPriority::RemoteInteractive, m)),
                    message = self.local.recv(), if local_open => message.map(|m| (RequestPriority::Local, m)),
                }
            };
            if let Some((priority, message)) = received {
                self.remote_streak = match priority {
                    RequestPriority::RemoteInteractive => self.remote_streak.saturating_add(1),
                    RequestPriority::Local => 0,
                };
                return Some((priority, message));
            }
        }
    }
}
