//! First-request-wins shutdown notification, independent of OS signal registration.

use std::{
    io,
    sync::{Arc, Mutex, mpsc},
    thread,
    time::Duration,
};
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
    process_deadline: Arc<Mutex<Option<mpsc::Sender<WatchdogEvent>>>>,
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
        Ok(Self {
            sender,
            grace,
            process_deadline: Arc::new(Mutex::new(None)),
        })
    }

    /// Existing and late subscribers both see the first request, even if no worker
    /// was subscribed when the request arrived. Later signals cannot move its deadline.
    pub fn request(&self, reason: ShutdownReason) -> bool {
        let accepted = self.sender.send_if_modified(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(ShutdownRequest {
                reason,
                deadline: Instant::now() + self.grace,
            });
            true
        });
        if accepted
            && let Some(sender) = self
                .process_deadline
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .as_ref()
        {
            let deadline = self
                .sender
                .borrow()
                .expect("accepted shutdown")
                .deadline
                .into_std();
            let _ = sender.send(WatchdogEvent::Deadline(deadline));
        }
        accepted
    }

    pub fn subscribe(&self) -> watch::Receiver<Option<ShutdownRequest>> {
        self.sender.subscribe()
    }
}

#[derive(Clone, Copy)]
enum WatchdogEvent {
    Deadline(std::time::Instant),
    Complete,
}

/// Process-only fail-safe, explicitly installed by the CLI/daemon binaries.
///
/// Graceful cleanup retains ownership until every worker is joined. If that
/// cannot finish, this independent OS thread terminates the whole process at
/// the original deadline, preserving the PID/execution journals for recovery.
/// It must never be installed by an embedded library owner sharing a process.
pub struct ProcessWatchdog {
    coordinator: ShutdownCoordinator,
    sender: mpsc::Sender<WatchdogEvent>,
    worker: Option<thread::JoinHandle<()>>,
}

impl ProcessWatchdog {
    pub fn start(coordinator: &ShutdownCoordinator) -> io::Result<Self> {
        let mut registered = coordinator
            .process_deadline
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if registered.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "process watchdog already installed",
            ));
        }
        let (sender, events) = mpsc::channel();
        let worker = thread::Builder::new()
            .name("paseo-shutdown-deadline".into())
            .spawn(move || {
                let Ok(event) = events.recv() else {
                    return;
                };
                let WatchdogEvent::Deadline(deadline) = event else {
                    return;
                };
                loop {
                    match events
                        .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
                    {
                        Ok(WatchdogEvent::Complete) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                            return;
                        }
                        Ok(WatchdogEvent::Deadline(_)) => {} // Never extend the first deadline.
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            // No destructors or detached blocking writes survive this
                            // boundary. Kernel locks close with the process; the PID
                            // file stays stale, never falsely signalling clean stop.
                            unsafe {
                                libc::_exit(1);
                            }
                        }
                    }
                }
            })?;
        *registered = Some(sender.clone());
        if let Some(request) = *coordinator.sender.borrow() {
            let _ = sender.send(WatchdogEvent::Deadline(request.deadline.into_std()));
        }
        Ok(Self {
            coordinator: coordinator.clone(),
            sender,
            worker: Some(worker),
        })
    }
}

impl Drop for ProcessWatchdog {
    fn drop(&mut self) {
        self.coordinator
            .process_deadline
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        let _ = self.sender.send(WatchdogEvent::Complete);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
