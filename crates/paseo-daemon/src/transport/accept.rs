use std::{io, time::Duration};
use tokio::time::Instant;

pub(super) const MIN_RETRY_DELAY: Duration = Duration::from_millis(10);
pub(super) const MAX_RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetryClass {
    Connection,
    Resource,
}

/// Per-listener cooldown. Separate instances keep one broken listener from
/// delaying accepts on its healthy sibling.
#[derive(Debug, Clone, Copy)]
pub(super) struct AcceptorBackoff {
    retry_at: Option<Instant>,
    resource_delay: Duration,
}

impl Default for AcceptorBackoff {
    fn default() -> Self {
        Self {
            retry_at: None,
            resource_delay: MIN_RETRY_DELAY,
        }
    }
}

impl AcceptorBackoff {
    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    pub(super) fn on_success(&mut self) {
        self.retry_at = None;
        self.resource_delay = MIN_RETRY_DELAY;
    }

    /// Returns true when the accept error is transient and should be retried.
    pub(super) fn on_error(&mut self, error: &io::Error) -> bool {
        let delay = match retry_class(error) {
            Some(RetryClass::Connection) => MIN_RETRY_DELAY,
            Some(RetryClass::Resource) => {
                let delay = self.resource_delay;
                self.resource_delay = delay.saturating_mul(2).min(MAX_RETRY_DELAY);
                delay
            }
            None => return false,
        };
        self.retry_at = Some(Instant::now() + delay);
        true
    }
}

pub(super) fn retry_class(error: &io::Error) -> Option<RetryClass> {
    use io::ErrorKind;

    if matches!(
        error.kind(),
        ErrorKind::Interrupted
            | ErrorKind::WouldBlock
            | ErrorKind::ConnectionAborted
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionRefused
            | ErrorKind::TimedOut
            | ErrorKind::PermissionDenied
    ) {
        return Some(RetryClass::Connection);
    }

    let errno = error.raw_os_error()?;
    if matches!(
        errno,
        libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM
    ) {
        return Some(RetryClass::Resource);
    }

    #[cfg(target_os = "linux")]
    if matches!(
        errno,
        libc::ECONNABORTED
            | libc::ECONNRESET
            | libc::ECONNREFUSED
            | libc::EPROTO
            | libc::ENETDOWN
            | libc::ENONET
            | libc::EHOSTDOWN
            | libc::EHOSTUNREACH
            | libc::ENOPROTOOPT
            | libc::EOPNOTSUPP
            | libc::ENETUNREACH
    ) {
        return Some(RetryClass::Connection);
    }

    None
}
