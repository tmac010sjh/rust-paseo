//! Explicit, reusable session admission policy matching Node v0.18.2.
//!
//! Construct and wire this policy deliberately; merely exporting the module does
//! not change the daemon's existing LocalCredential-only gate.

use crate::auth::LocalCredential;
use paseo_protocol::DaemonPermission;
use std::{fmt, num::NonZeroUsize, sync::Arc};
use tokio::sync::Semaphore;

/// The owner permission set used by the Node server for an admitted session.
pub const OWNER_PERMISSIONS: [DaemonPermission; 9] = [
    DaemonPermission::DaemonRead,
    DaemonPermission::DaemonManage,
    DaemonPermission::TunnelManage,
    DaemonPermission::AccessManage,
    DaemonPermission::WorkspaceRead,
    DaemonPermission::WorkspaceWrite,
    DaemonPermission::WorkspaceManage,
    DaemonPermission::AutomationManage,
    DaemonPermission::HubExecute,
];

/// A successfully admitted owner session, including Node-compatible permissions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Admission {
    pub principal_id: &'static str,
    pub permissions: Vec<DaemonPermission>,
}

impl Admission {
    fn owner() -> Self {
        Self {
            principal_id: "owner",
            permissions: OWNER_PERMISSIONS.to_vec(),
        }
    }
}

/// Public rejection reasons compatible with the Node admission resolver.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionRejection {
    #[error("password_required")]
    PasswordRequired,
    #[error("incorrect_password")]
    IncorrectPassword,
}

/// Credential supplied by a validated hello message. Debug output is redacted.
#[derive(Clone, Copy)]
pub enum AdmissionCredential<'a> {
    LocalCredential(&'a str),
    Password(&'a str),
}

impl fmt::Debug for AdmissionCredential<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LocalCredential(_) => f.write_str("LocalCredential([REDACTED])"),
            Self::Password(_) => f.write_str("Password([REDACTED])"),
        }
    }
}

/// Explicit configuration for the common local/relay session admission policy.
///
/// Password checks run on Tokio's blocking pool and are limited by a semaphore.
/// A cancelled caller cannot release a permit while its bcrypt calculation is
/// still running: the permit is moved into the blocking closure.
pub struct AdmissionPolicy {
    password_hash: Option<Arc<str>>,
    local_credential: Option<LocalCredential>,
    password_checks: Arc<Semaphore>,
}

impl fmt::Debug for AdmissionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmissionPolicy")
            .field(
                "password_hash",
                &self.password_hash.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "local_credential",
                &self.local_credential.as_ref().map(|_| "[REDACTED]"),
            )
            .field("password_checks", &self.password_checks.available_permits())
            .finish()
    }
}

impl AdmissionPolicy {
    /// Build an explicit policy. `max_password_checks` must be nonzero.
    pub fn new(
        password_hash: Option<String>,
        local_credential: Option<LocalCredential>,
        max_password_checks: NonZeroUsize,
    ) -> Self {
        Self {
            password_hash: password_hash.map(Arc::<str>::from),
            local_credential,
            password_checks: Arc::new(Semaphore::new(max_password_checks.get())),
        }
    }

    /// Only controls subprotocol selection; it never admits a session.
    pub(crate) fn has_password(&self) -> bool {
        self.password_hash
            .as_deref()
            .is_some_and(|hash| !hash.is_empty())
    }

    /// Classification of an already accepted credential; never retain its contents.
    pub(crate) fn admitted_auth_method(
        &self,
        credential: Option<AdmissionCredential<'_>>,
    ) -> &'static str {
        if let Some(AdmissionCredential::LocalCredential(candidate)) = credential
            && self
                .local_credential
                .as_ref()
                .is_some_and(|expected| expected.matches(candidate))
        {
            "local_credential"
        } else if self.has_password() {
            "password"
        } else {
            "unprotected"
        }
    }

    /// Resolve one hello credential using the Node resolver's branch ordering.
    pub async fn authenticate(
        &self,
        credential: Option<AdmissionCredential<'_>>,
    ) -> Result<Admission, AdmissionRejection> {
        let Some(password_hash) = self
            .password_hash
            .as_deref()
            .filter(|hash| !hash.is_empty())
        else {
            return Ok(Admission::owner());
        };

        let Some(credential) = credential else {
            return Err(AdmissionRejection::PasswordRequired);
        };

        match credential {
            AdmissionCredential::LocalCredential(candidate) => {
                if self
                    .local_credential
                    .as_ref()
                    .is_some_and(|expected| expected.matches(candidate))
                {
                    Ok(Admission::owner())
                } else {
                    Err(AdmissionRejection::IncorrectPassword)
                }
            }
            AdmissionCredential::Password(password) => {
                let permit = self
                    .password_checks
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| AdmissionRejection::IncorrectPassword)?;
                let password = password.to_owned();
                let password_hash = password_hash.to_owned();
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    bcrypt::verify(password, &password_hash).unwrap_or(false)
                })
                .await
                .unwrap_or(false)
                .then(Admission::owner)
                .ok_or(AdmissionRejection::IncorrectPassword)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AdmissionCredential, AdmissionPolicy};
    use std::{num::NonZeroUsize, time::Duration};

    const LONG_HASH: &str = "$2b$10$KP6G3RqnYPVBU9svKs4oE.0HshiY31JzCeCpGq/fUZmt4WoUBIks.";

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelling_password_caller_keeps_capacity_until_blocking_hash_finishes() {
        let policy = std::sync::Arc::new(AdmissionPolicy::new(
            Some(LONG_HASH.to_owned()),
            None,
            NonZeroUsize::new(1).unwrap(),
        ));
        let task_policy = policy.clone();
        let task = tokio::spawn(async move {
            task_policy
                .authenticate(Some(AdmissionCredential::Password("cancel-check-password")))
                .await
        });

        tokio::time::timeout(Duration::from_secs(5), async {
            while policy.password_checks.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("password check did not acquire its bounded slot");
        assert!(!task.is_finished());
        task.abort();
        assert_eq!(policy.password_checks.available_permits(), 0);
        tokio::time::timeout(Duration::from_secs(10), async {
            while policy.password_checks.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("blocking bcrypt job did not release its slot after completion");
    }
}
