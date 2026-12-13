//! Explicit, reusable session admission policy for the compatible core profile.
//! A shared versioned password store backs both local and secured relay ingress.

use crate::{auth::LocalCredential, daemon_password::DaemonPasswordStore};
use paseo_protocol::DaemonPermission;
use std::{fmt, num::NonZeroUsize};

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
    password_store: DaemonPasswordStore,
    local_credential: Option<LocalCredential>,
}

impl fmt::Debug for AdmissionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AdmissionPolicy")
            .field("password_store", &self.password_store)
            .field(
                "local_credential",
                &self.local_credential.as_ref().map(|_| "[REDACTED]"),
            )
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
        Self::with_password_store(
            DaemonPasswordStore::with_budget(
                password_hash,
                false,
                None,
                12,
                max_password_checks.get(),
            ),
            local_credential,
        )
    }

    /// The owner of password RPCs must also enforce session revocation. Sharing
    /// the store alone only updates future hello checks; it does not revoke sockets.
    pub fn with_password_store(
        password_store: DaemonPasswordStore,
        local_credential: Option<LocalCredential>,
    ) -> Self {
        Self {
            password_store,
            local_credential,
        }
    }

    pub(crate) fn local_credential(&self) -> Option<&LocalCredential> {
        self.local_credential.as_ref()
    }

    pub fn password_store(&self) -> &DaemonPasswordStore {
        &self.password_store
    }

    /// Only controls subprotocol selection; it never admits a session.
    pub(crate) fn has_password(&self) -> bool {
        self.password_store.status().configured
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
        if !self.has_password() {
            return Ok(Admission::owner());
        }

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
            AdmissionCredential::Password(password) => self
                .password_store
                .verify(password)
                .await
                .ok
                .then(Admission::owner)
                .ok_or(AdmissionRejection::IncorrectPassword),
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
            while policy.password_store.available_checks() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("password check did not acquire its bounded slot");
        assert!(!task.is_finished());
        task.abort();
        assert_eq!(policy.password_store.available_checks(), 0);
        tokio::time::timeout(Duration::from_secs(10), async {
            while policy.password_store.available_checks() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("blocking bcrypt job did not release its slot after completion");
    }
}
