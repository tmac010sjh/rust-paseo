//! Versioned daemon password state matching the v0.21.0 password store.
//! Plaintext and hashes never implement Debug or enter errors/events. The caller
//! must finish session eviction before advertising password-management RPCs.
use std::{
    collections::VecDeque,
    fmt,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};

use paseo_storage::HomeStorage;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
    time::Instant,
};

const MAX_MUTATIONS: usize = 17;
const MAX_CHECKS: usize = 2;
const MAX_CHECK_QUEUE: usize = 16;
const BCRYPT_COST: u32 = 12;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PasswordStatus {
    pub configured: bool,
    pub managed_by_env: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PasswordVerification {
    pub ok: bool,
    pub throttled: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PasswordMutation {
    pub password_configured: bool,
    pub previous_configured: bool,
    pub changed: bool,
    pub disconnected_session_count: usize,
}

/// Public state only; safe for the handshake invalidation watch.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PasswordEpoch {
    pub version: u64,
    pub configured: bool,
    pub close_reason: &'static str,
}

/// Fixed, non-secret diagnostics; suitable for the public rpc_error contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PasswordError {
    #[error("Daemon password is controlled by PASEO_PASSWORD")]
    ManagedByEnv,
    #[error("Password cannot be empty")]
    Empty,
    #[error("Password must be 72 bytes or fewer")]
    TooLong,
    #[error("Current password is required")]
    CurrentRequired,
    #[error("Current password is incorrect")]
    Incorrect,
    #[error("Daemon password changed while request was in progress")]
    Changed,
    #[error("Daemon password update capacity exceeded")]
    Capacity,
    #[error("Failed to persist daemon password")]
    Persistence,
    #[error("Failed to update daemon password")]
    Worker,
}
impl PasswordError {
    pub fn code(self) -> &'static str {
        match self {
            Self::ManagedByEnv => "managed_by_env",
            Self::Empty | Self::TooLong => "invalid_password",
            Self::CurrentRequired => "current_password_required",
            Self::Incorrect | Self::Changed => "incorrect_password",
            Self::Capacity | Self::Persistence | Self::Worker => "handler_error",
        }
    }
}

struct State {
    hash: Option<Arc<str>>,
    version: u64,
}
#[derive(Default)]
struct Pacing {
    failures: u32,
    last_failure: Option<Instant>,
    next_slot: Option<Instant>,
}
impl Pacing {
    fn expire(&mut self, now: Instant) {
        if self
            .last_failure
            .is_some_and(|last| now.duration_since(last) >= Duration::from_secs(60))
        {
            *self = Self::default();
        }
    }
    fn backoff(&self) -> Duration {
        if self.failures <= 3 {
            return Duration::ZERO;
        }
        Duration::from_millis((500_u64 << (self.failures - 4).min(4)).min(5000))
    }
    fn reserve(&mut self) -> Duration {
        let now = Instant::now();
        self.expire(now);
        match self.next_slot.filter(|next| *next > now) {
            Some(next) => {
                self.next_slot = Some(next + self.backoff());
                next.duration_since(now)
            }
            None => Duration::ZERO,
        }
    }
    fn record(&mut self, ok: bool) {
        if ok {
            *self = Self::default();
            return;
        }
        let now = Instant::now();
        self.expire(now);
        self.failures = self.failures.saturating_add(1);
        self.last_failure = Some(now);
        let next = now + self.backoff();
        self.next_slot = Some(self.next_slot.map_or(next, |previous| previous.max(next)));
    }
}

struct MutationRequest {
    password: Option<String>,
    current_password: Option<String>,
    local: bool,
    except_session: Option<String>,
    _capacity: OwnedSemaphorePermit,
    reply: oneshot::Sender<Result<PasswordMutation, PasswordError>>,
}
#[derive(Default)]
struct MutationQueue {
    active: bool,
    pending: VecDeque<MutationRequest>,
}

struct Inner {
    state: Mutex<State>,
    managed_by_env: bool,
    home: Option<HomeStorage>,
    queue: Mutex<MutationQueue>,
    mutations: Arc<Semaphore>,
    checks: Arc<Semaphore>,
    check_capacity: Arc<Semaphore>,
    pacing: Mutex<Pacing>,
    cost: u32,
    sessions: OnceLock<Weak<crate::connected_clients::ConnectedClients>>,
    changes: watch::Sender<PasswordEpoch>,
    status_changes: watch::Sender<u64>,
}

/// Cheap clones share one version, mutation lane, and bounded bcrypt budget.
#[derive(Clone)]
pub struct DaemonPasswordStore(Arc<Inner>);
impl fmt::Debug for DaemonPasswordStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DaemonPasswordStore")
            .field("status", &self.status())
            .field("version", &self.version())
            .finish_non_exhaustive()
    }
}
impl DaemonPasswordStore {
    pub fn new(
        initial_hash: Option<String>,
        managed_by_env: bool,
        home: Option<HomeStorage>,
    ) -> Self {
        Self::with_cost(initial_hash, managed_by_env, home, BCRYPT_COST)
    }

    fn with_cost(
        initial_hash: Option<String>,
        managed_by_env: bool,
        home: Option<HomeStorage>,
        cost: u32,
    ) -> Self {
        Self::with_budget(initial_hash, managed_by_env, home, cost, MAX_CHECKS)
    }

    pub(crate) fn with_budget(
        initial_hash: Option<String>,
        managed_by_env: bool,
        home: Option<HomeStorage>,
        cost: u32,
        max_checks: usize,
    ) -> Self {
        let hash = initial_hash
            .map(|hash| hash.trim().to_owned())
            .filter(|hash| !hash.is_empty())
            .map(Arc::from);
        let configured = hash.is_some();
        Self(Arc::new(Inner {
            state: Mutex::new(State { hash, version: 0 }),
            managed_by_env,
            home,
            queue: Mutex::new(MutationQueue::default()),
            mutations: Arc::new(Semaphore::new(MAX_MUTATIONS)),
            checks: Arc::new(Semaphore::new(max_checks)),
            check_capacity: Arc::new(Semaphore::new(max_checks + MAX_CHECK_QUEUE)),
            pacing: Mutex::new(Pacing::default()),
            cost,
            sessions: OnceLock::new(),
            status_changes: watch::channel(0).0,
            changes: watch::channel(PasswordEpoch {
                version: 0,
                configured,
                close_reason: "Password required",
            })
            .0,
        }))
    }

    pub fn status(&self) -> PasswordStatus {
        PasswordStatus {
            configured: self.0.state.lock().unwrap().hash.is_some(),
            managed_by_env: self.0.managed_by_env,
        }
    }
    pub fn version(&self) -> u64 {
        self.0.state.lock().unwrap().version
    }

    pub(crate) fn environment_store(&self, hash: String) -> Self {
        Self::new(Some(hash), true, self.0.home.clone())
    }

    pub(crate) fn bind_sessions(
        &self,
        sessions: &Arc<crate::connected_clients::ConnectedClients>,
    ) -> bool {
        let sessions = Arc::downgrade(sessions);
        self.0.sessions.set(sessions.clone()).is_ok()
            || self
                .0
                .sessions
                .get()
                .is_some_and(|bound| bound.ptr_eq(&sessions))
    }

    pub(crate) fn same_store(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(crate) fn persistent(&self) -> bool {
        self.0.home.is_some()
    }

    pub(crate) fn status_changes(&self) -> watch::Receiver<u64> {
        self.0.status_changes.subscribe()
    }

    pub(crate) fn changes(&self) -> watch::Receiver<PasswordEpoch> {
        self.0.changes.subscribe()
    }

    /// A short state fence spans validation and session registration. Publication
    /// revokes the registered sockets under this same fence; no I/O runs here.
    pub(crate) fn admit_current<T>(
        &self,
        version: u64,
        local: bool,
        register: impl FnOnce() -> T,
    ) -> Option<T> {
        let state = self.0.state.lock().unwrap();
        if !local && state.hash.is_some() && state.version != version {
            return None;
        }
        Some(register())
    }

    #[cfg(test)]
    pub(crate) fn available_checks(&self) -> usize {
        self.0.checks.available_permits()
    }

    pub async fn verify(&self, candidate: &str) -> PasswordVerification {
        let (hash, version) = {
            let state = self.0.state.lock().unwrap();
            let Some(hash) = state.hash.clone() else {
                return PasswordVerification {
                    ok: true,
                    throttled: false,
                };
            };
            (hash, state.version)
        };
        let Ok(capacity) = self.0.check_capacity.clone().try_acquire_owned() else {
            return PasswordVerification {
                ok: false,
                throttled: true,
            };
        };
        let candidate = candidate.to_owned();
        let store = self.clone();
        // Retain queue admission, pacing and compute capacity when the caller
        // disappears. This also prevents cancelled failures evading the limiter.
        tokio::spawn(async move {
            let _capacity = capacity;
            let Ok(permit) = store.0.checks.clone().acquire_owned().await else {
                return PasswordVerification {
                    ok: false,
                    throttled: true,
                };
            };
            let delay = store.0.pacing.lock().unwrap().reserve();
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let matched = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                bcrypt::verify(candidate, &hash).unwrap_or(false)
            })
            .await
            .unwrap_or(false);
            // Node's limiter records the comparison, before the independent
            // version fence rejects an otherwise valid old password.
            store.0.pacing.lock().unwrap().record(matched);
            let state = store.0.state.lock().unwrap();
            // A password removed during comparison stays permissive, like Node.
            let ok = matched && (state.version == version || state.hash.is_none());
            PasswordVerification {
                ok,
                throttled: false,
            }
        })
        .await
        .unwrap_or(PasswordVerification {
            ok: false,
            throttled: false,
        })
    }

    /// Once accepted, a mutation completes independently of the requesting task.
    /// One FIFO owner spans hashing, disk commit and in-memory publication.
    pub async fn set_password(
        &self,
        password: Option<String>,
        current_password: Option<String>,
        is_local_credential: bool,
    ) -> Result<PasswordMutation, PasswordError> {
        self.set_password_for_session(password, current_password, is_local_credential, None)
            .await
    }

    pub(crate) async fn set_password_for_session(
        &self,
        password: Option<String>,
        current_password: Option<String>,
        is_local_credential: bool,
        except_session: Option<String>,
    ) -> Result<PasswordMutation, PasswordError> {
        let capacity = self
            .0
            .mutations
            .clone()
            .try_acquire_owned()
            .map_err(|_| PasswordError::Capacity)?;
        let (reply, result) = oneshot::channel();
        {
            let mut queue = self.0.queue.lock().unwrap();
            queue.pending.push_back(MutationRequest {
                password,
                current_password,
                local: is_local_credential,
                except_session,
                _capacity: capacity,
                reply,
            });
            if !queue.active {
                queue.active = true;
                let store = self.clone();
                tokio::spawn(async move {
                    loop {
                        let next = {
                            let mut queue = store.0.queue.lock().unwrap();
                            match queue.pending.pop_front() {
                                Some(next) => next,
                                None => {
                                    queue.active = false;
                                    break;
                                }
                            }
                        };
                        let applied = store
                            .apply(
                                next.password,
                                next.current_password,
                                next.local,
                                next.except_session.as_deref(),
                            )
                            .await;
                        let _ = next.reply.send(applied);
                    }
                });
            }
        }
        result.await.map_err(|_| PasswordError::Worker)?
    }

    async fn apply(
        &self,
        password: Option<String>,
        current_password: Option<String>,
        local: bool,
        except_session: Option<&str>,
    ) -> Result<PasswordMutation, PasswordError> {
        if self.0.managed_by_env {
            return Err(PasswordError::ManagedByEnv);
        }
        if let Some(password) = &password {
            if password.is_empty() {
                return Err(PasswordError::Empty);
            }
            if password.len() > 72 {
                return Err(PasswordError::TooLong);
            }
        }
        let version = self.version();
        let previous = self.status().configured;
        if previous && !local {
            let current = current_password
                .filter(|p| !p.is_empty())
                .ok_or(PasswordError::CurrentRequired)?;
            if !self.verify(&current).await.ok {
                return Err(PasswordError::Incorrect);
            }
        }
        if password.is_none() && !previous {
            return Ok(PasswordMutation {
                password_configured: false,
                previous_configured: false,
                changed: false,
                disconnected_session_count: 0,
            });
        }
        let hash = match password {
            Some(password) => {
                let permit = self
                    .0
                    .checks
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| PasswordError::Worker)?;
                let cost = self.0.cost;
                Some(
                    tokio::task::spawn_blocking(move || {
                        let _permit = permit;
                        bcrypt::hash(password, cost).map_err(|_| PasswordError::Worker)
                    })
                    .await
                    .map_err(|_| PasswordError::Worker)??,
                )
            }
            None => None,
        };
        if self.version() != version {
            return Err(PasswordError::Changed);
        }
        if let Some(home) = &self.0.home {
            let persisted_hash = hash.clone();
            home.update_config(move |config| {
                let invalid =
                    || paseo_storage::StorageError::Invalid("invalid daemon auth configuration");
                let root = config.as_object_mut().ok_or_else(invalid)?;
                let daemon = root
                    .entry("daemon")
                    .or_insert_with(|| serde_json::json!({}))
                    .as_object_mut()
                    .ok_or_else(invalid)?;
                if let Some(hash) = persisted_hash {
                    let auth = daemon
                        .entry("auth")
                        .or_insert_with(|| serde_json::json!({}))
                        .as_object_mut()
                        .ok_or_else(invalid)?;
                    auth.insert("password".into(), hash.into());
                } else if let Some(auth) = daemon.get_mut("auth") {
                    let auth = auth.as_object_mut().ok_or_else(invalid)?;
                    auth.remove("password");
                    if auth.is_empty() {
                        daemon.remove("auth");
                    }
                }
                Ok(())
            })
            .await
            .map_err(|_| PasswordError::Persistence)?;
        }
        let mut state = self.0.state.lock().unwrap();
        state.hash = hash.map(Arc::from);
        state.version += 1;
        *self.0.pacing.lock().unwrap() = Pacing::default();
        let configured = state.hash.is_some();
        let close_reason = if previous {
            "Incorrect password"
        } else {
            "Password required"
        };
        let disconnected_session_count = if configured {
            self.0
                .sessions
                .get()
                .and_then(Weak::upgrade)
                .map_or(0, |sessions| {
                    sessions.revoke_remote(except_session, close_reason)
                })
        } else {
            0
        };
        if configured {
            self.0.changes.send_replace(PasswordEpoch {
                version: state.version,
                configured,
                close_reason,
            });
        }
        self.0.status_changes.send_replace(state.version);
        Ok(PasswordMutation {
            password_configured: configured,
            previous_configured: previous,
            changed: true,
            disconnected_session_count,
        })
    }
}

#[cfg(test)]
#[path = "daemon_password_tests.rs"]
mod tests;
