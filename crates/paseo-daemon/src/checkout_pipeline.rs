//! Demand-owned canonical-worktree facts and a conditional directory sink.
//! Status publication never waits for the registry's disk queue.
use crate::{dispatch::WorkspaceRegistry, git_execution::GitExecution};
#[cfg(test)]
use paseo_storage::JsonRegistry;
use paseo_storage::{BranchPatch, BranchPatchFence};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, broadcast};
use tokio::time::Instant;

#[cfg(target_os = "linux")]
#[path = "checkout_watch.rs"]
mod checkout_watch;

const TARGET_LIMIT: usize = 256;
const RETRY_MIN: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(15);
const POLL_SPACING: Duration = Duration::from_millis(200);
const BACKGROUND_LIMIT: usize = 2;
const REGISTRY_RETRY: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct CheckoutPipeline(Arc<Inner>);
struct Inner {
    execution: GitExecution,
    registry: WorkspaceRegistry,
    state: Mutex<State>,
    jobs: Arc<Semaphore>,
    background: Semaphore,
    changed: broadcast::Sender<()>,
}
#[derive(Default)]
struct State {
    stopped: bool,
    observers: usize,
    generation: u64,
    next_id: u64,
    targets: HashMap<String, Option<String>>,
    discovering: HashMap<String, u64>,
    retries: HashMap<String, Retry>,
    next_poll: Option<Instant>,
    #[cfg(target_os = "linux")]
    watches: checkout_watch::Watches,
    roots: HashMap<String, Root>,
}
struct Retry {
    due: Instant,
    delay: Duration,
}
struct Root {
    id: u64,
    version: u64,
    payload: Option<Fact>,
    wake: Arc<Notify>,
    #[cfg(target_os = "linux")]
    edited: Arc<std::sync::atomic::AtomicBool>,
    due: Option<Instant>,
    delay: Duration,
}
struct Fact {
    value: Value,
    fence: BranchPatchFence,
}
impl Root {
    fn revoke(&mut self) {
        self.version = self.version.wrapping_add(1);
        if let Some(fact) = self.payload.take() {
            fact.fence.invalidate();
        }
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        self.revoke();
        // Release a retired worker even if its next poll was far in the future.
        self.wake.notify_one();
    }
}
impl State {
    // Failed probes and status reads share one slot per 200ms. Always pick
    // the earliest deadline so neither class can starve the other.
    fn poll_due(&mut self, now: Instant, pending: &mut Vec<String>) {
        if self.next_poll.is_some_and(|next| next > now) {
            return;
        }
        let retry = self
            .retries
            .iter()
            .filter(|(cwd, retry)| retry.due <= now && !self.discovering.contains_key(*cwd))
            .min_by_key(|(_, retry)| retry.due);
        let status = self
            .roots
            .values_mut()
            .filter_map(|root| Some((root.due.filter(|due| *due <= now)?, root)))
            .min_by_key(|(due, _)| *due);
        if let Some((due, root)) = status
            && retry.is_none_or(|(_, retry)| due <= retry.due)
        {
            root.due = None;
            root.delay = (root.delay * 2).min(RETRY_MAX);
            root.wake.notify_one();
        } else if let Some((cwd, _)) = retry {
            pending.push(cwd.clone());
        } else {
            return;
        }
        self.next_poll = Some(now + POLL_SPACING);
    }

    fn retire(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.targets.clear();
        self.retries.clear();
        self.next_poll = None;
        #[cfg(target_os = "linux")]
        {
            self.watches = checkout_watch::Watches::default();
        }
        // In-flight discovery keeps its job budget until Git has completed.
        self.roots.clear();
    }
}

/// Dropping the final lease retires all facts without waiting for disk or Git.
/// Already admitted reads retain their execution/job permits until reaped.
pub struct CheckoutObservation(Weak<Inner>);
impl Drop for CheckoutObservation {
    fn drop(&mut self) {
        let Some(inner) = self.0.upgrade() else {
            return;
        };
        let mut state = inner.state.lock().unwrap();
        state.observers -= 1;
        if state.observers == 0 {
            state.retire();
        }
    }
}

impl CheckoutPipeline {
    pub fn new(execution: GitExecution, registry: impl Into<WorkspaceRegistry>) -> Self {
        let pipeline = Self(Arc::new(Inner {
            execution,
            registry: registry.into(),
            state: Mutex::new(State::default()),
            jobs: Arc::new(Semaphore::new(TARGET_LIMIT)),
            background: Semaphore::new(BACKGROUND_LIMIT),
            changed: broadcast::channel(256).0,
        }));
        let mut invalidations = pipeline.0.execution.subscribe_invalidations();
        let weak = Arc::downgrade(&pipeline.0);
        tokio::spawn(async move {
            while let Ok(()) | Err(broadcast::error::RecvError::Lagged(_)) =
                invalidations.recv().await
            {
                let Some(inner) = weak.upgrade() else { break };
                CheckoutPipeline(inner).invalidate();
            }
        });
        let weak = Arc::downgrade(&pipeline.0);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            loop {
                tick.tick().await;
                let Some(inner) = weak.upgrade() else { break };
                if inner.state.lock().unwrap().stopped {
                    break;
                }
                CheckoutPipeline(inner).reconcile();
            }
        });
        let weak = Arc::downgrade(&pipeline.0);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                let Some(inner) = weak.upgrade() else { break };
                if inner.state.lock().unwrap().stopped {
                    break;
                }
                let records = inner.registry.list_active();
                let patches = {
                    let state = inner.state.lock().unwrap();
                    records
                        .into_iter()
                        .filter_map(|record| {
                            let cwd = record["cwd"].as_str()?;
                            let root = state.targets.get(cwd)?.as_ref()?;
                            let fact = state.roots.get(root)?.payload.as_ref()?;
                            if !fact.fence.is_current()
                                || fact.value["isGit"] != true
                                || record["branch"] == fact.value["currentBranch"]
                            {
                                return None;
                            }
                            Some(BranchPatch {
                                cwd: cwd.to_owned(),
                                branch: fact.value["currentBranch"].clone(),
                                fence: Some(fact.fence.clone()),
                                expected_record: record,
                            })
                        })
                        .take(TARGET_LIMIT)
                        .collect::<Vec<_>>()
                };
                if !patches.is_empty() && inner.registry.patch_branches(patches).await.is_err() {
                    // Retry from fresh records/facts after a shared backoff.
                    tokio::time::sleep(REGISTRY_RETRY).await;
                }
            }
        });
        pipeline
    }

    pub fn observe(&self) -> CheckoutObservation {
        self.0.state.lock().unwrap().observers += 1;
        CheckoutObservation(Arc::downgrade(&self.0))
    }

    // Only memory snapshots and short critical sections; all path/Git work is
    // performed by independently admitted jobs after releasing this lock.
    fn reconcile(&self) {
        #[cfg(target_os = "linux")]
        {
            let watches = self.0.state.lock().unwrap().watches.clone();
            watches.poll();
        }
        let desired: HashSet<String> = self
            .0
            .registry
            .list_active()
            .into_iter()
            .filter(|r| matches!(r["kind"].as_str(), Some("local_checkout" | "worktree")))
            .filter_map(|r| r["cwd"].as_str().map(str::to_owned))
            .take(TARGET_LIMIT)
            .collect();
        let mut state = self.0.state.lock().unwrap();
        if state.stopped || state.observers == 0 {
            return;
        }
        for (cwd, id) in &mut state.discovering {
            if !desired.contains(cwd) {
                // Keep the job admitted, but revoke its target identity even if
                // the same cwd is reintroduced before discovery completes.
                *id = 0;
            }
        }
        state.retries.retain(|cwd, _| desired.contains(cwd));
        state.targets.retain(|cwd, _| desired.contains(cwd));
        for cwd in desired {
            state.targets.entry(cwd).or_default();
        }
        let roots: HashSet<String> = state.targets.values().flatten().cloned().collect();
        state.roots.retain(|root, _| roots.contains(root));
        let mut pending: Vec<String> = state
            .targets
            .iter()
            .filter(|(cwd, root)| {
                root.is_none()
                    && !state.discovering.contains_key(*cwd)
                    && !state.retries.contains_key(*cwd)
            })
            .map(|(cwd, _)| cwd.clone())
            .collect();
        let now = Instant::now();
        #[cfg(target_os = "linux")]
        for root in state.roots.values_mut() {
            // Coalesce bursts without pushing back an existing deadline.
            // Keep hints that arrive during a read for the next tick.
            if let Some(due) = &mut root.due
                && root
                    .edited
                    .swap(false, std::sync::atomic::Ordering::Relaxed)
            {
                *due = (*due).min(now + Duration::from_millis(600));
            }
        }
        state.poll_due(now, &mut pending);
        for cwd in pending {
            let Ok(job) = self.0.jobs.clone().try_acquire_owned() else {
                break;
            };
            state.next_id += 1;
            let id = state.next_id;
            let generation = state.generation;
            state.discovering.insert(cwd.clone(), id);
            let pipeline = self.clone();
            tokio::spawn(async move {
                pipeline.discover(cwd, id, generation, job).await;
            });
        }
    }

    async fn discover(&self, cwd: String, id: u64, generation: u64, job: OwnedSemaphorePermit) {
        let root = {
            let _background = self.0.background.acquire().await.unwrap();
            let _permit = self.0.execution.permit().await;
            self.0.execution.service().probe(&cwd).await.ok()
        };
        let mut state = self.0.state.lock().unwrap();
        let current_discovery = state.discovering.remove(&cwd) == Some(id);
        if !current_discovery
            || state.stopped
            || state.observers == 0
            || state.generation != generation
        {
            return;
        }
        let Some(repo) = root else {
            let delay = state
                .retries
                .get(&cwd)
                .map_or(RETRY_MIN, |old| (old.delay * 2).min(RETRY_MAX));
            state.retries.insert(
                cwd,
                Retry {
                    due: Instant::now() + delay,
                    delay,
                },
            );
            return;
        };
        let root = repo.root.to_string_lossy().into_owned();
        state.retries.remove(&cwd);
        state.targets.insert(cwd, Some(root.clone()));
        if state.roots.contains_key(&root) {
            // A newly discovered alias can replay an existing canonical fact.
            let _ = self.0.changed.send(());
            return;
        }
        let wake = Arc::new(Notify::new());
        #[cfg(target_os = "linux")]
        let edited = Arc::new(std::sync::atomic::AtomicBool::new(false));
        #[cfg(target_os = "linux")]
        let watches = state.watches.clone();
        state.roots.insert(
            root.clone(),
            Root {
                id,
                version: 0,
                payload: None,
                wake: wake.clone(),
                #[cfg(target_os = "linux")]
                edited: edited.clone(),
                due: None,
                delay: RETRY_MIN,
            },
        );
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            let _job = job;
            #[cfg(target_os = "linux")]
            {
                watches
                    .register(
                        repo.root.clone(),
                        repo.git_dir.clone(),
                        Arc::downgrade(&edited),
                    )
                    .await;
                drop(edited);
                drop(watches);
            }
            loop {
                let Some(inner) = weak.upgrade() else { break };
                let background = inner.background.acquire().await.unwrap();
                let (fence, version) = {
                    let mut state = inner.state.lock().unwrap();
                    let Some(current) = state.roots.get_mut(&root).filter(|r| r.id == id) else {
                        break;
                    };
                    current.due = None;
                    (
                        BranchPatchFence::from_epoch(inner.execution.fact_epoch()),
                        current.version,
                    )
                };
                let request =
                    json!({"type":"checkout_status_request", "requestId":"pump", "cwd":root});
                let response = crate::git_routes::route(&inner.execution, &request).await;
                drop(background);
                if let Ok(response) = response {
                    let payload = response["payload"].clone();
                    // A rename can expose intermediate refs. Serialize only
                    // publication with writes, after releasing the Git permit.
                    // A write that won the queue invalidates this sample's fence.
                    let _queue = inner
                        .execution
                        .mutations()
                        .lock_repository(&repo.common_dir)
                        .await;
                    let mut state = inner.state.lock().unwrap();
                    let Some(current) = state.roots.get_mut(&root).filter(|r| r.id == id) else {
                        break;
                    };
                    // The execution epoch is advanced synchronously by mutation,
                    // before its asynchronous invalidation notification arrives.
                    if current.version == version
                        && fence.is_current()
                        && payload["error"].is_null()
                    {
                        let changed = current
                            .payload
                            .as_ref()
                            .is_none_or(|old| !old.fence.is_current() || old.value != payload);
                        if changed {
                            current.delay = RETRY_MIN;
                            current.revoke();
                            current.payload = Some(Fact {
                                value: payload,
                                fence,
                            });
                            let _ = inner.changed.send(());
                        }
                    }
                }
                {
                    let mut state = inner.state.lock().unwrap();
                    let Some(current) = state.roots.get_mut(&root).filter(|r| r.id == id) else {
                        break;
                    };
                    current.due = Some(Instant::now() + current.delay);
                }
                // notify_one retains a permit if invalidation or retirement
                // happened while Git was running. Do not keep the daemon alive.
                drop(inner);
                wake.notified().await;
            }
        });
    }

    pub fn latest(&self, cwd: &str) -> Option<Value> {
        let state = self.0.state.lock().unwrap();
        let root = state.targets.get(cwd)?.as_ref()?;
        let fact = state.roots.get(root)?.payload.as_ref()?;
        fact.fence.is_current().then(|| fact.value.clone())
    }

    /// Status is a replaceable snapshot, not the registry's durable event log.
    /// Enqueue and initial replay use this same short memory fence; callbacks
    /// must be synchronous and must never reenter the pipeline.
    pub(crate) fn visit_latest(&self, mut visit: impl FnMut(&str, &Value)) {
        let state = self.0.state.lock().unwrap();
        for (cwd, root) in &state.targets {
            let Some(fact) = root
                .as_ref()
                .and_then(|r| state.roots.get(r))
                .and_then(|r| r.payload.as_ref())
            else {
                continue;
            };
            if fact.fence.is_current() {
                visit(cwd, &fact.value);
            }
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.0.changed.subscribe()
    }
    pub fn invalidate(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.retries.clear();
        for root in state.roots.values_mut() {
            root.revoke();
            root.delay = RETRY_MIN;
            root.due = None;
            root.wake.notify_one();
        }
    }
    pub fn shutdown(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.stopped = true;
        state.retire();
    }
}

#[cfg(test)]
#[path = "checkout_pipeline_tests.rs"]
mod tests;
