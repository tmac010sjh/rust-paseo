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

const TARGET_LIMIT: usize = 256;
const RETRY_MIN: Duration = Duration::from_secs(5);
const RETRY_MAX: Duration = Duration::from_secs(15);
const POLL_SPACING: Duration = Duration::from_millis(200);
const POLL: Duration = Duration::from_millis(500);

#[derive(Clone)]
pub struct CheckoutPipeline(Arc<Inner>);
struct Inner {
    execution: GitExecution,
    registry: WorkspaceRegistry,
    state: Mutex<State>,
    jobs: Arc<Semaphore>,
    wake: Notify,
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
impl State {
    fn retire(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.targets.clear();
        self.retries.clear();
        self.next_poll = None;
        // In-flight discovery keeps its job budget until Git has completed.
        for root in self.roots.values_mut() {
            root.revoke();
        }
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
            inner.wake.notify_waiters();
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
            wake: Notify::new(),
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
                    tokio::time::sleep(POLL).await;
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
        state.roots.retain(|root, fact| {
            if roots.contains(root) {
                true
            } else {
                fact.revoke();
                false
            }
        });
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
        // Admit only the oldest due retry. Newly registered directories never
        // wait behind missing paths or invalid repositories.
        let now = Instant::now();
        if state.next_poll.is_none_or(|next| next <= now)
            && let Some((cwd, _)) = state
                .retries
                .iter()
                .filter(|(cwd, retry)| retry.due <= now && !state.discovering.contains_key(*cwd))
                .min_by_key(|(_, retry)| retry.due)
        {
            pending.push(cwd.clone());
            state.next_poll = Some(now + POLL_SPACING);
        }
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
            let _permit = self.0.execution.permit().await;
            self.0
                .execution
                .service()
                .probe(&cwd)
                .await
                .ok()
                .map(|repo| {
                    (
                        repo.root.to_string_lossy().into_owned(),
                        repo.common_dir.clone(),
                    )
                })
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
        let Some((root, common_dir)) = root else {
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
        state.retries.remove(&cwd);
        state.targets.insert(cwd, Some(root.clone()));
        if state.roots.contains_key(&root) {
            // A newly discovered alias can replay an existing canonical fact.
            let _ = self.0.changed.send(());
            return;
        }
        state.roots.insert(
            root.clone(),
            Root {
                id,
                version: 0,
                payload: None,
            },
        );
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            let _job = job;
            loop {
                let Some(inner) = weak.upgrade() else { break };
                let (fence, version) = {
                    let state = inner.state.lock().unwrap();
                    let Some(current) = state.roots.get(&root).filter(|r| r.id == id) else {
                        break;
                    };
                    if state.stopped {
                        break;
                    }
                    (
                        BranchPatchFence::from_epoch(inner.execution.fact_epoch()),
                        current.version,
                    )
                };
                let request =
                    json!({"type":"checkout_status_request", "requestId":"pump", "cwd":root});
                if let Ok(response) = crate::git_routes::route(&inner.execution, &request).await {
                    let payload = response["payload"].clone();
                    // A rename can expose intermediate refs. Serialize only
                    // publication with writes, after releasing the Git permit.
                    // A write that won the queue invalidates this sample's fence.
                    let _queue = inner
                        .execution
                        .mutations()
                        .lock_repository(&common_dir)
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
                            current.revoke();
                            current.payload = Some(Fact {
                                value: payload,
                                fence,
                            });
                            let _ = inner.changed.send(());
                        }
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(POLL) => {},
                    _ = inner.wake.notified() => {},
                }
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
        }
        self.0.wake.notify_waiters();
    }
    pub fn shutdown(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.stopped = true;
        state.retire();
        self.0.wake.notify_waiters();
    }
}

#[cfg(test)]
#[path = "checkout_pipeline_tests.rs"]
mod tests;
