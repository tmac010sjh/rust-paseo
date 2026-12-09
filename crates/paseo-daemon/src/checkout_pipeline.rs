//! Shared canonical-worktree facts and a separate conditional directory sink.
//! Disk admission never lies on the status publication path.
use crate::git_execution::GitExecution;
use paseo_storage::{BranchPatch, JsonRegistry};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, broadcast};

#[derive(Clone)]
pub struct CheckoutPipeline(Arc<Inner>);
struct Inner {
    execution: GitExecution,
    registry: JsonRegistry,
    state: Mutex<State>,
    wake: Notify,
    changed: broadcast::Sender<(String, Value)>,
}
#[derive(Default)]
struct State {
    stopped: bool,
    roots: HashMap<String, Fact>,
    discovering: HashSet<String>,
}
#[derive(Default)]
struct Fact {
    epoch: u64,
    payload: Option<Value>,
}
impl CheckoutPipeline {
    pub fn new(execution: GitExecution, registry: JsonRegistry) -> Self {
        let pipeline = Self(Arc::new(Inner {
            execution,
            registry,
            state: Mutex::new(State::default()),
            wake: Notify::new(),
            changed: broadcast::channel(256).0,
        }));
        let mut invalidations = pipeline.0.execution.subscribe_invalidations();
        let weak = Arc::downgrade(&pipeline.0);
        tokio::spawn(async move {
            while invalidations.recv().await.is_ok() {
                let Some(inner) = weak.upgrade() else { break };
                CheckoutPipeline(inner).invalidate();
            }
        });
        let weak = Arc::downgrade(&pipeline.0);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(500));
            loop {
                tick.tick().await;
                let Some(inner) = weak.upgrade() else { break };
                if inner.state.lock().unwrap().stopped {
                    break;
                }
                // Discovery is independent per target. A suspended Git operation
                // cannot stop discovery/publication for a healthy worktree.
                for record in inner.registry.list_active().into_iter().take(256) {
                    if !matches!(record["kind"].as_str(), Some("local_checkout" | "worktree")) {
                        continue;
                    }
                    let Some(cwd) = record["cwd"].as_str().map(str::to_owned) else {
                        continue;
                    };
                    {
                        let mut state = inner.state.lock().unwrap();
                        if state.discovering.len() >= 256 || !state.discovering.insert(cwd.clone())
                        {
                            continue;
                        }
                    }
                    let pipeline = CheckoutPipeline(inner.clone());
                    tokio::spawn(async move {
                        pipeline.discover(cwd.clone()).await;
                        pipeline.0.state.lock().unwrap().discovering.remove(&cwd);
                    });
                }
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
                let mut patches = Vec::new();
                {
                    // The second epoch fence is the enqueue/snapshot fence.
                    // No async I/O or queue wait occurs under this lock.
                    let state = inner.state.lock().unwrap();
                    for record in inner.registry.list_active().into_iter().take(256) {
                        let Some(cwd) = record["cwd"].as_str() else {
                            continue;
                        };
                        let payload = state
                            .roots
                            .values()
                            .filter_map(|f| f.payload.as_ref())
                            .find(|p| p["repoRoot"] == cwd);
                        let Some(payload) = payload else { continue };
                        if record["branch"] != payload["currentBranch"] {
                            patches.push(BranchPatch {
                                expected_record: record.clone(),
                                cwd: cwd.to_owned(),
                                branch: payload["currentBranch"].clone(),
                            });
                        }
                    }
                }
                if !patches.is_empty() && inner.registry.patch_branches(patches).await.is_err() {
                    // One file error fails the complete batch. Re-read records
                    // and latest facts after a shared backoff, never stale retry.
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        });
        pipeline
    }
    async fn discover(&self, cwd: String) {
        let root = {
            let _permit = self.0.execution.permit().await;
            let Ok(repo) = self.0.execution.service().probe(&cwd).await else {
                return;
            };
            repo.root.to_string_lossy().into_owned()
        };
        {
            let mut state = self.0.state.lock().unwrap();
            if state.stopped || state.roots.contains_key(&root) || state.roots.len() >= 256 {
                return;
            }
            state.roots.insert(root.clone(), Fact::default());
        }
        let weak = Arc::downgrade(&self.0);
        tokio::spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else { break };
                let epoch = {
                    let state = inner.state.lock().unwrap();
                    if state.stopped {
                        break;
                    }
                    state.roots[&root].epoch
                };
                let request =
                    json!({"type":"checkout_status_request", "requestId":"pump", "cwd":root});
                if let Ok(response) = crate::git_routes::route(&inner.execution, &request).await {
                    let payload = response["payload"].clone();
                    let mut state = inner.state.lock().unwrap();
                    if state.stopped {
                        break;
                    }
                    let fact = state.roots.get_mut(&root).unwrap();
                    // Reject a pre-mutation load before both publication and
                    // making the payload eligible for the independent sink.
                    if fact.epoch == epoch && payload["error"].is_null() {
                        let changed = fact.payload.as_ref() != Some(&payload);
                        fact.payload = Some(payload.clone());
                        if changed {
                            let _ = inner.changed.send((root.clone(), payload));
                        }
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(500)) => {},
                    _ = inner.wake.notified() => {},
                }
            }
        });
    }
    pub fn latest(&self, cwd: &str) -> Option<Value> {
        self.0
            .state
            .lock()
            .unwrap()
            .roots
            .get(cwd)
            .and_then(|f| f.payload.clone())
    }
    pub fn subscribe(&self) -> broadcast::Receiver<(String, Value)> {
        self.0.changed.subscribe()
    }
    pub fn invalidate(&self) {
        for fact in self.0.state.lock().unwrap().roots.values_mut() {
            fact.epoch = fact.epoch.wrapping_add(1);
            fact.payload = None;
        }
        self.0.wake.notify_waiters();
    }
    pub fn shutdown(&self) {
        self.0.state.lock().unwrap().stopped = true;
        self.0.wake.notify_waiters();
    }
}
