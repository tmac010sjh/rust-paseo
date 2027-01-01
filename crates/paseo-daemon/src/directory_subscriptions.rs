//! Connection-owned directory snapshots and change-driven, filtered projections.
use super::SessionContext;
use crate::{
    discovery_page::Candidate,
    dispatch::{DispatchError, Result, SessionDispatcher, reply},
};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{Arc, Weak, atomic::Ordering},
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
};
use uuid::Uuid;

pub(super) struct Owner {
    family: String,
    generation: Uuid,
    workspace_progress: Option<WorkspaceProgress>,
    task: JoinHandle<()>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// One handle for the subscription and one for its observer. Either can end
// first: aborting a task only schedules its cancellation, so release must
// wake pending renames even if the observer has not run again.
struct WorkspaceProgress(watch::Sender<Option<u64>>);

impl WorkspaceProgress {
    fn pair(sequence: u64) -> (Self, Self) {
        let (tx, _) = watch::channel(Some(sequence));
        (Self(tx.clone()), Self(tx))
    }

    fn advance(&self, sequence: u64) {
        // A refresh racing release must never reopen a closed subscription.
        self.0.send_modify(|seen| *seen = seen.map(|_| sequence));
    }
}

impl Drop for WorkspaceProgress {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

// Keep one fingerprint per matching ID, not a second copy of all AgentSnapshots.
// Membership is independent of the initial page and its sort cursor.
#[derive(PartialEq)]
struct Stamp {
    digest: u64,
    project_id: Option<String>,
}

type Index = BTreeMap<String, Stamp>;

fn index(rows: &[Candidate], workspaces: bool, context: &SessionContext) -> Index {
    let legacy = workspaces && context.legacy_workspace_directory();
    rows.iter()
        .map(|row| {
            let entry = &row.entry;
            let record = if workspaces { entry } else { &entry["agent"] };
            let mut hash = DefaultHasher::new();
            // Hash what this client sees. Keep the original status for paging,
            // and ignore timestamp-only commits on the 0.18 directory.
            if legacy {
                let mut visible = entry.clone();
                SessionContext::legacy_workspace_row(&mut visible);
                visible.hash(&mut hash);
            } else {
                entry.hash(&mut hash);
            }
            (
                record["id"].as_str().expect("directory ID").to_owned(),
                Stamp {
                    digest: hash.finish(),
                    project_id: entry["projectId"].as_str().map(str::to_owned),
                },
            )
        })
        .collect()
}

struct Changes {
    agents: watch::Receiver<()>,
    phases: watch::Receiver<()>,
    projects: broadcast::Receiver<paseo_storage::RegistryCommit>,
    workspaces: broadcast::Receiver<paseo_storage::RegistryCommit>,
    children: broadcast::Receiver<Arc<Value>>,
}

impl Changes {
    fn new(dispatcher: &SessionDispatcher) -> Self {
        let storage = dispatcher.storage();
        Self {
            agents: storage.agents.subscribe_changes(),
            phases: dispatcher.manager().subscribe_phases(),
            projects: storage.projects.subscribe_commits(),
            workspaces: storage.workspaces.subscribe_commits(),
            children: dispatcher.child_events(),
        }
    }

    async fn changed(&mut self) -> bool {
        // Lag is safe: the next projection reconciles all current memberships.
        use broadcast::error::RecvError::Closed;
        tokio::select! {
            event = self.agents.changed() => event.is_ok(),
            event = self.phases.changed() => event.is_ok(),
            event = self.projects.recv() => !matches!(event, Err(Closed)),
            event = self.workspaces.recv() => !matches!(event, Err(Closed)),
            event = self.children.recv() => !matches!(event, Err(Closed)),
        }
    }
}

fn validated(message: Value) -> Result<Value> {
    let wire: DaemonSessionMessage = serde_json::from_value(message)
        .map_err(|_| DispatchError::internal("Invalid directory response"))?;
    Ok(serde_json::to_value(wire).expect("protocol model serializes"))
}

impl SessionContext {
    // Wait only for this session's workspace projections, without retaining
    // either the subscription or the observer.
    pub(crate) async fn wait_for_workspace_updates(&self, sequence: u64) {
        let observers: Vec<_> = self
            .directories
            .lock()
            .unwrap()
            .values()
            .filter_map(|owner| owner.workspace_progress.as_ref())
            .map(|progress| progress.0.subscribe())
            .collect();
        for mut progress in observers {
            let _ = progress
                .wait_for(|seen| seen.is_none_or(|value| value >= sequence))
                .await;
        }
    }

    pub(crate) async fn subscribe_directory(
        self: &Arc<Self>,
        dispatcher: Arc<SessionDispatcher>,
        request: &Value,
    ) -> Result<()> {
        let family = request["type"]
            .as_str()
            .expect("validated directory request");
        let workspaces = family == "fetch_workspaces_request";
        let generation = Uuid::new_v4();
        let id = request["subscribe"]["subscriptionId"]
            .as_str()
            .map(str::trim)
            .filter(|id| !self.owned && !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if workspaces {
                    generation.to_string()
                } else {
                    format!("sub_{}", generation.simple())
                }
            });
        let delivery = Delivery {
            context: Arc::downgrade(self),
            id: id.clone(),
            generation,
        };
        let observer: std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
        let mut workspace_progress = None;
        let mut response = if family == "workspace.label.list.request" {
            let (page, changes) = dispatcher.subscribe_labels(request);
            observer = Box::pin(delivery.labels(changes));
            page
        } else {
            // Subscribe before the first read. Commits racing the bootstrap will
            // wake the producer even if they happen before the ACK is queued.
            let changes = Changes::new(&dispatcher);
            let progress = workspaces.then(|| {
                let (owner, observer) =
                    WorkspaceProgress::pair(dispatcher.storage().workspaces.commit_sequence());
                workspace_progress = Some(owner);
                observer
            });
            let (rows, empty) = dispatcher.directory_rows(request).await?;
            observer = Box::pin(
                Observer {
                    changes,
                    dispatcher,
                    delivery,
                    request: request.clone(),
                    workspaces,
                    progress,
                    previous: index(&rows, workspaces, self),
                }
                .run(),
            );
            SessionDispatcher::directory_page(request, rows, empty)?
        };
        response["payload"]["subscriptionId"] = json!(id);
        self.filter_workspace_status(&mut response);
        let response = validated(response)?;
        let mut owners = self.directories.lock().unwrap();
        if self.closed.load(Ordering::Acquire) || (self.owned && owners.len() >= 32) {
            return Err(DispatchError::conflict(
                "Directory subscription unavailable",
            ));
        }
        if !self.owned {
            if owners.get(&id).is_some_and(|owner| owner.family != family) {
                return Err(DispatchError::conflict("Subscription ID already in use"));
            }
            owners.retain(|_, owner| owner.family != family);
        }
        self.outbound.try_send(response).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        owners.insert(
            id,
            Owner {
                family: family.to_owned(),
                generation,
                workspace_progress,
                task: tokio::spawn(observer),
            },
        );
        Ok(())
    }
}

struct Delivery {
    context: Weak<SessionContext>,
    id: String,
    generation: Uuid,
}

struct Observer {
    dispatcher: Arc<SessionDispatcher>,
    delivery: Delivery,
    request: Value,
    workspaces: bool,
    progress: Option<WorkspaceProgress>,
    previous: Index,
    changes: Changes,
}

impl Observer {
    async fn run(mut self) {
        while self.changes.changed().await {
            if self.refresh().await.is_err() {
                self.delivery.stop();
                break;
            }
        }
    }

    async fn refresh(&mut self) -> Result<()> {
        // A commit during the read belongs to the next refresh. Advance only
        // after every matching update has been enqueued, including removals.
        let sequence = self.dispatcher.storage().workspaces.commit_sequence();
        let (rows, empty) = self.dispatcher.directory_rows(&self.request).await?;
        let Some(context) = self.delivery.context.upgrade() else {
            return Ok(());
        };
        let current = index(&rows, self.workspaces, &context);
        for row in rows {
            let mut entry = row.entry;
            let key = if self.workspaces {
                &entry["id"]
            } else {
                &entry["agent"]["id"]
            };
            let key = key.as_str().expect("directory ID");
            if self.previous.get(key) == current.get(key) {
                continue;
            }
            let payload = if self.workspaces {
                json!({"kind":"upsert","workspace":entry})
            } else {
                entry["kind"] = json!("upsert");
                entry
            };
            self.publish(payload)?;
        }
        for (id, stamp) in &self.previous {
            if current.contains_key(id) {
                continue;
            }
            let mut payload = if self.workspaces {
                json!({"kind":"remove","id":id})
            } else {
                json!({"kind":"remove","agentId":id})
            };
            if let Some(project_id) = &stamp.project_id {
                if let Some(project) = empty.iter().find(|p| p["projectId"] == *project_id) {
                    payload["emptyProject"] = project.clone();
                } else if self
                    .dispatcher
                    .storage()
                    .projects
                    .get(project_id)
                    .is_none_or(|p| !p["archivedAt"].is_null())
                {
                    payload["removedProjectId"] = json!(project_id);
                }
            }
            self.publish(payload)?;
        }
        self.previous = current;
        if let Some(progress) = &self.progress {
            progress.advance(sequence);
        }
        Ok(())
    }

    fn publish(&self, payload: Value) -> Result<()> {
        self.delivery.publish(
            if self.workspaces {
                "workspace_update"
            } else {
                "agent_update"
            },
            payload,
        )
    }
}

impl Delivery {
    fn stop(&self) {
        if let Some(context) = self.context.upgrade() {
            context.stopping.send_replace(true);
        }
    }

    async fn labels(self, mut changes: broadcast::Receiver<Arc<Value>>) {
        loop {
            match changes.recv().await {
                Ok(change) => {
                    if self
                        .publish("workspace.label.update", (*change).clone())
                        .is_ok()
                    {
                        continue;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return,
                Err(broadcast::error::RecvError::Lagged(_)) => {}
            }
            // A missed catalog sequence is not a replaceable snapshot.
            self.stop();
            return;
        }
    }

    fn publish(&self, kind: &str, mut payload: Value) -> Result<()> {
        let Some(context) = self.context.upgrade() else {
            return Ok(());
        };
        if context.owned {
            payload["subscriptionId"] = json!(self.id);
        }
        let mut message = reply(kind, payload);
        context.filter_workspace_status(&mut message);
        let message = validated(message)?;
        // Release/replacement and the nonblocking enqueue share a single fence.
        // A legacy client may reuse the same ID for a new query.
        let owners = context.directories.lock().unwrap();
        if owners
            .get(&self.id)
            .is_some_and(|owner| owner.generation == self.generation)
        {
            context
                .outbound
                .try_send(message)
                .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "directory_generation_tests.rs"]
mod directory_generation_tests;
