//! v0.21 workspace label RPCs. The store owns normalization, conflict checks,
//! affected counts, journal recovery and the two-file transaction. The daemon
//! owns the per-boot catalog cursor and connection-independent change stream.
use super::{DispatchError, Result, WorkspaceRegistry, reply, text};
use paseo_storage::{
    JsonRegistry, WorkspaceLabelDefinition, WorkspaceLabelError, WorkspaceLabelStore,
};
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::broadcast;
use uuid::Uuid;

const JOURNAL: usize = 256;

impl From<WorkspaceLabelError> for DispatchError {
    fn from(error: WorkspaceLabelError) -> Self {
        let code = error.code();
        match error {
            WorkspaceLabelError::Storage(_) => {
                Self::coded(code, "Workspace label operation failed")
            }
            _ => Self::coded(code, error.to_string()),
        }
    }
}

#[derive(Clone)]
pub(super) struct Labels {
    store: WorkspaceLabelStore,
    file: PathBuf,
    sequence: Arc<Mutex<Sequence>>,
}

struct Sequence {
    labels: Vec<WorkspaceLabelDefinition>,
    generation: String,
    head: u64,
    journal: VecDeque<Arc<Value>>,
    changes: broadcast::Sender<Arc<Value>>,
}

impl Labels {
    pub(super) async fn open(home: &Path) -> Result<Self> {
        // Recover any prepared journal BEFORE JsonRegistry caches the rows.
        let store = WorkspaceLabelStore::open(home).await?;
        let labels = store.list().await?;
        Ok(Self {
            store,
            file: home.join("projects/workspaces.json"),
            sequence: Arc::new(Mutex::new(Sequence {
                labels,
                generation: Uuid::new_v4().to_string(),
                head: 0,
                journal: VecDeque::new(),
                changes: broadcast::channel(JOURNAL).0,
            })),
        })
    }

    pub(super) fn list(&self, request: &Value) -> Value {
        self.sequence.lock().unwrap().page(request)
    }

    pub(super) fn subscribe(&self, request: &Value) -> (Value, broadcast::Receiver<Arc<Value>>) {
        // One memory fence: no event can be included in the page AND queued,
        // or missed between the page and attaching the receiver.
        let sequence = self.sequence.lock().unwrap();
        (sequence.page(request), sequence.changes.subscribe())
    }

    pub(super) async fn route(
        &self,
        registry: &WorkspaceRegistry,
        request: &Value,
    ) -> Result<Value> {
        let mut blocked = registry.lock().await;
        if *blocked {
            return Err(WorkspaceLabelError::StorageUncertain.into());
        }
        if request["type"] == "workspace.label.delete.inspect.request" {
            let count = self
                .store
                .count_affected_workspaces(text(request, "name")?)
                .await?;
            return Ok(reply(
                "workspace.label.delete.inspect.response",
                json!({
                    "requestId":request["requestId"], "affectedWorkspaceCount":count
                }),
            ));
        }
        let this = self.clone();
        let registry = registry.clone();
        let request = request.clone();
        // RPC cancellation must not strand a durable commit behind a stale
        // index or release the write lease while spawn_blocking still runs.
        tokio::spawn(async move {
            *blocked = true;
            let (response, rows_changed) = match this.mutate(&registry, &request).await {
                Ok(result) => result,
                Err(error) => {
                    *blocked = error.code == WorkspaceLabelError::StorageUncertain.code();
                    return Err(error);
                }
            };
            // Never issue a second write. Open and validate the complete new
            // image before replacing the reader view. A failed reload leaves
            // writers fenced until the next open/recovery.
            let catalog = this
                .store
                .list()
                .await
                .map_err(|_| WorkspaceLabelError::StorageUncertain)?;
            let install = if rows_changed {
                let index = JsonRegistry::open(&this.file, "workspaceId")
                    .await
                    .map_err(|_| WorkspaceLabelError::StorageUncertain)?;
                Some(registry.prepare_install(index))
            } else {
                None
            };
            // A workspace subscriber can react on another worker immediately.
            // Fence catalog reads before exposing the new assignments; publish
            // the catalog event only when its assignments are already visible.
            let mut sequence = this.sequence.lock().unwrap();
            if let Some(install) = install {
                install();
            }
            sequence.publish(catalog);
            *blocked = false;
            Ok(response)
        })
        .await
        .map_err(|_| DispatchError::internal("Workspace label worker stopped"))?
    }

    async fn mutate(&self, registry: &WorkspaceRegistry, request: &Value) -> Result<(Value, bool)> {
        let (kind, mut payload, changed) = match text(request, "type")? {
            "workspace.label.assignment.set.request" => {
                let id = text(request, "workspaceId")?;
                let label = serde_json::from_value(request["label"].clone())
                    .map_err(|_| DispatchError::invalid("Invalid workspace label"))?;
                let assigned = request["assigned"]
                    .as_bool()
                    .ok_or_else(|| DispatchError::invalid("Invalid assignment"))?;
                let result = self.store.set_assignment(id, label, assigned).await?;
                let current = registry.get(id);
                let previous = current
                    .as_ref()
                    .and_then(|ws| ws.get("labels"))
                    .and_then(Value::as_array);
                let changed = !previous
                    .into_iter()
                    .flatten()
                    .eq(result.workspace_labels.iter());
                (
                    "workspace.label.assignment.set.response",
                    json!(result),
                    changed,
                )
            }
            "workspace.label.update.request" => {
                let color = serde_json::from_value(request["color"].clone())
                    .map_err(|_| DispatchError::invalid("Invalid label color"))?;
                let result = self
                    .store
                    .update(text(request, "name")?, request["newName"].as_str(), color)
                    .await?;
                (
                    "workspace.label.update.response",
                    json!(result),
                    result.affected_workspace_count > 0,
                )
            }
            "workspace.label.delete.request" => {
                let count = self.store.delete(text(request, "name")?).await?;
                (
                    "workspace.label.delete.response",
                    json!({"affectedWorkspaceCount":count}),
                    count > 0,
                )
            }
            _ => return Err(DispatchError::unsupported("Unknown label operation")),
        };
        payload["requestId"] = request["requestId"].clone();
        Ok((reply(kind, payload), changed))
    }
}

impl Sequence {
    fn publish(&mut self, labels: Vec<WorkspaceLabelDefinition>) {
        // rp-9r preserves order. A single RPC appends one definition, edits
        // one in place, or removes one. Compare canonical display names, never
        // caller spelling, and do not advance the cursor for assignment-only writes.
        if self.labels == labels {
            return;
        }
        let index = self
            .labels
            .iter()
            .zip(&labels)
            .take_while(|(a, b)| a == b)
            .count();
        let mut change = if labels.len() < self.labels.len() {
            json!({"kind":"remove", "name": self.labels[index].name})
        } else {
            let label = &labels[index];
            let mut change = json!({"kind":"upsert", "label":label});
            if let Some(previous) = self.labels.get(index).filter(|old| old.name != label.name) {
                change["previousName"] = json!(previous.name);
            }
            change
        };
        self.labels = labels;
        self.head += 1;
        change["generation"] = json!(self.generation);
        change["seq"] = json!(self.head);
        let event = Arc::new(change);
        if self.journal.len() == JOURNAL {
            self.journal.pop_front();
        }
        self.journal.push_back(event.clone());
        let _ = self.changes.send(event);
    }

    fn page(&self, request: &Value) -> Value {
        let cursor = &request["sync"];
        let after = cursor["afterSeq"].as_u64().filter(|n| {
            cursor["generation"] == self.generation
                && (self.head - self.journal.len() as u64..=self.head).contains(n)
        });
        let (mode, labels, removals) = match after {
            Some(after) => {
                let (labels, removals) = self.catch_up(after);
                ("changes", labels, removals)
            }
            None => ("snapshot", json!(self.labels), vec![]),
        };
        reply(
            "workspace.label.list.response",
            json!({
                "requestId": request["requestId"], "labels":labels,
                "sync":{"mode":mode,"generation":self.generation,"headSeq":self.head,"removals":removals}
            }),
        )
    }

    // Same insertion-ordered reduction as v0.21 WorkspaceLabelSequence. A
    // rename removes the former name and upserts the new one at the same seq.
    fn catch_up(&self, after: u64) -> (Value, Vec<Value>) {
        let mut upserts: Vec<(String, &Value)> = vec![];
        let mut removals: Vec<(String, Value)> = vec![];
        for event in self
            .journal
            .iter()
            .filter(|e| e["seq"].as_u64().unwrap() > after)
        {
            if let Some(name) = event["name"]
                .as_str()
                .or_else(|| event["previousName"].as_str())
            {
                let key = name.to_lowercase();
                if let Some(i) = upserts.iter().position(|(k, _)| k == &key) {
                    upserts.remove(i);
                } else {
                    removals.push((key, json!({"name":name,"seq":event["seq"]})));
                }
            }
            if let Some(label) = event.get("label") {
                let key = label["name"].as_str().unwrap().to_lowercase();
                removals.retain(|(k, _)| k != &key);
                if let Some((_, previous)) = upserts.iter_mut().find(|(k, _)| k == &key) {
                    *previous = label;
                } else {
                    upserts.push((key, label));
                }
            }
        }
        (
            Value::Array(
                upserts
                    .into_iter()
                    .map(|(_, label)| label.clone())
                    .collect(),
            ),
            removals.into_iter().map(|(_, removal)| removal).collect(),
        )
    }
}

#[cfg(test)]
#[path = "label_cursor_tests.rs"]
mod label_cursor_tests;
