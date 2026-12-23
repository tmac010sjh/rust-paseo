//! Legacy terminal directory slots, independent from timeline and output streams.
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use paseo_storage::Storage;
use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    dispatch::{DispatchError, Result, WorkspaceRegistry, reply},
    persistent_directory::PersistentDirectory,
    terminal_service::TerminalService,
    transport::SessionOutput,
};

const MAX_QUERIES: usize = 32;
type Key = (Option<String>, Option<String>, Option<uuid::Uuid>);

struct Query {
    key: Key,
    root: Option<PathBuf>,
}
impl Query {
    async fn parse(request: &Value, collection: bool) -> Result<Self> {
        let key = key(request);
        // Node list gives workspaceId precedence; collection intersects both.
        let root = if !collection && key.1.is_some() {
            None
        } else if let Some(cwd) = &key.0 {
            Some(PersistentDirectory::canonical_directory(cwd).await?)
        } else {
            None
        };
        Ok(Self { key, root })
    }

    async fn snapshot(
        &self,
        service: &TerminalService,
        workspaces: &paseo_storage::JsonRegistry,
        collection: bool,
        request_id: Option<&Value>,
    ) -> Result<Value> {
        let roots: Vec<_> = workspaces
            .list_active()
            .iter()
            .filter_map(|workspace| workspace["cwd"].as_str().map(PathBuf::from))
            .collect();
        let terminals: Vec<_> = service
            .list()
            .await
            .into_iter()
            .filter(|terminal| {
                if terminal.session.exit_status().is_some() {
                    return false;
                }
                if self
                    .key
                    .1
                    .as_ref()
                    .is_some_and(|id| terminal.workspace_id != *id)
                {
                    return false;
                }
                if let Some(root) = &self.root {
                    if !terminal.cwd.starts_with(root) {
                        return false;
                    }
                    if let Some(owner) = roots
                        .iter()
                        .filter(|candidate| terminal.cwd.starts_with(candidate))
                        .max_by_key(|candidate| candidate.as_os_str().len())
                    {
                        return owner == root;
                    }
                }
                true
            })
            .map(|terminal| {
                let mut info = terminal.info();
                if collection && self.key.0.is_some() {
                    info.as_object_mut().unwrap().remove("cwd");
                }
                info
            })
            .collect();
        let mut payload = json!({"terminals":terminals});
        if let Some(cwd) = &self.key.0 {
            payload["cwd"] = json!(cwd);
        }
        if collection && let Some(id) = &self.key.1 {
            payload["workspaceId"] = json!(id);
        }
        if let Some(id) = request_id {
            payload["requestId"] = id.clone();
        }
        let response = reply(
            if collection {
                "terminals_changed"
            } else {
                "list_terminals_response"
            },
            payload,
        );
        crate::timeline::encoded_size(&response, 40 * 1024)
            .map_err(|_| DispatchError::conflict("Terminal list exceeds response budget"))?;
        let response = serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response)
            .map_err(|_| DispatchError::internal("Invalid terminal list response"))?;
        Ok(serde_json::to_value(response).expect("protocol response"))
    }
}

fn key(request: &Value) -> Key {
    (
        request["cwd"].as_str().map(str::to_owned),
        request["workspaceId"].as_str().map(str::to_owned),
        None,
    )
}

pub(crate) async fn list(
    service: &TerminalService,
    storage: &Storage,
    request: &Value,
) -> Result<Value> {
    Query::parse(request, false)
        .await?
        .snapshot(
            service,
            &storage.workspaces,
            false,
            request.get("requestId"),
        )
        .await
}

struct Registration {
    owner: uuid::Uuid,
    task: JoinHandle<()>,
}
#[derive(Default)]
struct State {
    queries: BTreeMap<Key, Registration>,
    closed: bool,
}

pub(crate) struct TerminalCollections {
    output: SessionOutput,
    stopping: watch::Sender<bool>,
    serial: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    owned: bool,
}
impl TerminalCollections {
    #[cfg(test)]
    pub fn new(output: SessionOutput, stopping: watch::Sender<bool>) -> Arc<Self> {
        Self::with_ownership(output, stopping, false)
    }

    pub fn with_ownership(
        output: SessionOutput,
        stopping: watch::Sender<bool>,
        owned: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            output,
            stopping,
            serial: tokio::sync::Mutex::new(()),
            state: Mutex::new(State::default()),
            owned,
        })
    }

    pub async fn subscribe(
        self: &Arc<Self>,
        service: Arc<TerminalService>,
        workspaces: impl Into<WorkspaceRegistry>,
        request: &Value,
    ) -> Result<()> {
        let workspaces = workspaces.into();
        let _serial = self.serial.lock().await;
        let query = Query::parse(request, true).await?;
        let owner = uuid::Uuid::new_v4();
        let mut slot = query.key.clone();
        if self.owned {
            slot.2 = Some(owner);
        }
        let tag = |mut snapshot: Value| {
            if self.owned {
                snapshot["payload"]["subscriptionId"] = json!(owner.to_string());
            }
            snapshot
        };
        {
            let state = self.state.lock().unwrap();
            if state.closed {
                return Err(DispatchError::conflict("Session is closing"));
            }
            if state.queries.len() >= MAX_QUERIES && !state.queries.contains_key(&slot) {
                return Err(DispatchError::conflict(
                    "Too many terminal collection subscriptions",
                ));
            }
        }
        // Attach before the read: changes committed during the read remain queued.
        // Invalidation lag is safe to coalesce because each delivery is a full list.
        let mut receiver = service.subscribe_changes();
        let snapshot = tag(query
            .snapshot(
                &service,
                &workspaces.current(),
                true,
                request.get("requestId"),
            )
            .await?);
        let mut previous = snapshot.clone();
        previous["payload"]
            .as_object_mut()
            .unwrap()
            .remove("requestId");
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        self.output.try_send(snapshot).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        if let Some(old) = state.queries.remove(&slot) {
            old.task.abort();
        }
        let weak = Arc::downgrade(self);
        let task_slot = slot.clone();
        let owned = self.owned;
        let task = tokio::spawn(async move {
            loop {
                match receiver.recv().await {
                    Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
                let snapshot = query
                    .snapshot(&service, &workspaces.current(), true, None)
                    .await
                    .map(|mut snapshot| {
                        if owned {
                            snapshot["payload"]["subscriptionId"] = json!(owner.to_string());
                        }
                        snapshot
                    });
                let Some(collections) = weak.upgrade() else {
                    break;
                };
                let state = collections.state.lock().unwrap();
                if state.closed
                    || !state
                        .queries
                        .get(&task_slot)
                        .is_some_and(|entry| entry.owner == owner)
                {
                    break;
                }
                match snapshot {
                    Ok(snapshot) if snapshot == previous => {}
                    Ok(snapshot) => {
                        if collections.output.try_send(snapshot.clone()).is_err() {
                            collections.stopping.send_replace(true);
                            break;
                        }
                        previous = snapshot;
                    }
                    Err(_) => {
                        // Never claim an empty/complete list after a failed refresh.
                        collections.stopping.send_replace(true);
                        break;
                    }
                }
            }
        });
        state.queries.insert(slot, Registration { owner, task });
        Ok(())
    }

    pub fn release(&self, id: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        let slot = state
            .queries
            .iter()
            .find_map(|(key, entry)| (entry.owner.to_string() == id).then_some(key.clone()));
        if let Some(entry) = slot.and_then(|slot| state.queries.remove(&slot)) {
            entry.task.abort();
            true
        } else {
            false
        }
    }

    pub async fn unsubscribe(&self, request: &Value) {
        let _serial = self.serial.lock().await;
        if let Some(old) = self.state.lock().unwrap().queries.remove(&key(request)) {
            old.task.abort();
        }
    }

    pub fn shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        for (_, registration) in std::mem::take(&mut state.queries) {
            registration.task.abort();
        }
    }
}
impl Drop for TerminalCollections {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
#[path = "terminal_collection_tests.rs"]
mod tests;
