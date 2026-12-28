//! Connection-owned presence observation; ACK, publish and release share a fence.
use crate::{
    connected_clients::ConnectedClients,
    dispatch::{DispatchError, Result, reply},
    transport::SessionOutput,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{sync::watch, task::JoinHandle};

#[derive(Default)]
struct Owners {
    closed: bool,
    tasks: BTreeMap<String, JoinHandle<()>>,
}
#[derive(Default)]
pub(crate) struct ClientObservations {
    owners: Arc<Mutex<Owners>>,
    owned: bool,
}

impl ClientObservations {
    pub fn with_ownership(owned: bool) -> Self {
        Self {
            owners: Arc::new(Mutex::new(Owners::default())),
            owned,
        }
    }
    pub fn list(
        &self,
        registry: Arc<ConnectedClients>,
        current: &str,
        output: &SessionOutput,
        stopping: &watch::Sender<bool>,
        request: &Value,
    ) -> Result<()> {
        let mut owners = self.owners.lock().unwrap();
        if owners.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        let include = request["includeInternal"] == true;
        let mut changed = registry.changes();
        let mut payload =
            json!({"requestId":request["requestId"],"sessions":registry.snapshot(current,include)});
        let observing = request["observe"] == true;
        let id = format!("clients_{}", uuid::Uuid::new_v4().simple());
        if observing && self.owned && owners.tasks.len() >= 32 {
            return Err(DispatchError::conflict("Too many client subscriptions"));
        }
        if observing {
            payload["subscriptionId"] = json!(id);
        }
        if output
            .try_send(reply("daemon.clients.list.response", payload))
            .is_err()
        {
            stopping.send_replace(true);
            return Err(DispatchError::conflict("Session output queue is full"));
        }
        if !observing {
            return Ok(());
        }
        if !self.owned {
            for (_, task) in std::mem::take(&mut owners.tasks) {
                task.abort();
            }
        }
        let weak = Arc::downgrade(&self.owners);
        let current = current.to_owned();
        let output = output.clone();
        let stopping = stopping.clone();
        let mut stop = stopping.subscribe();
        let task_id = id.clone();
        let task = tokio::spawn(async move {
            loop {
                if *stop.borrow() {
                    break;
                }
                tokio::select! {biased; _ = stop.changed() => break, result = changed.changed() => if result.is_err() {break;} }
                // Same debounce as the upstream notifier; no unbounded event queue.
                tokio::select! {biased; _ = stop.changed() => break, _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}}
                changed.borrow_and_update();
                let Some(owners) = weak.upgrade() else {
                    break;
                };
                let owners = owners.lock().unwrap();
                if owners.closed || !owners.tasks.contains_key(&task_id) {
                    break;
                }
                if output
                    .try_send(reply(
                        "daemon.clients.changed",
                        json!({"subscriptionId":task_id,
                    "sessions":registry.snapshot(&current,include)}),
                    ))
                    .is_err()
                {
                    stopping.send_replace(true);
                    break;
                }
            }
        });
        owners.tasks.insert(id, task);
        Ok(())
    }

    /// Only consume IDs belonging to this family; other releases continue routing.
    pub fn release(
        &self,
        output: &SessionOutput,
        stopping: &watch::Sender<bool>,
        request: &Value,
    ) -> Result<bool> {
        let mut owners = self.owners.lock().unwrap();
        let Some(task) = request["subscriptionId"]
            .as_str()
            .and_then(|id| owners.tasks.remove(id))
        else {
            return Ok(false);
        };
        task.abort();
        output
            .try_send(reply(
                "subscription.release.response",
                json!({"requestId":request["requestId"],
            "subscriptionId":request["subscriptionId"]}),
            ))
            .map_err(|_| {
                stopping.send_replace(true);
                DispatchError::conflict("Session output queue is full")
            })?;
        Ok(true)
    }

    pub fn shutdown(&self) {
        let mut owners = self.owners.lock().unwrap();
        owners.closed = true;
        for (_, task) in std::mem::take(&mut owners.tasks) {
            task.abort();
        }
    }
}

impl Drop for ClientObservations {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
#[path = "client_observation_fence_tests.rs"]
mod client_observation_fence_tests;
