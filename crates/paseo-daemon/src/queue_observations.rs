//! Connection-owned bounded queue subscriptions. No event survives release ACK.
use crate::{
    dispatch::{DispatchError, Result, reply},
    provider_runs::ProviderRuns,
    transport::SessionOutput,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{broadcast, watch},
    task::JoinHandle,
};

#[derive(Default)]
struct Owners {
    closed: bool,
    tasks: BTreeMap<String, (String, JoinHandle<()>)>,
}
#[derive(Default)]
pub(crate) struct QueueObservations {
    owners: Arc<Mutex<Owners>>,
    owned: bool,
}
impl QueueObservations {
    pub fn with_ownership(owned: bool) -> Self {
        Self {
            owners: Arc::new(Mutex::new(Owners::default())),
            owned,
        }
    }
    pub async fn sync(
        &self,
        providers: &ProviderRuns,
        output: &SessionOutput,
        stopping: &watch::Sender<bool>,
        request: &Value,
    ) -> Result<()> {
        let queue = providers.queue();
        let agent = request["args"]["agentId"]
            .as_str()
            .expect("validated queue args")
            .to_owned();
        // Subscribing opens the file and retains a queue cell. Check visibility
        // before either side effect, then keep the receiver ahead of the snapshot.
        providers.visible_queue_agent(&agent)?;
        let changes = queue.subscribe(&agent).await?;
        let mut payload = providers.sync_queue(request).await?;
        payload["requestId"] = request["requestId"].clone();
        let observing = request.get("subscribe").is_some();
        let id = format!("queue_{}", uuid::Uuid::new_v4().simple());
        let mut owners = self.owners.lock().unwrap();
        if owners.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        if observing
            && owners.tasks.len() >= 32
            && (self.owned || !owners.tasks.values().any(|(key, _)| key == &agent))
        {
            return Err(DispatchError::conflict("Too many queue subscriptions"));
        }
        if observing {
            payload["subscriptionId"] = json!(id);
        }
        let head = payload["sync"]["headSeq"].as_u64().expect("queue head");
        if output
            .try_send(reply("agent.queue.sync.response", payload))
            .is_err()
        {
            stopping.send_replace(true);
            return Err(DispatchError::conflict("Session output queue is full"));
        }
        if !observing {
            return Ok(());
        }
        let old = owners
            .tasks
            .iter()
            .find(|(_, (key, _))| key == &agent)
            .map(|(id, _)| id.clone());
        if !self.owned
            && let Some(old) = old
        {
            owners.tasks.remove(&old).unwrap().1.abort();
        }
        let weak = Arc::downgrade(&self.owners);
        let task_id = id.clone();
        let output = output.clone();
        let stopping = stopping.clone();
        let mut stop = stopping.subscribe();
        let task = tokio::spawn(async move {
            let mut changes = changes;
            let mut head = head;
            loop {
                if *stop.borrow() {
                    break;
                }
                let event =
                    tokio::select! {biased; _=stop.changed()=>break, event=changes.recv()=>event};
                let mut payload = match event {
                    Ok(v) => v,
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        stopping.send_replace(true);
                        break;
                    }
                    Err(_) => break,
                };
                let seq = payload["seq"].as_u64().expect("queue sequence");
                if seq <= head {
                    continue;
                }
                payload["prevSeq"] = json!(head);
                payload["subscriptionId"] = json!(task_id);
                head = seq;
                let Some(owners) = weak.upgrade() else {
                    break;
                };
                let owners = owners.lock().unwrap();
                if owners.closed || !owners.tasks.contains_key(&task_id) {
                    break;
                }
                if output
                    .try_send(reply("agent.queue.update", payload))
                    .is_err()
                {
                    stopping.send_replace(true);
                    break;
                }
            }
            drop(queue);
        });
        owners.tasks.insert(id, (agent, task));
        Ok(())
    }
    pub fn release(
        &self,
        output: &SessionOutput,
        stopping: &watch::Sender<bool>,
        request: &Value,
    ) -> Result<bool> {
        let mut owners = self.owners.lock().unwrap();
        let Some((_, task)) = request["subscriptionId"]
            .as_str()
            .and_then(|id| owners.tasks.remove(id))
        else {
            return Ok(false);
        };
        task.abort();
        output.try_send(reply("subscription.release.response",json!({"requestId":request["requestId"],"subscriptionId":request["subscriptionId"]}))).map_err(|_|{stopping.send_replace(true);DispatchError::conflict("Session output queue is full")})?;
        Ok(true)
    }
    pub fn shutdown(&self) {
        let mut owners = self.owners.lock().unwrap();
        owners.closed = true;
        for (_, (_, task)) in std::mem::take(&mut owners.tasks) {
            task.abort();
        }
    }
}
impl Drop for QueueObservations {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
#[path = "queue_owner_exit_tests.rs"]
mod queue_owner_exit_tests;
