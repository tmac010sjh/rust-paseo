//! Connection-owned legacy diff slots. Polls share the bounded Git singleflight
//! executor; short synchronous locks protect handles and enqueue fences only.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use serde_json::Value;
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    dispatch::{DispatchError, Result, text},
    git_execution::GitExecution,
    transport::SessionOutput,
};

// Legacy SDK one-shot reads subscribe first and enqueue releases only after
// receiving snapshots. Admit the existing 24-read burst without rejecting its
// final requests before the earlier releases get a turn in the control lane.
const MAX_SLOTS: usize = 32;
const POLL: Duration = Duration::from_millis(500);

struct Registration {
    owner: uuid::Uuid,
    response_id: String,
    task: JoinHandle<()>,
}
#[derive(Default)]
struct State {
    // Node keys replacement by the requested ID, but trims/generates the ID
    // returned on the wire. Omitted IDs share one legacy replacement slot.
    slots: BTreeMap<Option<String>, Registration>,
    closed: bool,
}
pub(crate) struct DiffSubscriptions {
    output: SessionOutput,
    stopping: watch::Sender<bool>,
    serial: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    owned: bool,
}
impl DiffSubscriptions {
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
        execution: GitExecution,
        request: &Value,
    ) -> Result<()> {
        let _serial = self.serial.lock().await;
        let owner = uuid::Uuid::new_v4();
        if self.owned && request.get("subscriptionId").is_some() {
            return Err(DispatchError::invalid(
                "Subscription IDs are assigned by the host",
            ));
        }
        let slot = if self.owned {
            Some(owner.to_string())
        } else {
            request["subscriptionId"].as_str().map(str::to_owned)
        };
        let response_id = slot
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| owner.to_string());
        {
            let mut state = self.state.lock().unwrap();
            if state.closed {
                return Err(DispatchError::conflict("Session is closing"));
            }
            if state.slots.len() >= MAX_SLOTS && !state.slots.contains_key(&slot) {
                return Err(DispatchError::conflict("Too many diff subscriptions"));
            }
            // Match Node begin(): a replacement fences the previous owner before
            // awaiting bootstrap. A failed replacement must not revive that owner.
            if let Some(old) = state.slots.remove(&slot) {
                old.task.abort();
            }
        }
        let mut request = request.clone();
        request["subscriptionId"] = response_id.clone().into();
        let initial = validated(crate::git_routes::route(&execution, &request).await?)?;
        let mut previous = initial["payload"].clone();
        previous.as_object_mut().unwrap().remove("requestId");
        let weak = Arc::downgrade(self);
        let mut stop = self.stopping.subscribe();
        let mut state = self.state.lock().unwrap();
        if state.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        // Initial response and owner publication use the same enqueue fence as
        // updates. Old results cannot cross this acknowledgement on another worker.
        self.output.try_send(initial).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        let task_slot = slot.clone();
        let task = tokio::spawn(async move {
            loop {
                if *stop.borrow() {
                    break;
                }
                let next = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    next = async {
                        tokio::time::sleep(POLL).await;
                        crate::git_routes::route(&execution, &request).await
                    } => next,
                };
                let next = next.and_then(|mut next| {
                    next["type"] = "checkout_diff_update".into();
                    next["payload"].as_object_mut().unwrap().remove("requestId");
                    validated(next)
                });
                let Some(subscriptions) = weak.upgrade() else {
                    break;
                };
                let state = subscriptions.state.lock().unwrap();
                if state.closed
                    || !state
                        .slots
                        .get(&task_slot)
                        .is_some_and(|entry| entry.owner == owner)
                {
                    break;
                }
                match next {
                    Ok(next) if next["payload"] == previous => {}
                    Ok(next) => {
                        previous = next["payload"].clone();
                        if subscriptions.output.try_send(next).is_err() {
                            subscriptions.stopping.send_replace(true);
                            break;
                        }
                    }
                    Err(_) => {
                        // Never leave a stale snapshot looking like a healthy stream.
                        subscriptions.stopping.send_replace(true);
                        break;
                    }
                }
            }
        });
        state.slots.insert(
            slot,
            Registration {
                owner,
                response_id,
                task,
            },
        );
        Ok(())
    }

    pub fn release(&self, id: &str) -> bool {
        let mut state = self.state.lock().unwrap();
        let slot = state
            .slots
            .iter()
            .find_map(|(slot, entry)| (entry.response_id == id).then_some(slot.clone()));
        if let Some(entry) = slot.and_then(|slot| state.slots.remove(&slot)) {
            entry.task.abort();
            true
        } else {
            false
        }
    }

    pub async fn unsubscribe(&self, request: &Value) -> Result<()> {
        let _serial = self.serial.lock().await;
        let id = text(request, "subscriptionId")?;
        let mut state = self.state.lock().unwrap();
        let slot = state
            .slots
            .iter()
            .find(|(_, entry)| entry.response_id == id)
            .map(|(slot, _)| slot.clone());
        if let Some(slot) = slot
            && let Some(old) = state.slots.remove(&slot)
        {
            old.task.abort();
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        let mut state = self.state.lock().unwrap();
        state.closed = true;
        for (_, registration) in std::mem::take(&mut state.slots) {
            registration.task.abort();
        }
    }
}
impl Drop for DiffSubscriptions {
    fn drop(&mut self) {
        self.shutdown();
    }
}
fn validated(value: Value) -> Result<Value> {
    let message = serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(value)
        .map_err(|_| DispatchError::internal("Invalid diff subscription response"))?;
    Ok(serde_json::to_value(message).expect("protocol response"))
}

#[cfg(test)]
#[path = "diff_subscription_tests.rs"]
mod tests;
