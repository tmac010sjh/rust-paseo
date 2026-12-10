//! Connection-owned stream tasks; queue pressure closes only this connection.
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use serde_json::{Value, json};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    dispatch::{DispatchError, Result, reply},
    durable_timeline::DurableTimeline,
    stream_capsule::{PreparedStream, SubscriptionId},
    terminal_collections::TerminalCollections,
    terminal_streams::TerminalStreams,
    transport::SessionOutput,
};

pub(crate) struct SessionContext {
    pub outbound: SessionOutput,
    pub stopping: watch::Sender<bool>,
    pub terminals: Arc<TerminalStreams>,
    pub terminal_collections: Arc<TerminalCollections>,
    pub diffs: Arc<crate::diff_subscriptions::DiffSubscriptions>,
    pub(crate) checkout_events: crate::checkout_events::CheckoutEvents,
    serial: tokio::sync::Mutex<()>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl SessionContext {
    pub fn new(outbound: SessionOutput, terminal_chunked_replay: bool) -> Arc<Self> {
        let stopping = watch::channel(false).0;
        Arc::new(Self {
            terminals: TerminalStreams::new(
                outbound.clone(),
                stopping.clone(),
                terminal_chunked_replay,
            ),
            terminal_collections: TerminalCollections::new(outbound.clone(), stopping.clone()),
            diffs: crate::diff_subscriptions::DiffSubscriptions::new(
                outbound.clone(),
                stopping.clone(),
            ),
            outbound,
            stopping,
            checkout_events: crate::checkout_events::CheckoutEvents::new(),
            serial: tokio::sync::Mutex::new(()),
            tasks: Mutex::new(vec![]),
            closed: AtomicBool::new(false),
        })
    }

    pub async fn subscribe(&self, timeline: &DurableTimeline, request: &Value) -> Result<()> {
        let _serial = self.serial.lock().await;
        let ids = request["agentIds"]
            .as_array()
            .ok_or_else(|| DispatchError::invalid("Invalid Agent IDs"))?;
        if ids.len() > 128 {
            return Err(DispatchError::invalid("Too many timeline subscriptions"));
        }
        let mut streams = BTreeMap::new();
        let mut freshness = serde_json::Map::new();
        for id in ids {
            let id = id
                .as_str()
                .ok_or_else(|| DispatchError::invalid("Invalid Agent ID"))?;
            // Deduplication also avoids replacing an already attached receiver and
            // losing events committed while the other agents were being attached.
            if streams.contains_key(id) {
                continue;
            }
            let cursor = request["cursors"].get(id);
            let live = timeline.subscribe(id, cursor).await?;
            if cursor.is_some() {
                freshness.insert(
                    id.to_owned(),
                    json!(if live.current { "current" } else { "behind" }),
                );
            }
            streams.insert(id.to_owned(), live);
        }
        let subscription_id = format!("sub_{}", uuid::Uuid::new_v4().simple());
        let mut response = reply(
            "agent.timeline.set_subscription.response",
            json!({
                "requestId":request["requestId"],"subscriptionId":subscription_id,
                "agentIds":streams.keys().collect::<Vec<_>>()
            }),
        );
        if request.get("cursors").is_some() {
            response["payload"]["timelines"] = json!(freshness);
        }
        let response = serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(response)
            .map_err(|_| DispatchError::internal("Invalid timeline subscription response"))?;
        let response = serde_json::to_value(response).expect("protocol response");
        // No await under this short connection-local lock. Shutdown and replacing
        // a set cannot race task insertion; the acknowledgement is queued first.
        let mut tasks = self.tasks.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            return Err(DispatchError::conflict("Session is closing"));
        }
        for task in tasks.drain(..) {
            task.abort();
        }
        self.outbound.try_send(response).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        let encoded_subscription = Arc::new(SubscriptionId::new(&subscription_id));
        for (id, mut live) in streams {
            let output = self.outbound.clone();
            let stopped = self.stopping.clone();
            let mut stop = stopped.subscribe();
            let subscription_id = subscription_id.clone();
            let encoded_subscription = encoded_subscription.clone();
            tasks.push(tokio::spawn(async move {
                loop {
                    if *stop.borrow() { break; }
                    let event = tokio::select! {
                        biased;
                        _ = stop.changed() => break,
                        event = live.recv_prepared() => match event {
                            Ok(event) => event,
                            Err(_) => {
                                let replacement = reply("agent.timeline.replacement", json!({"agentId":id,"epoch":live.epoch,"subscriptionId":subscription_id}));
                                let _ = output.try_send(replacement);
                                // A disconnected/lagged receiver must not resume
                                // as though it still had a continuous sequence.
                                stopped.send_replace(true);
                                break;
                            }
                        }
                    };
                    if output.try_send_prepared(PreparedStream {
                        capsule: event,
                        subscription: encoded_subscription.clone(),
                    }).is_err() {
                        stopped.send_replace(true);
                        break;
                    }
                }
            }));
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.stopping.send_replace(true);
        self.terminals.shutdown();
        self.terminal_collections.shutdown();
        self.diffs.shutdown();
        self.checkout_events.shutdown();
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

impl Drop for SessionContext {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
#[path = "session_context_tests.rs"]
mod tests;
