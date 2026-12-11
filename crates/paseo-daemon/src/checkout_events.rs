//! Connection-owned event registrations. Controls, ACK/replay and publication
//! share one short memory fence; none of them wait for Git or disk.
use crate::{
    checkout_pipeline::{CheckoutObservation, CheckoutPipeline},
    dispatch::{DispatchError, Result, reply},
    transport::SessionOutput,
};
use serde_json::{Value, json};

#[cfg(test)]
#[path = "checkout_event_tests.rs"]
mod tests;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Default)]
struct Owner {
    wanted: bool,
    server_info: bool,
    last: HashMap<String, Value>,
}
#[derive(Default)]
struct Owners {
    closed: bool,
    legacy: bool,
    subscriptions: HashMap<String, Owner>,
    legacy_last: HashMap<String, Value>,
    demand: Option<CheckoutObservation>,
}
pub(crate) struct CheckoutEvents {
    owners: Arc<Mutex<Owners>>,
}
impl CheckoutEvents {
    pub fn new() -> Self {
        Self {
            owners: Arc::new(Mutex::new(Owners::default())),
        }
    }
    pub fn start(
        &self,
        pipeline: CheckoutPipeline,
        output: SessionOutput,
        stopping: watch::Sender<bool>,
        legacy: bool,
    ) {
        let mut events = pipeline.subscribe();
        {
            let mut owners = self.owners.lock().unwrap();
            owners.legacy = legacy;
            if legacy {
                owners.demand = Some(pipeline.observe());
            }
        }
        let owners = self.owners.clone();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            // Includes existing facts when a new legacy connection attaches.
            loop {
                {
                    let mut owners = owners.lock().unwrap();
                    if owners.closed || *stop.borrow() {
                        break;
                    }
                    if emit_latest(&mut owners, &pipeline, &output).is_err() {
                        stopping.send_replace(true);
                        break;
                    }
                }
                tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    event = events.recv() => match event {
                        // A lagged status receiver can reconcile the full latest
                        // snapshot. This is not used for durable directory logs.
                        Ok(()) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {},
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    },
                }
            }
        });
    }

    pub fn control(
        &self,
        pipeline: &CheckoutPipeline,
        output: &SessionOutput,
        stopping: &watch::Sender<bool>,
        request: &Value,
    ) -> Result<()> {
        let mut owners = self.owners.lock().unwrap();
        if owners.closed {
            return Err(DispatchError::conflict("Session is closing"));
        }
        let response = if request["type"] == "subscription.release.request" {
            if let Some(id) = request["subscriptionId"].as_str() {
                owners.subscriptions.remove(id);
            }
            reply(
                "subscription.release.response",
                json!({"requestId":request["requestId"],"subscriptionId":request["subscriptionId"]}),
            )
        } else {
            let events = request["events"].as_array().expect("validated event list");
            if events
                .iter()
                .any(|event| event != "checkout_status_update" && event != "status.server_info")
            {
                return Err(DispatchError::unsupported(
                    "Only checkout status and server info events are integrated",
                ));
            }
            if !owners.legacy && owners.subscriptions.len() >= 32 {
                return Err(DispatchError::conflict("Too many event subscriptions"));
            }
            // Node legacy sources have a single events-family replacement slot.
            // Their implicit status demand remains until the connection closes.
            if owners.legacy {
                owners.subscriptions.clear();
            }
            let id = format!("checkout_{}", uuid::Uuid::new_v4().simple());
            // An empty registration still owns a releasable server-assigned ID.
            owners.subscriptions.insert(
                id.clone(),
                Owner {
                    wanted: events.iter().any(|event| event == "checkout_status_update"),
                    server_info: events.iter().any(|event| event == "status.server_info"),
                    ..Owner::default()
                },
            );
            reply(
                "session.events.set_subscription.response",
                json!({"requestId":request["requestId"],"subscriptionId":id}),
            )
        };
        let wanted = owners.legacy || owners.subscriptions.values().any(|owner| owner.wanted);
        if wanted && owners.demand.is_none() {
            owners.demand = Some(pipeline.observe());
        } else if !wanted {
            owners.demand.take();
        }
        // Do not return the ACK for a separately scheduled task to enqueue:
        // publication must never overtake this ACK or a release response.
        let result = output
            .try_send(response)
            .map_err(|_| DispatchError::conflict("Session output queue is full"))
            .and_then(|()| emit_latest(&mut owners, pipeline, output));
        if result.is_err() {
            stopping.send_replace(true);
        }
        result
    }

    pub fn emit_server_info(&self, output: &SessionOutput, message: Value) -> Result<()> {
        let owners = self.owners.lock().unwrap();
        if owners.closed {
            return Ok(());
        }
        if owners.legacy {
            output
                .try_send(message)
                .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
        } else {
            for (id, owner) in &owners.subscriptions {
                if owner.server_info {
                    let mut tagged = message.clone();
                    tagged["payload"]["subscriptionId"] = json!(id);
                    output
                        .try_send(tagged)
                        .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
                }
            }
        }
        Ok(())
    }

    pub fn shutdown(&self) {
        let mut owners = self.owners.lock().unwrap();
        owners.closed = true;
        owners.subscriptions.clear();
        owners.legacy_last.clear();
        owners.demand.take();
    }
}

fn emit_latest(
    owners: &mut Owners,
    pipeline: &CheckoutPipeline,
    output: &SessionOutput,
) -> Result<()> {
    let mut failure = false;
    let mut present = std::collections::HashSet::new();
    pipeline.visit_latest(|cwd, fact| {
        present.insert(cwd.to_owned());
        let mut payload = fact.clone();
        payload["cwd"] = json!(cwd);
        payload["requestId"] = json!(format!("subscription:{cwd}"));
        if owners.legacy {
            if owners.legacy_last.get(cwd) != Some(&payload) {
                failure |= output
                    .try_send(reply("checkout_status_update", payload.clone()))
                    .is_err();
                owners.legacy_last.insert(cwd.to_owned(), payload);
            }
        } else {
            for (id, owner) in &mut owners.subscriptions {
                if !owner.wanted {
                    continue;
                }
                if owner.last.get(cwd) != Some(&payload) {
                    let mut tagged = payload.clone();
                    tagged["subscriptionId"] = json!(id);
                    failure |= output
                        .try_send(reply("checkout_status_update", tagged))
                        .is_err();
                    owner.last.insert(cwd.to_owned(), payload.clone());
                }
            }
        }
    });
    owners.legacy_last.retain(|cwd, _| present.contains(cwd));
    for owner in owners.subscriptions.values_mut() {
        owner.last.retain(|cwd, _| present.contains(cwd));
    }
    if failure {
        Err(DispatchError::conflict("Session output queue is full"))
    } else {
        Ok(())
    }
}
