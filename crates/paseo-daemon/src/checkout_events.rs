//! Connection-local owner generation fences. No Git/disk await in controls.
use crate::{checkout_pipeline::CheckoutPipeline, dispatch::reply, transport::SessionOutput};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

#[derive(Default)]
struct Owners {
    generation: u64,
    closed: bool,
    legacy: bool,
    subscriptions: HashMap<String, bool>,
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
        self.owners.lock().unwrap().legacy = legacy;
        let owners = self.owners.clone();
        let mut events = pipeline.subscribe();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            loop {
                let event = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    event = events.recv() => match event { Ok(event) => event, Err(_) => { stopping.send_replace(true); break } },
                };
                // Release and enqueue share this short synchronous fence.
                let owners = owners.lock().unwrap();
                if owners.closed {
                    break;
                }
                if !owners.legacy && !owners.subscriptions.values().any(|wanted| *wanted) {
                    continue;
                }
                let (cwd, mut payload) = event;
                payload["cwd"] = json!(cwd);
                payload["requestId"] = json!(format!("subscription:{cwd}"));
                if output
                    .try_send(reply("checkout_status_update", payload))
                    .is_err()
                {
                    stopping.send_replace(true);
                    break;
                }
            }
        });
    }
    pub fn control(&self, request: &Value) -> Value {
        let mut owners = self.owners.lock().unwrap();
        owners.generation += 1;
        if request["type"] == "subscription.release.request" {
            if let Some(id) = request["subscriptionId"].as_str() {
                owners.subscriptions.remove(id);
            }
            reply(
                "subscription.release.response",
                json!({"requestId":request["requestId"],"subscriptionId":request["subscriptionId"]}),
            )
        } else {
            let id = format!("checkout_{}", uuid::Uuid::new_v4().simple());
            let wants = request["events"]
                .as_array()
                .is_some_and(|events| events.iter().any(|event| event == "checkout_status_update"));
            owners.legacy = false;
            owners.subscriptions.insert(id.clone(), wants);
            reply(
                "session.events.set_subscription.response",
                json!({"requestId":request["requestId"],"subscriptionId":id}),
            )
        }
    }
    pub fn shutdown(&self) {
        let mut owners = self.owners.lock().unwrap();
        owners.closed = true;
        owners.subscriptions.clear();
        owners.legacy = false;
    }
}
