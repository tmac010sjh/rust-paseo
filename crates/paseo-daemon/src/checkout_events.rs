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
    daemon_config: bool,
    children: bool,
    projects: bool,
    providers: bool,
    permission_requests: bool,
    permission_resolutions: bool,
    scripts: bool,
    last: HashMap<String, Value>,
}
#[derive(Default)]
struct Owners {
    closed: bool,
    legacy: bool,
    subscriptions: HashMap<String, Owner>,
    legacy_last: HashMap<String, Value>,
    demand: Option<CheckoutObservation>,
    child_caps: ChildCapabilities,
}
#[derive(Clone, Copy, Default)]
pub(crate) struct ChildCapabilities {
    pub provider_subagents: bool,
    pub projected: bool,
    pub notifications: bool,
    pub switches: bool,
}

impl ChildCapabilities {
    fn allows(&self, message: &Value) -> bool {
        message["payload"]["kind"] != "timeline"
            || (self.projected
                && match message["payload"]["item"]["type"].as_str() {
                    Some("notification") => self.notifications,
                    Some("provider_switch") => self.switches,
                    Some("plugin") => false,
                    _ => true,
                })
    }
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

    pub fn start_directory(
        &self,
        mut projects: tokio::sync::broadcast::Receiver<paseo_storage::RegistryCommit>,
        mut providers: tokio::sync::broadcast::Receiver<Arc<Value>>,
        mut permissions: tokio::sync::broadcast::Receiver<Arc<Value>>,
        output: SessionOutput,
        stopping: watch::Sender<bool>,
    ) {
        use paseo_storage::RegistryChange;
        let owners = self.owners.clone();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            loop {
                let messages = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    event = projects.recv() => event.map(|commit| commit.changes.into_iter().map(|change| {
                        let payload = match change {
                            RegistryChange::Upsert(row) if row["archivedAt"].is_null() => json!({
                                "kind":"upsert", "project":crate::persistent_directory::PersistentDirectory::project_descriptor(&row)
                            }),
                            RegistryChange::Upsert(row) => json!({"kind":"remove","projectId":row["projectId"]}),
                            RegistryChange::Remove(id) => json!({"kind":"remove","projectId":id}),
                        };
                        Arc::new(reply("project.update", payload))
                    }).collect::<Vec<_>>()),
                    event = providers.recv() => event.map(|event| vec![event]),
                    event = permissions.recv() => event.map(|event| vec![event]),
                };
                let Ok(messages) = messages else {
                    // A fresh connection can rehydrate both directories after lag.
                    stopping.send_replace(true);
                    break;
                };
                let owners = owners.lock().unwrap();
                if owners.closed {
                    break;
                }
                for message in messages {
                    for (id, owner) in &owners.subscriptions {
                        if match message["type"].as_str() {
                            Some("project.update") => owner.projects,
                            Some("agent_permission_request") => owner.permission_requests,
                            Some("agent_permission_resolved") => owner.permission_resolutions,
                            _ => owner.providers && !owners.legacy,
                        } {
                            let mut view = (*message).clone();
                            if !owners.legacy {
                                view["payload"]["subscriptionId"] = json!(id);
                            }
                            if output.try_send(view).is_err() {
                                stopping.send_replace(true);
                                return;
                            }
                        }
                    }
                }
            }
        });
    }

    pub fn start_children(
        &self,
        mut events: tokio::sync::broadcast::Receiver<Arc<Value>>,
        output: SessionOutput,
        stopping: watch::Sender<bool>,
        caps: ChildCapabilities,
    ) {
        self.owners.lock().unwrap().child_caps = caps;
        let owners = self.owners.clone();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    event = events.recv() => match event {
                        Ok(message) => message,
                        // Child deltas cannot be reconciled like checkout snapshots.
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            stopping.send_replace(true);
                            break;
                        },
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                };
                let owners = owners.lock().unwrap();
                if owners.closed || *stop.borrow() {
                    break;
                }
                if emit_child(&owners, &output, &message).is_err() {
                    stopping.send_replace(true);
                    break;
                }
            }
        });
    }

    pub fn start_scripts(
        &self,
        mut events: tokio::sync::broadcast::Receiver<Arc<Value>>,
        output: SessionOutput,
        stopping: watch::Sender<bool>,
    ) {
        let owners = self.owners.clone();
        let mut stop = stopping.subscribe();
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    event = events.recv() => match event {
                        Ok(message) => message,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            stopping.send_replace(true);
                            break;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                };
                let owners = owners.lock().unwrap();
                if owners.closed || *stop.borrow() {
                    break;
                }
                if emit_tagged(&owners, &output, &message, |owner| owner.scripts).is_err() {
                    stopping.send_replace(true);
                    break;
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
            if events.iter().any(|event| {
                // These optional notification channels have no producer when the
                // corresponding feature is inactive. Do not reject the client's
                // combined registration (including checkout and server info).
                !matches!(
                    event.as_str(),
                    Some(
                        "project.update"
                            | "providers_snapshot_update"
                            | "status.daemon_config_changed"
                            | "script_status_update"
                            | "checkout_status_update"
                            | "status.server_info"
                            | "agent.provider_subagents.update"
                            | "agent_attention_required"
                            | "terminal_attention_required"
                            | "agent_permission_request"
                            | "agent_permission_resolved"
                    )
                )
            }) {
                return Err(DispatchError::unsupported(
                    "Requested event family is not integrated",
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
                    permission_requests: events
                        .iter()
                        .any(|event| event == "agent_permission_request"),
                    permission_resolutions: events
                        .iter()
                        .any(|event| event == "agent_permission_resolved"),
                    projects: events.iter().any(|event| event == "project.update"),
                    providers: events
                        .iter()
                        .any(|event| event == "providers_snapshot_update"),
                    wanted: events.iter().any(|event| event == "checkout_status_update"),
                    scripts: events.iter().any(|event| event == "script_status_update"),
                    server_info: events.iter().any(|event| event == "status.server_info"),
                    daemon_config: events
                        .iter()
                        .any(|event| event == "status.daemon_config_changed"),
                    children: events
                        .iter()
                        .any(|event| event == "agent.provider_subagents.update"),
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
        emit_tagged(&owners, output, &message, |owner| owner.server_info)
    }

    pub fn emit_daemon_config(&self, output: &SessionOutput, message: &Value) -> Result<()> {
        let owners = self.owners.lock().unwrap();
        // Legacy emit_tagged sends unconditionally. A released or replaced
        // registration must silence it too. Owned delivery filters each ID.
        if owners.closed
            || (owners.legacy
                && !owners
                    .subscriptions
                    .values()
                    .any(|owner| owner.daemon_config))
        {
            return Ok(());
        }
        emit_tagged(&owners, output, message, |owner| owner.daemon_config)
    }

    pub fn shutdown(&self) {
        let mut owners = self.owners.lock().unwrap();
        owners.closed = true;
        owners.subscriptions.clear();
        owners.legacy_last.clear();
        owners.demand.take();
    }
}

fn emit_tagged(
    owners: &Owners,
    output: &SessionOutput,
    message: &Value,
    wanted: impl Fn(&Owner) -> bool,
) -> Result<()> {
    if owners.legacy {
        output
            .try_send(message.clone())
            .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
    } else {
        for (id, owner) in &owners.subscriptions {
            if wanted(owner) {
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

fn emit_child(owners: &Owners, output: &SessionOutput, message: &Value) -> Result<()> {
    if owners.closed || !owners.child_caps.allows(message) {
        return Ok(());
    }
    if owners.legacy {
        let explicit = owners
            .subscriptions
            .values()
            .filter(|owner| owner.children)
            .count();
        for _ in 0..explicit.max(usize::from(owners.child_caps.provider_subagents)) {
            output
                .try_send(message.clone())
                .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
        }
    } else {
        for (id, owner) in &owners.subscriptions {
            if owner.children {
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
