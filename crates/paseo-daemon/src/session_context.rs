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

#[path = "directory_subscriptions.rs"]
mod directory_subscriptions;

type TaskMap = BTreeMap<String, Vec<JoinHandle<()>>>;

pub(crate) struct SessionContext {
    pub outbound: SessionOutput,
    pub stopping: watch::Sender<bool>,
    pub terminals: Arc<TerminalStreams>,
    pub terminal_collections: Arc<TerminalCollections>,
    pub files: crate::file_observation::Observations,
    pub diffs: Arc<crate::diff_subscriptions::DiffSubscriptions>,
    pub(crate) checkout_events: crate::checkout_events::CheckoutEvents,
    pub(crate) clients: crate::client_observations::ClientObservations,
    pub(crate) queues: crate::queue_observations::QueueObservations,
    pub(crate) client_id: std::sync::OnceLock<String>,
    pub(crate) auth_method: std::sync::OnceLock<&'static str>,
    pub(crate) project_folders: std::sync::OnceLock<bool>,
    pub(crate) revoked: std::sync::OnceLock<watch::Receiver<Option<&'static str>>>,
    pub(crate) owned: bool,
    pub(crate) timeline_provider_switches: std::sync::OnceLock<bool>,
    pub(crate) timeline_rewind_operations: std::sync::OnceLock<bool>,
    pub(crate) workspace_waiting_status: std::sync::OnceLock<bool>,
    pub(crate) projected_subagent_timeline: std::sync::OnceLock<bool>,
    pub(crate) provider_subagents: std::sync::OnceLock<bool>,
    pub(crate) timeline_notifications: std::sync::OnceLock<bool>,
    serial: tokio::sync::Mutex<()>,
    directories: Mutex<BTreeMap<String, directory_subscriptions::Owner>>,
    creation_tasks: Arc<Mutex<TaskMap>>,
    tasks: Arc<Mutex<TaskMap>>,
    closed: AtomicBool,
}

impl SessionContext {
    #[cfg(test)]
    pub fn new(outbound: SessionOutput, terminal_chunked_replay: bool) -> Arc<Self> {
        Self::with_ownership(outbound, terminal_chunked_replay, false)
    }

    pub fn with_ownership(
        outbound: SessionOutput,
        terminal_chunked_replay: bool,
        owned: bool,
    ) -> Arc<Self> {
        let stopping = watch::channel(false).0;
        Arc::new(Self {
            terminals: TerminalStreams::with_ownership(
                outbound.clone(),
                stopping.clone(),
                terminal_chunked_replay,
                owned,
            ),
            terminal_collections: TerminalCollections::with_ownership(
                outbound.clone(),
                stopping.clone(),
                owned,
            ),
            files: Default::default(),
            diffs: crate::diff_subscriptions::DiffSubscriptions::with_ownership(
                outbound.clone(),
                stopping.clone(),
                owned,
            ),
            outbound,
            stopping,
            checkout_events: crate::checkout_events::CheckoutEvents::new(),
            clients: crate::client_observations::ClientObservations::with_ownership(owned),
            queues: crate::queue_observations::QueueObservations::with_ownership(owned),
            client_id: std::sync::OnceLock::new(),
            auth_method: std::sync::OnceLock::new(),
            project_folders: std::sync::OnceLock::new(),
            revoked: std::sync::OnceLock::new(),
            owned,
            timeline_provider_switches: std::sync::OnceLock::new(),
            timeline_rewind_operations: std::sync::OnceLock::new(),
            workspace_waiting_status: std::sync::OnceLock::new(),
            projected_subagent_timeline: std::sync::OnceLock::new(),
            provider_subagents: std::sync::OnceLock::new(),
            timeline_notifications: std::sync::OnceLock::new(),
            serial: tokio::sync::Mutex::new(()),
            directories: Mutex::default(),
            creation_tasks: Arc::new(Mutex::new(BTreeMap::new())),
            tasks: Arc::new(Mutex::new(BTreeMap::new())),
            closed: AtomicBool::new(false),
        })
    }

    // Of the two supported SDKs only 0.21 advertises workspace_waiting_status.
    // Both support owned subscriptions, so ownership cannot select the row shape.
    fn legacy_workspace_directory(&self) -> bool {
        self.workspace_waiting_status.get() != Some(&true)
    }

    fn legacy_workspace_status(workspace: &mut Value) {
        if workspace["status"] == "waiting" {
            workspace["status"] = json!("running");
        }
    }

    fn legacy_workspace_row(workspace: &mut Value) {
        if let Some(fields) = workspace.as_object_mut() {
            for key in [
                "branch",
                "baseBranch",
                "updatedAt",
                "waitingOn",
                "heartbeatCount",
            ] {
                fields.remove(key);
            }
        }
        Self::legacy_workspace_status(workspace);
    }

    pub(crate) fn filter_workspace_status(&self, response: &mut Value) {
        if !self.legacy_workspace_directory() {
            return;
        }
        match response["type"].as_str() {
            Some("fetch_workspaces_response") => {
                if let Some(page) = response["payload"]
                    .get_mut("pageInfo")
                    .and_then(Value::as_object_mut)
                {
                    page.remove("totalCount");
                }
                if let Some(entries) = response["payload"]
                    .get_mut("entries")
                    .and_then(Value::as_array_mut)
                {
                    for workspace in entries {
                        Self::legacy_workspace_row(workspace);
                    }
                }
            }
            Some("workspace_update") if response["payload"]["kind"] == "upsert" => {
                Self::legacy_workspace_row(&mut response["payload"]["workspace"]);
            }
            Some("fetch_workspace_response" | "workspace.create.response") => {
                Self::legacy_workspace_status(&mut response["payload"]["workspace"]);
            }
            _ => {}
        }
    }

    pub(crate) fn normalize_timeline_cursor(&self, cursor: &mut Value) {
        if self.timeline_rewind_operations.get() == Some(&true) {
            return;
        }
        let Some(epoch) = cursor["epoch"].as_str() else {
            return;
        };
        let (epoch, count) = epoch
            .rsplit_once(".r")
            .and_then(|(epoch, count)| {
                // Released legacy epochs match [1-9][0-9]* exactly. In
                // particular `.r0`, `.r01` and `.r+1` remain opaque epochs.
                (count
                    .as_bytes()
                    .first()
                    .is_some_and(|byte| matches!(byte, b'1'..=b'9'))
                    && count.bytes().all(|byte| byte.is_ascii_digit()))
                .then(|| {
                    count
                        .parse::<u64>()
                        .ok()
                        .map(|count| (epoch.to_owned(), count))
                })
                .flatten()
            })
            .unwrap_or_else(|| (epoch.to_owned(), 0));
        cursor["epoch"] = json!(epoch);
        cursor["retirementCount"] = json!(count);
    }

    pub(crate) fn filter_timeline_page(&self, response: &mut Value) {
        if response["type"] == "agent.provider_subagents.timeline.get.response"
            && response["payload"]["error"].is_null()
        {
            let payload = &mut response["payload"];
            if self.projected_subagent_timeline.get() != Some(&true) {
                payload["hasOlder"] = json!(false);
                payload["hasNewer"] = json!(false);
                payload["rows"] = json!([{
                    "seq":payload["window"]["maxSeq"],"timestamp":crate::dispatch::now(),
                    "item":{"type":"assistant_message","text":"Please upgrade the Paseo app to view this subagent conversation."}
                }]);
            } else if let Some(rows) = payload["rows"].as_array_mut() {
                // Filtering follows page selection so even a fully filtered page
                // advances the source cursor. Plugin execution stays out of scope.
                rows.retain(|row| match row["item"]["type"].as_str() {
                    Some("notification") => self.timeline_notifications.get() == Some(&true),
                    Some("provider_switch") => self.timeline_provider_switches.get() == Some(&true),
                    Some("plugin") => false,
                    _ => true,
                });
            }
        }
        if response["type"] == "fetch_agent_timeline_response"
            && self.timeline_rewind_operations.get() != Some(&true)
        {
            let count = response["payload"]["retirementCount"].as_u64().unwrap_or(0);
            if count > 0 {
                for field in ["epoch", "startCursor", "endCursor"] {
                    let epoch = if field == "epoch" {
                        response["payload"][field].as_str()
                    } else {
                        response["payload"][field]["epoch"].as_str()
                    };
                    if let Some(epoch) = epoch {
                        let value = json!(format!("{epoch}.r{count}"));
                        if field == "epoch" {
                            response["payload"][field] = value;
                        } else {
                            response["payload"][field]["epoch"] = value;
                        }
                    }
                }
            }
            response["payload"]
                .as_object_mut()
                .expect("payload")
                .remove("retirements");
        }
        if response["type"] == "fetch_agent_timeline_response"
            && self.timeline_provider_switches.get() != Some(&true)
            && let Some(entries) = response["payload"]["entries"].as_array_mut()
        {
            // Selection and cursor calculation precede capability filtering.
            // Even a marker-only page must advance the client's original cursor.
            entries.retain(|row| row["item"]["type"] != "provider_switch");
        }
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
            let mut cursor = request["cursors"].get(id).cloned();
            if let Some(cursor) = cursor.as_mut() {
                self.normalize_timeline_cursor(cursor);
            }
            let live = timeline.subscribe(id, cursor.as_ref()).await?;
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
        tasks.retain(|_, tasks| tasks.iter().any(|task| !task.is_finished()));
        if self.owned && tasks.len() >= 32 {
            return Err(DispatchError::conflict("Too many timeline subscriptions"));
        }
        if !self.owned {
            for (_, tasks) in std::mem::take(&mut *tasks) {
                for task in tasks {
                    task.abort();
                }
            }
        }
        self.outbound.try_send(response).map_err(|_| {
            self.stopping.send_replace(true);
            DispatchError::conflict("Session output queue is full")
        })?;
        let group = tasks.entry(subscription_id.clone()).or_default();
        let encoded_subscription = Arc::new(SubscriptionId::new(&subscription_id));
        for (id, mut live) in streams {
            let output = self.outbound.clone();
            let stopped = self.stopping.clone();
            let mut stop = stopped.subscribe();
            let subscription_id = subscription_id.clone();
            let encoded_subscription = encoded_subscription.clone();
            let owners = Arc::downgrade(&self.tasks);
            let provider_switches = self.timeline_provider_switches.get() == Some(&true);
            let rewinds = self.timeline_rewind_operations.get() == Some(&true);
            group.push(tokio::spawn(async move {
                loop {
                    if *stop.borrow() { break; }
                    let event = tokio::select! {
                        biased;
                        _ = stop.changed() => break,
                        event = live.recv_prepared() => match event {
                            Ok(event) => event,
                            Err(_) => {
                                let Some(owners) = owners.upgrade() else { break; };
                                let owners = owners.lock().unwrap();
                                if !owners.contains_key(&subscription_id) { break; }
                                let replacement = reply("agent.timeline.replacement", json!({"agentId":id,"epoch":live.epoch,"subscriptionId":subscription_id}));
                                let _ = output.try_send(replacement);
                                // A disconnected/lagged receiver must not resume
                                // as though it still had a continuous sequence.
                                stopped.send_replace(true);
                                break;
                            }
                        }
                    };
                    if event.provider_switch && !provider_switches { continue; }
                    let Some(owners) = owners.upgrade() else { break; };
                    let owners = owners.lock().unwrap();
                    if !owners.contains_key(&subscription_id) { break; }
                    if !rewinds && event.retirement_count > 0 {
                        let mut legacy=event.legacy_rewind_view();
                        legacy["payload"]["subscriptionId"]=json!(subscription_id);
                        if output.try_send(legacy).is_err() {stopped.send_replace(true);break;}
                        continue;
                    }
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

    pub async fn subscribe_creation(
        &self,
        store: paseo_storage::CreationStore,
        request: &Value,
    ) -> Result<()> {
        let kind = request["kind"]
            .as_str()
            .expect("validated creation kind")
            .to_owned();
        let key = request["idempotencyKey"]
            .as_str()
            .expect("validated creation key")
            .to_owned();
        let snapshot = store.read(&kind, &key).await?.map(|record| record.snapshot);
        let observing = request["subscribe"] != false;
        let id = if self.owned {
            format!("creation_{}", uuid::Uuid::new_v4().simple())
        } else {
            format!("legacy_creation:{kind}:{key}")
        };
        let mut tasks = self.creation_tasks.lock().unwrap();
        tasks.retain(|_, tasks| tasks.iter().any(|task| !task.is_finished()));
        if self.closed.load(Ordering::Acquire)
            || (observing && tasks.len() >= 32 && !tasks.contains_key(&id))
        {
            return Err(DispatchError::conflict("Too many creation observations"));
        }
        let mut payload =
            json!({"requestId":request["requestId"],"snapshot":snapshot,"error":null});
        if self.owned && observing {
            payload["subscriptionId"] = json!(id);
        }
        // The task lock fences updates. A failed replacement ACK must leave
        // the previously acknowledged legacy observer in place.
        self.outbound
            .try_send(reply("creation.subscribe.response", payload))
            .map_err(|_| DispatchError::conflict("Session output queue is full"))?;
        if observing && let Some(previous) = tasks.remove(&id) {
            for task in previous {
                task.abort();
            }
        }
        if !observing
            || snapshot
                .as_ref()
                .is_some_and(|s| s["phase"] == "completed" || s["phase"] == "failed")
        {
            return Ok(());
        }
        let output = self.outbound.clone();
        let stopping = self.stopping.clone();
        let mut stop = stopping.subscribe();
        let owned = self.owned;
        let owners = Arc::downgrade(&self.creation_tasks);
        let group = tasks.entry(id.clone()).or_default();
        group.push(tokio::spawn(async move {
            let mut previous = snapshot;
            let mut interval = tokio::time::interval(std::time::Duration::from_millis(50));
            loop {
                if *stop.borrow() {
                    break;
                }
                tokio::select! { biased; _ = stop.changed() => break, _ = interval.tick() => {} }
                let current = match store.read(&kind, &key).await {
                    Ok(Some(record)) => record.snapshot,
                    Ok(None) => continue,
                    Err(_) => {
                        stopping.send_replace(true);
                        break;
                    }
                };
                let done = current["phase"] == "completed" || current["phase"] == "failed";
                if previous.as_ref() != Some(&current) {
                    let Some(owners) = owners.upgrade() else {
                        break;
                    };
                    let owners = owners.lock().unwrap();
                    if !owners.contains_key(&id) {
                        break;
                    }
                    let mut payload = current.clone();
                    if owned {
                        payload["subscriptionId"] = json!(id);
                    }
                    if output
                        .try_send(reply(&format!("{kind}.create.update"), payload))
                        .is_err()
                    {
                        stopping.send_replace(true);
                        break;
                    }
                    previous = Some(current);
                }
                if done {
                    break;
                }
            }
        }));
        Ok(())
    }

    pub fn release(&self, request: &Value) -> Result<bool> {
        let id = request["subscriptionId"]
            .as_str()
            .expect("validated subscription ID");
        if self.directories.lock().unwrap().remove(id).is_some() {
            self.release_ack(request)?;
            return Ok(true);
        }
        for owners in [&self.tasks, &self.creation_tasks] {
            let mut owners = owners.lock().unwrap();
            if let Some(tasks) = owners.remove(id) {
                for task in tasks {
                    task.abort();
                }
                self.release_ack(request)?;
                return Ok(true);
            }
        }
        if self.terminals.release(id)
            || self.terminal_collections.release(id)
            || self.diffs.release(id)
            || self.files.release(id)
        {
            self.release_ack(request)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn release_ack(&self, request: &Value) -> Result<()> {
        self.outbound
            .try_send(reply(
                "subscription.release.response",
                json!({
                    "requestId":request["requestId"], "subscriptionId":request["subscriptionId"]
                }),
            ))
            .map_err(|_| {
                self.stopping.send_replace(true);
                DispatchError::conflict("Session output queue is full")
            })
    }

    pub fn shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        self.stopping.send_replace(true);
        self.directories.lock().unwrap().clear();
        self.terminals.shutdown();
        self.terminal_collections.shutdown();
        self.diffs.shutdown();
        self.files.shutdown();
        self.checkout_events.shutdown();
        self.clients.shutdown();
        self.queues.shutdown();
        for owners in [&self.creation_tasks, &self.tasks] {
            for (_, tasks) in std::mem::take(&mut *owners.lock().unwrap()) {
                for task in tasks {
                    task.abort();
                }
            }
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

#[cfg(test)]
#[path = "owned_subscription_tests.rs"]
mod ownership_tests;
