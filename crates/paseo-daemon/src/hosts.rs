//! Persisted connected-hosts directory and host-target grammar.
//! Mirrors `@getpaseo/server` `ConnectedHosts` and `@getpaseo/protocol` `parseHostTarget`.
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
};

use crate::dispatch::{SessionDispatcher, rpc_error, text};
use futures_util::{SinkExt, StreamExt};
use paseo_protocol::host_operator::{
    ChannelCall, MessageOrigin, OWNER_SOURCE_ID, channel_hello, channel_permission,
    is_full_agent_id, routed_producer, server_id,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, sync::Mutex};
use tokio::{
    sync::{mpsc, watch},
    time::{Duration, Instant},
};
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

use crate::{
    dispatch::{DispatchError, Result, reply},
    session_context::SessionContext,
};

const MAX_HOSTS: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedHost {
    #[serde(rename = "registrationId")]
    registration_id: String,
    #[serde(rename = "serverId")]
    server_id: Option<String>,
    connection: String,
    label: Option<String>,
    source: HostSource,
    metadata: BTreeMap<String, String>,
    enabled: bool,
    status: String,
    #[serde(rename = "targetDescription")]
    target_description: String,
    #[serde(rename = "lastOnlineAt")]
    last_online_at: Option<String>,
    #[serde(rename = "nextRetryAt")]
    next_retry_at: Option<String>,
    error: Option<HostErrorSummary>,
    // Only a verified, current connection supplies these fields. In particular
    // do not restore permissions from disk after a daemon restart.
    #[serde(skip)]
    live: Option<Arc<LivePeer>>,
}

#[derive(Debug, Deserialize)]
struct LivePeer {
    version: Option<String>,
    permissions: Option<Vec<paseo_protocol::DaemonPermission>>,
}

impl LivePeer {
    fn restrict(&self, hello: &mut Value) {
        let ceiling = self.permissions.as_deref().unwrap_or_default();
        if let Some(grants) = hello["sessionPermissions"].as_array_mut() {
            grants.retain(|grant| ceiling.iter().any(|p| grant == p.as_str()));
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostSource {
    id: String,
    key: String,
}

impl HostSource {
    // The current management profile does not grant access.manage. Never
    // derive this authority from an RPC or a matching registration key.
    fn require_local(&self) -> Result<()> {
        if self.id != OWNER_SOURCE_ID {
            return Err(DispatchError::coded(
                "permission_denied",
                "Only the registration source can change its connection, metadata or remove it",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostErrorSummary {
    code: String,
    message: String,
}

impl SavedHost {
    fn summary(&self) -> Value {
        let mut summary = json!({
            "registrationId": self.registration_id,
            "serverId": self.server_id,
            "label": self.label,
            "source": {
                "id": self.source.id,
                "key": self.source.key,
            },
            "metadata": self.metadata,
            "enabled": self.enabled,
            "status": self.status,
            "targetDescription": self.target_description,
            "lastOnlineAt": self.last_online_at,
            "nextRetryAt": self.next_retry_at,
            "error": self.error,
        });
        if let Some(live) = &self.live {
            if let Some(version) = &live.version {
                summary["version"] = json!(version);
            }
            if let Some(permissions) = &live.permissions {
                summary["permissions"] = json!(permissions);
            }
            summary["connectedAt"] = json!(self.last_online_at);
        }
        summary
    }
}

pub(crate) struct HostStore {
    home: PathBuf,
    server_id: String,
    self_label: String,
    directory: Mutex<Directory>,
    channels: Channels,
}

struct Directory {
    workers: BTreeMap<String, Worker>,
    stopped: bool,
    rows: Vec<SavedHost>,
    observers: BTreeMap<String, Weak<SessionContext>>,
}

impl HostStore {
    pub(crate) async fn open(home: PathBuf, server_id: String) -> Result<Arc<Self>> {
        let path = home.join("hosts.json");
        let rows = match tokio::fs::read_to_string(&path).await {
            Ok(raw) => {
                let mut rows: Vec<SavedHost> = serde_json::from_str(&raw)
                    .map_err(|_| DispatchError::internal("Cannot read saved connected hosts"))?;
                for row in &mut rows {
                    // Pre-connectedHosts Rust builds called the sole owner "local".
                    if row.source.id == "local" {
                        row.source.id = OWNER_SOURCE_ID.into();
                    }
                    row.status = if row.enabled {
                        "connecting".into()
                    } else {
                        "disabled".into()
                    };
                    row.next_retry_at = None;
                    row.error = None;
                }
                rows
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(_) => {
                return Err(DispatchError::internal("Cannot read saved connected hosts"));
            }
        };
        let store = Arc::new(Self {
            channels: Channels::default(),
            home,
            server_id,
            self_label: host_label(),
            directory: Mutex::new(Directory {
                rows,
                observers: BTreeMap::new(),
                workers: BTreeMap::new(),
                stopped: false,
            }),
        });
        {
            let mut directory = store.directory.lock().await;
            for row in directory.rows.clone() {
                store.start(&mut directory, &row);
            }
        }
        Ok(store)
    }

    pub(crate) async fn list(&self) -> Value {
        self.snapshot(&self.directory.lock().await.rows)
    }

    fn snapshot(&self, rows: &[SavedHost]) -> Value {
        let hosts: Vec<Value> = rows.iter().map(SavedHost::summary).collect();
        json!({
            "self": {
                "serverId": self.server_id,
                "label": self.self_label,
            },
            "hosts": hosts,
        })
    }

    // ACK, durable mutation, change and release are ordered by this directory's
    // lock. Never await a reader or retain the underlying transport here.
    pub(crate) async fn observe(
        &self,
        session: &Arc<SessionContext>,
        request: &Value,
    ) -> Result<()> {
        let mut directory = self.directory.lock().await;
        let owner = Arc::downgrade(session);
        directory
            .observers
            .retain(|_, weak| weak.upgrade().is_some_and(|s| live(&s)));
        if directory.observers.len() >= 256
            || directory
                .observers
                .values()
                .filter(|s| s.ptr_eq(&owner))
                .count()
                >= 32
        {
            return Err(DispatchError::coded(
                "resource_limit",
                "Too many host observations",
            ));
        }
        let id = format!("hosts_{}", Uuid::new_v4().simple());
        let response = reply(
            "hosts.list.response",
            json!({"requestId": request["requestId"],
            "directory": self.snapshot(&directory.rows), "subscriptionId": id}),
        );
        if !deliver(session, response) {
            return Err(DispatchError::conflict("Host observer unavailable"));
        }
        directory.observers.insert(id, owner);
        Ok(())
    }

    pub(crate) async fn release(&self, session: &Arc<SessionContext>, request: &Value) -> bool {
        let Some(id) = request["subscriptionId"].as_str() else {
            return false;
        };
        let owner = Arc::downgrade(session);
        if id.starts_with("route_") {
            // Both link and route IDs are owned subscriptions. A scope is
            // reusable and must never identify a generic release target.
            let mut channels = self.channels.lock().unwrap();
            let Some(channel) = channels.get(id).filter(|c| c.owner.ptr_eq(&owner)) else {
                return false;
            };
            channel.close(None);
            channels.remove(id);
        } else if id.starts_with("hosts_") {
            let mut directory = self.directory.lock().await;
            if !directory
                .observers
                .get(id)
                .is_some_and(|s| s.ptr_eq(&owner))
            {
                return false;
            }
            directory.observers.remove(id);
        } else {
            return false;
        }
        deliver(
            session,
            reply(
                "subscription.release.response",
                json!({"requestId":request["requestId"],"subscriptionId":id}),
            ),
        );
        true
    }

    async fn commit(&self, directory: &mut Directory, rows: Vec<SavedHost>) -> Result<()> {
        persist_rows(&self.home, &rows).await?;
        directory.rows = rows;
        self.notify(directory);
        Ok(())
    }

    fn notify(&self, directory: &mut Directory) {
        if !directory.observers.is_empty() {
            let snapshot = self.snapshot(&directory.rows);
            directory.observers.retain(|id, owner| {
                owner.upgrade().is_some_and(|s| {
                    deliver(
                        &s,
                        reply(
                            "hosts.changed",
                            json!({"directory":snapshot,"subscriptionId":id}),
                        ),
                    )
                })
            });
        }
    }

    pub(crate) async fn add(self: &Arc<Self>, input: &Value) -> Result<Value> {
        let connection = input
            .get("connection")
            .and_then(Value::as_str)
            .ok_or_else(invalid_connection)?;
        let target_description = parse_host_target_description(connection)?;
        let label = input
            .get("label")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let metadata = parse_metadata(input.get("metadata"))?;
        let source_key = input
            .get("sourceKey")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let source = HostSource {
            id: OWNER_SOURCE_ID.into(),
            key: source_key,
        };

        let mut directory = self.directory.lock().await;
        let rows = &directory.rows;
        if let Some(existing) = rows
            .iter()
            .find(|row| row.source.id == source.id && row.source.key == source.key)
        {
            if existing.connection == connection
                && existing.label == label
                && existing.metadata == metadata
            {
                return Ok(existing.summary());
            }
            return Err(DispatchError::coded(
                "source_conflict",
                "This source key already exists. Update its registration explicitly.",
            ));
        }
        if rows.len() >= MAX_HOSTS {
            return Err(DispatchError::coded(
                "resource_limit",
                "Remove a host before adding another (limit 128)",
            ));
        }
        let row = SavedHost {
            registration_id: format!("hst_{}", Uuid::new_v4()),
            server_id: None,
            connection: connection.to_owned(),
            label,
            source,
            metadata,
            enabled: true,
            status: "connecting".into(),
            target_description,
            last_online_at: None,
            next_retry_at: None,
            error: None,
            live: None,
        };
        let mut next_rows = rows.clone();
        next_rows.push(row.clone());
        self.commit(&mut directory, next_rows).await?;
        self.start(&mut directory, &row);
        Ok(row.summary())
    }

    pub(crate) async fn update(
        self: &Arc<Self>,
        registration_id: &str,
        patch: &Value,
    ) -> Result<Value> {
        let mut directory = self.directory.lock().await;
        let rows = &directory.rows;
        let idx = rows
            .iter()
            .position(|row| row.registration_id == registration_id)
            .ok_or_else(|| DispatchError::coded("host_unknown", "Unknown host registration"))?;

        let replace_identity = patch
            .get("replaceIdentity")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let new_connection = patch.get("connection").and_then(Value::as_str);
        // A label or enabled change is allowed across sources. Check the
        // whole patch before applying even those fields or retiring a route.
        if new_connection.is_some() || patch.get("metadata").is_some() || replace_identity {
            rows[idx].source.require_local()?;
        }
        if replace_identity && new_connection.is_none() {
            return Err(DispatchError::coded(
                "invalid_connection",
                "Identity replacement requires a replacement connection",
            ));
        }

        let mut updated = rows[idx].clone();
        if let Some(label_val) = patch.get("label") {
            updated.label = if label_val.is_null() {
                None
            } else {
                Some(
                    label_val
                        .as_str()
                        .ok_or_else(|| DispatchError::invalid("Invalid host label"))?
                        .to_owned(),
                )
            };
        }
        if let Some(meta_val) = patch.get("metadata") {
            updated.metadata = parse_metadata(Some(meta_val))?;
        }
        if let Some(enabled_val) = patch.get("enabled") {
            updated.enabled = enabled_val
                .as_bool()
                .ok_or_else(|| DispatchError::invalid("Invalid host enabled flag"))?;
        }
        if let Some(conn) = new_connection {
            updated.target_description = parse_host_target_description(conn)?;
            updated.connection = conn.to_owned();
        }
        if replace_identity {
            updated.server_id = None;
        }
        let restart =
            new_connection.is_some() || patch.get("enabled").is_some() || replace_identity;
        if restart {
            updated.live = None;
            updated.status = if updated.enabled {
                "connecting".into()
            } else {
                "disabled".into()
            };
            updated.error = None;
            updated.next_retry_at = None;
        }

        let mut next_rows = rows.clone();
        next_rows[idx] = updated.clone();
        self.commit(&mut directory, next_rows).await?;
        if restart {
            directory.retire(
                registration_id,
                if updated.enabled {
                    "host_offline"
                } else {
                    "host_disabled"
                },
            );
            self.start(&mut directory, &updated);
        }
        Ok(updated.summary())
    }

    pub(crate) async fn remove(&self, registration_id: &str) -> Result<()> {
        let mut directory = self.directory.lock().await;
        let rows = &directory.rows;
        let idx = rows
            .iter()
            .position(|row| row.registration_id == registration_id)
            .ok_or_else(|| DispatchError::coded("host_unknown", "Unknown host registration"))?;
        rows[idx].source.require_local()?;
        let mut next_rows = rows.clone();
        next_rows.remove(idx);
        self.commit(&mut directory, next_rows).await?;
        directory.retire(registration_id, "host_unknown");
        Ok(())
    }
}

// Only authenticated physical owners can create these channels. The route
// table is indexed by opaque ids; neither scopeId nor clientId conveys access.
// Its lock covers lookups only, never a send over a socket, storage or RPC.
const MAX_TEXT: usize = 1024 * 1024;
const HANDSHAKE: Duration = Duration::from_secs(15);

#[derive(Clone, Copy)]
enum ChannelKind {
    Link,
    Route(Instant),
}

struct Channel {
    kind: ChannelKind,
    id: String,
    scope: String,
    owner: Weak<SessionContext>,
    dispatcher: Weak<SessionDispatcher>,
    sender: mpsc::Sender<Action>,
    // Serialize the last nonblocking enqueue with close. A waiter or bridge
    // may still hold an Arc after the session releases this subscription.
    closed: std::sync::Mutex<bool>,
}

enum Action {
    Open(Arc<Channel>, String),
    Data(String, String),
}

impl Channel {
    fn live(&self) -> bool {
        !*self.closed.lock().unwrap() && self.owner.upgrade().is_some_and(|s| live(&s))
    }

    fn emit(&self, msg: Value) -> bool {
        let closed = self.closed.lock().unwrap();
        !*closed && self.owner.upgrade().is_some_and(|s| deliver(&s, msg))
    }

    fn frame(&self, msg: Value) {
        self.envelope(json!({"type":"session","message":msg}));
    }

    fn envelope(&self, frame: Value) {
        let data = frame.to_string();
        if data.len() > MAX_TEXT
            || !self.emit(reply(
                "hosts.route.frame",
                json!({"subscriptionId":self.id, "data":data, "binary":false}),
            ))
        {
            self.close(Some("resource_limit"));
        }
    }

    fn close(&self, reason: Option<&str>) {
        let mut closed = self.closed.lock().unwrap();
        if !std::mem::replace(&mut *closed, true)
            && let Some(code) = reason
            && let Some(owner) = self.owner.upgrade()
        {
            deliver(
                &owner,
                reply(
                    "hosts.route.closed",
                    json!({"subscriptionId":self.id,
                "code":code,"message":"Host channel closed"}),
                ),
            );
        }
    }
}

type Channels = std::sync::Mutex<BTreeMap<String, Arc<Channel>>>;

impl HostStore {
    pub(crate) async fn shutdown(&self) {
        let mut directory = self.directory.lock().await;
        directory.stopped = true;
        directory.workers.clear();
        for channel in self.channels.lock().unwrap().values() {
            channel.close(Some("host_offline"));
        }
    }

    fn close_channel(&self, owner: &Weak<SessionContext>, request: &Value) {
        let mut channels = self.channels.lock().unwrap();
        let owned = |channel: &Channel| owner.ptr_eq(&channel.owner) && channel.live();
        // An explicit stale ID must never close its replacement by scope.
        if let Some(id) = request.get("routeId") {
            if let Some(channel) = id.as_str().and_then(|id| channels.get(id))
                && owned(channel)
            {
                channel.close(None);
            }
        } else if let Some(scope) = request["scopeId"].as_str() {
            // The physical link endpoint handles scope closes first. All
            // matching links belong to that close, but a route close selects
            // only the first registered route, independent of random ID order.
            let mut matched_link = false;
            let mut first_route: Option<(Instant, &Channel)> = None;
            for channel in channels.values().filter(|c| c.scope == scope && owned(c)) {
                match channel.kind {
                    ChannelKind::Link => {
                        matched_link = true;
                        channel.close(None);
                    }
                    ChannelKind::Route(opened) => {
                        if first_route.is_none_or(|(first, _)| opened < first) {
                            first_route = Some((opened, channel));
                        }
                    }
                }
            }
            if !matched_link && let Some((_, route)) = first_route {
                route.close(None);
            }
        }
        channels.retain(|_, channel| channel.live());
    }

    pub(crate) async fn channel_request(
        &self,
        session: &Arc<SessionContext>,
        dispatcher: &Arc<SessionDispatcher>,
        request: &Value,
    ) -> Result<()> {
        let owner = Arc::downgrade(session);
        let kind = text(request, "type")?;
        match kind {
            "hosts.route.close.request" => {
                self.close_channel(&owner, request);
                return Ok(());
            }
            "hosts.route.frame.request" => {
                let id = text(request, "routeId")?;
                let entry = self.channels.lock().unwrap().get(id).cloned();
                if let Some(channel) = entry.filter(|c| c.owner.ptr_eq(&owner) && c.live()) {
                    let data = text(request, "data")?;
                    if data.len() > MAX_TEXT
                        || channel
                            .sender
                            .try_send(Action::Data(id.to_owned(), data.to_owned()))
                            .is_err()
                    {
                        channel.close(Some("resource_limit"));
                    }
                }
                return Ok(());
            }
            "hosts.link.ack.request" => return Ok(()), // optional flowControl not negotiated
            "hosts.link.open.request" | "hosts.route.open.request" => (),
            _ => return Err(DispatchError::invalid("Not a host channel operation")),
        }
        let req_id = text(request, "requestId")?.to_owned();
        let link = kind == "hosts.link.open.request";
        let scope = text(request, if link { "channelId" } else { "scopeId" })?.to_owned();
        if [&req_id, &scope]
            .iter()
            .any(|key| key.trim().is_empty() || key.len() > 512)
        {
            return Err(DispatchError::invalid("Invalid host channel identifier"));
        }
        let directory = self.directory.lock().await;
        if directory.stopped || !live(session) {
            return Err(offline());
        }
        let (sender, receiver) = if link {
            let (tx, rx) = mpsc::channel(8);
            (tx, Some(rx))
        } else {
            let server = text(request, "serverId")?;
            let row = directory
                .rows
                .iter()
                .find(|r| r.server_id.as_deref() == Some(server))
                .ok_or_else(|| DispatchError::coded("host_unknown", "Unknown host identity"))?;
            if !row.enabled {
                return Err(DispatchError::coded(
                    "host_disabled",
                    "Enable this host before using it",
                ));
            }
            if let Some(error) = &row.error {
                return Err(DispatchError::coded(
                    safe_code(&error.code),
                    error.message.clone(),
                ));
            }
            let sender = directory
                .workers
                .get(&row.registration_id)
                .and_then(|w| w.online.clone())
                .ok_or_else(offline)?;
            (sender, None)
        };
        let mut channels = self.channels.lock().unwrap();
        channels.retain(|_, c| c.live());
        if channels.len() >= 128
            || channels.values().filter(|c| c.owner.ptr_eq(&owner)).count() >= 32
        {
            return Err(DispatchError::coded(
                "resource_limit",
                "Too many host channels",
            ));
        }
        let channel = Arc::new(Channel {
            kind: if link {
                ChannelKind::Link
            } else {
                ChannelKind::Route(Instant::now())
            },
            id: format!("route_{}", Uuid::new_v4().simple()),
            scope,
            owner,
            dispatcher: Arc::downgrade(dispatcher),
            sender,
            closed: Default::default(),
        });
        if let Some(rx) = receiver {
            channel.emit(reply(
                "hosts.link.open.response",
                json!({"requestId":req_id,"routeId":channel.id}),
            ));
            tokio::spawn(serve_link(channel.clone(), rx));
        } else {
            channel
                .sender
                .try_send(Action::Open(channel.clone(), req_id))
                .map_err(|_| offline())?;
        }
        channels.insert(channel.id.clone(), channel);
        Ok(())
    }
}

fn offline() -> DispatchError {
    DispatchError::coded("host_offline", "Host is offline")
}

fn decode_frame(data: &str) -> Result<Value> {
    serde_json::from_str(data).map_err(|_| DispatchError::invalid("Invalid JSON host frame"))
}

fn permitted(request: &Value, permissions: &Value) -> Result<()> {
    let Some(need) = channel_permission(request) else {
        return Err(DispatchError::coded(
            "unsupported_capability",
            "Only one-hop agent RPCs are supported",
        ));
    };
    if !permissions
        .as_array()
        .is_some_and(|grants| grants.iter().any(|v| v == need))
    {
        return Err(DispatchError::coded(
            "permission_denied",
            "Operation exceeds host channel permissions",
        ));
    }
    Ok(())
}

// Apply the same one-hop JSON profile when serving a link and when relaying
// the destination's virtual hello. Never merge in the manager's features.
fn channel_features(features: &Value) -> Value {
    let mut allowed = json!({});
    for key in [
        "connectedHosts",
        "nonAgentMessageQueue",
        "selectiveAgentTimeline",
        "agentMessageProvenance",
        "agentMessageBatching",
        "agentActiveTurnBehaviors",
    ] {
        if let Some(value) = features[key].as_bool() {
            allowed[key] = Value::Bool(value);
        }
    }
    allowed
}

fn check_link_features(features: &Value) -> Result<()> {
    for key in ["connectedHosts", "hostMultiplexing"] {
        if features[key] != true {
            return Err(DispatchError::coded(
                "unsupported_capability",
                format!(
                    "Managing daemon could not open a link. Update the destination daemon to support {key}."
                ),
            ));
        }
    }
    Ok(())
}

async fn serve_link(channel: Arc<Channel>, mut rx: mpsc::Receiver<Action>) {
    let mut permissions = None;
    let mut producer = None;
    let mut active_turn_behaviors = false;
    let mut waits = tokio::task::JoinSet::new();
    let start = Instant::now();
    loop {
        let action = tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {
                if !channel.live() || (permissions.is_none() && start.elapsed() >= HANDSHAKE) {break;}
                continue;
            }
            finished = waits.join_next(), if !waits.is_empty() => {
                if !matches!(finished, Some(Ok(()))) {break;}
                continue;
            }
            action = rx.recv() => action,
        };
        let Some(Action::Data(_, data)) = action else {
            break;
        };
        if !channel.live() {
            break;
        }
        let Some(dispatcher) = channel.dispatcher.upgrade() else {
            break;
        };
        let Ok(frame) = decode_frame(&data) else {
            break;
        };
        let Some(grants) = &permissions else {
            let Ok(hello) = channel_hello(&frame, &channel.id, None) else {
                break;
            };
            // The managing daemon replaces caller-supplied producer fields.
            // Bind once, on this authenticated link, never from a later RPC.
            producer = routed_producer(&frame).map(str::to_owned);
            active_turn_behaviors = hello["capabilities"]["agent_active_turn_behaviors"] == true;
            let mut info = dispatcher.initial_state();
            info["payload"]["permissions"] = hello["sessionPermissions"].clone();
            info["payload"]["features"] = channel_features(&info["payload"]["features"]);
            channel.frame(info);
            permissions = Some(hello["sessionPermissions"].clone());
            continue;
        };
        if frame["type"] == "ping" {
            channel.envelope(json!({"type":"pong"}));
            continue;
        }
        if frame["type"] != "session" {
            break;
        }
        let request = &frame["message"];
        if request["type"] == "client_heartbeat" {
            continue;
        }
        let result = match permitted(request, grants) {
            Ok(()) if request["type"] == "wait_for_finish_request" => {
                // A waiter must not block a following interrupt on this same
                // channel. Dropping the set cancels only read-only waits.
                if waits.len() < 8 {
                    let channel = channel.clone();
                    waits.spawn(async move {
                        let request = &frame["message"];
                        let response = dispatcher
                            .host_agent_request(request, None, active_turn_behaviors)
                            .await;
                        channel.frame(response.unwrap_or_else(|e| {
                            rpc_error(
                                request["requestId"].as_str().unwrap_or("invalid-request"),
                                "wait_for_finish_request",
                                e,
                            )
                        }));
                    });
                    continue;
                }
                Err(DispatchError::coded(
                    "resource_limit",
                    "Too many concurrent waits",
                ))
            }
            Ok(()) => {
                dispatcher
                    .host_agent_request(request, producer.as_deref(), active_turn_behaviors)
                    .await
            }
            Err(e) => Err(e),
        };
        channel.frame(result.unwrap_or_else(|e| {
            rpc_error(
                request["requestId"].as_str().unwrap_or("invalid-request"),
                request["type"].as_str().unwrap_or("invalid"),
                e,
            )
        }));
    }
    channel.close(Some("host_offline"));
}

struct Worker {
    generation: Uuid,
    stop: watch::Sender<Option<&'static str>>,
    online: Option<mpsc::Sender<Action>>,
}

impl Directory {
    fn retire(&mut self, registration: &str, reason: &'static str) {
        if let Some(worker) = self.workers.remove(registration) {
            worker.stop.send_replace(Some(reason));
        }
    }
}

fn safe_code(code: &str) -> &'static str {
    match code {
        "permission_denied" => "permission_denied",
        "server_id_mismatch" => "server_id_mismatch",
        "host_disabled" => "host_disabled",
        "host_unknown" => "host_unknown",
        "self_host" => "self_host",
        "duplicate_host" => "duplicate_host",
        "authentication_failed" => "authentication_failed",
        "unsupported_capability" => "unsupported_capability",
        "resource_limit" => "resource_limit",
        _ => "host_offline",
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

// Do not auto-dial arbitrary legacy metadata, send credentials across plaintext
// networks or use the manager's local token as destination credentials.
fn endpoint(connection: &str) -> Result<(String, String)> {
    let unsupported = || {
        DispatchError::coded(
            "unsupported_capability",
            "Use an authenticated loopback WebSocket host",
        )
    };
    let input = connection.trim();
    let url = url::Url::parse(input).map_err(|_| unsupported())?;
    if !matches!(url.scheme(), "ws" | "tcp")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/" | "/ws")
    {
        return Err(unsupported());
    }
    let address = url
        .host_str()
        .and_then(|h| h.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
        .filter(|ip| ip.is_loopback())
        .ok_or_else(unsupported)?;
    let port = url.port().filter(|p| *p > 0).ok_or_else(unsupported)?;
    let mut password = None;
    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "password" if password.is_none() && !value.is_empty() => {
                password = Some(value.into_owned())
            }
            "ssl" if value == "false" && url.scheme() == "tcp" => (),
            _ => return Err(unsupported()),
        }
    }
    let password = password.ok_or_else(|| {
        DispatchError::coded("authentication_failed", "Destination credentials required")
    })?;
    Ok((
        format!("ws://{}/ws", std::net::SocketAddr::new(address, port)),
        password,
    ))
}

async fn write_json(socket: &mut Socket, value: Value) -> Result<()> {
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.send(Message::text(value.to_string())),
    )
    .await
    .map_err(|_| offline())?
    .map_err(|_| offline())
}

async fn read_json(socket: &mut Socket) -> Result<Value> {
    loop {
        match socket.next().await {
            Some(Ok(Message::Text(data))) => return decode_frame(&data),
            Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
            _ => return Err(offline()),
        }
    }
}

fn identity(envelope: &Value) -> Result<&str> {
    if envelope["type"] == "hello.rejected" {
        return Err(DispatchError::coded(
            "authentication_failed",
            "Check the destination credentials",
        ));
    }
    let msg = &envelope["message"];
    if envelope["type"] != "session"
        || msg["type"] != "status"
        || msg["payload"]["status"] != "server_info"
    {
        return Err(offline());
    }
    server_id(&msg["payload"]).ok_or_else(offline)
}

async fn connect(connection: &str, client: &str) -> Result<(Socket, Value)> {
    let (address, password) = endpoint(connection)?;
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .max_message_size(Some(2 * MAX_TEXT))
        .max_frame_size(Some(2 * MAX_TEXT));
    let (mut socket, _) = tokio_tungstenite::connect_async_with_config(address, Some(config), true)
        .await
        .map_err(|_| offline())?;
    // Each hosts.link.open owns a separate host-link subscription. In legacy
    // mode Node silently releases the previous one when a second link opens.
    write_json(
        &mut socket,
        json!({"type":"hello","protocolVersion":1,"clientId":client,
        "hostLink":true,"clientType":"cli","appVersion":env!("CARGO_PKG_VERSION"),
        "capabilities":{"owned_subscriptions":true},
        "auth":{"kind":"password","password":password}}),
    )
    .await?;
    let info = read_json(&mut socket).await?;
    identity(&info)?;
    Ok((socket, info))
}

fn mismatch() -> DispatchError {
    DispatchError::coded(
        "server_id_mismatch",
        "Destination identity changed; verify it before explicitly replacing its identity",
    )
}

impl HostStore {
    fn start(self: &Arc<Self>, directory: &mut Directory, row: &SavedHost) {
        if !row.enabled || directory.stopped {
            return;
        }
        let (stop, mut stopped) = watch::channel(None);
        let generation = Uuid::new_v4();
        let registration = row.registration_id.clone();
        let connection = row.connection.clone();
        let manager = self.server_id.clone();
        let client = format!("host-link-{manager}-{registration}");
        directory.workers.insert(
            registration.clone(),
            Worker {
                generation,
                stop,
                online: None,
            },
        );
        let store = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut delay = 1;
            loop {
                let handshake = tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    r = tokio::time::timeout(HANDSHAKE,connect(&connection,&client)) => r.unwrap_or_else(|_|Err(offline())),
                };
                let Some(hosts) = store.upgrade() else {
                    break;
                };
                let (tx, rx) = mpsc::channel(32);
                let accepted = match handshake {
                    Ok((socket, info)) => hosts
                        .accept(&registration, generation, &info, tx)
                        .await
                        .map(|server| (socket, server)),
                    Err(e) => Err(e),
                };
                drop(hosts);
                let error = match accepted {
                    Err(e) => e,
                    Ok((socket, (server, peer))) => {
                        delay = 1;
                        let mut bridge = Bridge::new(&manager, server, peer);
                        let result = tokio::select! {
                            biased;
                            _ = stopped.changed() => Err(DispatchError::coded((*stopped.borrow()).unwrap_or("host_offline"),"Host configuration changed")),
                            result = bridge.run(socket,rx) => result,
                        };
                        let err = result.err().unwrap_or_else(offline);
                        bridge.disconnect(err.code);
                        err
                    }
                };
                let Some(hosts) = store.upgrade() else {
                    break;
                };
                if !hosts
                    .failure(&registration, generation, &error, delay)
                    .await
                {
                    break;
                }
                drop(hosts);
                tokio::select! {
                    _ = stopped.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(delay)) => (),
                }
                delay = (delay * 2).min(60);
            }
        });
    }

    async fn accept(
        &self,
        id: &str,
        generation: Uuid,
        info: &Value,
        tx: mpsc::Sender<Action>,
    ) -> Result<(String, Arc<LivePeer>)> {
        let server = identity(info)?;
        let mut directory = self.directory.lock().await;
        if directory
            .workers
            .get(id)
            .is_none_or(|w| w.generation != generation)
        {
            return Err(offline());
        }
        let idx = directory
            .rows
            .iter()
            .position(|r| r.registration_id == id)
            .ok_or_else(offline)?;
        let mut next = directory.rows.clone();
        if next[idx]
            .server_id
            .as_deref()
            .is_some_and(|pin| pin != server)
        {
            return Err(mismatch());
        }
        if server == self.server_id {
            return Err(DispatchError::coded(
                "self_host",
                "This connection reaches this daemon",
            ));
        }
        if next
            .iter()
            .any(|r| r.registration_id != id && r.server_id.as_deref() == Some(server))
        {
            return Err(DispatchError::coded(
                "duplicate_host",
                "Another registration owns this host",
            ));
        }
        let features = &info["message"]["payload"]["features"];
        next[idx].server_id = Some(server.to_owned());
        if let Err(error) = check_link_features(features) {
            self.commit(&mut directory, next).await?;
            return Err(error);
        }
        let peer: LivePeer =
            serde_json::from_value(info["message"]["payload"].clone()).map_err(|_| offline())?;
        if peer
            .version
            .as_ref()
            .is_some_and(|v| v.len() > 256 || v.contains(char::is_control))
            || peer.permissions.as_ref().is_some_and(|p| p.len() > 64)
        {
            return Err(offline());
        }
        let peer = Arc::new(peer);
        next[idx].live = Some(peer.clone());
        next[idx].status = "online".into();
        next[idx].last_online_at = Some(crate::dispatch::now());
        next[idx].error = None;
        next[idx].next_retry_at = None;
        self.commit(&mut directory, next).await?;
        directory.workers.get_mut(id).unwrap().online = Some(tx);
        Ok((server.to_owned(), peer))
    }

    async fn failure(&self, id: &str, generation: Uuid, err: &DispatchError, delay: u64) -> bool {
        let mut directory = self.directory.lock().await;
        let Some(worker) = directory
            .workers
            .get_mut(id)
            .filter(|w| w.generation == generation)
        else {
            return false;
        };
        worker.online = None;
        let Some(row) = directory.rows.iter_mut().find(|r| r.registration_id == id) else {
            return false;
        };
        row.live = None;
        let retry = err.code == "host_offline"
            || (err.code == "unsupported_capability"
                && row.server_id.is_some()
                && endpoint(&row.connection).is_ok());
        row.status = (if retry { "offline" } else { "error" }).into();
        row.error = Some(HostErrorSummary {
            code: safe_code(err.code).into(),
            message: err.message.to_string(),
        });
        row.next_retry_at = retry
            .then(|| (chrono::Utc::now() + chrono::Duration::seconds(delay as i64)).to_rfc3339());
        self.notify(&mut directory);
        retry
    }
}

// Only the latest exact fetch on this virtual connection can authorize
// a non-UUID target. Request and response order can differ on one socket.
enum TargetCheck {
    Unknown,
    Fetching(String),
    Confirmed(String),
}

struct Remote {
    channel: Arc<Channel>,
    peer: Arc<LivePeer>,
    original_id: String,
    opened: Instant,
    remote_id: Option<String>,
    grants: Option<Value>,
    features: Option<Value>,
    pending: BTreeMap<String, ChannelCall>,
    target: TargetCheck,
}

impl Remote {
    fn new(channel: Arc<Channel>, original_id: String, peer: Arc<LivePeer>) -> Self {
        Self {
            channel,
            peer,
            original_id,
            opened: Instant::now(),
            remote_id: None,
            grants: None,
            features: None,
            pending: BTreeMap::new(),
            target: TargetCheck::Unknown,
        }
    }

    fn fail(&self, code: &'static str) {
        if self.remote_id.is_none() {
            self.channel.emit(rpc_error(
                &self.original_id,
                "hosts.route.open.request",
                DispatchError::coded(code, "Unable to open destination link"),
            ));
            self.channel.close(None);
        } else {
            self.channel.close(Some(code));
        }
    }

    fn outbound(&mut self, data: &str, manager: &str) -> Result<Option<Value>> {
        let mut frame = decode_frame(data)?;
        let Some(grants) = &self.grants else {
            let mut hello = channel_hello(&frame, &self.channel.id, Some(manager))
                .map_err(DispatchError::invalid)?;
            self.peer.restrict(&mut hello);
            self.grants = Some(hello["sessionPermissions"].clone());
            return Ok(Some(hello));
        };
        if frame["type"] == "ping" && self.features.is_some() {
            return Ok(Some(json!({"type":"ping"})));
        }
        let request = &frame["message"];
        if frame["type"] != "session" {
            return Err(DispatchError::invalid("Invalid channel envelope"));
        }
        if request["type"] == "client_heartbeat" {
            return Ok(None);
        }
        let features = self.features.as_ref().ok_or_else(offline)?;
        if request["requestId"]
            .as_str()
            .is_some_and(|id| self.pending.contains_key(id))
        {
            return Err(DispatchError::coded(
                "resource_limit",
                "Duplicate host request",
            ));
        }
        let validate = || -> Result<(&str, ChannelCall, bool)> {
            permitted(request, grants)?;
            let (id, call) = ChannelCall::parse(request).map_err(DispatchError::invalid)?;
            // Node resolves aliases again for both send and wait. A wait on
            // an alias could otherwise return a different final.id and close
            // this route, including unrelated in-flight operations.
            if matches!(
                request["type"].as_str(),
                Some("send_agent_message_request" | "wait_for_finish_request")
            ) {
                let target = text(request, "agentId")?;
                if !is_full_agent_id(target)
                    && !matches!(&self.target, TargetCheck::Confirmed(id) if id == target)
                {
                    return Err(DispatchError::invalid(
                        "Expected an exact agent ID on this host",
                    ));
                }
            }
            if request["type"] == "send_agent_message_request" {
                let origin = MessageOrigin::parse(request).map_err(DispatchError::invalid)?;
                if let MessageOrigin::Agent { id, server } = origin {
                    let dispatcher = self.channel.dispatcher.upgrade().ok_or_else(offline)?;
                    if server != Some(manager)
                        || !dispatcher
                            .storage()
                            .agents
                            .get(id)
                            .is_some_and(|r| r.archived_at.is_none())
                    {
                        return Err(DispatchError::coded(
                            "permission_denied",
                            "Expected a live sender on the managing host",
                        ));
                    }
                }
                let behavior = request["activeTurnBehavior"].as_str();
                let negotiated = origin.negotiate(features, behavior).map_err(|reason| {
                    DispatchError::coded(
                        "unsupported_capability",
                        format!("Managing daemon stopped before forwarding. {reason}"),
                    )
                })?;
                // A legacy agent host already defaults to queue. Omit only
                // the negotiated behavior, never either provenance field.
                return Ok((id, call, negotiated != behavior));
            }
            Ok((id, call, false))
        };
        let (id, call, omit_behavior) = match validate() {
            Ok(omit) => omit,
            Err(e) => {
                self.channel.frame(rpc_error(
                    request["requestId"].as_str().unwrap_or("invalid-request"),
                    request["type"].as_str().unwrap_or("invalid"),
                    e,
                ));
                return Ok(None);
            }
        };
        if self.pending.len() >= 32 {
            return Err(DispatchError::coded(
                "resource_limit",
                "Too many host requests",
            ));
        }
        if request["type"] == "fetch_agent_request" {
            self.target = TargetCheck::Fetching(id.to_owned());
        }
        self.pending.insert(id.to_owned(), call);
        if omit_behavior {
            frame["message"]
                .as_object_mut()
                .expect("validated request")
                .remove("activeTurnBehavior");
        }
        Ok(Some(frame))
    }

    fn incoming(&mut self, data: &str, server: &str) -> Result<()> {
        let envelope = decode_frame(data)?;
        let msg = &envelope["message"];
        if self.features.is_none() || msg["payload"]["status"] == "server_info" {
            if identity(&envelope)? != server {
                return Err(mismatch());
            }
            let features = &msg["payload"]["features"];
            if features["connectedHosts"] != true {
                return Err(DispatchError::coded(
                    "unsupported_capability",
                    "Missing destination connected hosts",
                ));
            }
            let mut info = msg.clone();
            info["payload"]["features"] = channel_features(features);
            let grants = self
                .grants
                .as_mut()
                .and_then(Value::as_array_mut)
                .ok_or_else(offline)?;
            let destination = msg["payload"]["permissions"]
                .as_array()
                .ok_or_else(offline)?;
            grants.retain(|v| destination.contains(v));
            info["payload"]["permissions"] = json!(grants);
            self.target = TargetCheck::Unknown;
            self.features = Some(info["payload"]["features"].clone());
            self.channel.frame(info);
            return Ok(());
        }
        if envelope["type"] == "pong" {
            self.channel.envelope(json!({"type":"pong"}));
            return Ok(());
        }
        if envelope["type"] != "session" {
            return Err(offline());
        }
        // The JSON profile has no subscriptions. Ignore unsolicited events,
        // stale replies and replies belonging to another virtual socket.
        let Some(id) = msg["payload"]["requestId"].as_str() else {
            return Ok(());
        };
        let Some(call) = self.pending.remove(id) else {
            return Ok(());
        };
        if !call.matches(msg, server) {
            return Err(mismatch());
        }
        if matches!(&self.target, TargetCheck::Fetching(latest) if latest == id) {
            let agent = &msg["payload"]["agent"];
            self.target = agent["id"]
                .as_str()
                .filter(|id| {
                    msg["type"] == "fetch_agent_response"
                        && !is_full_agent_id(id)
                        && agent["archivedAt"].is_null()
                        && msg["payload"]["error"].is_null()
                })
                .map_or(TargetCheck::Unknown, |id| {
                    TargetCheck::Confirmed(id.to_owned())
                });
        }
        self.channel.frame(msg.clone());
        Ok(())
    }
}

// One owner task per physical destination. The remote id is opaque to the
// managing client; reconnect creates a new table and never replays a send.
struct Bridge<'a> {
    manager: &'a str,
    server: String,
    peer: Arc<LivePeer>,
    routes: BTreeMap<String, Remote>,
}

impl<'a> Bridge<'a> {
    fn new(manager: &'a str, server: String, peer: Arc<LivePeer>) -> Self {
        Self {
            manager,
            server,
            peer,
            routes: BTreeMap::new(),
        }
    }

    fn disconnect(self, code: &'static str) {
        for remote in self.routes.into_values() {
            remote.fail(safe_code(code));
        }
    }

    async fn run(&mut self, mut socket: Socket, mut rx: mpsc::Receiver<Action>) -> Result<()> {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut ping = tokio::time::interval(Duration::from_secs(20));
        loop {
            let message = tokio::select! {
                action = rx.recv() => match action {
                    Some(Action::Open(channel,original_id)) if channel.live() => {
                        let id = channel.id.clone();
                        self.routes.insert(id.clone(), Remote::new(channel, original_id, self.peer.clone()));
                        json!({"type":"hosts.link.open.request","requestId":id,"channelId":id})
                    }
                    Some(Action::Data(id,data)) => {
                        let Some(route) = self.routes.get_mut(&id).filter(|r|r.channel.live()) else {continue;};
                        if route.remote_id.is_none() {continue;}
                        match route.outbound(&data,self.manager) {
                            Ok(Some(frame)) => json!({"type":"hosts.route.frame.request","binary":false,
                                "routeId":route.remote_id,"data":frame.to_string()}),
                            Ok(None) => continue,
                            Err(e) => {route.fail(safe_code(e.code));continue;}
                        }
                    }
                    Some(_) => continue,
                    None => break,
                },
                incoming = read_json(&mut socket) => {
                    self.receive(&incoming?)?;
                    continue;
                }
                _ = ping.tick() => {
                    tokio::time::timeout(Duration::from_secs(5),socket.send(Message::Ping(Default::default())))
                        .await.map_err(|_|offline())?.map_err(|_|offline())?;
                    continue;
                }
                _ = tick.tick() => {
                    let mut closing = Vec::new();
                    self.routes.retain(|_,r| {
                        if r.features.is_none() && r.opened.elapsed() >= HANDSHAKE {r.fail("host_offline");}
                        if r.channel.live() {return true;}
                        closing.push(json!({"type":"session","message":{"type":"hosts.route.close.request","scopeId":r.channel.id}}));
                        false
                    });
                    for frame in closing {write_json(&mut socket,frame).await?;}
                    continue;
                }
            };
            write_json(&mut socket, json!({"type":"session","message":message})).await?;
        }
        Err(offline())
    }

    fn receive(&mut self, envelope: &Value) -> Result<()> {
        let msg = &envelope["message"];
        let payload = &msg["payload"];
        match msg["type"].as_str() {
            Some("status") if payload["status"] == "server_info" => {
                if identity(envelope)? != self.server {
                    return Err(mismatch());
                }
                // Re-handshake under the new physical authority.
                return Err(offline());
            }
            Some("hosts.link.open.response" | "rpc_error") => {
                let Some(id) = payload["requestId"].as_str() else {
                    return Ok(());
                };
                let remote = payload["routeId"]
                    .as_str()
                    .filter(|s| !s.is_empty() && s.len() <= 512);
                if remote.is_some()
                    && self
                        .routes
                        .values()
                        .any(|r| r.remote_id.as_deref() == remote)
                {
                    return Err(offline());
                }
                let Some(route) = self.routes.get_mut(id).filter(|r| r.remote_id.is_none()) else {
                    return Ok(());
                };
                if msg["type"] == "rpc_error" || remote.is_none() {
                    route.fail(safe_code(
                        payload["code"].as_str().unwrap_or("host_offline"),
                    ));
                } else {
                    route.remote_id = remote.map(str::to_owned);
                    route.channel.emit(reply(
                        "hosts.route.open.response",
                        json!({"requestId":route.original_id,"routeId":id}),
                    ));
                }
            }
            Some("hosts.route.frame" | "hosts.route.closed") => {
                let Some(id) = payload["subscriptionId"].as_str() else {
                    return Ok(());
                };
                let Some(route) = self
                    .routes
                    .values_mut()
                    .find(|r| r.remote_id.as_deref() == Some(id))
                else {
                    return Ok(());
                };
                if msg["type"] == "hosts.route.closed" {
                    route.fail(safe_code(
                        payload["code"].as_str().unwrap_or("host_offline"),
                    ));
                } else if payload["binary"] != false {
                    route.fail("unsupported_capability");
                } else if let Err(e) =
                    route.incoming(payload["data"].as_str().unwrap_or(""), &self.server)
                {
                    route.fail(safe_code(e.code));
                }
            }
            _ => (),
        }
        Ok(())
    }
}

/// The current ingress admits only owners, including unprotected readers.
/// Never take management authority from a message's sourceKey or clientId.
pub(crate) fn authenticated_owner(session: &SessionContext) -> bool {
    live(session)
        && matches!(
            session.auth_method.get().copied(),
            Some("local_credential" | "password")
        )
}

pub(crate) fn require_owner(session: &SessionContext, kind: &str) -> Result<()> {
    if matches!(
        kind,
        "hosts.add.request"
            | "hosts.update.request"
            | "hosts.remove.request"
            | "hosts.route.open.request"
            | "hosts.link.open.request"
    ) && !authenticated_owner(session)
    {
        return Err(DispatchError::coded(
            "permission_denied",
            "Host management requires an authenticated owner",
        ));
    }
    Ok(())
}

fn live(session: &SessionContext) -> bool {
    !*session.stopping.borrow()
        && !session
            .revoked
            .get()
            .is_some_and(|signal| signal.borrow().is_some())
}

fn deliver(session: &SessionContext, message: Value) -> bool {
    if !live(session) {
        return false;
    }
    if session.outbound.try_send(message).is_err() {
        session.stopping.send_replace(true);
        return false;
    }
    true
}

fn parse_metadata(value: Option<&Value>) -> Result<BTreeMap<String, String>> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    serde_json::from_value(value.clone())
        .map_err(|_| DispatchError::invalid("Invalid host metadata"))
}

async fn persist_rows(home: &Path, rows: &[SavedHost]) -> Result<()> {
    tokio::fs::create_dir_all(home)
        .await
        .map_err(|_| DispatchError::internal("Cannot persist connected hosts"))?;
    let bytes = serde_json::to_vec(rows)
        .map_err(|_| DispatchError::internal("Cannot serialize connected hosts"))?;
    let temp = home.join(format!(".hosts-{}.tmp", Uuid::new_v4()));
    let dest = home.join("hosts.json");
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp)
        .await
        .map_err(|_| DispatchError::internal("Cannot persist connected hosts"))?;
    if file.write_all(&bytes).await.is_err() || file.flush().await.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(DispatchError::internal("Cannot persist connected hosts"));
    }
    drop(file);
    if tokio::fs::rename(&temp, &dest).await.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(DispatchError::internal("Cannot persist connected hosts"));
    }
    Ok(())
}

fn host_label() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into the buffer.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(name) = std::str::from_utf8(&buf[..end])
            && !name.is_empty()
        {
            return name.to_owned();
        }
    }
    "localhost".into()
}

fn invalid_connection() -> DispatchError {
    DispatchError::coded(
        "invalid_connection",
        "Invalid host connection. Use host:port, ws(s)://, tcp://, unix://, pipe://, ssh:// or a pairing URL.",
    )
}

/// Parses a Paseo host connection string into its sanitized `targetDescription`.
/// Never echoes credentials or query tokens in errors or descriptions.
pub(crate) fn parse_host_target_description(raw: &str) -> Result<String> {
    let input = raw.trim();
    if input.is_empty() {
        return Err(invalid_connection());
    }
    if let Some(rest) = input.strip_prefix("unix://") {
        if rest.is_empty() || rest == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("unix://{rest}"));
    }
    if let Some(rest) = input.strip_prefix("pipe://") {
        if rest.is_empty() || rest == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("pipe://{rest}"));
    }
    if input.starts_with('/') || input.starts_with('~') {
        if input == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("unix://{input}"));
    }
    if let Some(rest) = input.strip_prefix(r"\\.\pipe\") {
        if rest.is_empty() {
            return Err(invalid_connection());
        }
        return Ok(format!("pipe://{input}"));
    }
    if let Some(rest) = input.strip_prefix("tcp://") {
        let authority = rest.split('?').next().unwrap_or(rest);
        if authority.contains('#') {
            return Err(invalid_connection());
        }
        let authority = authority.strip_suffix('/').unwrap_or(authority);
        if authority.contains('/') {
            return Err(invalid_connection());
        }
        let host_port = authority.rsplit('@').next().unwrap_or(authority);
        let normalized = validate_host_port(host_port)?;
        return Ok(format!("tcp://{normalized}"));
    }
    if input.starts_with("ws://") || input.starts_with("wss://") {
        let scheme_len = if input.starts_with("wss://") { 6 } else { 5 };
        let scheme = &input[..scheme_len - 3];
        let rest = &input[scheme_len..];
        if rest.contains('#') {
            return Err(invalid_connection());
        }
        let authority = rest.split(['/', '?']).next().unwrap_or("");
        if authority.is_empty() || authority.contains('@') {
            return Err(invalid_connection());
        }
        let (host, port) = split_authority(authority)?;
        if host.is_empty() {
            return Err(invalid_connection());
        }
        let default_port = if scheme == "wss" { 443 } else { 80 };
        let origin = match port {
            Some(p) if p != default_port => format!("{scheme}://{host}:{p}"),
            _ => format!("{scheme}://{host}"),
        };
        return Ok(origin);
    }
    if let Some(rest) = input.strip_prefix("ssh://") {
        if rest.contains('#') {
            return Err(invalid_connection());
        }
        let (before_query, query) = rest.split_once('?').unwrap_or((rest, ""));
        let authority = before_query.split('/').next().unwrap_or("");
        let host_port = authority.rsplit('@').next().unwrap_or(authority);
        let (host, ssh_port) = split_authority(host_port)?;
        if host.is_empty() {
            return Err(invalid_connection());
        }
        let mut daemon_port: u16 = 6767;
        for pair in query.split('&').filter(|s| !s.is_empty()) {
            if let Some((k, v)) = pair.split_once('=')
                && k == "daemonPort"
            {
                daemon_port = v
                    .parse::<u16>()
                    .ok()
                    .filter(|&p| p > 0)
                    .ok_or_else(invalid_connection)?;
            }
        }
        return Ok(match ssh_port {
            Some(p) => format!("ssh://{host}:{p} (daemon port {daemon_port})"),
            None => format!("ssh://{host} (daemon port {daemon_port})"),
        });
    }
    if let Some(rest) = input.strip_prefix("relay://") {
        let before_query = rest.split(['?', '#']).next().unwrap_or("");
        let (endpoint, server_id) = before_query
            .split_once('/')
            .ok_or_else(invalid_connection)?;
        let endpoint = validate_host_port(endpoint)?;
        if server_id.is_empty() || server_id.contains('/') {
            return Err(invalid_connection());
        }
        return Ok(format!("relay://{endpoint}/{server_id}"));
    }
    if input.chars().all(|c| c.is_ascii_digit()) {
        let port = input
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok(format!("tcp://127.0.0.1:{port}"));
    }
    let normalized = validate_host_port(input)?;
    Ok(format!("tcp://{normalized}"))
}

fn validate_host_port(input: &str) -> Result<String> {
    let (host, port) = split_authority(input)?;
    let port = port.ok_or_else(invalid_connection)?;
    if host.is_empty() {
        return Err(invalid_connection());
    }
    Ok(format!("{host}:{port}"))
}

fn split_authority(authority: &str) -> Result<(String, Option<u16>)> {
    if authority.is_empty() || authority.contains(char::is_whitespace) {
        return Err(invalid_connection());
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6, after) = rest.split_once(']').ok_or_else(invalid_connection)?;
        if ipv6.is_empty()
            || !ipv6
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
        {
            return Err(invalid_connection());
        }
        let host = format!("[{ipv6}]");
        if after.is_empty() {
            return Ok((host, None));
        }
        let port_str = after.strip_prefix(':').ok_or_else(invalid_connection)?;
        let port = port_str
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok((host, Some(port)));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.is_empty() || host.contains(':') || !valid_hostname(host) {
            return Err(invalid_connection());
        }
        let port = port_str
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok((host.to_ascii_lowercase(), Some(port)));
    }
    if !valid_hostname(authority) {
        return Err(invalid_connection());
    }
    Ok((authority.to_ascii_lowercase(), None))
}

fn valid_hostname(host: &str) -> bool {
    let bytes = host.as_bytes();
    !bytes.is_empty()
        && (bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
}

#[cfg(test)]
mod host_operator_tests {
    use super::*;
    use crate::transport::{SessionFrame, SessionOutput};
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn registration_key_never_authorizes_a_different_source() {
        let temp = tempfile::tempdir().unwrap();
        let store = HostStore::open(temp.path().to_owned(), "self-id".into())
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert_ne!(address.port(), 6767);
        let input = json!({"sourceKey":"shared","connection":address.to_string()});
        let added = store.add(&input).await.unwrap();
        let id = added["registrationId"].as_str().unwrap();
        store.update(id, &json!({"enabled":false})).await.unwrap();
        store.directory.lock().await.rows[0].source.id = "external".into();
        let own = store.add(&input).await.unwrap();
        assert_ne!(own["registrationId"], id);
        let saved = temp.path().join("hosts.json");
        let before = std::fs::read(&saved).unwrap();
        for patch in [
            json!({"label":"mixed", "metadata":{}}),
            json!({"connection":address.to_string()}),
            json!({"replaceIdentity":true}),
        ] {
            let err = store.update(id, &patch).await.unwrap_err();
            assert_eq!(err.code, "permission_denied");
        }
        assert_eq!(
            store.remove(id).await.unwrap_err().code,
            "permission_denied"
        );
        assert!(std::fs::read(saved).unwrap() == before);
        let renamed = store.update(id, &json!({"label":"ok"})).await.unwrap();
        assert_eq!(renamed["source"], json!({"id":"external","key":"shared"}));
        store.shutdown().await;
    }

    #[tokio::test]
    async fn watch_is_fenced_by_snapshot_owner_and_release() {
        let temp = tempfile::tempdir().unwrap();
        let store = HostStore::open(temp.path().to_owned(), "self-id".into())
            .await
            .unwrap();
        let (out, mut rx) = SessionOutput::channel(4);
        let session = SessionContext::new(out, false);
        let other = SessionContext::new(SessionOutput::channel(1).0, false);
        store
            .observe(&session, &json!({"requestId":"watch"}))
            .await
            .unwrap();
        let SessionFrame::Json(first) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(first["type"], "hosts.list.response");
        assert_eq!(first["payload"]["directory"]["self"]["serverId"], "self-id");
        let release =
            json!({"requestId":"release", "subscriptionId":first["payload"]["subscriptionId"]});
        assert!(!store.release(&other, &release).await);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert_ne!(address.port(), 6767);
        let added = store
            .add(&json!({"connection":format!("ws://{address}/ws?private=redacted")}))
            .await
            .unwrap();
        assert_eq!(added["source"]["id"], "owner");
        assert_eq!(
            std::fs::metadata(temp.path().join("hosts.json"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        let SessionFrame::Json(event) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(event["type"], "hosts.changed");
        assert!(!event.to_string().contains("private="));
        assert_eq!(
            event["payload"]["subscriptionId"],
            release["subscriptionId"]
        );
        assert_eq!(event["payload"]["directory"]["hosts"][0], added);
        assert!(store.release(&session, &release).await);
        let SessionFrame::Json(ack) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(ack["type"], "subscription.release.response");
        store
            .remove(added["registrationId"].as_str().unwrap())
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn releasing_a_channel_fences_late_output_and_preserves_its_replacement() {
        let home = tempfile::tempdir().unwrap();
        let store = HostStore::open(home.path().into(), "manager".into())
            .await
            .unwrap();
        let (out, mut rx) = SessionOutput::channel(4);
        let owner = SessionContext::new(out, false);
        let other = SessionContext::new(SessionOutput::channel(1).0, false);
        let register = |id: &str| {
            let channel = Arc::new(Channel {
                kind: ChannelKind::Link,
                id: id.into(),
                scope: "reused".into(),
                owner: Arc::downgrade(&owner),
                dispatcher: Weak::new(),
                sender: mpsc::channel(1).0,
                closed: Default::default(),
            });
            store
                .channels
                .lock()
                .unwrap()
                .insert(id.into(), channel.clone());
            channel
        };
        let old = register("route_old");
        let release = json!({"requestId":"release","subscriptionId":old.id});
        assert!(!store.release(&other, &release).await);
        assert!(old.live());
        assert!(store.release(&owner, &release).await);
        let SessionFrame::Json(ack) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(ack, reply("subscription.release.response", release.clone()));
        let new = register("route_new");
        assert!(!store.release(&owner, &release).await);
        assert!(!store.channels.lock().unwrap().contains_key(&old.id));
        // A waiter admitted before release can still hold the old Arc.
        old.frame(json!({"type":"wait_for_finish_response"}));
        old.close(Some("host_offline"));
        assert!(rx.try_recv().is_err());
        new.frame(json!({"type":"status"}));
        let SessionFrame::Json(event) = rx.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(event["payload"]["subscriptionId"], new.id);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn scope_close_distinguishes_links_routes_and_sessions() {
        let home = tempfile::tempdir().unwrap();
        let store = HostStore::open(home.path().into(), "manager".into())
            .await
            .unwrap();
        let owner = SessionContext::new(SessionOutput::channel(1).0, false);
        let other = SessionContext::new(SessionOutput::channel(1).0, false);
        let add = |id: &str, session: &Arc<SessionContext>, kind| {
            let channel = Arc::new(Channel {
                id: id.into(),
                kind,
                scope: "shared".into(),
                owner: Arc::downgrade(session),
                dispatcher: Weak::new(),
                sender: mpsc::channel(1).0,
                closed: Default::default(),
            });
            store
                .channels
                .lock()
                .unwrap()
                .insert(id.into(), channel.clone());
            channel
        };
        let start = Instant::now();
        let first = add("z", &owner, ChannelKind::Route(start));
        let second = add(
            "a",
            &owner,
            ChannelKind::Route(start + Duration::from_secs(1)),
        );
        let foreign = add("foreign", &other, ChannelKind::Link);
        let one = add("one", &owner, ChannelKind::Link);
        let two = add("two", &owner, ChannelKind::Link);
        let caller = Arc::downgrade(&owner);
        let by_id = json!({"scopeId":"shared", "routeId":"one"});
        store.close_channel(&caller, &by_id);
        assert!(!one.live() && two.live());
        let replacement = add("new", &owner, ChannelKind::Link);
        store.close_channel(&caller, &by_id);
        assert!(replacement.live() && two.live());
        let scope = json!({"scopeId":"shared"});
        store.close_channel(&caller, &scope);
        assert!(!replacement.live() && !two.live());
        assert!(foreign.live() && first.live() && second.live());
        store.close_channel(&caller, &scope);
        assert!(!first.live() && second.live() && foreign.live());
    }

    #[tokio::test]
    async fn channel_checks_ceiling_and_destination_without_sending_credentials_in_url() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert_ne!(address.port(), 6767);
        let secret = Uuid::new_v4().to_string();
        let url = format!("ws://{address}/ws?password={secret}");
        let (public, auth) = endpoint(&url).unwrap();
        assert!(public == format!("ws://{address}/ws") && auth == secret);
        assert!(
            !parse_host_target_description(&url)
                .unwrap()
                .contains(&secret)
        );
        assert!(endpoint(&format!("{url}&password={secret}")).is_err());
        assert!(endpoint(&format!("ws://{address}/ws")).is_err());
        let grants = json!(["workspace.read"]);
        assert!(permitted(&json!({"type":"fetch_agent_request"}), &grants).is_ok());
        assert_eq!(
            permitted(&json!({"type":"send_agent_message_request"}), &grants)
                .unwrap_err()
                .code,
            "permission_denied"
        );
        assert_eq!(
            permitted(&json!({"type":"hosts.link.open.request"}), &grants)
                .unwrap_err()
                .code,
            "unsupported_capability"
        );
        assert!(identity(&json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}})).is_err());
    }

    #[test]
    fn physical_link_reports_the_missing_destination_feature() {
        for (features, missing) in [
            (json!({"hostMultiplexing":true}), "connectedHosts"),
            (
                json!({"connectedHosts":true,"hostMultiplexing":"true"}),
                "hostMultiplexing",
            ),
        ] {
            let error = check_link_features(&features).unwrap_err();
            assert_eq!(error.code, "unsupported_capability");
            assert!(error.message.contains(missing));
            assert!(error.message.contains("destination daemon"));
        }
        assert!(
            check_link_features(&json!({"hostMultiplexing":true,"connectedHosts":true})).is_ok()
        );
    }

    #[test]
    fn one_hop_features_preserve_only_real_destination_flags() {
        let raw = json!({"connectedHosts":true,"hostMultiplexing":true,
            "binaryChunkingV1":true,"ownedSubscriptions":true,"agentMessageBatching":false,
            "agentMessageProvenance":"true","agentActiveTurnBehaviors":true});
        let allowed = channel_features(&raw);
        assert_eq!(
            allowed,
            json!({"connectedHosts":true,"agentMessageBatching":false,
            "agentActiveTurnBehaviors":true})
        );
        assert_eq!(channel_features(&allowed), allowed);
        assert_eq!(
            channel_features(&json!({"connectedHosts":true})),
            json!({"connectedHosts":true})
        );
    }

    #[test]
    fn never_pin_an_unusable_destination_id() {
        let hello = |id: &str| {
            json!({"type":"session","message":{"type":"status","payload":{
                "status":"server_info","serverId":id,"features":{"connectedHosts":true,"hostMultiplexing":true}
            }}})
        };
        for id in [" ", " padded", "srv\n1"] {
            assert!(identity(&hello(id)).is_err());
        }
        assert_eq!(identity(&hello("srv_1")).unwrap(), "srv_1");
    }

    #[test]
    fn physical_grants_can_only_narrow_the_virtual_hello() {
        let (out, _rx) = SessionOutput::channel(8);
        let owner = SessionContext::new(out, false);
        let channel = Arc::new(Channel {
            kind: ChannelKind::Route(Instant::now()),
            id: "route".into(),
            scope: "scope".into(),
            owner: Arc::downgrade(&owner),
            dispatcher: Weak::new(),
            sender: mpsc::channel(1).0,
            closed: Default::default(),
        });
        for (physical, expected) in [
            (json!({}), json!([])),
            (json!({"permissions":[]}), json!([])),
            (
                json!({"permissions":["workspace.read", "daemon.read"]}),
                json!(["workspace.read"]),
            ),
        ] {
            let peer = Arc::new(serde_json::from_value(physical).unwrap());
            let mut route = Remote::new(channel.clone(), "open".into(), peer);
            let request = json!({"type":"hello","protocolVersion":1,"clientType":"cli","clientId":"id",
                "sessionPermissions":["workspace.read","workspace.write"]});
            let hello = route
                .outbound(&request.to_string(), "manager")
                .unwrap()
                .unwrap();
            assert_eq!(hello["sessionPermissions"], expected);
            let info = json!({"type":"session","message":{"type":"status","payload":{
                "status":"server_info","serverId":"target","features":{"connectedHosts":true},
                "permissions":["workspace.read","workspace.write","daemon.read"]}}});
            route.incoming(&info.to_string(), "target").unwrap();
            assert_eq!(route.grants.as_ref(), Some(&expected));
            let send = json!({"type":"session","message":{"type":"send_agent_message_request",
                "requestId":"send", "agentId":Uuid::new_v4().to_string(),"text":"not allowed"}});
            assert!(
                route
                    .outbound(&send.to_string(), "manager")
                    .unwrap()
                    .is_none()
            );
            assert!(route.pending.is_empty());
        }
        assert!(serde_json::from_value::<LivePeer>(json!({"permissions":["unknown"]})).is_err());
    }

    #[test]
    fn verify_non_uuid_on_this_route_before_forwarding_a_send_or_wait() {
        let (out, _rx) = SessionOutput::channel(16);
        let owner = SessionContext::new(out, false);
        let channel = Arc::new(Channel {
            kind: ChannelKind::Route(Instant::now()),
            id: "route".into(),
            scope: "scope".into(),
            owner: Arc::downgrade(&owner),
            dispatcher: Weak::new(),
            sender: mpsc::channel(1).0,
            closed: Default::default(),
        });
        let peer = Arc::new(LivePeer {
            version: None,
            permissions: None,
        });
        let fresh = || {
            let mut remote = Remote::new(channel.clone(), "open".into(), peer.clone());
            remote.grants = Some(json!(["workspace.read", "workspace.write"]));
            remote.features = Some(json!({}));
            remote
        };
        let mut route = fresh();
        let frame = |message: Value| json!({"type":"session","message":message}).to_string();
        let fetch =
            frame(json!({"type":"fetch_agent_request","requestId":"fetch","agentId":"custom"}));
        let reply = |agent: Value| {
            frame(
                json!({"type":"fetch_agent_response","payload":{"requestId":"fetch","agent":agent}}),
            )
        };
        let send = |id: &str| {
            frame(
                json!({"type":"send_agent_message_request","requestId":id,"agentId":"custom","text":"test"}),
            )
        };
        let wait = frame(json!({"type":"wait_for_finish_request","requestId":"wait",
            "agentId":"custom","timeoutMs":100}));
        assert!(route.outbound(&send("early"), "manager").unwrap().is_none());
        route.outbound(&fetch, "manager").unwrap();
        assert!(route.outbound(&wait, "manager").unwrap().is_none());
        assert!(!route.pending.contains_key("wait"));
        assert!(
            route
                .outbound(&send("pending"), "manager")
                .unwrap()
                .is_none()
        );
        route
            .incoming(&reply(json!({"id":"custom"})), "server")
            .unwrap();
        assert!(fresh().outbound(&send("new"), "manager").unwrap().is_none());
        assert!(fresh().outbound(&wait, "manager").unwrap().is_none());
        assert!(route.outbound(&wait, "manager").unwrap().is_some());
        let waited = frame(json!({"type":"wait_for_finish_response","payload":{
            "requestId":"wait","final":{"id":"custom"}}}));
        route.incoming(&waited, "server").unwrap();
        assert!(route.outbound(&send("exact"), "manager").unwrap().is_some());
        for missing in [Value::Null, json!({"id":"custom","archivedAt":"now"})] {
            route.outbound(&fetch, "manager").unwrap();
            route.incoming(&reply(missing), "server").unwrap();
            assert!(route.outbound(&send("gone"), "manager").unwrap().is_none());
            assert!(route.outbound(&wait, "manager").unwrap().is_none());
        }
        route.outbound(&fetch, "manager").unwrap();
        assert!(
            route
                .incoming(&reply(json!({"id":"custom-prefix-match"})), "server")
                .is_err()
        );
        assert!(route.outbound(&send("alias"), "manager").unwrap().is_none());

        let newer =
            frame(json!({"type":"fetch_agent_request","requestId":"newer","agentId":"custom"}));
        for newest in [
            json!({"type":"fetch_agent_response","payload":{"requestId":"newer","agent":null}}),
            json!({"type":"rpc_error","payload":{"requestId":"newer","requestType":"fetch_agent_request"}}),
        ] {
            let mut remote = fresh();
            remote.outbound(&fetch, "manager").unwrap();
            remote.outbound(&newer, "manager").unwrap();
            remote.incoming(&frame(newest), "server").unwrap();
            remote
                .incoming(&reply(json!({"id":"custom"})), "server")
                .unwrap();
            assert!(remote.pending.is_empty());
            assert!(
                remote
                    .outbound(&send("stale"), "manager")
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[tokio::test]
    async fn routed_fetch_resolves_only_unique_non_internal_prefixes() {
        let home = tempfile::tempdir().unwrap();
        let storage = paseo_storage::Storage::open(home.path()).await.unwrap();
        let first = "12345678-1111-4000-8000-000000000001";
        let second = "12345678-2222-4000-8000-000000000002";
        let hidden = "12345678-1111-4000-8000-000000000003";
        let named = "99999999-1111-4000-8000-000000000004";
        let duplicate = "99999999-1111-4000-8000-000000000005";
        let absent = "99999999-1111-4000-8000-000000000006";
        let padded = format!(" {first} ");
        let padded_absent = format!(" {absent} ");
        for (id, title) in [
            (first, "visible"),
            (second, "12345678-111"),
            (hidden, "visible"),
            (named, "shared"),
            (duplicate, "shared"),
            ("88888888-1111-4000-8000-000000000007", absent),
            ("88888888-1111-4000-8000-000000000008", padded.as_str()),
            (
                "88888888-1111-4000-8000-000000000009",
                padded_absent.as_str(),
            ),
        ] {
            let record = serde_json::from_value(json!({
                "id":id,"title":title,"provider":"pi","cwd":home.path(),"internal":id==hidden,
                "createdAt":crate::dispatch::now(),"updatedAt":crate::dispatch::now(),
            }))
            .unwrap();
            storage.agents.upsert(record).await.unwrap();
        }
        drop(storage);
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        for (query, expected, ambiguous) in [
            ("12345678", None, true),
            ("12345678-111", Some(first), false),
            ("12345678-222", Some(second), false),
            ("12345678-333", None, false),
            (hidden, Some(hidden), false),
            ("visible", Some(first), false),
            ("shared", None, true),
            (absent, None, false),
            (padded.as_str(), Some(first), false),
            (padded_absent.as_str(), None, false),
            (" visible ", Some(first), false),
        ] {
            let request = json!({"type":"fetch_agent_request","requestId":"f","agentId":query});
            let reply = dispatcher
                .host_agent_request(&request, Some("manager"), true)
                .await
                .unwrap();
            assert_eq!(reply["payload"]["requestId"], "f");
            assert_eq!(reply["payload"]["agent"]["id"].as_str(), expected);
            assert_eq!(reply["payload"]["error"].is_string(), ambiguous);
        }
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn provenance_advertisement_requires_durable_agent_receipts() {
        use paseo_protocol::host_operator::delivery::{MarkedDelivery, agent_receipt, delivery_id};
        use paseo_storage::request_fingerprint;

        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let id = "12345678-1111-4000-8000-000000000001";
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":"new",
            "agentId":id,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response");
        let writer = dispatcher.timeline_for_test();
        let advertised =
            dispatcher.initial_state()["payload"]["features"]["agentMessageProvenance"] == true;
        let event = |key: &str, body: &str| {
            let source = MessageOrigin::Agent {
                id: "a",
                server: Some("srv"),
            };
            let item = MarkedDelivery::new(source, key, body, None)
                .unwrap()
                .timeline_item();
            json!({"type":"timeline","provider":"pi","turnId":"t","item":item})
        };
        let before = dispatcher.storage().agents.get(id).unwrap();
        let input = json!({"type":"send_agent_message_request","agentId":id,
            "text":"hello","sourceAgentId":"a","sourceAgentServerId":"srv","activeTurnBehavior":"steer"});
        let fingerprint = request_fingerprint(&input);
        // Place the same tool event on both sides of the admission. Cold
        // scans run forward, while the in-memory writer scans in reverse.
        let mut repeated = event("original", "hello");
        repeated["messageFingerprint"] = json!(request_fingerprint(&repeated));
        writer.publish(id, repeated.clone()).await.unwrap();
        assert!(!writer.receipt(id, "original", &fingerprint).await.unwrap());
        let token = writer
            .begin_run(id, event("original", "hello"), fingerprint.clone())
            .await
            .unwrap();
        let after = dispatcher.storage().agents.get(id).unwrap();
        let unchanged =
            before.extra.get("lastUserMessageAt") == after.extra.get("lastUserMessageAt");
        // A provider can emit an identical tool call but cannot mint a receipt.
        writer
            .publish_run(id, token, event("unadmitted", "hello"))
            .await
            .unwrap();
        writer.publish_run(id, token, repeated).await.unwrap();
        let check_rows = |rows: &[paseo_storage::TimelineRow]| {
            let matching: Vec<_> = rows
                .iter()
                .filter(|row| delivery_id(&row.entry.item) == Some("original"))
                .collect();
            assert_eq!(matching.len(), 3);
            for other in [matching[0], matching[2]] {
                assert_eq!(other.entry.item, matching[1].entry.item);
                assert!(!other.entry.extra.contains_key("messageFingerprint"));
            }
            let receipts: Vec<_> = rows
                .iter()
                .filter_map(|row| agent_receipt(&row.entry.item, &row.entry.extra))
                .collect();
            assert_eq!(receipts, [("original", fingerprint.as_str())]);
        };
        let mut tail = dispatcher
            .storage()
            .timelines
            .tail(id, 4)
            .await
            .unwrap()
            .rows;
        check_rows(&tail);
        tail.clear();
        assert!(
            !writer
                .receipt(id, "unadmitted", &fingerprint)
                .await
                .unwrap()
        );
        let hot = writer.receipt(id, "original", &fingerprint).await.unwrap();
        let conflict = writer.receipt(id, "original", "changed").await;
        assert!(
            matches!(conflict, Err(ref e) if e.code == "CONFLICT")
                || (!hot && matches!(conflict, Ok(false)))
        );
        // Force the subsequent lookup through the immutable manifest, even
        // after a restart which would otherwise reload this short history.
        writer
            .publish_run(
                id,
                token,
                json!({"type":"timeline","provider":"pi",
            "item":{"type":"assistant_message","text":"x".repeat(1024*1024)}}),
            )
            .await
            .unwrap();
        let finished = json!({"type":"turn_completed","provider":"pi"});
        writer
            .finish_run(id, token, finished.clone())
            .await
            .unwrap();
        drop(writer);
        dispatcher.shutdown().await;
        drop(dispatcher);

        let reopened = SessionDispatcher::open(home.path()).await.unwrap();
        let writer = reopened.timeline_for_test();
        let snapshot = reopened.storage().timelines.snapshot(id).await.unwrap();
        snapshot
            .scan(|row| {
                if row.seq <= 4 {
                    tail.push(row.clone());
                }
                Ok(())
            })
            .unwrap();
        check_rows(&tail);
        assert!(
            !writer
                .receipt(id, "unadmitted", &fingerprint)
                .await
                .unwrap()
        );
        let cold = writer.receipt(id, "original", &fingerprint).await.unwrap();
        assert_eq!(hot, cold);
        if cold {
            assert_eq!(
                writer
                    .receipt(id, "original", "changed")
                    .await
                    .unwrap_err()
                    .code,
                "CONFLICT"
            );
        }
        let boundary = event("m", &"x".repeat(16 * 1024));
        assert_eq!(serde_json::to_vec(&boundary).unwrap().len(), 33_070);
        // Only the trusted begin path can use the larger prompt budget.
        assert!(writer.publish(id, boundary.clone()).await.is_err());
        let large_fingerprint = request_fingerprint(&boundary);
        let fits = match writer.begin_run(id, boundary, large_fingerprint).await {
            Ok(token) => {
                writer.finish_run(id, token, finished).await.unwrap();
                true
            }
            Err(e) => {
                assert_eq!(e.message, "Timeline event exceeds byte limit");
                false
            }
        };
        eprintln!(
            "provenance advertised={advertised} hot={hot} cold={cold} lastUserUnchanged={unchanged} fits16KiB={fits}"
        );
        assert!(!advertised || (hot && cold && unchanged && fits));
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn inbound_link_never_treats_a_foreign_sender_as_local() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let info = dispatcher.initial_state();
        let local = info["payload"]["serverId"].as_str().unwrap();
        let mut send = json!({"type":"send_agent_message_request", "requestId":"req",
            "sourceAgentId":"sender", "agentId":"receiver", "text":"unused"});
        for (producer, source) in [
            (Some("manager"), None),
            (None, Some("manager")),
            (Some("manager"), Some("other")),
            (Some(local), Some(local)),
        ] {
            if let Some(source) = source {
                send["sourceAgentServerId"] = json!(source);
            }
            let error = dispatcher
                .host_agent_request(&send, producer, true)
                .await
                .unwrap_err();
            assert_eq!(error.code, "permission_denied");
        }
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn untrusted_or_revoked_session_cannot_manage_hosts() {
        let session = SessionContext::new(SessionOutput::channel(1).0, false);
        session.auth_method.set("unprotected").unwrap();
        for kind in [
            "hosts.add.request",
            "hosts.update.request",
            "hosts.remove.request",
            "hosts.route.open.request",
            "hosts.link.open.request",
        ] {
            assert_eq!(
                require_owner(&session, kind).unwrap_err().code,
                "permission_denied"
            );
        }
        let owner = SessionContext::new(SessionOutput::channel(1).0, false);
        owner.auth_method.set("local_credential").unwrap();
        assert!(require_owner(&owner, "hosts.update.request").is_ok());
        owner.shutdown();
        assert!(require_owner(&owner, "hosts.update.request").is_err());
    }
}

#[cfg(test)]
#[path = "host_boundary_tests.rs"]
mod host_boundary_tests;
