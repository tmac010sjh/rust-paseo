//! Validated session request boundary shared by local and future relay transports.
use std::{collections::BTreeMap, path::Path, sync::Arc};

use paseo_git::GitService;
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use paseo_storage::{AgentRecord, CreationLease, Storage, StorageError, request_fingerprint};
use serde_json::{Value, json};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use crate::{
    manager::{AgentManager, AgentPhase, NewAgent},
    persistent_directory::PersistentDirectory,
    provider_runs::{ProviderLaunchConfig, ProviderRuns, SendOutcome},
    resource_locks::ResourceLocks,
    terminal_service::TerminalService,
    terminal_streams::TerminalStreams,
};

pub(crate) type Result<T> = std::result::Result<T, DispatchError>;

// One profile flag drives both the server_info offer and connection negotiation.
// Enable only once every owned subscription family is integrated.
pub(crate) const OWNED_SUBSCRIPTIONS: bool = false;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct DispatchError {
    pub code: &'static str,
    pub message: &'static str,
}

impl DispatchError {
    pub(crate) fn invalid(message: &'static str) -> Self {
        Self {
            code: "INVALID_REQUEST",
            message,
        }
    }
    pub(crate) fn not_found(message: &'static str) -> Self {
        Self {
            code: "NOT_FOUND",
            message,
        }
    }
    pub(crate) fn conflict(message: &'static str) -> Self {
        Self {
            code: "CONFLICT",
            message,
        }
    }
    pub(crate) fn unsupported(message: &'static str) -> Self {
        Self {
            code: "UNSUPPORTED_REQUEST",
            message,
        }
    }
    pub(crate) fn internal(message: &'static str) -> Self {
        Self {
            code: "INTERNAL_ERROR",
            message,
        }
    }
}

impl From<StorageError> for DispatchError {
    fn from(error: StorageError) -> Self {
        match error {
            StorageError::RequestConflict => {
                Self::conflict("Idempotency key was used with different input")
            }
            StorageError::ResourceConflict => Self::conflict("Resource ID is already claimed"),
            StorageError::Invalid(_) => Self::invalid("Invalid persisted resource"),
            // Never expose stored JSON, credentials, subprocess diagnostics or paths.
            _ => Self::internal("Persistent storage operation failed"),
        }
    }
}

/// One instance per explicit daemon home. Clone the Arc, never reopen stores per request.
pub struct SessionDispatcher {
    directory: PersistentDirectory,
    git_execution: crate::git_execution::GitExecution,
    checkout_pipeline: crate::checkout_pipeline::CheckoutPipeline,
    manager: Arc<AgentManager>,
    timeline: Arc<crate::durable_timeline::DurableTimeline>,
    providers: ProviderRuns,
    terminals: Arc<TerminalService>,
    agent_locks: Arc<ResourceLocks>,
    server_id: String,
}

impl SessionDispatcher {
    pub async fn open(home: impl AsRef<Path>) -> Result<Arc<Self>> {
        Self::open_with_providers(home, ProviderLaunchConfig::default()).await
    }

    pub async fn open_with_providers(
        home: impl AsRef<Path>,
        config: ProviderLaunchConfig,
    ) -> Result<Arc<Self>> {
        let storage = Storage::open(home).await?;
        // GitService::default probes the executable synchronously.
        let git = tokio::task::spawn_blocking(GitService::default)
            .await
            .map_err(|_| DispatchError::internal("Git service initialization failed"))?;
        let server_id = storage.home.get_or_create_server_id().await?;
        let manager = Arc::new(AgentManager::default());
        for record in storage.agents.list_all() {
            manager
                .create(NewAgent {
                    id: record.id.clone(),
                    provider: record.provider.clone(),
                    cwd: record.cwd.clone(),
                    workspace_id: record.workspace_id.clone(),
                    title: record
                        .extra
                        .get("title")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                })
                .await
                .map_err(|_| DispatchError::internal("Agent recovery failed"))?;
            if record.archived_at.is_some() {
                manager
                    .archive(&record.id)
                    .await
                    .map_err(|_| DispatchError::internal("Agent recovery failed"))?;
            }
        }
        let timeline = Arc::new(crate::durable_timeline::DurableTimeline::new(
            storage.clone(),
            manager.clone(),
        ));
        let agent_locks = Arc::new(ResourceLocks::default());
        let providers = ProviderRuns::new(
            storage.clone(),
            timeline.clone(),
            agent_locks.clone(),
            config,
        )?;
        let terminals = TerminalService::new(storage.home.path());
        let git_execution = crate::git_execution::GitExecution::new(git.clone());
        let checkout_pipeline = crate::checkout_pipeline::CheckoutPipeline::new(
            git_execution.clone(),
            storage.workspaces.clone(),
        );
        Ok(Arc::new(Self {
            git_execution,
            checkout_pipeline,
            directory: PersistentDirectory::new(storage, git),
            terminals,
            manager,
            timeline,
            providers,
            agent_locks,
            server_id,
        }))
    }

    pub async fn shutdown(&self) {
        self.checkout_pipeline.shutdown();
        tokio::join!(
            self.providers.shutdown(),
            self.terminals.shutdown(),
            self.git_execution.shutdown()
        );
    }

    pub fn storage(&self) -> &Storage {
        &self.directory.storage
    }
    pub fn manager(&self) -> &Arc<AgentManager> {
        &self.manager
    }

    /// Compatibility entry point for local-only callers.
    pub fn initial_state(&self) -> Value {
        self.initial_state_with_relay(false)
    }

    /// The client uses this capability to reject a legacy downgrade when the
    /// configured daemon policy requires protected relay endpoint security.
    pub fn initial_state_with_relay(&self, relay_protected_security: bool) -> Value {
        json!({"type":"status", "payload": {
            "status":"server_info", "protocolVersion":1, "serverId":self.server_id,
            "version":env!("CARGO_PKG_VERSION"),
            "permissions":["daemon.read","daemon.manage","workspace.read","workspace.write","workspace.manage"],
            "features": {"ownedSubscriptions":OWNED_SUBSCRIPTIONS, "relayProtectedSecurity":relay_protected_security, "directorySync":false, "terminalCollection":true, "creationLifecycle":false,
                "selectiveAgentTimeline":true,"timelineFreshnessCheck":true,"wholeTurnTimeline":true}
        }})
    }

    /// Both ingress and egress pass the same schemas as the official Node client.
    /// Unsupported requests fail explicitly and do not perform a partial side effect.
    pub async fn dispatch(&self, request: Value) -> Value {
        self.dispatch_inner(request, None)
            .await
            .expect("standalone response")
    }

    pub(crate) fn attach_checkout(
        &self,
        context: &crate::session_context::SessionContext,
        legacy: bool,
    ) {
        context.checkout_events.start(
            self.checkout_pipeline.clone(),
            context.outbound.clone(),
            context.stopping.clone(),
            legacy,
        );
    }

    pub(crate) async fn dispatch_session(
        &self,
        request: Value,
        context: &crate::session_context::SessionContext,
    ) -> Option<Value> {
        self.dispatch_inner(request, Some(context)).await
    }

    async fn dispatch_inner(
        &self,
        request: Value,
        context: Option<&crate::session_context::SessionContext>,
    ) -> Option<Value> {
        let request_id = request
            .get("requestId")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty() && id.len() <= 512)
            .unwrap_or("invalid-request")
            .to_owned();
        let request_type = request
            .get("type")
            .and_then(Value::as_str)
            .filter(|kind| kind.len() <= 128)
            .unwrap_or("invalid")
            .to_owned();
        let parsed = serde_json::from_value::<ClientSessionMessage>(request);
        let result = match parsed {
            Ok(parsed) => match serde_json::to_value(parsed) {
                Ok(request) => {
                    if matches!(
                        request["type"].as_str(),
                        Some(
                            "session.events.set_subscription.request"
                                | "subscription.release.request"
                        )
                    ) && let Some(context) = context
                    {
                        match context.checkout_events.control(
                            &self.checkout_pipeline,
                            &context.outbound,
                            &context.stopping,
                            &request,
                        ) {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if matches!(
                        request["type"].as_str(),
                        Some(
                            "subscribe_checkout_diff_request" | "unsubscribe_checkout_diff_request"
                        )
                    ) && let Some(context) = context
                    {
                        let result = if request["type"] == "subscribe_checkout_diff_request" {
                            context
                                .diffs
                                .subscribe(self.git_execution.clone(), &request)
                                .await
                        } else {
                            context.diffs.unsubscribe(&request).await
                        };
                        match result {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if request["type"] == "unsubscribe_checkout_diff_request" {
                        Err(DispatchError::unsupported(
                            "Diff subscription release requires a live session",
                        ))
                    } else if request["type"] == "agent.timeline.set_subscription.request" {
                        if let Some(context) = context {
                            match context.subscribe(&self.timeline, &request).await {
                                Ok(()) => return None,
                                Err(error) => Err(error),
                            }
                        } else {
                            Err(DispatchError::unsupported(
                                "Timeline subscriptions require a live session",
                            ))
                        }
                    } else if matches!(
                        request["type"].as_str(),
                        Some(
                            "subscribe_terminal_request"
                                | "unsubscribe_terminal_request"
                                | "subscribe_terminals_request"
                                | "unsubscribe_terminals_request"
                                | "terminal_input"
                        )
                    ) {
                        if let Some(context) = context {
                            match self.route_terminal_session(&request, context).await {
                                Ok(Some(response)) => Ok(response),
                                Ok(None) => return None,
                                Err(error) => Err(error),
                            }
                        } else {
                            Err(DispatchError::unsupported(
                                "Terminal streams and input require a live session",
                            ))
                        }
                    } else {
                        self.route(&request).await
                    }
                }
                Err(_) => Err(DispatchError::invalid("Invalid session request")),
            },
            Err(_) => Err(DispatchError::invalid("Invalid session request")),
        };
        let response = match result {
            Ok(response) => response,
            Err(error) => rpc_error(&request_id, &request_type, error),
        };
        Some(
            match serde_json::from_value::<DaemonSessionMessage>(response) {
                Ok(response) => serde_json::to_value(response).expect("protocol model serializes"),
                Err(_) => rpc_error(
                    &request_id,
                    &request_type,
                    DispatchError::internal("Invalid daemon response"),
                ),
            },
        )
    }

    async fn route_terminal_session(
        &self,
        request: &Value,
        context: &crate::session_context::SessionContext,
    ) -> Result<Option<Value>> {
        match text(request, "type")? {
            "subscribe_terminal_request" => {
                match context.terminals.subscribe(&self.terminals, request).await {
                    Ok(()) => Ok(None),
                    Err(error) => Ok(Some(reply(
                        "subscribe_terminal_response",
                        json!({"terminalId":request["terminalId"],"error":error.message,"requestId":request["requestId"]}),
                    ))),
                }
            }
            "unsubscribe_terminal_request" => {
                context
                    .terminals
                    .unsubscribe(text(request, "terminalId")?)
                    .await;
                Ok(None)
            }
            "subscribe_terminals_request" => {
                context
                    .terminal_collections
                    .subscribe(self.terminals.clone(), self.storage().clone(), request)
                    .await?;
                Ok(None)
            }
            "unsubscribe_terminals_request" => {
                context.terminal_collections.unsubscribe(request).await;
                Ok(None)
            }
            "terminal_input" => {
                TerminalStreams::json_input(&self.terminals, request).await?;
                Ok(None)
            }
            _ => unreachable!("validated terminal session request"),
        }
    }

    async fn create_terminal(&self, request: &Value) -> Result<Value> {
        let cwd = PersistentDirectory::canonical_directory(text(request, "cwd")?).await?;
        let workspace_id = if let Some(id) = request["workspaceId"].as_str() {
            id.to_owned()
        } else {
            self.storage()
                .workspaces
                .list_active()
                .iter()
                .filter_map(|workspace| {
                    let root = workspace["cwd"].as_str()?;
                    cwd.starts_with(root)
                        .then_some((root.len(), workspace["workspaceId"].as_str()?.to_owned()))
                })
                .max_by_key(|(length, _)| *length)
                .map(|(_, id)| id)
                .ok_or_else(|| DispatchError::invalid("workspaceId is required"))?
        };
        let (guard, _) = self.directory.lock_workspace(&workspace_id).await?;
        self.terminals
            .create(request, cwd, workspace_id, guard)
            .await
    }

    async fn list_terminals(&self, request: &Value) -> Result<Value> {
        crate::terminal_collections::list(&self.terminals, self.storage(), request).await
    }

    async fn route(&self, request: &Value) -> Result<Value> {
        let id = text(request, "requestId").unwrap_or("untracked");
        let kind = text(request, "type")?;
        match kind {
            "ping" => {
                let timestamp = time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
                let mut payload = json!({"requestId":id,"serverReceivedAt":timestamp as i64,"serverSentAt":timestamp as i64});
                if let Some(value) = request.get("clientSentAt") {
                    payload["clientSentAt"] = value.clone();
                }
                Ok(reply("pong", payload))
            }
            "project.list.request" => {
                let projects: Vec<_> = self
                    .storage()
                    .projects
                    .list_active()
                    .iter()
                    .map(|p| PersistentDirectory::project_descriptor(p))
                    .collect();
                Ok(reply(
                    "project.list.response",
                    json!({"requestId":id,"projects":projects}),
                ))
            }
            "project.add.request" => {
                let result = self.directory.add_project(text(request, "cwd")?).await;
                let (project, error, code) = match result {
                    Ok(project) => (
                        PersistentDirectory::project_descriptor(&project),
                        Value::Null,
                        Value::Null,
                    ),
                    Err(error) => (
                        Value::Null,
                        json!(error.message),
                        if error.code == "NOT_FOUND" {
                            json!("directory_not_found")
                        } else {
                            Value::Null
                        },
                    ),
                };
                Ok(reply(
                    "project.add.response",
                    json!({"requestId":id,"project":project,"error":error,"errorCode":code}),
                ))
            }
            "project.remove.request" => self.remove_project(request).await,
            "workspace.create.request" => {
                let (workspace, creation) = self.create_workspace(request).await?;
                let mut payload = json!({"requestId":id,"workspace":workspace,"setupTerminalId":null,"error":null});
                if let Some(creation) = creation {
                    payload["creation"] = creation;
                }
                Ok(reply("workspace.create.response", payload))
            }
            "fetch_workspaces_request" => self.list_workspaces(request),
            "archive_workspace_request" => {
                let ws_id = text(request, "workspaceId")?;
                let (_guard, _) = self.directory.lock_workspace(ws_id).await?;
                let timestamp = now();
                self.archive_workspace_contents(ws_id, &timestamp).await?;
                Ok(reply(
                    "archive_workspace_response",
                    json!({"requestId":id,"workspaceId":ws_id,"archivedAt":timestamp,"error":null}),
                ))
            }
            "agent.create.request" => {
                let (agent, creation) = self.create_agent(request).await?;
                let mut payload = json!({"requestId":id,"agent":agent,"error":null});
                if let Some(creation) = creation {
                    payload["creation"] = creation;
                }
                Ok(reply("agent.create.response", payload))
            }
            "fetch_agents_request" => self.list_agents(request).await,
            "fetch_agent_request" => {
                let record = self.storage().agents.get(text(request, "agentId")?);
                let (agent, project, error) = if let Some(record) = record {
                    (
                        self.agent_snapshot(&record).await?,
                        self.directory.placement_for_agent(&record),
                        Value::Null,
                    )
                } else {
                    (Value::Null, Value::Null, json!("Agent not found"))
                };
                Ok(reply(
                    "fetch_agent_response",
                    json!({"requestId":id,"agent":agent,"project":project,"error":error}),
                ))
            }
            "archive_agent_request" => {
                let agent_id = text(request, "agentId")?;
                let timestamp = self.archive_agent(agent_id).await?;
                Ok(reply(
                    "agent_archived",
                    json!({"requestId":id,"agentId":agent_id,"archivedAt":timestamp}),
                ))
            }
            "close_items_request" => {
                let mut agents = Vec::new();
                let mut terminals = Vec::new();
                if let Some(ids) = request["agentIds"].as_array() {
                    for agent_id in ids {
                        let agent_id = agent_id
                            .as_str()
                            .ok_or_else(|| DispatchError::invalid("Invalid Agent ID"))?;
                        let timestamp = self.archive_agent(agent_id).await?;
                        agents.push(json!({"agentId":agent_id,"archivedAt":timestamp}));
                    }
                }
                if let Some(ids) = request["terminalIds"].as_array() {
                    for terminal_id in ids {
                        let terminal_id = terminal_id
                            .as_str()
                            .ok_or_else(|| DispatchError::invalid("Invalid terminal ID"))?;
                        terminals.push(json!({"terminalId":terminal_id,"success":self.terminals.kill(terminal_id).await}));
                    }
                }
                Ok(reply(
                    "close_items_response",
                    json!({"requestId":id,"agents":agents,"terminals":terminals}),
                ))
            }
            "create_terminal_request" => {
                let (terminal, error) = match self.create_terminal(request).await {
                    Ok(info) => (info, Value::Null),
                    Err(error) => (Value::Null, json!(error.message)),
                };
                Ok(reply(
                    "create_terminal_response",
                    json!({"requestId":id,"terminal":terminal,"error":error}),
                ))
            }
            "capture_terminal_request" => {
                let payload = match self.terminals.get(text(request, "terminalId")?).await {
                    Ok(terminal) => terminal.screen.capture(request).await?,
                    Err(error) if error.code == "NOT_FOUND" => {
                        json!({"terminalId":request["terminalId"],"requestId":id,"lines":[],"totalLines":0})
                    }
                    Err(error) => return Err(error),
                };
                Ok(reply("capture_terminal_response", payload))
            }
            "list_terminals_request" => self.list_terminals(request).await,
            "terminal.rename.request" => {
                let error = self.terminals.rename(request).await.err();
                Ok(reply(
                    "terminal.rename.response",
                    json!({"requestId":id,"success":error.is_none(),"error":error.map(|error| error.message)}),
                ))
            }
            "kill_terminal_request" => {
                let terminal_id = text(request, "terminalId")?;
                let success = self.terminals.kill(terminal_id).await;
                Ok(reply(
                    "kill_terminal_response",
                    json!({"requestId":id,"terminalId":terminal_id,"success":success}),
                ))
            }
            "checkout.rename_branch.request" | "checkout.refresh.request" => {
                crate::git_mutations::route(&self.git_execution, request).await
            }
            "checkout_status_request" => {
                let cwd = text(request, "cwd")?;
                if let Some(mut payload) = self.checkout_pipeline.latest(cwd) {
                    payload["cwd"] = json!(cwd);
                    payload["requestId"] = request["requestId"].clone();
                    Ok(reply("checkout_status_response", payload))
                } else {
                    crate::git_routes::route(&self.git_execution, request).await
                }
            }
            "checkout.worktrees.list.request"
            | "branch_suggestions_request"
            | "checkout.diff.get.request"
            | "subscribe_checkout_diff_request"
            | "checkout.commits.file_diff.request" => {
                crate::git_routes::route(&self.git_execution, request).await
            }
            "fetch_agent_timeline_request" => {
                let agent_id = text(request, "agentId")?;
                let record = self
                    .storage()
                    .agents
                    .get(agent_id)
                    .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                let agent = self.agent_snapshot(&record).await?;
                self.timeline.fetch(request, agent).await
            }
            "agent.timeline.append.request" => {
                let agent_id = text(request, "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                let item = &request["item"];
                let item_id = text(item, "id")?;
                let plugin_id = item["pluginId"].as_str().unwrap_or("external");
                let event = json!({"type":"timeline","provider":"plugin","item":{"type":"plugin","id":item_id,"pluginId":plugin_id,"kind":text(item,"kind")?,"version":item["version"],"data":item["data"]}});
                let stream = self.timeline.publish(agent_id, event).await?;
                Ok(reply(
                    "agent.timeline.append.response",
                    json!({"requestId":request["requestId"],"seq":stream["payload"]["seq"],"epoch":stream["payload"]["epoch"]}),
                ))
            }
            "send_agent_message_request" => {
                let agent_id = text(request, "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                let result = self.providers.send(request).await;
                let mut payload = match result {
                    Ok(SendOutcome::Started { behavior }) => {
                        let mut p =
                            json!({"requestId":id,"agentId":agent_id,"accepted":true,"error":null});
                        if let Some(b) = behavior {
                            p["activeTurnBehavior"] = json!(b);
                        }
                        p
                    }
                    Ok(SendOutcome::Queued { behavior }) => json!({
                        "requestId": id,
                        "agentId": agent_id,
                        "accepted": true,
                        "deliveryStatus": "queued",
                        "activeTurnBehavior": behavior,
                        "error": null,
                    }),
                    Ok(SendOutcome::Replayed) => json!({
                        "requestId": id,
                        "agentId": agent_id,
                        "accepted": true,
                        "guidance": "Message was already admitted; inspect the timeline for its execution outcome",
                        "error": null,
                    }),
                    Err(error) => json!({
                        "requestId": id,
                        "agentId": agent_id,
                        "accepted": false,
                        "error": error.message,
                    }),
                };
                let _ = &mut payload;
                Ok(reply("send_agent_message_response", payload))
            }
            "agent_permission_response" => {
                let agent_id = text(request, "agentId")?;
                let perm_request_id = text(request, "requestId")?;
                let response = request["response"].clone();
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                self.providers
                    .reply_permission(agent_id, perm_request_id, response.clone())
                    .await?;
                Ok(reply(
                    "agent_permission_resolved",
                    json!({
                        "agentId": agent_id,
                        "requestId": perm_request_id,
                        "resolution": response,
                    }),
                ))
            }
            "cancel_agent_request" => {
                let agent_id = text(request, "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                self.providers.cancel(agent_id).await?;
                let record = self
                    .storage()
                    .agents
                    .get(agent_id)
                    .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
                Ok(reply(
                    "cancel_agent_response",
                    json!({"requestId":request["requestId"],"agentId":agent_id,"agent":self.agent_snapshot(&record).await?,"error":null}),
                ))
            }
            "resume_agent_request" => self.resume_agent(request).await,
            "update_agent_request" => self.update_agent(request).await,
            "set_agent_model_request" => self.set_agent_model(request).await,
            "set_agent_thinking_request" => self.set_agent_thinking(request).await,
            "wait_for_finish_request" => self.wait_for_finish(request).await,
            // Remaining request families fail explicitly until their adapters are wired.
            _ => Err(DispatchError::unsupported("Request is not integrated yet")),
        }
    }

    async fn creation_lease(&self, kind: &str, request: &Value) -> Result<Option<CreationLease>> {
        let Some(key) = request["idempotencyKey"].as_str() else {
            return Ok(None);
        };
        let mut fingerprint = request.clone();
        if let Some(object) = fingerprint.as_object_mut() {
            for key in ["requestId", "subscribe"] {
                object.remove(key);
            }
        }
        Ok(Some(
            self.storage()
                .creations
                .begin(kind, key, request_fingerprint(&fingerprint), json!({}))
                .await?,
        ))
    }

    async fn create_workspace(&self, request: &Value) -> Result<(Value, Option<Value>)> {
        let lease = self.creation_lease("workspace", request).await?;
        if let Some(lease) = &lease {
            let record = lease.read().await?;
            if record.snapshot["phase"] == "completed" {
                return Ok((record.snapshot["workspace"].clone(), Some(record.snapshot)));
            }
            if record.in_flight.is_some() {
                return Err(DispatchError::conflict(
                    "Creation outcome requires reconciliation",
                ));
            }
        }
        // Mark the side effect before admission. A crash in this interval is
        // explicitly uncertain; never allocate again from a stale receipt.
        let request = request.clone();
        if let Some(lease) = &lease {
            let mut record = lease.read().await?;
            record.snapshot["workspaceId"] = request["workspaceId"].clone();
            record.in_flight = Some("workspace".into());
            lease.save(record).await?;
        }
        let workspace = self.directory.create_workspace(&request).await?;
        self.terminals.notify_changed();
        let creation = if let Some(lease) = lease {
            let mut record = lease.read().await?;
            record.snapshot["phase"] = json!("completed");
            record.snapshot["revision"] = json!(1);
            record.snapshot["workspaceId"] = workspace["id"].clone();
            record.snapshot["workspace"] = workspace.clone();
            record.in_flight = None;
            lease.save(record.clone()).await?;
            Some(record.snapshot)
        } else {
            None
        };
        Ok((workspace, creation))
    }

    async fn create_agent(&self, request: &Value) -> Result<(Value, Option<Value>)> {
        // Reject unsupported side effects before allocating a receipt or resource.
        if ["initialPrompt", "git", "worktree"]
            .iter()
            .any(|key| request.get(key).is_some())
        {
            return Err(DispatchError::unsupported(
                "Agent launch and worktree setup are not integrated yet",
            ));
        }
        let config = &request["config"];
        let provider = text(config, "provider")?;
        if !["pi", "claude", "codex", "antigravity", "agy"].contains(&provider) {
            return Err(DispatchError::invalid("Unsupported provider"));
        }
        let cwd = PersistentDirectory::canonical_directory(text(config, "cwd")?)
            .await?
            .to_string_lossy()
            .into_owned();
        let _workspace_guard: Option<(OwnedMutexGuard<()>, Arc<Value>)> =
            if let Some(ws_id) = request["workspaceId"].as_str() {
                let guard = self.directory.lock_workspace(ws_id).await?;
                if guard.1["cwd"] != cwd {
                    return Err(DispatchError::invalid(
                        "Agent directory does not match workspace",
                    ));
                }
                Some(guard)
            } else {
                None
            };
        let lease = self.creation_lease("agent", request).await?;
        if let Some(lease) = &lease {
            let record = lease.read().await?;
            if record.snapshot["phase"] == "completed" {
                return Ok((record.snapshot["agent"].clone(), Some(record.snapshot)));
            }
            if record.in_flight.is_some() {
                return Err(DispatchError::conflict(
                    "Creation outcome requires reconciliation",
                ));
            }
        }
        let agent_id = request["agentId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        safe_id(&agent_id)?;
        let _agent_guard = self.agent_locks.lock(agent_id.clone()).await;
        if self.storage().agents.get(&agent_id).is_some() {
            return Err(DispatchError::conflict("Agent ID already exists"));
        }
        if let Some(lease) = &lease {
            lease.claim("agent", &agent_id, false).await?;
            let mut receipt = lease.read().await?;
            receipt.snapshot["agentId"] = json!(agent_id);
            receipt.snapshot["workspaceId"] = request["workspaceId"].clone();
            receipt.in_flight = Some("agent".into());
            lease.save(receipt).await?;
        }
        let timestamp = now();
        let mut extra = BTreeMap::new();
        extra.insert("config".into(), config.clone());
        for key in ["title", "model", "thinkingOptionId"] {
            if let Some(value) = config.get(key) {
                extra.insert(key.into(), value.clone());
            }
        }
        for key in ["internal", "background"] {
            if let Some(value) = request.get(key) {
                extra.insert(key.into(), value.clone());
            }
        }
        let record = AgentRecord {
            id: agent_id.clone(),
            provider: provider.into(),
            cwd: cwd.clone(),
            created_at: timestamp.clone(),
            updated_at: timestamp,
            workspace_id: request["workspaceId"].as_str().map(str::to_owned),
            archived_at: None,
            last_status: "idle".into(),
            labels: serde_json::from_value(request["labels"].clone())
                .map_err(|_| DispatchError::invalid("Invalid labels"))?,
            metadata: serde_json::from_value(request.get("metadata").cloned().unwrap_or(json!({})))
                .map_err(|_| DispatchError::invalid("Invalid metadata"))?,
            extra,
        };
        self.storage().agents.upsert(record.clone()).await?;
        self.manager
            .create(NewAgent {
                id: agent_id,
                provider: provider.into(),
                cwd,
                workspace_id: record.workspace_id.clone(),
                title: config["title"].as_str().map(str::to_owned),
            })
            .await
            .map_err(|_| DispatchError::internal("Agent state creation failed"))?;
        let agent = self.agent_snapshot(&record).await?;
        let creation = if let Some(lease) = lease {
            let mut receipt = lease.read().await?;
            receipt.snapshot["phase"] = json!("completed");
            receipt.snapshot["revision"] = json!(1);
            receipt.snapshot["agent"] = agent.clone();
            receipt.in_flight = None;
            lease.save(receipt.clone()).await?;
            Some(receipt.snapshot)
        } else {
            None
        };
        Ok((agent, creation))
    }

    async fn archive_agent(&self, id: &str) -> Result<String> {
        let _guard = self.agent_locks.lock(id.to_owned()).await;
        self.archive_agent_locked(id, &now()).await
    }

    async fn archive_agent_locked(&self, id: &str, timestamp: &str) -> Result<String> {
        let record = self
            .storage()
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if let Some(timestamp) = &record.archived_at {
            return Ok(timestamp.clone());
        }
        self.providers.cancel(id).await?;
        // Persistent marker is written after provider cleanup and before publishing
        // the in-memory archive state. No old run can commit past cancellation.
        let archived_at = timestamp.to_owned();
        self.storage()
            .agents
            .update(id, move |record| {
                record.archived_at = Some(archived_at.clone());
                record.updated_at = archived_at;
                record.last_status = "closed".into();
                Ok(())
            })
            .await?;
        self.manager
            .archive(id)
            .await
            .map_err(|_| DispatchError::internal("Agent archival failed"))?;
        Ok(timestamp.to_owned())
    }

    async fn archive_workspace_contents(&self, ws_id: &str, timestamp: &str) -> Result<()> {
        for record in self.storage().agents.list_all() {
            if record.workspace_id.as_deref() == Some(ws_id) && record.archived_at.is_none() {
                let _guard = self.agent_locks.lock(record.id.clone()).await;
                self.archive_agent_locked(&record.id, timestamp).await?;
            }
        }
        self.terminals.kill_workspace(ws_id).await;
        self.directory
            .archive_workspace_record(ws_id, timestamp)
            .await?;
        self.terminals.notify_changed();
        Ok(())
    }

    async fn remove_project(&self, request: &Value) -> Result<Value> {
        let id = text(request, "projectId")?;
        let (_guard, _) = self.directory.lock_project(id).await?;
        let mut removed = Vec::new();
        for ws in self.storage().workspaces.list_active() {
            if ws["projectId"] == id {
                let ws_id = text(&ws, "workspaceId")?;
                self.archive_workspace_contents(ws_id, &now()).await?;
                removed.push(ws_id.to_owned());
            }
        }
        self.storage().projects.remove(id).await?;
        Ok(reply(
            "project.remove.response",
            json!({"requestId":request["requestId"],"projectId":id,"accepted":true,"removedWorkspaceIds":removed,"error":null}),
        ))
    }

    pub async fn agent_snapshot(&self, record: &AgentRecord) -> Result<Value> {
        let state = self
            .manager
            .get(&record.id)
            .await
            .map_err(|_| DispatchError::not_found("Agent not found"))?;
        let supports_persistence = matches!(
            record.provider.as_str(),
            "pi" | "claude" | "codex" | "antigravity" | "agy"
        );
        let persistence = self.persistence_handle(record);
        let mut snapshot = json!({
            "id":record.id,"provider":record.provider,"cwd":record.cwd,
            "model":record.extra.get("model").unwrap_or(&Value::Null),
            "createdAt":record.created_at,"updatedAt":record.updated_at,"lastUserMessageAt":record.extra.get("lastUserMessageAt").unwrap_or(&Value::Null),
            "status":if state.archived || record.last_status == "closed" {"closed"} else if state.phase == AgentPhase::Running {"running"} else {"idle"},
            "capabilities": {"supportsStreaming":true,"supportsSessionPersistence":supports_persistence,
                "supportsDynamicModes":false,"supportsMcpServers":false,"supportsReasoningStream":true,
                "supportsToolInvocations":true,"supportsRewindConversation":false,"supportsRewindFiles":false,"supportsRewindBoth":false},
            "currentModeId":null,"availableModes":[],"pendingPermissions":self.providers.pending_permissions(&record.id).await,"persistence":persistence,
            "title":record.extra.get("title").unwrap_or(&Value::Null),"labels":record.labels,"metadata":record.metadata,
            "archivedAt":record.archived_at,
        });
        if let Some(ws_id) = &record.workspace_id {
            snapshot["workspaceId"] = json!(ws_id);
        }
        for key in ["thinkingOptionId", "internal", "background"] {
            if let Some(value) = record.extra.get(key) {
                snapshot[key] = value.clone();
            }
        }
        Ok(snapshot)
    }

    fn persistence_handle(&self, record: &AgentRecord) -> Value {
        if let Some(resume) = record.extra.get("providerResume")
            && let Some(native_id) = resume["native_id"].as_str()
            && !native_id.is_empty()
        {
            return json!({
                "provider": record.provider,
                "sessionId": native_id,
                "nativeHandle": native_id,
            });
        }
        if record.provider == "pi" {
            let session_file = self
                .storage()
                .home
                .path()
                .join("provider-sessions")
                .join(format!("{}.jsonl", record.id));
            if session_file.exists() {
                return json!({
                    "provider": "pi",
                    "sessionId": record.id,
                    "nativeHandle": session_file.to_string_lossy(),
                });
            }
        }
        Value::Null
    }

    async fn resume_agent(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let Some(handle) = request.get("handle").filter(|v| v.is_object()) else {
            return Err(DispatchError::invalid(
                "Unable to resume agent: missing persistence handle",
            ));
        };
        let provider = text(handle, "provider")?;
        if !["pi", "claude", "codex", "antigravity", "agy"].contains(&provider) {
            return Err(DispatchError::invalid("Unsupported provider"));
        }
        let session_id = text(handle, "sessionId")?;
        let native_handle = handle["nativeHandle"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(session_id);
        let overrides = request.get("overrides").filter(|v| v.is_object());

        let matched_id = self
            .storage()
            .agents
            .list_all()
            .into_iter()
            .find_map(|rec| {
                let matches_id = rec.id == session_id;
                let matches_native = rec
                    .extra
                    .get("providerResume")
                    .and_then(|v| v["native_id"].as_str())
                    .is_some_and(|nid| nid == session_id || nid == native_handle);
                if rec.provider == provider && (matches_id || matches_native) {
                    Some(rec.id.clone())
                } else {
                    None
                }
            });

        let agent_id = if let Some(existing_id) = matched_id {
            let _guard = self.agent_locks.lock(existing_id.clone()).await;
            let ts = now();
            let model_override = overrides.and_then(|o| o.get("model")).cloned();
            let thinking_override = overrides.and_then(|o| o.get("thinkingOptionId")).cloned();
            let title_override = overrides.and_then(|o| o.get("title")).cloned();
            let native_owned = native_handle.to_owned();
            let provider_owned = provider.to_owned();
            self.storage()
                .agents
                .update(&existing_id, move |record| {
                    record.archived_at = None;
                    if record.last_status == "closed" {
                        record.last_status = "idle".into();
                    }
                    record.updated_at = ts.clone();
                    if let Some(m) = &model_override {
                        record.extra.insert("model".into(), m.clone());
                    }
                    if let Some(t) = &thinking_override {
                        record.extra.insert("thinkingOptionId".into(), t.clone());
                    }
                    if let Some(title) = &title_override {
                        if title.is_null() {
                            record.extra.remove("title");
                        } else {
                            record.extra.insert("title".into(), title.clone());
                        }
                    }
                    if provider_owned != "pi" && !record.extra.contains_key("providerResume") {
                        record.extra.insert(
                            "providerResume".into(),
                            json!({
                                "provider": provider_owned,
                                "native_id": native_owned,
                                "cwd": record.cwd,
                            }),
                        );
                    }
                    Ok(())
                })
                .await?
                .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
            self.manager
                .unarchive(&existing_id)
                .await
                .map_err(|_| DispatchError::internal("Agent unarchive failed"))?;
            existing_id
        } else {
            let cwd = overrides
                .and_then(|o| o["cwd"].as_str())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    DispatchError::invalid("Resuming an unknown session requires overrides.cwd")
                })?;
            let new_id = Uuid::new_v4().to_string();
            let ts = now();
            let mut extra = BTreeMap::new();
            let mut config = json!({"provider": provider, "cwd": cwd});
            if let Some(o) = overrides {
                for key in ["title", "model", "thinkingOptionId"] {
                    if let Some(v) = o.get(key)
                        && !v.is_null()
                    {
                        extra.insert(key.into(), v.clone());
                        config[key] = v.clone();
                    }
                }
            }
            extra.insert("config".into(), config);
            if provider != "pi" {
                extra.insert(
                    "providerResume".into(),
                    json!({
                        "provider": provider,
                        "native_id": native_handle,
                        "cwd": cwd,
                    }),
                );
            }
            let title = extra
                .get("title")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let record = AgentRecord {
                id: new_id.clone(),
                provider: provider.into(),
                cwd: cwd.into(),
                created_at: ts.clone(),
                updated_at: ts,
                workspace_id: None,
                archived_at: None,
                last_status: "idle".into(),
                labels: BTreeMap::new(),
                metadata: BTreeMap::new(),
                extra,
            };
            self.storage().agents.upsert(record).await?;
            self.manager
                .create(NewAgent {
                    id: new_id.clone(),
                    provider: provider.into(),
                    cwd: cwd.into(),
                    workspace_id: None,
                    title,
                })
                .await
                .map_err(|_| DispatchError::internal("Resumed agent state creation failed"))?;
            new_id
        };

        let record = self
            .storage()
            .agents
            .get(&agent_id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let timeline_size = self
            .storage()
            .timelines
            .tail(&agent_id, 1)
            .await
            .map(|page| page.rows.last().map_or(0u64, |r| r.seq))
            .unwrap_or(0);
        let agent = self.agent_snapshot(&record).await?;
        Ok(reply(
            "status",
            json!({
                "status": "agent_resumed",
                "agentId": agent_id,
                "requestId": req_id,
                "timelineSize": timeline_size as f64,
                "agent": agent,
            }),
        ))
    }

    async fn update_agent(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
        let record = self
            .storage()
            .agents
            .get(agent_id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let new_name = request
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let new_labels: Option<BTreeMap<String, String>> = match request.get("labels") {
            Some(v) => Some(
                serde_json::from_value(v.clone())
                    .map_err(|_| DispatchError::invalid("Invalid labels"))?,
            ),
            None => None,
        };
        let ts = now();
        self.storage()
            .agents
            .update(agent_id, move |rec| {
                if let Some(name) = &new_name {
                    rec.extra.insert("title".into(), json!(name));
                }
                if let Some(labels) = &new_labels {
                    rec.labels = labels.clone();
                }
                rec.updated_at = ts.clone();
                Ok(())
            })
            .await?;
        Ok(reply(
            "update_agent_response",
            json!({"requestId": req_id, "agentId": agent_id, "accepted": true, "error": null}),
        ))
    }

    async fn set_agent_model(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
        let record = self
            .storage()
            .agents
            .get(agent_id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let model_val = request["modelId"].clone();
        let ts = now();
        self.storage()
            .agents
            .update(agent_id, move |rec| {
                if model_val.is_null() {
                    rec.extra.remove("model");
                } else {
                    rec.extra.insert("model".into(), model_val.clone());
                }
                rec.updated_at = ts.clone();
                Ok(())
            })
            .await?;
        Ok(reply(
            "set_agent_model_response",
            json!({"requestId": req_id, "agentId": agent_id, "accepted": true, "error": null}),
        ))
    }

    async fn set_agent_thinking(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
        let record = self
            .storage()
            .agents
            .get(agent_id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let thinking_val = request["thinkingOptionId"].clone();
        let ts = now();
        self.storage()
            .agents
            .update(agent_id, move |rec| {
                if thinking_val.is_null() {
                    rec.extra.remove("thinkingOptionId");
                } else {
                    rec.extra
                        .insert("thinkingOptionId".into(), thinking_val.clone());
                }
                rec.updated_at = ts.clone();
                Ok(())
            })
            .await?;
        Ok(reply(
            "set_agent_thinking_response",
            json!({"requestId": req_id, "agentId": agent_id, "accepted": true, "error": null}),
        ))
    }

    async fn last_assistant_message(&self, agent_id: &str) -> Value {
        let Ok(page) = self.storage().timelines.tail(agent_id, 32).await else {
            return Value::Null;
        };
        page.rows
            .iter()
            .rev()
            .find(|row| row.entry.item["type"] == "assistant_message")
            .and_then(|row| row.entry.item["text"].as_str())
            .map(|text| json!(text))
            .unwrap_or(Value::Null)
    }

    async fn wait_for_finish(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        let Some(record) = self.storage().agents.get(agent_id) else {
            return Ok(reply(
                "wait_for_finish_response",
                json!({
                    "requestId": req_id,
                    "status": "error",
                    "final": null,
                    "error": "Agent not found",
                    "lastMessage": null,
                }),
            ));
        };
        // Subscribe BEFORE reading phase/permissions so we never miss a fast
        // completion or permission prompt emitted right after the state check.
        let mut live = self.timeline.subscribe(agent_id, None).await?;
        if !self
            .providers
            .pending_permissions(agent_id)
            .await
            .is_empty()
        {
            let final_snap = self.agent_snapshot(&record).await?;
            let last_msg = self.last_assistant_message(agent_id).await;
            return Ok(reply(
                "wait_for_finish_response",
                json!({
                    "requestId": req_id,
                    "status": "permission",
                    "final": final_snap,
                    "error": null,
                    "lastMessage": last_msg,
                }),
            ));
        }
        let state = self
            .manager
            .get(agent_id)
            .await
            .map_err(|_| DispatchError::not_found("Agent not found"))?;
        if state.phase != AgentPhase::Running {
            let final_snap = self.agent_snapshot(&record).await?;
            let last_msg = self.last_assistant_message(agent_id).await;
            return Ok(reply(
                "wait_for_finish_response",
                json!({
                    "requestId": req_id,
                    "status": "idle",
                    "final": final_snap,
                    "error": null,
                    "lastMessage": last_msg,
                }),
            ));
        }

        let timeout_ms = request["timeoutMs"]
            .as_i64()
            .filter(|&ms| ms > 0)
            .map(|ms| std::time::Duration::from_millis(ms as u64));
        let wait_fut = async {
            loop {
                match live.recv().await {
                    Ok(frame) => {
                        let ev = &frame["payload"]["event"];
                        match ev["type"].as_str() {
                            Some("permission_requested") => return ("permission", Value::Null),
                            Some("turn_completed" | "turn_canceled") => {
                                return ("idle", Value::Null);
                            }
                            Some("turn_failed") => {
                                let err = ev["error"]
                                    .as_str()
                                    .map(|s| json!(s))
                                    .unwrap_or_else(|| json!("Turn failed"));
                                return ("error", err);
                            }
                            _ => {}
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        if !self
                            .providers
                            .pending_permissions(agent_id)
                            .await
                            .is_empty()
                        {
                            return ("permission", Value::Null);
                        }
                        if self
                            .manager
                            .get(agent_id)
                            .await
                            .is_ok_and(|s| s.phase != AgentPhase::Running)
                        {
                            return ("idle", Value::Null);
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return ("idle", Value::Null);
                    }
                }
            }
        };

        let (status, error) = match timeout_ms {
            Some(dur) => match tokio::time::timeout(dur, wait_fut).await {
                Ok(res) => res,
                Err(_) => ("timeout", Value::Null),
            },
            None => wait_fut.await,
        };
        let final_snap = match self.storage().agents.get(agent_id) {
            Some(rec) => self.agent_snapshot(&rec).await?,
            None => Value::Null,
        };
        let last_msg = self.last_assistant_message(agent_id).await;
        Ok(reply(
            "wait_for_finish_response",
            json!({
                "requestId": req_id,
                "status": status,
                "final": final_snap,
                "error": error,
                "lastMessage": last_msg,
            }),
        ))
    }

    fn list_workspaces(&self, request: &Value) -> Result<Value> {
        reject_subscriptions(request)?;
        let filter = &request["filter"];
        let mut entries = Vec::new();
        for ws in self.storage().workspaces.list_active() {
            if !visible(&ws, request)
                || filter["projectId"]
                    .as_str()
                    .is_some_and(|id| ws["projectId"] != id)
                || filter["idPrefix"].as_str().is_some_and(|prefix| {
                    !ws["workspaceId"].as_str().unwrap_or("").starts_with(prefix)
                })
            {
                continue;
            }
            let descriptor = self.directory.workspace_descriptor(&ws)?;
            if filter["query"].as_str().is_some_and(|q| {
                !descriptor["name"]
                    .as_str()
                    .unwrap_or("")
                    .to_lowercase()
                    .contains(&q.to_lowercase())
            }) {
                continue;
            }
            entries.push(descriptor);
        }
        sort_entries(&mut entries, request, "id", false);
        let (entries, page) = paginate(entries, request, "id")?;
        let empty: Vec<_> = self
            .storage()
            .projects
            .list_active()
            .into_iter()
            .filter(|project| {
                !self
                    .storage()
                    .workspaces
                    .list_active()
                    .iter()
                    .any(|ws| ws["projectId"] == project["projectId"])
                    && !filter["projectId"]
                        .as_str()
                        .is_some_and(|id| project["projectId"] != id)
            })
            .map(|p| PersistentDirectory::project_descriptor(&p))
            .collect();
        Ok(reply(
            "fetch_workspaces_response",
            json!({"requestId":request["requestId"],"subscriptionId":null,"entries":entries,"emptyProjects":empty,"pageInfo":page}),
        ))
    }

    async fn list_agents(&self, request: &Value) -> Result<Value> {
        reject_subscriptions(request)?;
        let filter = &request["filter"];
        let mut entries = Vec::new();
        for record in self.storage().agents.list_all() {
            if record.archived_at.is_some() && filter["includeArchived"] != true {
                continue;
            }
            let agent = self.agent_snapshot(&record).await?;
            if !visible(&agent, request) {
                continue;
            }
            if filter["labels"]
                .as_object()
                .is_some_and(|labels| labels.iter().any(|(k, v)| agent["labels"][k] != *v))
            {
                continue;
            }
            if filter["statuses"]
                .as_array()
                .is_some_and(|statuses| !statuses.contains(&agent["status"]))
            {
                continue;
            }
            if filter["requiresAttention"] == true {
                continue;
            }
            if let Some(thinking) = filter.get("thinkingOptionId")
                && agent.get("thinkingOptionId").unwrap_or(&Value::Null) != thinking
            {
                continue;
            }
            let project = self.directory.placement_for_agent(&record);
            if filter["projectKeys"]
                .as_array()
                .is_some_and(|keys| !keys.contains(&project["projectKey"]))
            {
                continue;
            }
            entries.push(json!({"agent":agent,"project":project}));
        }
        sort_entries(&mut entries, request, "id", true);
        let (entries, page) = paginate(entries, request, "agent.id")?;
        Ok(reply(
            "fetch_agents_response",
            json!({"requestId":request["requestId"],"subscriptionId":null,"entries":entries,"pageInfo":page}),
        ))
    }
}

fn visible(record: &Value, request: &Value) -> bool {
    (record["internal"] != true || request["filter"]["includeInternal"] == true)
        && (record["background"] != true
            || request["filter"]["includeBackground"] == true
            || request["includeBackground"] == true)
}

fn reject_subscriptions(request: &Value) -> Result<()> {
    if request.get("subscribe").is_some() || request.get("sync").is_some() {
        Err(DispatchError::unsupported(
            "Directory subscriptions and incremental sync are not integrated yet",
        ))
    } else {
        Ok(())
    }
}

fn sort_entries(entries: &mut [Value], request: &Value, id: &str, agents: bool) {
    let record = |v: &Value| {
        if agents {
            v["agent"].clone()
        } else {
            v.clone()
        }
    };
    entries.sort_by(|a, b| {
        let (a, b) = (record(a), record(b));
        if let Some(sort) = request["sort"].as_array() {
            for sort in sort {
                let key = match sort["key"].as_str().unwrap_or("") {
                    "created_at" => "createdAt",
                    "updated_at" => "updatedAt",
                    "activity_at" => "activityAt",
                    "project_id" => "projectId",
                    "title" => "title",
                    "name" => "name",
                    _ => "status",
                };
                let cmp = a[key]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b[key].as_str().unwrap_or(""));
                let cmp = if sort["direction"] == "desc" {
                    cmp.reverse()
                } else {
                    cmp
                };
                if !cmp.is_eq() {
                    return cmp;
                }
            }
        }
        a[id]
            .as_str()
            .unwrap_or("")
            .cmp(b[id].as_str().unwrap_or(""))
    });
}

fn paginate(entries: Vec<Value>, request: &Value, id_path: &str) -> Result<(Vec<Value>, Value)> {
    let identity = |v: &Value| {
        if id_path == "agent.id" {
            v["agent"]["id"].as_str().unwrap_or("").to_owned()
        } else {
            v[id_path].as_str().unwrap_or("").to_owned()
        }
    };
    let start = if let Some(cursor) = request["page"]["cursor"].as_str() {
        let cursor = cursor
            .strip_prefix("after:")
            .ok_or_else(|| DispatchError::invalid("Invalid page cursor"))?;
        entries
            .iter()
            .position(|entry| identity(entry) == cursor)
            .ok_or_else(|| DispatchError::invalid("Stale page cursor"))?
            + 1
    } else {
        0
    };
    let limit = request["page"]["limit"].as_u64().unwrap_or(100) as usize;
    let has_more = entries.len().saturating_sub(start) > limit;
    let page: Vec<_> = entries.into_iter().skip(start).take(limit).collect();
    let next = if has_more {
        page.last().map(|v| format!("after:{}", identity(v)))
    } else {
        None
    };
    Ok((
        page,
        json!({"nextCursor":next,"prevCursor":null,"hasMore":has_more}),
    ))
}

pub(crate) fn reply(kind: &str, payload: Value) -> Value {
    json!({"type":kind,"payload":payload})
}
fn rpc_error(id: &str, kind: &str, error: DispatchError) -> Value {
    reply(
        "rpc_error",
        json!({"requestId":id,"requestType":kind,"code":error.code,"error":error.message}),
    )
}

pub(crate) fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| DispatchError::invalid("Missing required string"))
}

pub(crate) fn now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .expect("current UTC timestamp formats")
}

fn safe_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 200
        || [".", ".."].contains(&id)
        || id.contains(['/', '\\', '\0'])
    {
        Err(DispatchError::invalid("Invalid resource ID"))
    } else {
        Ok(())
    }
}
