//! Validated session request boundary shared by local and future relay transports.
use std::{collections::BTreeMap, path::Path, sync::Arc};

use paseo_git::GitService;
use paseo_protocol::{ClientSessionMessage, DaemonSessionMessage};
use paseo_storage::{AgentRecord, CreationLease, Storage, StorageError, request_fingerprint};
use serde_json::{Value, json};
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use crate::{
    discovery_page::AGENT_HISTORY_REQUEST,
    hosts::HostStore,
    manager::{AgentManager, AgentPhase, NewAgent},
    persistent_directory::PersistentDirectory,
    provider_modes::{self, parse_permission_mode},
    provider_runs::{
        MAX_MESSAGE_TEXT_BYTES, ProviderLaunchConfig, ProviderRuns, SendOutcome, validate_images,
    },
    resource_locks::ResourceLocks,
    terminal_service::TerminalService,
    terminal_streams::TerminalStreams,
};

pub(crate) type Result<T> = std::result::Result<T, DispatchError>;

// One profile flag drives both the server_info offer and connection negotiation.
// Enable only once every owned subscription family is integrated.
pub(crate) const OWNED_SUBSCRIPTIONS: bool = true;

enum SendPath<'a> {
    Standalone,
    Direct(&'a crate::session_context::SessionContext),
    Link { producer: Option<&'a str> },
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct DispatchError {
    pub code: &'static str,
    pub message: std::borrow::Cow<'static, str>,
    pub(crate) startup: Option<Box<crate::provider_runs::startup::StartupDiagnostic>>,
}

impl DispatchError {
    pub(crate) fn invalid(message: &'static str) -> Self {
        Self {
            code: "INVALID_REQUEST",
            message: message.into(),
            startup: None,
        }
    }
    pub(crate) fn not_found(message: &'static str) -> Self {
        Self {
            code: "NOT_FOUND",
            message: message.into(),
            startup: None,
        }
    }
    pub(crate) fn conflict(message: &'static str) -> Self {
        Self {
            code: "CONFLICT",
            message: message.into(),
            startup: None,
        }
    }
    pub(crate) fn unsupported(message: &'static str) -> Self {
        Self {
            code: "UNSUPPORTED_REQUEST",
            message: message.into(),
            startup: None,
        }
    }
    pub(crate) fn internal(message: &'static str) -> Self {
        Self {
            code: "INTERNAL_ERROR",
            message: message.into(),
            startup: None,
        }
    }
    pub(crate) fn storage_failure(error: StorageError, fallback: &'static str) -> Self {
        if matches!(error, StorageError::Io(ref io) if matches!(io.raw_os_error(), Some(libc::ENFILE | libc::EMFILE)))
        {
            Self::coded(
                "LOCAL_RESOURCE_EXHAUSTED",
                "Local file descriptor resources exhausted during persistent storage operation",
            )
        } else {
            Self::internal(fallback)
        }
    }
    pub(crate) fn coded(
        code: &'static str,
        message: impl Into<std::borrow::Cow<'static, str>>,
    ) -> Self {
        Self {
            code,
            message: message.into(),
            startup: None,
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
            StorageError::TimelineSwitchPending | StorageError::TimelineRewindPending => {
                Self::conflict("Agent history operation is pending")
            }
            StorageError::TimelineRewindTarget | StorageError::TimelineRewindSegmentBoundary => {
                Self::conflict("Invalid timeline rewind target")
            }
            StorageError::Invalid(_) => Self::invalid("Invalid persisted resource"),
            // Never expose stored JSON, credentials, subprocess diagnostics or paths.
            error => Self::storage_failure(error, "Persistent storage operation failed"),
        }
    }
}

#[path = "attention_routes.rs"]
mod attention_routes;
#[path = "daemon_config.rs"]
mod daemon_config;
#[path = "folder_routes.rs"]
pub(crate) mod folder_routes;
#[path = "pairing_rpc.rs"]
pub(crate) mod pairing_rpc;
#[path = "project_folders.rs"]
mod project_folders;
#[path = "provider_children.rs"]
mod provider_children;
#[path = "schedule.rs"]
mod schedule;
#[cfg(test)]
#[path = "schedule_tests.rs"]
mod schedule_tests;
#[path = "workspace_labels.rs"]
mod workspace_labels;
#[path = "workspace_registry.rs"]
mod workspace_registry;
pub use workspace_registry::{DirectoryStorage, WorkspaceRegistry};

#[path = "send_ack.rs"]
pub(crate) mod send_ack;
use send_ack::SendAck;
#[path = "stop.rs"]
pub(crate) mod stop;

/// One instance per explicit daemon home. Clone the Arc, never reopen stores per request.
pub struct SessionDispatcher {
    directory: PersistentDirectory,
    labels: workspace_labels::Labels,
    git_execution: crate::git_execution::GitExecution,
    checkout_pipeline: crate::checkout_pipeline::CheckoutPipeline,
    hosts: Arc<HostStore>,
    manager: Arc<AgentManager>,
    timeline: Arc<crate::durable_timeline::DurableTimeline>,
    providers: ProviderRuns,
    provider_catalog: crate::provider_catalog::ProviderCatalog,
    terminals: Arc<TerminalService>,
    pub(crate) scripts: Arc<crate::workspace_scripts::Scripts>,
    agent_locks: Arc<ResourceLocks>,
    schedule_locks: ResourceLocks,
    server_id: String,
    started_at: String,
    pub(crate) connected_clients: Arc<crate::connected_clients::ConnectedClients>,
    workspace_history: crate::workspace_activity::History,
    password_store: std::sync::OnceLock<crate::daemon_password::DaemonPasswordStore>,
    control_log: std::sync::OnceLock<crate::lifecycle::log_worker::LogHandle>,
    pub(crate) startup_config: Value,
    daemon_config: tokio::sync::Mutex<daemon_config::DaemonConfig>,
    pub(crate) pairing_runtime:
        std::sync::OnceLock<Option<crate::dispatch::pairing_rpc::PairingRuntime>>,
}

fn is_storage_backed_rpc(kind: &str) -> bool {
    if kind == "open_project_request"
        || kind == "schedule/list"
        || schedule::is_history_request(kind)
    {
        return true;
    }
    kind.ends_with(".request")
        && (kind.starts_with("project.")
            || kind.starts_with("workspace.")
            || kind.starts_with("agent.")
            || kind.starts_with("checkout.")
            || kind.starts_with("terminal.")
            || kind.starts_with("hosts.")
            || kind == "daemon.auth.password.set.request")
        && kind != "agent.timeline.set_subscription.request"
}

impl SessionDispatcher {
    #[cfg(test)]
    pub(crate) fn provider_runs(&self) -> ProviderRuns {
        self.providers.clone()
    }

    pub async fn open(home: impl AsRef<Path>) -> Result<Arc<Self>> {
        Self::open_with_providers(home, ProviderLaunchConfig::default()).await
    }

    pub async fn open_with_providers(
        home: impl AsRef<Path>,
        config: ProviderLaunchConfig,
    ) -> Result<Arc<Self>> {
        Self::open_impl(home.as_ref(), config, false, None)
            .await
            .map(|(dispatcher, _)| dispatcher)
    }

    pub(crate) fn set_provider_log(&self, log: crate::lifecycle::log_worker::LogHandle) {
        let _ = self.providers.inner_log(log);
    }

    pub(crate) fn set_runtime_metrics(
        &self,
        metrics: Arc<crate::lifecycle::metrics::RuntimeMetrics>,
    ) {
        self.timeline.set_metrics(metrics.clone());
        let _ = self.providers.set_metrics(metrics);
    }

    #[cfg(test)]
    pub(crate) async fn open_managed(
        home: &Path,
        config: ProviderLaunchConfig,
    ) -> Result<(Arc<Self>, u64)> {
        Self::open_impl(home, config, true, None).await
    }

    /// Only the foreground owner may recover and publish a new execution.
    pub(crate) async fn open_managed_with_log(
        home: &Path,
        config: ProviderLaunchConfig,
        log: crate::lifecycle::log_worker::LogHandle,
    ) -> Result<(Arc<Self>, u64)> {
        Self::open_impl(home, config, true, Some(log)).await
    }

    #[cfg(test)]
    pub(crate) async fn open_with_providers_and_log(
        home: impl AsRef<Path>,
        config: ProviderLaunchConfig,
        log: crate::lifecycle::log_worker::LogHandle,
    ) -> Result<Arc<Self>> {
        Self::open_impl(home.as_ref(), config, false, Some(log))
            .await
            .map(|(dispatcher, _)| dispatcher)
    }

    async fn open_impl(
        home: &Path,
        config: ProviderLaunchConfig,
        managed: bool,
        failure_log: Option<crate::lifecycle::log_worker::LogHandle>,
    ) -> Result<(Arc<Self>, u64)> {
        let labels = workspace_labels::Labels::open(home).await?;
        let storage = Storage::open(home).await?;
        let (owner, recovered) = if managed {
            let (owner, count) = crate::lifecycle::execution::begin(&storage).await?;
            (Some(owner), count)
        } else {
            (None, 0)
        };
        // GitService::default probes the executable synchronously.
        let git = tokio::task::spawn_blocking(GitService::default)
            .await
            .map_err(|_| DispatchError::internal("Git service initialization failed"))?;
        let server_id = storage.home.get_or_create_server_id().await?;
        let startup_config = storage
            .home
            .read_config()
            .await?
            .unwrap_or_else(|| json!({}));
        let daemon_config = daemon_config::DaemonConfig::new(&startup_config, storage.home.path())?;
        let manager = Arc::new(AgentManager::default());
        let timeline = Arc::new(
            crate::durable_timeline::DurableTimeline::with_owner_and_log(
                storage.clone(),
                manager.clone(),
                owner.clone(),
                failure_log,
            ),
        );
        for record in storage.agents.list_all() {
            // Restore committed target config before exposing snapshots or
            // starting any Provider. No first prompt is replayed during repair.
            let control = storage.timelines.control(&record.id).await?;
            let record = if control.provider_switch.is_some() {
                timeline.reconcile_provider_switch(&record.id).await?;
                storage
                    .agents
                    .get(&record.id)
                    .ok_or_else(|| DispatchError::not_found("Agent not found"))?
            } else {
                record
            };
            let record = if control.claude_rewind_redo.is_some() {
                timeline.reconcile_claude_rewind(&record.id).await?;
                storage
                    .agents
                    .get(&record.id)
                    .ok_or_else(|| DispatchError::not_found("Agent not found"))?
            } else {
                record
            };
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
        let supervisor = config
            .supervisor_binary
            .clone()
            .zip(owner.as_ref())
            .map(|(binary, owner)| crate::lifecycle::supervisor::launcher(binary, home, owner));
        let agent_locks = Arc::new(ResourceLocks::default());
        let providers = ProviderRuns::new(
            storage.clone(),
            timeline.clone(),
            agent_locks.clone(),
            config,
            supervisor,
        )?;
        let (catalog_config, process_budget, startup_budget, catalog_supervisor) =
            providers.catalog_launch();
        let provider_catalog = crate::provider_catalog::ProviderCatalog::new(
            storage.home.path(),
            catalog_config,
            process_budget,
            startup_budget,
            catalog_supervisor,
        )
        .await?;
        let terminals = TerminalService::new(storage.home.path());
        let scripts =
            crate::workspace_scripts::Scripts::load(storage.home.path(), terminals.clone()).await?;
        let git_execution = crate::git_execution::GitExecution::new(git.clone());
        let directory = PersistentDirectory::new(storage.clone(), git);
        let checkout_pipeline = crate::checkout_pipeline::CheckoutPipeline::new(
            git_execution.clone(),
            directory.storage.workspaces.clone(),
        );
        let hosts = HostStore::open(storage.home.path().to_path_buf(), server_id.clone()).await?;
        let started_at = now();
        let connected_clients = Arc::new(crate::connected_clients::ConnectedClients::default());
        connected_clients.start_reaper();
        Ok((
            Arc::new(Self {
                git_execution,
                checkout_pipeline,
                hosts,
                directory,
                labels,
                terminals,
                scripts,
                manager,
                timeline,
                providers,
                provider_catalog,
                agent_locks,
                schedule_locks: ResourceLocks::default(),
                server_id,
                started_at,
                connected_clients,
                workspace_history: crate::workspace_activity::History::new(16),
                password_store: std::sync::OnceLock::new(),
                control_log: std::sync::OnceLock::new(),
                startup_config,
                daemon_config: tokio::sync::Mutex::new(daemon_config),
                pairing_runtime: std::sync::OnceLock::new(),
            }),
            recovered,
        ))
    }

    pub(crate) fn bind_password_store(
        &self,
        store: crate::daemon_password::DaemonPasswordStore,
    ) -> std::io::Result<()> {
        if !store.bind_sessions(&self.connected_clients) {
            return Err(std::io::Error::other(
                "Password state already belongs to another session registry",
            ));
        }
        if self.password_store.set(store.clone()).is_err()
            && !self
                .password_store
                .get()
                .is_some_and(|bound| bound.same_store(&store))
        {
            return Err(std::io::Error::other(
                "Session registry already has another password state",
            ));
        }
        Ok(())
    }

    fn password_status(&self) -> crate::daemon_password::PasswordStatus {
        self.password_store.get().map_or(
            crate::daemon_password::PasswordStatus {
                configured: false,
                managed_by_env: false,
            },
            |store| store.status(),
        )
    }

    pub async fn shutdown(&self) {
        self.hosts.shutdown().await;
        self.checkout_pipeline.shutdown();
        tokio::join!(
            self.provider_catalog.shutdown(),
            self.providers.shutdown(),
            self.terminals.shutdown(),
            self.scripts.shutdown(),
            self.git_execution.shutdown()
        );
    }

    pub fn storage(&self) -> &DirectoryStorage {
        &self.directory.storage
    }

    pub(crate) async fn ensure_workspace_for_cwd(&self, cwd: &Path) -> Result<Value> {
        let workspace = self.directory.ensure_workspace_for_cwd(cwd, None).await?;
        self.terminals.notify_changed();
        Ok(workspace)
    }

    /// Return permission requests currently waiting on provider-owned agents.
    /// This does not expose provider process details or credential material.
    pub async fn pending_permissions(&self) -> Value {
        let mut pending = Vec::new();
        for record in self.storage().agents.list_all() {
            if record.extra.get("internal") == Some(&Value::Bool(true)) {
                continue;
            }
            let requests = self.providers.pending_permissions(&record.id).await;
            if requests.is_empty() {
                continue;
            }
            let Ok(status) = self.agent_status(&record).await else {
                continue;
            };
            for request in requests {
                pending.push(json!({"agentId":record.id,"status":status,"request":request}));
            }
        }
        json!({"permissions":pending})
    }

    pub fn manager(&self) -> &Arc<AgentManager> {
        &self.manager
    }

    #[cfg(test)]
    pub(crate) fn timeline_for_test(&self) -> Arc<crate::durable_timeline::DurableTimeline> {
        self.timeline.clone()
    }

    /// Compatibility entry point for local-only callers.
    pub fn initial_state(&self) -> Value {
        self.initial_state_with_relay(false)
    }

    /// The client uses this capability to reject a legacy downgrade when the
    /// configured daemon policy requires protected relay endpoint security.
    pub fn initial_state_with_relay(&self, relay_protected_security: bool) -> Value {
        let password = self.password_status();
        let mut info = json!({"type":"status", "payload": {
            "status":"server_info", "protocolVersion":1, "serverId":self.server_id,
            "version":env!("CARGO_PKG_VERSION"),
            "passwordConfigured":password.configured, "passwordManagedByEnv":password.managed_by_env,
            "permissions":["daemon.read","daemon.manage","workspace.read","workspace.write","workspace.manage"],
            "features": {"providerSwitching":true, "daemonPasswordManagement":self.password_store.get().is_some_and(|store| store.persistent()), "agentMessageQueue":true, "nonAgentMessageQueue":true, "connectedClients":true, "workspaceArchiveList":true, "archivedAgentsFilter":true, "ownedSubscriptions":OWNED_SUBSCRIPTIONS, "relayProtectedSecurity":relay_protected_security, "directorySync":false, "terminalCollection":true, "workspaceTerminals":true, "terminal-restore-modes":true, "terminal-size-ownership":true, "creationLifecycle":true, "workspaceMultiplicity":true,
                "binaryChunkingV1":true, "frameCodecs":[paseo_protocol::frame_transport::DEFLATE_RAW],
                "providersSnapshot":true, "providersSnapshotCwd":true,
                "workspaceLabels":true, "daemonStatusRpc":true, "backgroundWorkspaces":true, "backgroundAgents":true,
                "projectAdd":true, "projectList":true, "projectRemove":true, "stableProjectIdentity":true,
                "selectiveAgentTimeline":true,"timelineFreshnessCheck":true,"wholeTurnTimeline":true}
        }});
        info["payload"]["features"]["daemonConfigReload"] = json!(true);
        info["payload"]["features"]["workspacePinning"] = json!(true);
        info["payload"]["features"]["workspaceRecovery"] = json!(true);
        info["payload"]["features"]["connectedHosts"] = json!(true);
        info["payload"]["features"]["hostMultiplexing"] = json!(true);
        info["payload"]["features"]["agentMessageProvenance"] = json!(true);
        info["payload"]["features"]["agentMessageBatching"] = json!(true);
        info["payload"]["features"]["agentActiveTurnBehaviors"] = json!(true);
        info["payload"]["features"]["agentHistorySearch"] = json!(true);
        info
    }

    pub(crate) fn child_events(&self) -> tokio::sync::broadcast::Receiver<Arc<Value>> {
        self.timeline.child_events()
    }

    pub(crate) async fn directory_rows(
        &self,
        request: &Value,
    ) -> Result<(Vec<crate::discovery_page::Candidate>, Vec<Value>)> {
        if request["type"] == "fetch_workspaces_request" {
            self.workspace_rows(request).await
        } else {
            Ok((self.agent_rows(request).await?, vec![]))
        }
    }

    /// Both ingress and egress pass the same schemas as the official Node client.
    /// Unsupported requests fail explicitly and do not perform a partial side effect.
    /// Successful one-way requests have no response and return JSON null.
    pub async fn dispatch(&self, request: Value) -> Value {
        self.dispatch_inner(request, None, None)
            .await
            .unwrap_or(Value::Null)
    }

    pub(crate) fn attach_checkout(
        &self,
        context: &crate::session_context::SessionContext,
        legacy: bool,
    ) {
        context.checkout_events.start_directory(
            self.storage().projects.subscribe_commits(),
            self.provider_catalog.subscribe(),
            self.timeline.permission_events(),
            context.outbound.clone(),
            context.stopping.clone(),
        );
        if legacy {
            self.provider_catalog
                .attach(context.outbound.clone(), context.stopping.clone());
        }
        context.checkout_events.start(
            self.checkout_pipeline.clone(),
            context.outbound.clone(),
            context.stopping.clone(),
            legacy,
        );
        context.checkout_events.start_children(
            self.timeline.child_events(),
            context.outbound.clone(),
            context.stopping.clone(),
            crate::checkout_events::ChildCapabilities {
                provider_subagents: context.provider_subagents.get() == Some(&true),
                projected: context.projected_subagent_timeline.get() == Some(&true),
                notifications: context.timeline_notifications.get() == Some(&true),
                switches: context.timeline_provider_switches.get() == Some(&true),
            },
        );
    }

    // Check attribution before normalizing optional fields. A link can only
    // vouch for agents on its producer, never for local agents on this host.
    fn check_sender(&self, request: &Value, path: SendPath<'_>) -> Result<()> {
        use paseo_protocol::host_operator::MessageOrigin;
        if request["type"] != "send_agent_message_request" {
            return Ok(());
        }
        let MessageOrigin::Agent { id, server } =
            MessageOrigin::parse(request).map_err(DispatchError::invalid)?
        else {
            return Ok(());
        };
        let allowed = match path {
            // The embedded API has no host link. Preserve its local sender
            // contract but never let it vouch for a remote producer.
            SendPath::Standalone if server.is_none() => return Ok(()),
            SendPath::Standalone => false,
            SendPath::Direct(session) => {
                crate::hosts::authenticated_owner(session)
                    && server.is_none()
                    && self
                        .storage()
                        .agents
                        .get(id)
                        .is_some_and(|r| r.archived_at.is_none())
            }
            SendPath::Link { producer } => {
                server.is_some_and(|s| s != self.server_id && Some(s) == producer)
            }
        };
        if !allowed {
            return Err(DispatchError::coded(
                "permission_denied",
                "Agent sender does not belong to this connection",
            ));
        }
        Ok(())
    }

    pub(crate) async fn host_agent_request(
        &self,
        request: &Value,
        producer: Option<&str>,
        active_turn_behaviors: bool,
    ) -> Result<Value> {
        self.check_sender(request, SendPath::Link { producer })?;
        let parsed = serde_json::from_value::<ClientSessionMessage>(request.clone())
            .map_err(|_| DispatchError::invalid("Invalid session request"))?;
        let request = serde_json::to_value(parsed).expect("protocol model serializes");
        let response = self.route(&request, active_turn_behaviors, None).await?;
        let response = serde_json::from_value::<DaemonSessionMessage>(response)
            .map_err(|_| DispatchError::internal("Invalid daemon response"))?;
        Ok(serde_json::to_value(response).expect("protocol model serializes"))
    }

    pub(crate) async fn dispatch_session(
        self: &Arc<Self>,
        request: Value,
        context: &Arc<crate::session_context::SessionContext>,
    ) -> Option<Value> {
        if request["type"].as_str().is_some_and(is_storage_backed_rpc) {
            // Count storage-backed logical RPCs, not filesystem syscalls; storage
            // may satisfy a request from an in-memory index. Pure subscriptions,
            // status probes and other control-only RPCs are deliberately excluded.
            self.providers.record_storage_operation();
        }
        self.dispatch_inner(request, Some(context), Some(self.clone()))
            .await
    }

    async fn dispatch_inner(
        &self,
        request: Value,
        context: Option<&Arc<crate::session_context::SessionContext>>,
        dispatcher: Option<Arc<Self>>,
    ) -> Option<Value> {
        if context.is_some_and(|context| {
            context
                .revoked
                .get()
                .is_some_and(|signal| signal.borrow().is_some())
        }) {
            return None;
        }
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
        // Explorer uses the opt-in file protocol, not the core session enums.
        if matches!(
            request_type.as_str(),
            "fs.file.subscribe.request" | "fs.file.unsubscribe.request"
        ) {
            return crate::file_observation::route(self.storage().home.path(), context, request)
                .await
                .err()
                .map(|error| rpc_error(&request_id, &request_type, error));
        }
        if request_type == "file_explorer_request" {
            let result = folder_routes::route(
                self.storage().home.path(),
                context.map(Arc::as_ref),
                request,
            )
            .await;
            return Some(
                result.unwrap_or_else(|error| rpc_error(&request_id, &request_type, error)),
            );
        }
        let path = if let Some(session) = context {
            if let Err(error) = crate::hosts::require_owner(session, &request_type) {
                return Some(rpc_error(&request_id, &request_type, error));
            }
            SendPath::Direct(session)
        } else {
            SendPath::Standalone
        };
        if let Err(error) = self.check_sender(&request, path) {
            return Some(rpc_error(&request_id, &request_type, error));
        }
        // The generated core session enums include only schedule/list.
        if schedule::is_history_request(&request_type) {
            let result = schedule::history(self, request).await;
            return Some(
                result.unwrap_or_else(|error| rpc_error(&request_id, &request_type, error)),
            );
        }
        let untracked_attention =
            request_type == "clear_agent_attention" && request.get("requestId").is_none();
        if crate::workspace_scripts::invalid_fields(&request_type, &request) {
            return Some(rpc_error(
                &request_id,
                &request_type,
                DispatchError::invalid("Invalid workspace script request"),
            ));
        }
        // Read transport timing before normalization strips extensions. It must
        // never participate in the durable message fingerprint.
        let send_ack = context.and_then(|_| SendAck::new(&request));
        let parsed = serde_json::from_value::<ClientSessionMessage>(request);
        let result = match parsed {
            // Voice abort is a one-way signal. With no voice request in flight,
            // even a repeated abort is silent and must not cancel an agent run.
            Ok(ClientSessionMessage::AbortRequest(_)) => return None,
            Ok(parsed) => match serde_json::to_value(parsed) {
                Ok(mut request) => {
                    if request["type"] == "client_heartbeat" && context.is_some() {
                        // Presence hints are one-way and do not carry a requestId.
                        return None;
                    }
                    if request["type"] == "fetch_agent_timeline_request"
                        && let Some(context) = context
                        && let Some(cursor) = request.get_mut("cursor")
                    {
                        context.normalize_timeline_cursor(cursor);
                    }
                    if is_directory_subscription(&request)
                        && let Some(context) = context
                    {
                        return match context
                            .subscribe_directory(
                                dispatcher.clone().expect("live dispatcher"),
                                &request,
                            )
                            .await
                        {
                            Ok(()) => None,
                            Err(error) => Some(rpc_error(&request_id, &request_type, error)),
                        };
                    }
                    if context.is_some_and(|context| context.owned)
                        && matches!(
                            request["type"].as_str(),
                            Some(
                                "unsubscribe_terminal_request"
                                    | "unsubscribe_terminals_request"
                                    | "unsubscribe_checkout_diff_request"
                            )
                        )
                    {
                        Err(DispatchError::invalid(
                            "Release subscriptions using the server-assigned subscription ID",
                        ))
                    } else if crate::workspace_scripts::is_request(&request_type) {
                        self.scripts
                            .route(&self.directory, context.map(Arc::as_ref), &request)
                            .await
                    } else if request["type"] == "daemon.auth.password.set.request" {
                        crate::password_management::set(
                            self.password_store.get(),
                            context.map(Arc::as_ref),
                            &request,
                        )
                        .await
                    } else if request["type"] == "agent.queue.sync.request"
                        && let Some(context) = context
                    {
                        let id = request["args"]["agentId"]
                            .as_str()
                            .expect("validated queue args");
                        let _guard = self.agent_locks.lock(id.to_owned()).await;
                        match context
                            .queues
                            .sync(
                                &self.providers,
                                &context.outbound,
                                &context.stopping,
                                &request,
                            )
                            .await
                        {
                            Ok(()) => return None,
                            Err(error) => Ok(reply(
                                "agent.queue.sync.response",
                                json!({"requestId":request["requestId"],"error":error.message}),
                            )),
                        }
                    } else if (request_type.starts_with("hosts.link.")
                        || request_type.starts_with("hosts.route."))
                        && let Some(context) = context
                    {
                        match self
                            .hosts
                            .channel_request(
                                context,
                                dispatcher.as_ref().expect("live dispatcher"),
                                &request,
                            )
                            .await
                        {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if request["type"] == "hosts.list.request"
                        && request["observe"] == true
                        && let Some(context) = context
                    {
                        match self.hosts.observe(context, &request).await {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if request["type"] == "daemon.clients.list.request"
                        && let Some(context) = context
                    {
                        match context.clients.list(
                            self.connected_clients.clone(),
                            context.client_id.get().map(String::as_str).unwrap_or(""),
                            &context.outbound,
                            &context.stopping,
                            &request,
                        ) {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if request["type"] == "subscription.release.request"
                        && let Some(context) = context
                    {
                        if self.hosts.release(context, &request).await {
                            return None;
                        }
                        match context.release(&request).and_then(|released| {
                            if released {
                                Ok(true)
                            } else {
                                context.clients.release(
                                    &context.outbound,
                                    &context.stopping,
                                    &request,
                                )
                            }
                        }) {
                            Ok(true) => return None,
                            Err(error) => Err(error),
                            Ok(false) => match context.queues.release(
                                &context.outbound,
                                &context.stopping,
                                &request,
                            ) {
                                Ok(true) => return None,
                                Err(error) => Err(error),
                                Ok(false) => match context.checkout_events.control(
                                    &self.checkout_pipeline,
                                    &context.outbound,
                                    &context.stopping,
                                    &request,
                                ) {
                                    Ok(()) => return None,
                                    Err(error) => Err(error),
                                },
                            },
                        }
                    } else if matches!(
                        request["type"].as_str(),
                        Some("session.events.set_subscription.request")
                    ) && let Some(context) = context
                    {
                        if request["events"].as_array().is_some_and(|events| {
                            events
                                .iter()
                                .any(|event| event == "status.daemon_config_changed")
                        }) {
                            self.daemon_config.lock().await.observe(context);
                        }
                        match context.checkout_events.control(
                            &self.checkout_pipeline,
                            &context.outbound,
                            &context.stopping,
                            &request,
                        ) {
                            Ok(()) => return None,
                            Err(error) => Err(error),
                        }
                    } else if request["type"] == "creation.subscribe.request"
                        && let Some(context) = context
                    {
                        match context
                            .subscribe_creation(self.storage().creations.clone(), &request)
                            .await
                        {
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
                    } else if crate::provider_catalog::is_request(&request_type)
                        && let Some(context) = context
                    {
                        // A disconnected catalog reader must not hold session drain
                        // ahead of catalog.shutdown. Only this waiter is cancelled;
                        // the bounded Singleflight loader remains cache-owned.
                        let mut stopping = context.stopping.subscribe();
                        if *stopping.borrow() {
                            return None;
                        }
                        tokio::select! {
                            biased;
                            _ = stopping.changed() => return None,
                            result = self.provider_catalog.route(&request) => result,
                        }
                    } else if matches!(
                        request_type.as_str(),
                        "directory_suggestions_request" | "project.create_directory.request"
                    ) {
                        project_folders::route(self, context.map(Arc::as_ref), &request).await
                    } else if let Some((ack, session)) = send_ack.zip(context) {
                        self.send_with_deadline(&request, session, ack).await?
                    } else {
                        self.route(&request, true, context.map(Arc::as_ref)).await
                    }
                }
                Err(_) => Err(DispatchError::invalid("Invalid session request")),
            },
            Err(_) => Err(DispatchError::invalid("Invalid session request")),
        };
        let mut response = match result {
            Ok(response) => response,
            Err(error) => rpc_error(&request_id, &request_type, error),
        };
        if untracked_attention && response["type"] != "rpc_error" {
            return None;
        }
        if let Some(context) = context {
            context.filter_timeline_page(&mut response);
            context.filter_workspace_status(&mut response);
        }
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
                    .subscribe(
                        self.terminals.clone(),
                        self.storage().workspaces.clone(),
                        request,
                    )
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

    pub(crate) async fn terminal_for_input(
        &self,
        id: &str,
    ) -> Result<Arc<crate::terminal_service::TerminalRecord>> {
        self.terminals.get(id).await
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
        crate::terminal_collections::list(&self.terminals, &self.storage().snapshot(), request)
            .await
    }

    async fn fetch_agent(&self, request: &Value) -> Result<Value> {
        use paseo_protocol::host_operator::{agent_query, is_full_agent_id};
        let id = agent_query(text(request, "agentId")?);
        if id.is_empty() {
            return Err(DispatchError::invalid("Agent identifier cannot be empty"));
        }
        let agents = &self.storage().agents;
        let mut record = agents.get(id);
        let mut error = Value::Null;
        // Resolve on the destination only. The official host operation fetches
        // first, then addresses the write by the returned exact ID. Prefixes
        // take precedence over titles, even when the prefix is ambiguous.
        if record.is_none() && !is_full_agent_id(id) {
            let all = agents.list_all();
            let visible = all
                .iter()
                .filter(|agent| agent.extra.get("internal").and_then(Value::as_bool) != Some(true));
            let mut prefixes = visible.clone().filter(|agent| agent.id.starts_with(id));
            let mut titles = visible
                .filter(|agent| agent.extra.get("title").and_then(Value::as_str) == Some(id));
            let candidate = if let Some(first) = prefixes.next() {
                if prefixes.next().is_some() {
                    error = json!("Ambiguous agent ID prefix");
                }
                Some(first)
            } else {
                let first = titles.next();
                if titles.next().is_some() {
                    error = json!("Ambiguous agent title");
                }
                first
            };
            // A custom ID counts towards ambiguity but must be read exactly.
            if error.is_null() {
                record = candidate
                    .filter(|agent| is_full_agent_id(&agent.id))
                    .cloned();
            }
        }
        let (agent, project) = if let Some(record) = record {
            (
                self.agent_snapshot(&record).await?,
                self.directory.placement_for_agent(&record),
            )
        } else {
            // Node represents a missing agent as null without an error.
            (Value::Null, Value::Null)
        };
        Ok(reply(
            "fetch_agent_response",
            json!({"requestId":request["requestId"],"agent":agent,"project":project,"error":error}),
        ))
    }

    async fn send_message(
        &self,
        request: &Value,
        active_turn_behaviors: bool,
        ack: Option<&SendAck>,
    ) -> Result<Value> {
        let id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        SendAck::before(ack, send_ack::Phase::Waiting("agent_lock"))?;
        let result = self
            .providers
            .send_request(agent_id, request, active_turn_behaviors, ack)
            .await;
        // Ordinary starts retain the legacy receipt, including its omitted message ID.
        let payload = match result {
            Ok((SendOutcome::Started { behavior }, _)) => {
                let mut p = json!({"requestId":id,"agentId":agent_id,"accepted":true,"error":null});
                if let Some(b) = behavior {
                    p["activeTurnBehavior"] = json!(b);
                }
                p
            }
            Ok((SendOutcome::Queued { behavior }, key)) => json!({
                "requestId": id,
                "agentId": agent_id,
                "accepted": true,
                "messageId": key,
                "deliveryStatus": "queued",
                "activeTurnBehavior": behavior,
                "error": null,
            }),
            Ok((SendOutcome::Replayed, key)) => json!({
                "requestId": id,
                "agentId": agent_id,
                "accepted": true,
                "messageId": key,
                "guidance": "Message was already admitted; inspect the timeline for its execution outcome",
                "error": null,
            }),
            Err(error) if error.code == "SEND_ADMISSION_TIMEOUT" => return Err(error),
            Err(error) => json!({
                "requestId": id,
                "agentId": agent_id,
                "accepted": false,
                "error": error.message,
            }),
        };
        Ok(reply("send_agent_message_response", payload))
    }

    async fn route(
        &self,
        request: &Value,
        active_turn_behaviors: bool,
        context: Option<&crate::session_context::SessionContext>,
    ) -> Result<Value> {
        let id = text(request, "requestId").unwrap_or("untracked");
        let kind = text(request, "type")?;
        match kind {
            kind if crate::provider_catalog::is_request(kind) => {
                self.provider_catalog.route(request).await
            }
            "ping" => {
                let timestamp = time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000;
                let mut payload = json!({"requestId":id,"serverReceivedAt":timestamp as i64,"serverSentAt":timestamp as i64});
                if let Some(value) = request.get("clientSentAt") {
                    payload["clientSentAt"] = value.clone();
                }
                Ok(reply("pong", payload))
            }
            "get_daemon_config_request" => Ok(self.daemon_config.lock().await.read(id)),
            "set_daemon_config_request" => self.set_daemon_config(id, &request["config"]).await,
            // Return empty views for unsupported project and provider features.
            "read_project_config_request" => Ok(reply(
                "read_project_config_response",
                json!({
                    "requestId":id,"repoRoot":request["repoRoot"],"ok":true,"config":null,"revision":null
                }),
            )),
            "project_icon_request" => Ok(reply(
                "project_icon_response",
                json!({
                    "requestId":id,"cwd":request["cwd"],"icon":null,"error":null
                }),
            )),
            "checkout_pr_status_request" => Ok(reply(
                "checkout_pr_status_response",
                json!({
                    "requestId":id,"cwd":request["cwd"],"status":null,"githubFeaturesEnabled":false,"error":null
                }),
            )),
            "list_commands_request" => Ok(reply(
                "list_commands_response",
                json!({
                    "requestId":id,"agentId":request["agentId"],"commands":[],"error":null
                }),
            )),
            "schedule/list" => schedule::list(self.storage().home.path(), id).await,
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
            "workspace.label.list.request" => Ok(self.labels.list(request)),
            "workspace.label.assignment.set.request"
            | "workspace.label.update.request"
            | "workspace.label.delete.request"
            | "workspace.label.delete.inspect.request" => {
                self.labels.route(&self.storage().workspaces, request).await
            }
            "open_project_request" => {
                let payload = match self.directory.open_project(text(request, "cwd")?).await {
                    Ok(workspace) => json!({"requestId":id,"workspace":workspace,"error":null}),
                    Err(error) => {
                        let mut payload =
                            json!({"requestId":id,"workspace":null,"error":error.message});
                        if error.code == "directory_not_found" {
                            payload["errorCode"] = json!(error.code);
                        }
                        payload
                    }
                };
                Ok(reply("open_project_response", payload))
            }
            "project.add.request" => {
                let cwd = project_folders::expand_home(text(request, "cwd")?);
                let result = self.directory.add_project(&cwd).await;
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
                let (workspace, creation, agent) = self.create_workspace(request).await?;
                let mut payload = json!({"requestId":id,"workspace":workspace,"setupTerminalId":null,"error":null});
                if let Some(agent) = agent {
                    payload["agent"] = agent;
                }
                if let Some(creation) = creation {
                    payload["creation"] = creation;
                }
                Ok(reply("workspace.create.response", payload))
            }
            "fetch_workspaces_request" | "fetch_agents_request" | AGENT_HISTORY_REQUEST => {
                let (rows, empty) = self.directory_rows(request).await?;
                Self::directory_page(request, rows, empty)
            }
            "fetch_workspace_request" => {
                let workspace_id = text(request, "workspaceId")?.trim();
                let workspace = self
                    .storage()
                    .workspaces
                    .get(workspace_id)
                    .filter(|ws| ws["archivedAt"].is_null())
                    .filter(|ws| {
                        self.directory
                            .project(ws["projectId"].as_str().unwrap_or(""))
                            .is_ok()
                    })
                    .map(|ws| self.directory.workspace_descriptor(&ws))
                    .transpose()?;
                let workspace = if let Some(mut descriptor) = workspace {
                    let activity = self.workspace_activity().await?;
                    let ws = self
                        .storage()
                        .workspaces
                        .get(workspace_id)
                        .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
                    activity
                        .apply(&ws, &mut descriptor, &self.workspace_history, &now())
                        .await;
                    Some(descriptor)
                } else {
                    None
                };
                Ok(reply(
                    "fetch_workspace_response",
                    json!({"requestId":id,"workspace":workspace,
                    "error":if workspace_id.is_empty() { json!("workspaceId is required") } else { Value::Null }}),
                ))
            }
            "workspace.recovery.inspect.request" | "workspace.recovery.restore.request" => {
                let ws_id = text(request, "workspaceId")?;
                let restore = request["type"] == "workspace.recovery.restore.request";
                let state = self.directory.recovery(ws_id, restore).await?;
                if !restore {
                    return Ok(reply(
                        "workspace.recovery.inspect.response",
                        json!({"requestId":id,"state":state}),
                    ));
                }
                let accepted = state["kind"] == "recoverable";
                if accepted {
                    self.terminals.notify_changed();
                }
                Ok(reply(
                    "workspace.recovery.restore.response",
                    json!({
                        "requestId":id,"workspaceId":ws_id,"accepted":accepted,"error":state["message"]
                    }),
                ))
            }
            "workspace.archive.list.request" => {
                let mut payload =
                    crate::directory_v021::list_archived(&self.storage().snapshot(), request);
                payload["requestId"] = json!(id);
                Ok(reply("workspace.archive.list.response", payload))
            }
            "project.rename.request" => {
                let project_id = text(request, "projectId")?;
                let custom_name = match request.get("customName") {
                    Some(Value::Null) => None,
                    Some(Value::String(s)) => {
                        Some(crate::discovery_query::trim(s)).filter(|s| !s.is_empty())
                    }
                    _ => return Err(DispatchError::invalid("Expected project name or null")),
                };
                let outcome: Result<()> = async {
                    let (_guard, _) = self.directory.lock_project(project_id).await?;
                    let next = json!(custom_name);
                    self.storage()
                        .projects
                        .update(project_id, move |project| {
                            project["customName"] = next;
                            project["updatedAt"] = json!(now());
                            Ok(())
                        })
                        .await?
                        .ok_or_else(|| DispatchError::not_found("Project not found"))?;
                    Ok(())
                }
                .await;
                Ok(reply(
                    "project.rename.response",
                    json!({
                        "requestId":id,"projectId":project_id,"accepted":outcome.is_ok(),
                        "customName":if outcome.is_ok(){custom_name}else{None},
                        "error":outcome.err().map(|e|e.message)
                    }),
                ))
            }
            "workspace.pin.set.request" => {
                let ws_id = text(request, "workspaceId")?;
                let pin = request["pinned"]
                    .as_bool()
                    .ok_or_else(|| DispatchError::invalid("Expected pinned boolean"))?;
                let outcome: Result<Option<String>> = async {
                    let (_guard, _) = self.directory.lock_workspace(ws_id).await?;
                    let timestamp =
                        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
                    let pinned_at = pin.then(|| timestamp.clone());
                    let next = json!(pinned_at);
                    self.storage()
                        .workspaces
                        .update(ws_id, move |ws| {
                            ws["pinnedAt"] = next;
                            ws["updatedAt"] = json!(timestamp);
                            Ok(())
                        })
                        .await?
                        .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
                    Ok(pinned_at)
                }
                .await;
                Ok(reply(
                    "workspace.pin.set.response",
                    json!({
                        "requestId":id,"workspaceId":ws_id,"accepted":outcome.is_ok(),
                        "pinnedAt":outcome.as_ref().ok().and_then(|v|v.as_deref()),
                        "error":outcome.as_ref().err().map(|e|&e.message)
                    }),
                ))
            }
            "workspace.title.set.request" => {
                let ws_id = text(request, "workspaceId")?;
                let outcome: Result<_> = async {
                    let _rename = self.directory.lock_workspace_title(ws_id).await;
                    let (project_guard, _) = self.directory.lock_workspace(ws_id).await?;
                    let title = request["title"]
                        .as_str()
                        .map(crate::discovery_query::trim)
                        .filter(|s| !s.is_empty());
                    let next = json!(title);
                    self.storage()
                        .workspaces
                        .update(ws_id, move |ws| {
                            ws["title"] = next;
                            ws["updatedAt"] = json!(
                                chrono::Utc::now()
                                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
                            );
                            Ok(())
                        })
                        .await?
                        .ok_or_else(|| DispatchError::not_found("Workspace not found"))?;
                    // Observers read the latest snapshot. Only another rename
                    // of this workspace needs to wait for the update to be queued.
                    let sequence = self.storage().workspaces.commit_sequence();
                    drop(project_guard);
                    if let Some(context) = context {
                        context.wait_for_workspace_updates(sequence).await;
                    }
                    Ok(title)
                }
                .await;
                Ok(reply(
                    "workspace.title.set.response",
                    json!({
                        "requestId":id,"workspaceId":ws_id,"accepted":outcome.is_ok(),
                        "title":outcome.as_ref().ok().copied().flatten(),
                        "error":outcome.as_ref().err().map(|e| &e.message)
                    }),
                ))
            }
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
            "creation.subscribe.request" => {
                let snapshot = self
                    .storage()
                    .creations
                    .read(text(request, "kind")?, text(request, "idempotencyKey")?)
                    .await?
                    .map(|record| record.snapshot);
                Ok(reply(
                    "creation.subscribe.response",
                    json!({"requestId":id,"snapshot":snapshot,"error":null}),
                ))
            }
            "create_agent_request" => {
                let (agent, _) = self.create_agent(request).await?;
                Ok(reply(
                    "status",
                    json!({"status":"agent_created","requestId":id,"agentId":agent["id"],"agent":agent}),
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
            "fetch_agent_request" => self.fetch_agent(request).await,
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
            "checkout.rename_branch.request"
            | "checkout.refresh.request"
            | "stash_save_request"
            | "stash_pop_request"
            | "checkout_commit_request"
            | "checkout_switch_branch_request"
            | "checkout_merge_from_base_request" => {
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
            "paseo_worktree_list_request" => {
                crate::git_routes::managed_worktrees(
                    &self.git_execution,
                    self.storage().home.path(),
                    request,
                )
                .await
            }
            "checkout.worktrees.list.request"
            | "stash_list_request"
            | "branch_suggestions_request"
            | "checkout.diff.get.request"
            | "subscribe_checkout_diff_request"
            | "checkout.commits.list.request"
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
            "agent.provider_subagents.list.request" => self.list_provider_children(request).await,
            "agent.provider_subagents.timeline.get.request" => {
                self.fetch_provider_child(request).await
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
            "agent.queue.sync.request" => {
                let agent_id = text(&request["args"], "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                let mut payload = match self.providers.sync_queue(request).await {
                    Ok(payload) => payload,
                    Err(error) => json!({"error":error.message}),
                };
                payload["requestId"] = json!(id);
                Ok(reply("agent.queue.sync.response", payload))
            }
            "agent.queue.withdraw.request" | "agent.queue.promote.request" => {
                let agent_id = text(request, "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                let withdraw = request["type"] == "agent.queue.withdraw.request";
                let result = if withdraw {
                    self.providers.withdraw_queue(request).await
                } else {
                    self.providers.promote_queue(request).await
                };
                let mut payload = match result {
                    Ok(payload) => payload,
                    Err(error) => json!({"error":error.message,"reason":null}),
                };
                if payload.get("withdrawn").is_none() && withdraw {
                    payload["withdrawn"] = json!(false);
                    payload["item"] = Value::Null;
                }
                if payload.get("promoted").is_none() && !withdraw {
                    payload["promoted"] = json!(false);
                }
                payload["requestId"] = json!(id);
                payload["agentId"] = request["agentId"].clone();
                payload["messageId"] = request["messageId"].clone();
                Ok(reply(
                    if withdraw {
                        "agent.queue.withdraw.response"
                    } else {
                        "agent.queue.promote.response"
                    },
                    payload,
                ))
            }
            "agent.provider.switch.request" => {
                let agent_id = text(request, "agentId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                let result = self.providers.switch_provider(request).await;
                let include_agent = result.is_ok()
                    || result
                        .as_ref()
                        .is_err_and(|error| error.code == "PROVIDER_SWITCH_START_FAILED");
                let mut payload = json!({"requestId":id,"agentId":agent_id,"accepted":result.is_ok(),"error":null});
                match result {
                    Ok(SendOutcome::Queued { .. }) => {
                        payload["deliveryStatus"] = json!("queued");
                        payload["messageId"] = request["messageId"].clone();
                    }
                    Ok(_) => {}
                    Err(error) => payload["error"] = json!(error.message),
                }
                if include_agent && let Some(record) = self.storage().agents.get(agent_id) {
                    payload["agent"] = self.agent_snapshot(&record).await?;
                }
                Ok(reply("agent.provider.switch.response", payload))
            }
            "send_agent_message_request" => {
                self.send_message(request, active_turn_behaviors, None)
                    .await
            }
            "clear_agent_attention" => self.clear_agent_attention(request).await,
            "workspace.clear_attention.request" => self.clear_workspace_attention(request).await,
            "workspace.mark_unread.request" => self.mark_workspace_unread(request).await,
            "agent_permission_response" => {
                let agent_id = text(request, "agentId")?;
                let perm_request_id = text(request, "requestId")?;
                let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
                // Distinguish a missing agent from a late reply to a known agent.
                if self.storage().agents.get(agent_id).is_none() {
                    let message = if paseo_protocol::host_operator::is_full_agent_id(agent_id) {
                        format!("Request failed: Unknown agent '{agent_id}'")
                    } else {
                        "Request failed: requireAgent: agentId must be a UUID".to_owned()
                    };
                    return Err(DispatchError::coded("handler_error", message));
                }
                let resolution = self
                    .providers
                    .reply_permission(agent_id, perm_request_id, request["response"].clone())
                    .await?;
                Ok(reply(
                    "agent_permission_resolved",
                    json!({
                        "agentId": agent_id,
                        "requestId": perm_request_id,
                        "resolution": resolution,
                    }),
                ))
            }
            "cancel_agent_request" => self.stop_agent(request).await,
            "resume_agent_request" => self.resume_agent(request).await,
            "import_agent_request" => self.import_agent(request).await,
            "update_agent_request" => self.update_agent(request).await,
            "set_agent_mode_request" => self.set_agent_mode(request).await,
            "set_agent_model_request" => self.set_agent_model(request).await,
            "set_agent_thinking_request" => self.set_agent_thinking(request).await,
            "wait_for_finish_request" => self.wait_for_finish(request).await,
            "daemon.get_status.request" => self.daemon_status(request).await,
            "daemon.get_pairing_offer.request" => self.daemon_pairing_offer(request).await,
            "daemon.config.reload.request" => self.daemon_config_reload(request).await,
            "hosts.link.open.request" | "hosts.route.open.request" => Err(DispatchError::coded(
                "unsupported_capability",
                "Host routes require an authenticated live session",
            )),
            "hosts.list.request" => self.hosts_list(request).await,
            "hosts.add.request" => self.hosts_add(request).await,
            "hosts.update.request" => self.hosts_update(request).await,
            "hosts.remove.request" => self.hosts_remove(request).await,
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

    async fn create_workspace(
        &self,
        request: &Value,
    ) -> Result<(Value, Option<Value>, Option<Value>)> {
        if request["source"]["kind"] == "worktree" {
            PersistentDirectory::validate_worktree_request(request)?;
        }
        // Older SDKs use a path-only request to find or create a workspace.
        // Classify it before stripping the agent or deriving an optional title.
        if request["source"]["kind"] == "directory"
            && request["source"].get("projectId").is_none()
            && request.as_object().is_some_and(|fields| {
                fields.keys().all(|key| {
                    matches!(key.as_str(), "type" | "requestId" | "source" | "subscribe")
                })
            })
        {
            let cwd =
                PersistentDirectory::canonical_directory(text(&request["source"], "path")?).await?;
            return Ok((self.ensure_workspace_for_cwd(&cwd).await?, None, None));
        }
        // Resolve the relative agent placement before allocating any resource.
        // A compound create must never silently move a nested cwd to the root.
        let relative_agent_cwd = if let Some(agent) = request.get("agent") {
            initial_prompt(agent)?;
            let source_key = if request["source"]["kind"] == "directory" {
                "path"
            } else {
                "cwd"
            };
            let source =
                PersistentDirectory::canonical_directory(text(&request["source"], source_key)?)
                    .await?;
            let cwd =
                PersistentDirectory::canonical_directory(text(&agent["config"], "cwd")?).await?;
            Some(
                cwd.strip_prefix(source)
                    .map_err(|_| {
                        DispatchError::invalid("Agent directory must be inside workspace source")
                    })?
                    .to_path_buf(),
            )
        } else {
            None
        };
        let lease = self.creation_lease("workspace", request).await?;
        if let Some(lease) = &lease {
            let record = lease.read().await?;
            if record.snapshot["phase"] == "completed" {
                let agent = record.snapshot.get("agent").cloned();
                return Ok((
                    record.snapshot["workspace"].clone(),
                    Some(record.snapshot),
                    agent,
                ));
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
        // The directory layer owns placement only. Compound modern creation
        // sequences the agent through the same validated provider path.
        let mut placement = request.clone();
        placement.as_object_mut().unwrap().remove("agent");
        if placement["title"]
            .as_str()
            .is_none_or(|title| title.trim().is_empty())
        {
            let title = request["agent"]["config"]["title"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .or_else(|| {
                    [
                        &request["firstAgentContext"]["prompt"],
                        &request["agent"]["initialPrompt"],
                    ]
                    .into_iter()
                    .filter_map(Value::as_str)
                    .find_map(initial_session_title)
                });
            placement["title"] = json!(title);
        }
        let workspace = self.directory.create_workspace(&placement).await?;
        self.terminals.notify_changed();
        let agent = if let Some(input) = request.get("agent") {
            let mut create = input.clone();
            create["type"] = json!("agent.create.request");
            create["requestId"] = request["requestId"].clone();
            create["workspaceId"] = workspace["id"].clone();
            create["config"]["cwd"] = json!(
                Path::new(text(&workspace, "workspaceDirectory")?)
                    .join(relative_agent_cwd.as_ref().expect("compound relative cwd"))
            );
            if let Some(key) = request["idempotencyKey"].as_str() {
                create["idempotencyKey"] = json!(format!("{key}:agent"));
            }
            if let Some(lease) = &lease {
                let mut record = lease.read().await?;
                record.snapshot["workspaceId"] = workspace["id"].clone();
                record.snapshot["workspace"] = workspace.clone();
                record.in_flight = Some("agent".into());
                lease.save(record).await?;
            }
            let create = serde_json::from_value::<ClientSessionMessage>(create)
                .map_err(|_| DispatchError::invalid("Invalid workspace Agent"))?;
            let create = serde_json::to_value(create).expect("validated agent request");
            Some(self.create_agent(&create).await?.0)
        } else {
            None
        };
        let creation = if let Some(lease) = lease {
            let mut record = lease.read().await?;
            record.snapshot["phase"] = json!("completed");
            record.snapshot["revision"] = json!(1);
            record.snapshot["workspaceId"] = workspace["id"].clone();
            record.snapshot["workspace"] = workspace.clone();
            if let Some(agent) = &agent {
                record.snapshot["agentId"] = agent["id"].clone();
                record.snapshot["agent"] = agent.clone();
            }
            record.in_flight = None;
            lease.save(record.clone()).await?;
            Some(record.snapshot)
        } else {
            None
        };
        Ok((workspace, creation, agent))
    }

    async fn create_agent(&self, request: &Value) -> Result<(Value, Option<Value>)> {
        // Reject unsupported side effects before allocating a receipt or resource.
        if request.get("git").is_some()
            || request["attachments"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        {
            return Err(DispatchError::unsupported(
                "Legacy git and file attachments on agent creation are not integrated yet",
            ));
        }
        if let Some(worktree) = request.get("worktree")
            && worktree["mode"] == "checkout-pr"
        {
            return Err(DispatchError::unsupported(
                "PR worktree checkout is not integrated yet",
            ));
        }
        let initial_prompt = initial_prompt(request)?;
        let _ = validate_images(request.get("images"))?;
        let env_map = validate_env(request.get("env"))?;

        let config = &request["config"];
        let (provider, mode_id) = validate_creation_config(config)?;

        let mut workspace_id = request["workspaceId"].as_str().map(str::to_owned);
        let cwd = if let Some(worktree) = request.get("worktree")
            && workspace_id.is_none()
        {
            let source = match worktree["mode"].as_str() {
                Some("branch-off") => {
                    let mut s = json!({
                        "kind": "worktree",
                        "cwd": text(config, "cwd")?,
                        "action": "branch-off",
                    });
                    if let Some(v) = worktree.get("newBranch").filter(|v| v.is_string()) {
                        s["branchName"] = v.clone();
                    }
                    if let Some(v) = worktree.get("base").filter(|v| v.is_string()) {
                        s["baseBranch"] = v.clone();
                    }
                    if let Some(v) = request.get("worktreeName").filter(|v| v.is_string()) {
                        s["worktreeSlug"] = v.clone();
                    }
                    s
                }
                Some("checkout-branch") => {
                    let mut s = json!({
                        "kind": "worktree",
                        "cwd": text(config, "cwd")?,
                        "action": "checkout",
                    });
                    if let Some(v) = worktree.get("branch").filter(|v| v.is_string()) {
                        s["refName"] = v.clone();
                    }
                    if let Some(v) = request.get("worktreeName").filter(|v| v.is_string()) {
                        s["worktreeSlug"] = v.clone();
                    }
                    s
                }
                _ => return Err(DispatchError::invalid("Invalid worktree target")),
            };
            let ws = self
                .directory
                .create_worktree_workspace(&json!({"source": source}))
                .await?;
            workspace_id = ws["id"].as_str().map(str::to_owned);
            ws["workspaceDirectory"]
                .as_str()
                .ok_or_else(|| DispatchError::internal("Worktree directory missing"))?
                .to_owned()
        } else {
            PersistentDirectory::canonical_directory(text(config, "cwd")?)
                .await?
                .to_string_lossy()
                .into_owned()
        };
        let _workspace_guard: Option<(OwnedMutexGuard<()>, Arc<Value>)> =
            if let Some(ws_id) = workspace_id.as_deref() {
                let guard = self.directory.lock_workspace(ws_id).await?;
                if !guard.1["cwd"]
                    .as_str()
                    .is_some_and(|root| Path::new(&cwd).starts_with(root))
                {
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
            receipt.snapshot["workspaceId"] = json!(workspace_id);
            receipt.in_flight = Some("agent".into());
            lease.save(receipt).await?;
        }
        let timestamp = now();
        let title = config["title"]
            .as_str()
            .map(str::trim)
            .filter(|title| !title.is_empty())
            .map(str::to_owned)
            .or_else(|| initial_prompt.and_then(initial_session_title));
        let mut stored_config = config.clone();
        stored_config["cwd"] = json!(cwd);
        if let Some(title) = &title {
            stored_config["title"] = json!(title);
        }
        let mut extra = BTreeMap::new();
        extra.insert("config".into(), stored_config);
        for key in ["model", "thinkingOptionId"] {
            if let Some(value) = config.get(key) {
                extra.insert(key.into(), value.clone());
            }
        }
        if let Some(title) = &title {
            extra.insert("title".into(), json!(title));
        }
        if let Some(mode_id) = mode_id {
            extra.insert("modeId".into(), json!(mode_id));
        }
        if let Some(env_map) = env_map {
            extra.insert("env".into(), json!(env_map));
        }
        for key in ["internal", "background"] {
            if let Some(value) = request.get(key) {
                extra.insert(key.into(), value.clone());
            }
        }
        let mut labels: BTreeMap<String, String> =
            serde_json::from_value(request["labels"].clone())
                .map_err(|_| DispatchError::invalid("Invalid labels"))?;
        if let Some(caller) = request["callerAgentId"].as_str().filter(|s| !s.is_empty()) {
            labels
                .entry("paseo.parent-agent-id".into())
                .or_insert_with(|| caller.to_owned());
        }
        let record = AgentRecord {
            id: agent_id.clone(),
            provider: provider.into(),
            cwd: cwd.clone(),
            created_at: timestamp.clone(),
            updated_at: timestamp,
            workspace_id,
            archived_at: None,
            last_status: "idle".into(),
            labels,
            metadata: serde_json::from_value(request.get("metadata").cloned().unwrap_or(json!({})))
                .map_err(|_| DispatchError::invalid("Invalid metadata"))?,
            extra,
        };
        self.storage().agents.upsert(record.clone()).await?;
        self.manager
            .create(NewAgent {
                id: agent_id.clone(),
                provider: provider.into(),
                cwd,
                workspace_id: record.workspace_id.clone(),
                title,
            })
            .await
            .map_err(|_| DispatchError::internal("Agent state creation failed"))?;

        if let Some(prompt) = initial_prompt {
            let msg_id = request["clientMessageId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| Uuid::new_v4().to_string());
            let mut send_req = json!({
                "type": "send_agent_message_request",
                "agentId": agent_id,
                "text": prompt,
                "messageId": msg_id,
                "requestId": request["requestId"],
            });
            if let Some(images) = request.get("images") {
                send_req["images"] = images.clone();
            }
            // Creation has already durably claimed the agent ID and admitted
            // the first turn. Keep that identity and its settled failure so
            // callers can inspect/retry it instead of seeing AGENT_NOT_FOUND.
            self.providers.send_initial(&send_req).await?;
        }

        let current_record = self
            .storage()
            .agents
            .get(&agent_id)
            .map(|r| (*r).clone())
            .unwrap_or(record);
        let agent = self.agent_snapshot(&current_record).await?;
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
            self.timeline.retire(id).await;
            return Ok(timestamp.clone());
        }
        self.providers.cancel(id).await?;
        self.providers.clear_queue(id).await?;
        // Persistent marker is written after provider cleanup and before publishing
        // the in-memory archive state. No old run can commit past cancellation.
        let archived_at = timestamp.to_owned();
        let previous_status = record.last_status.clone();
        let previous_updated_at = record.updated_at.clone();
        self.storage()
            .agents
            .update(id, move |record| {
                // Cancellation is a run fence; its temporary idle snapshot must
                // not replace the settled status or move a future update back.
                record.last_status = previous_status;
                record.updated_at = previous_updated_at;
                crate::agent_attention::archive(record, &archived_at);
                Ok(())
            })
            .await?;
        self.manager
            .archive(id)
            .await
            .map_err(|_| DispatchError::internal("Agent archival failed"))?;
        self.timeline.retire(id).await;
        Ok(timestamp.to_owned())
    }

    async fn stop_workspace_runtime(&self, ws_id: &str, timestamp: &str) -> Result<()> {
        for record in self.storage().agents.list_all() {
            if record.workspace_id.as_deref() == Some(ws_id) && record.archived_at.is_none() {
                let _guard = self.agent_locks.lock(record.id.clone()).await;
                self.archive_agent_locked(&record.id, timestamp).await?;
            }
        }
        self.scripts.stop_workspace(ws_id).await;
        self.terminals.kill_workspace(ws_id).await;
        Ok(())
    }

    async fn archive_workspace_contents(&self, ws_id: &str, timestamp: &str) -> Result<()> {
        self.stop_workspace_runtime(ws_id, timestamp).await?;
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
        let timestamp = now();
        for ws in self.storage().workspaces.list_active() {
            if ws["projectId"] == id {
                let ws_id = text(&ws, "workspaceId")?.to_owned();
                self.stop_workspace_runtime(&ws_id, &timestamp).await?;
                removed.push(ws_id);
            }
        }
        // Remove the project before archiving workspace records so subscribed
        // directory observers emit `removedProjectId` rather than a phantom `emptyProject`.
        self.storage().projects.remove(id).await?;
        for ws_id in &removed {
            self.directory
                .archive_workspace_record(ws_id, &timestamp)
                .await?;
        }
        if !removed.is_empty() {
            self.terminals.notify_changed();
        }
        Ok(reply(
            "project.remove.response",
            json!({"requestId":request["requestId"],"projectId":id,"accepted":true,"removedWorkspaceIds":removed,"error":null}),
        ))
    }

    pub(crate) async fn agent_status(&self, record: &AgentRecord) -> Result<&'static str> {
        let state = self
            .manager
            .get(&record.id)
            .await
            .map_err(|_| DispatchError::not_found("Agent not found"))?;
        Ok(if state.archived || record.last_status == "closed" {
            "closed"
        } else if state.phase == AgentPhase::Running {
            "running"
        } else if record.last_status == "error" {
            "error"
        } else {
            "idle"
        })
    }

    pub async fn agent_snapshot(&self, record: &AgentRecord) -> Result<Value> {
        let status = self.agent_status(record).await?;
        let supports_persistence = matches!(
            record.provider.as_str(),
            "pi" | "claude" | "codex" | "antigravity" | "agy" | "opencode"
        );
        let persistence = self.persistence_handle(record);
        let current_mode = provider_modes::current(
            &record.provider,
            record.extra.get("modeId").and_then(Value::as_str),
        );
        let modes = provider_modes::menu(&record.provider, current_mode.as_deref());
        let mut snapshot = json!({
            "id":record.id,"provider":record.provider,"cwd":record.cwd,
            "model":record.extra.get("model").unwrap_or(&Value::Null),
            "createdAt":record.created_at,"updatedAt":record.updated_at,"lastUserMessageAt":record.extra.get("lastUserMessageAt").unwrap_or(&Value::Null),
            "status":status,
            "capabilities": {"supportsStreaming":true,"supportsSessionPersistence":supports_persistence,
                "supportsDynamicModes":!modes.is_empty(),"supportsMcpServers":false,"supportsReasoningStream":true,
                "supportsToolInvocations":true,"supportsRewindConversation":false,"supportsRewindFiles":false,"supportsRewindBoth":false},
            "currentModeId":current_mode,
            "availableModes":modes,
            "pendingPermissions":self.providers.pending_permissions(&record.id).await,"persistence":persistence,
            "title":record.extra.get("title").unwrap_or(&Value::Null),"labels":record.labels,"metadata":record.metadata,
            "archivedAt":record.archived_at,
        });
        if let Some(ws_id) = &record.workspace_id {
            snapshot["workspaceId"] = json!(ws_id);
        }
        for key in [
            "thinkingOptionId",
            "internal",
            "background",
            "lastError",
            "providerRecovery",
            "runtimeInfo",
            "requiresAttention",
            "attentionReason",
            "attentionTimestamp",
            "backgroundWork",
            "waitingOn",
        ] {
            if let Some(value) = record.extra.get(key) {
                snapshot[key] = value.clone();
            }
        }
        snapshot["effectiveThinkingOptionId"] =
            json!(crate::discovery_query::effective_thinking(&snapshot));
        Ok(snapshot)
    }

    fn persistence_handle(&self, record: &AgentRecord) -> Value {
        if record.provider == "pi"
            && let Some(resume) = record.extra.get("providerResume")
        {
            return crate::pi_sessions::normalize_resume(self.storage().home.path(), &record.id, &record.cwd, resume)
                .map(|handle| json!({"provider":"pi","sessionId":handle["native_id"],"nativeHandle":handle["nativeHandle"]}))
                .unwrap_or(Value::Null);
        }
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
            let session_file =
                crate::pi_sessions::default_file(self.storage().home.path(), &record.id);
            if session_file.exists() {
                return json!({
                    "provider": "pi",
                    "sessionId": record.id,
                    "nativeHandle": session_file.to_string_lossy(),
                });
            }
        }
        if let Some(imported) = record.extra.get("importedHandleId").and_then(Value::as_str)
            && !imported.is_empty()
        {
            return json!({
                "provider": record.provider,
                "sessionId": imported,
                "nativeHandle": imported,
            });
        }
        Value::Null
    }

    async fn import_agent(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let fail = |msg: &str| {
            Ok(reply(
                "status",
                json!({
                    "status": "agent_create_failed",
                    "requestId": req_id,
                    "error": msg,
                }),
            ))
        };
        let provider = request["providerId"]
            .as_str()
            .or_else(|| request["provider"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let handle_id = request["providerHandleId"]
            .as_str()
            .or_else(|| request["sessionId"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let (Some(provider), Some(handle_id)) = (provider, handle_id) else {
            return fail("Import requires providerId and providerHandleId");
        };
        if !["pi", "claude", "codex", "antigravity", "agy", "opencode"].contains(&provider) {
            return fail("Unsupported provider");
        }
        if handle_id.len() > 1024 || handle_id.contains('\0') {
            return fail("Invalid provider session handle");
        }
        let Some(raw_cwd) = request["cwd"].as_str().filter(|s| !s.trim().is_empty()) else {
            return fail("Import requires cwd from the selected provider session");
        };
        let cwd_path = match PersistentDirectory::canonical_directory(raw_cwd).await {
            Ok(p) => p,
            Err(err) => return fail(&err.message),
        };
        let cwd = cwd_path.to_string_lossy().into_owned();
        let req_labels: BTreeMap<String, String> = match request.get("labels") {
            Some(v) if !v.is_null() => match serde_json::from_value(v.clone()) {
                Ok(l) => l,
                Err(_) => return fail("Invalid labels"),
            },
            _ => BTreeMap::new(),
        };
        let ws = match self
            .directory
            .ensure_workspace_for_cwd(&cwd_path, request["workspaceId"].as_str())
            .await
        {
            Ok(ws) => ws,
            Err(err) => return fail(&err.message),
        };
        let ws_id = ws["id"].as_str().map(str::to_owned);

        let matching: Vec<_> = self
            .storage()
            .agents
            .list_all()
            .into_iter()
            .filter(|rec| {
                if rec.provider != provider {
                    return false;
                }
                rec.id == handle_id
                    || rec
                        .extra
                        .get("providerResume")
                        .and_then(|v| v["native_id"].as_str())
                        == Some(handle_id)
                    || rec.extra.get("importedHandleId").and_then(Value::as_str) == Some(handle_id)
            })
            .collect();

        if matching.iter().any(|rec| rec.archived_at.is_none()) {
            return fail(&format!(
                "Provider session is already imported: {handle_id}"
            ));
        }

        let agent_id =
            if let Some(archived) = matching.into_iter().find(|rec| rec.archived_at.is_some()) {
                if archived.cwd != cwd {
                    return fail(&format!(
                        "Provider session cwd does not match import cwd: {handle_id}"
                    ));
                }
                let existing_id = archived.id.clone();
                let _guard = self.agent_locks.lock(existing_id.clone()).await;
                let ts = now();
                let ws_clone = ws_id.clone();
                let labels_clone = req_labels.clone();
                self.storage()
                    .agents
                    .update(&existing_id, move |record| {
                        record.archived_at = None;
                        if record.last_status == "closed" {
                            record.last_status = "idle".into();
                        }
                        if ws_clone.is_some() {
                            record.workspace_id = ws_clone.clone();
                        }
                        for (k, v) in &labels_clone {
                            record.labels.insert(k.clone(), v.clone());
                        }
                        record.updated_at = ts.clone();
                        Ok(())
                    })
                    .await?;
                self.manager
                    .unarchive(&existing_id)
                    .await
                    .map_err(|_| DispatchError::internal("Agent unarchive failed"))?;
                existing_id
            } else {
                let new_id = Uuid::new_v4().to_string();
                let ts = now();
                let mut extra = BTreeMap::new();
                extra.insert("config".into(), json!({"provider": provider, "cwd": cwd}));
                extra.insert("importedHandleId".into(), json!(handle_id));
                if provider != "pi" {
                    extra.insert(
                        "providerResume".into(),
                        json!({
                            "provider": provider,
                            "native_id": handle_id,
                            "cwd": cwd,
                        }),
                    );
                }
                let record = AgentRecord {
                    id: new_id.clone(),
                    provider: provider.into(),
                    cwd: cwd.clone(),
                    created_at: ts.clone(),
                    updated_at: ts,
                    workspace_id: ws_id,
                    archived_at: None,
                    last_status: "idle".into(),
                    labels: req_labels,
                    metadata: BTreeMap::new(),
                    extra,
                };
                self.storage().agents.upsert(record).await?;
                self.manager
                    .create(NewAgent {
                        id: new_id.clone(),
                        provider: provider.into(),
                        cwd,
                        workspace_id: self
                            .storage()
                            .agents
                            .get(&new_id)
                            .and_then(|r| r.workspace_id.clone()),
                        title: None,
                    })
                    .await
                    .map_err(|_| DispatchError::internal("Imported agent state creation failed"))?;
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

    async fn set_agent_mode(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let agent_id = text(request, "agentId")?;
        let mode_id = text(request, "modeId")?;
        let _guard = self.agent_locks.lock(agent_id.to_owned()).await;
        let record = self
            .storage()
            .agents
            .get(agent_id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if let Some(rejected) = stale_provider_response(request, &record, "set_agent_mode_response")
        {
            return Ok(rejected);
        }
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let _ = parse_permission_mode(&record.provider, mode_id)?;
        let mode_owned = mode_id.to_owned();
        let ts = now();
        self.storage()
            .agents
            .update(agent_id, move |rec| {
                rec.extra.insert("modeId".into(), json!(mode_owned));
                rec.updated_at = ts.clone();
                Ok(())
            })
            .await?;
        Ok(reply(
            "set_agent_mode_response",
            json!({"requestId": req_id, "agentId": agent_id, "accepted": true, "error": null}),
        ))
    }

    async fn daemon_status(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let home = self.storage().home.path();
        let pid_info: Option<Value> = tokio::fs::read_to_string(home.join("paseo.pid"))
            .await
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok());
        let started_at = pid_info
            .as_ref()
            .and_then(|v| v["startedAt"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| self.started_at.clone());
        let listen = pid_info
            .as_ref()
            .and_then(|v| v["listen"].as_str())
            .map(|s| json!(s))
            .unwrap_or(Value::Null);
        let relay = tokio::fs::read_to_string(home.join("config.json"))
            .await
            .ok()
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .and_then(|cfg| {
                let r = cfg.get("daemon")?.get("relay")?;
                let enabled = r.get("enabled")?.as_bool()?;
                let endpoint = r.get("endpoint")?.as_str()?;
                let public_endpoint = r
                    .get("publicEndpoint")
                    .and_then(Value::as_str)
                    .unwrap_or(endpoint);
                let use_tls = r.get("useTls").and_then(Value::as_bool).unwrap_or(true);
                let public_use_tls = r
                    .get("publicUseTls")
                    .and_then(Value::as_bool)
                    .unwrap_or(use_tls);
                Some(json!({
                    "enabled": enabled,
                    "endpoint": endpoint,
                    "publicEndpoint": public_endpoint,
                    "useTls": use_tls,
                    "publicUseTls": public_use_tls,
                }))
            })
            .unwrap_or(Value::Null);
        let providers = if request["includeProviders"] == false {
            Vec::new()
        } else {
            self.providers.availability().await
        };
        let node_path = std::env::current_exe()
            .ok()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|| "rust-paseo-daemon".into());
        let password = self.password_status();
        Ok(reply(
            "daemon.get_status.response",
            json!({
                "requestId": req_id,
                "serverId": self.server_id,
                "version": env!("CARGO_PKG_VERSION"),
                "pid": std::process::id() as f64,
                "nodePath": node_path,
                "startedAt": started_at,
                "listen": listen,
                "relay": relay,
                "providers": providers,
                "passwordConfigured":password.configured,
                "passwordManagedByEnv":password.managed_by_env,
                "terminalCleanupUnconfirmed": [],
            }),
        ))
    }

    async fn hosts_list(&self, request: &Value) -> Result<Value> {
        if request["observe"] == true {
            return Err(DispatchError::unsupported(
                "Host directory observation requires a live session",
            ));
        }
        let req_id = text(request, "requestId")?;
        let directory = self.hosts.list().await;
        Ok(reply(
            "hosts.list.response",
            json!({"requestId": req_id, "directory": directory}),
        ))
    }

    async fn hosts_add(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let host = self.hosts.add(&request["input"]).await?;
        Ok(reply(
            "hosts.add.response",
            json!({"requestId": req_id, "host": host}),
        ))
    }

    async fn hosts_update(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let reg_id = text(request, "registrationId")?;
        let host = self.hosts.update(reg_id, &request["patch"]).await?;
        Ok(reply(
            "hosts.update.response",
            json!({"requestId": req_id, "host": host}),
        ))
    }

    async fn hosts_remove(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let reg_id = text(request, "registrationId")?;
        self.hosts.remove(reg_id).await?;
        Ok(reply("hosts.remove.response", json!({"requestId": req_id})))
    }

    async fn resume_agent(&self, request: &Value) -> Result<Value> {
        let req_id = text(request, "requestId")?;
        let Some(handle) = request.get("handle").filter(|v| v.is_object()) else {
            return Err(DispatchError::invalid(
                "Unable to resume agent: missing persistence handle",
            ));
        };
        let provider = text(handle, "provider")?;
        if !["pi", "claude", "codex", "antigravity", "agy", "opencode"].contains(&provider) {
            return Err(DispatchError::invalid("Unsupported provider"));
        }
        let session_id = text(handle, "sessionId")?;
        let native_handle = handle["nativeHandle"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(session_id);
        let overrides = request.get("overrides").filter(|v| v.is_object());
        let opencode_mode = if provider == "opencode"
            && let Some(config) = overrides
        {
            validate_session_options(provider, config)?
        } else {
            None
        };

        let records = self.storage().agents.list_all();
        let matched_id = records
            .iter()
            .find(|rec| {
                rec.provider == provider
                    && (rec.id == session_id
                        || rec
                            .extra
                            .get("providerResume")
                            .and_then(|v| v["native_id"].as_str())
                            .is_some_and(|nid| nid == session_id || nid == native_handle))
            })
            .map(|rec| rec.id.clone())
            .or_else(|| {
                if provider != "pi" {
                    return None;
                }
                records
                    .iter()
                    .find(|rec| {
                        rec.provider == "pi"
                            && rec.extra.get("importedHandleId").and_then(Value::as_str)
                                == Some(session_id)
                    })
                    .map(|rec| rec.id.clone())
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
                    if let Some(mode) = opencode_mode {
                        record.extra.insert("modeId".into(), json!(mode));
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
            if let Some(mode) = opencode_mode {
                extra.insert("modeId".into(), json!(mode));
                config["modeId"] = json!(mode);
            }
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
        if let Some(rejected) =
            stale_provider_response(request, &record, "set_agent_model_response")
        {
            return Ok(rejected);
        }
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let model_val = request["modelId"].clone();
        validate_opencode_options(&record.provider, &model_val, &Value::Null)?;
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
        if let Some(rejected) =
            stale_provider_response(request, &record, "set_agent_thinking_response")
        {
            return Ok(rejected);
        }
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let thinking_val = request["thinkingOptionId"].clone();
        validate_opencode_options(&record.provider, &Value::Null, &thinking_val)?;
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
        if self.storage().agents.get(agent_id).is_none() {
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
        }
        // Subscribe BEFORE reading phase/permissions so we never miss a fast
        // completion or permission prompt emitted right after the state check.
        let mut live = self.timeline.subscribe(agent_id, None).await?;
        let timeout_ms = request["timeoutMs"]
            .as_i64()
            .filter(|&ms| ms > 0)
            .map(|ms| std::time::Duration::from_millis(ms as u64));
        let mut permission_snapshot = None;
        let wait_fut = async {
            loop {
                // A prompt can be resolved or revoked while still in the ring.
                // Recheck on every wake that may signal a permission, and use
                // the same snapshot for the status and the response.
                if !self
                    .providers
                    .pending_permissions(agent_id)
                    .await
                    .is_empty()
                    && let Some(record) = self.storage().agents.get(agent_id)
                {
                    let snapshot = self.agent_snapshot(&record).await?;
                    if snapshot["pendingPermissions"]
                        .as_array()
                        .is_some_and(|p| !p.is_empty())
                    {
                        permission_snapshot = Some(snapshot);
                        return Ok::<_, DispatchError>(Some(("permission", Value::Null)));
                    }
                }
                let state = self
                    .manager
                    .get(agent_id)
                    .await
                    .map_err(|_| DispatchError::not_found("Agent not found"))?;
                if state.phase != AgentPhase::Running {
                    return Ok(None);
                }
                loop {
                    let frame = match live.recv().await {
                        Ok(frame) => frame,
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => break,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(None),
                    };
                    let ev = &frame["payload"]["event"];
                    match ev["type"].as_str() {
                        Some("permission_requested") => break,
                        Some("turn_completed" | "turn_canceled") => {
                            return Ok(Some(("idle", Value::Null)));
                        }
                        Some("turn_failed") => {
                            let err = ev["error"]
                                .as_str()
                                .map(|s| json!(s))
                                .unwrap_or_else(|| json!("Turn failed"));
                            return Ok(Some(("error", err)));
                        }
                        _ => {}
                    }
                }
            }
        };

        let outcome = match timeout_ms {
            Some(dur) => match tokio::time::timeout(dur, wait_fut).await {
                Ok(res) => res?,
                Err(_) => Some(("timeout", Value::Null)),
            },
            None => wait_fut.await?,
        };
        // An idle phase also covers fast failures committed before subscription.
        let final_snap = match permission_snapshot {
            Some(snapshot) => snapshot,
            None => match self.storage().agents.get(agent_id) {
                Some(rec) => self.agent_snapshot(&rec).await?,
                None => Value::Null,
            },
        };
        let (status, error) = outcome.unwrap_or_else(|| {
            if final_snap["status"] == "error" {
                (
                    "error",
                    json!(final_snap["lastError"].as_str().unwrap_or("Turn failed")),
                )
            } else {
                ("idle", Value::Null)
            }
        });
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

    // A weak cross-shard read can straddle creation or removal of the live
    // cell. The next storage/manager invalidation reconciles that one row.
    async fn directory_agent(&self, record: &AgentRecord) -> Result<Option<Value>> {
        match self.agent_snapshot(record).await {
            Ok(snapshot) => Ok(Some(snapshot)),
            Err(error) if error.code == "NOT_FOUND" => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn workspace_activity(&self) -> Result<crate::workspace_activity::WorkspaceActivity> {
        let mut snapshots = Vec::new();
        for record in self.storage().agents.list_all() {
            // Keep the weak directory read's missing-cell semantics. Resolve
            // liveness before including even an archived agent's prompt time.
            let status = match self.agent_status(&record).await {
                Ok(status) => status,
                Err(error) if error.code == "NOT_FOUND" => continue,
                Err(error) => return Err(error),
            };
            if record.workspace_id.is_none()
                || record.extra.get("internal") == Some(&Value::Bool(true))
                || record.extra.get("background") == Some(&Value::Bool(true))
            {
                continue;
            }
            let pending = if record.archived_at.is_none() {
                self.providers.pending_permissions(&record.id).await
            } else {
                Vec::new()
            };
            snapshots.push(crate::workspace_activity::snapshot(
                &record, status, pending,
            ));
        }
        let mut activity = crate::workspace_activity::WorkspaceActivity::new(snapshots);
        activity.apply_children(self.timeline.child_activity().await?);
        Ok(activity)
    }

    pub(crate) fn subscribe_labels(
        &self,
        request: &Value,
    ) -> (Value, tokio::sync::broadcast::Receiver<Arc<Value>>) {
        self.labels.subscribe(request)
    }

    pub(crate) fn directory_page(
        request: &Value,
        rows: Vec<crate::discovery_page::Candidate>,
        empty: Vec<Value>,
    ) -> Result<Value> {
        use crate::discovery_page::{Family, page};
        // directorySync is false. Even when a stale cursor is supplied, return
        // the normal full snapshot without claiming a journal generation.
        let workspaces = request["type"] == "fetch_workspaces_request";
        let (entries, page) = page(
            rows,
            request,
            if workspaces {
                Family::Workspace
            } else {
                Family::Agent
            },
        )?;
        let mut payload =
            json!({"requestId":request["requestId"],"entries":entries,"pageInfo":page});
        if request["type"] == AGENT_HISTORY_REQUEST {
            return Ok(reply("fetch_agent_history_response", payload));
        }
        if workspaces {
            payload["emptyProjects"] = if request["page"]["cursor"].is_null() {
                Value::Array(empty)
            } else {
                json!([])
            };
        } else {
            payload["subscriptionId"] = Value::Null;
        }
        Ok(reply(
            if workspaces {
                "fetch_workspaces_response"
            } else {
                "fetch_agents_response"
            },
            payload,
        ))
    }

    async fn workspace_rows(
        &self,
        request: &Value,
    ) -> Result<(Vec<crate::discovery_page::Candidate>, Vec<Value>)> {
        let mut filter = request["filter"].clone();
        if request["includeBackground"] == true {
            if !filter.is_object() {
                filter = json!({});
            }
            filter["includeBackground"] = json!(true);
        }
        let active_workspaces = self.storage().workspaces.list_active();
        let activity = self.workspace_activity().await?;
        let timestamp = now();
        let mut entries = Vec::new();
        for ws in &active_workspaces {
            let Some(project) = ws["projectId"]
                .as_str()
                .and_then(|id| self.storage().projects.get(id))
                .filter(|project| project["archivedAt"].is_null())
            else {
                continue;
            };
            let (matched, class) =
                crate::discovery_query::workspace_record_match(ws, &project, &filter);
            if (ws["internal"] == true && filter["includeInternal"] != true) || !matched {
                continue;
            }
            let recency = activity.recency(ws);
            let mut descriptor = self.directory.workspace_record_descriptor(ws)?;
            activity
                .apply(ws, &mut descriptor, &self.workspace_history, &timestamp)
                .await;
            entries.push(crate::discovery_page::Candidate {
                entry: descriptor,
                class,
                recency,
            });
        }
        let empty: Vec<_> = self
            .storage()
            .projects
            .list_active()
            .into_iter()
            .filter(|project| {
                !active_workspaces.iter().any(|ws| {
                    ws["projectId"] == project["projectId"]
                        && (filter["includeBackground"] == true || ws["background"] != true)
                }) && !filter["projectId"].as_str().is_some_and(|id| {
                    let id = id.trim();
                    !id.is_empty() && project["projectId"] != id
                })
            })
            .map(|p| PersistentDirectory::project_descriptor(&p))
            .collect();
        Ok((entries, empty))
    }

    async fn agent_rows(&self, request: &Value) -> Result<Vec<crate::discovery_page::Candidate>> {
        let filter = &request["filter"];
        let history = request["type"] == AGENT_HISTORY_REQUEST;
        let include_archived = filter["archivedOnly"] == true
            || filter["includeArchived"].as_bool().unwrap_or(history);
        let query = crate::discovery_query::trim(filter["query"].as_str().unwrap_or(""));
        let search = crate::discovery_query::trim(request["search"].as_str().unwrap_or(""));
        let one_workspace = filter["workspaceId"]
            .as_str()
            .is_some_and(|id| !id.is_empty());
        let mut entries = Vec::new();
        for record in self.storage().agents.list_all() {
            if (record.archived_at.is_some() && !include_archived)
                || (filter["archivedOnly"] == true && record.archived_at.is_none())
                || (filter["excludeSubagents"] == true
                    && record
                        .labels
                        .get("paseo.parent-agent-id")
                        .is_some_and(|id| !id.trim().is_empty()))
                || filter["workspaceId"]
                    .as_str()
                    .filter(|id| !id.trim().is_empty())
                    .is_some_and(|id| record.workspace_id.as_deref() != Some(id.trim()))
                || !crate::discovery_query::cwd_matches(filter["cwd"].as_str(), &record.cwd)
            {
                continue;
            }
            let Some(agent) = self.directory_agent(&record).await? else {
                continue;
            };
            let workspace = record
                .workspace_id
                .as_deref()
                .and_then(|id| self.storage().workspaces.get(id))
                .unwrap_or_else(|| Arc::new(Value::Null));
            let project_record = workspace["projectId"]
                .as_str()
                .and_then(|id| self.storage().projects.get(id));
            if workspace.is_null() || project_record.is_none() {
                continue;
            }
            if agent["internal"] == true
                || !visible(&agent, request)
                || (workspace["background"] == true
                    && filter["includeBackground"] != true
                    && request["includeBackground"] != true)
                || (request["scope"] == "active"
                    && (record.archived_at.is_some()
                        || workspace.is_null()
                        || !workspace["archivedAt"].is_null()
                        || workspace["projectId"]
                            .as_str()
                            .and_then(|id| self.storage().projects.get(id))
                            .is_none_or(|project| !project["archivedAt"].is_null())))
            {
                continue;
            }
            if filter["labels"]
                .as_object()
                .is_some_and(|labels| labels.iter().any(|(k, v)| agent["labels"][k] != *v))
            {
                continue;
            }
            if filter["statuses"].as_array().is_some_and(|statuses| {
                !statuses.is_empty() && !statuses.contains(&agent["status"])
            }) {
                continue;
            }
            if filter["requiresAttention"]
                .as_bool()
                .is_some_and(|expected| {
                    agent["requiresAttention"].as_bool().unwrap_or(false) != expected
                })
            {
                continue;
            }
            if let Some(thinking) = filter.get("thinkingOptionId")
                && crate::discovery_query::effective_thinking(&agent)
                    != thinking
                        .as_str()
                        .map(crate::discovery_query::trim)
                        .filter(|value| !value.is_empty())
            {
                continue;
            }
            let project = self.directory.placement_for_agent(&record);
            if filter["projectKeys"].as_array().is_some_and(|keys| {
                keys.iter()
                    .any(|key| key.as_str().is_some_and(|key| !key.trim().is_empty()))
                    && !keys.contains(&project["projectKey"])
            }) {
                continue;
            }
            let class =
                crate::discovery_query::agent_match_class(query, &agent, &project, &workspace);
            if class.is_none()
                || (history
                    && !search.is_empty()
                    && !crate::directory_v021::matches_agent_history(
                        search,
                        &agent,
                        &project,
                        one_workspace,
                    ))
            {
                continue;
            }
            let recency = crate::discovery_page::agent_recency(&agent);
            entries.push(crate::discovery_page::Candidate {
                entry: json!({"agent":agent,"project":project}),
                class,
                recency,
            });
        }
        Ok(entries)
    }
}

/// Caller holds the Agent's lifecycle lock across this guard and the mutation.
fn stale_provider_response(request: &Value, record: &AgentRecord, kind: &str) -> Option<Value> {
    let expected = request["expectedProvider"].as_str()?;
    if expected == record.provider {
        return None;
    }
    Some(reply(
        kind,
        json!({
            "requestId":request["requestId"], "agentId":record.id, "accepted":false,
            "error":format!("Cannot update settings for provider '{expected}' because agent {} is now using '{}'", record.id, record.provider),
        }),
    ))
}

fn visible(record: &Value, request: &Value) -> bool {
    (record["internal"] != true || request["filter"]["includeInternal"] == true)
        && (record["background"] != true
            || request["filter"]["includeBackground"] == true
            || request["includeBackground"] == true)
}

pub(crate) fn is_directory_subscription(request: &Value) -> bool {
    request.get("subscribe").is_some()
        && matches!(
            request["type"].as_str(),
            Some(
                "fetch_workspaces_request"
                    | "fetch_agents_request"
                    | "workspace.label.list.request"
            )
        )
}

pub(crate) fn reply(kind: &str, payload: Value) -> Value {
    json!({"type":kind,"payload":payload})
}
pub(crate) fn rpc_error(id: &str, kind: &str, error: DispatchError) -> Value {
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

// Check the same syntax as the ACP adapter before saving a draft or override.
// Whether a qualified model exists is decided by the native session/set_model.
fn validate_opencode_options(provider: &str, model: &Value, thinking: &Value) -> Result<()> {
    if provider == "opencode" {
        if !model.is_null()
            && !model
                .as_str()
                .is_some_and(paseo_providers::opencode::valid_model_id)
        {
            return Err(DispatchError::invalid(
                "OpenCode model must be provider/model",
            ));
        }
        if !thinking.is_null() {
            return Err(DispatchError::invalid(
                "OpenCode thinking options are unsupported",
            ));
        }
    }
    Ok(())
}

// Compound MCP creation must reject unsupported providers/modes before
// allocating a workspace. Use the same checks as ordinary agent creation.
pub(crate) fn validate_creation_config(config: &Value) -> Result<(&str, Option<String>)> {
    let provider = text(config, "provider")?;
    if !["pi", "claude", "codex", "antigravity", "agy", "opencode"].contains(&provider) {
        return Err(DispatchError::invalid("Unsupported provider"));
    }
    Ok((provider, validate_session_options(provider, config)?))
}

fn validate_session_options(provider: &str, config: &Value) -> Result<Option<String>> {
    validate_opencode_options(provider, &config["model"], &config["thinkingOptionId"])?;
    match &config["modeId"] {
        Value::String(mode) => {
            parse_permission_mode(provider, mode)?;
            Ok(Some(mode.clone()))
        }
        Value::Null => Ok(None),
        _ => Err(DispatchError::invalid("Invalid modeId")),
    }
}

const INITIAL_PROMPT_BYTES: usize = MAX_MESSAGE_TEXT_BYTES;

pub(crate) fn initial_session_title(prompt: &str) -> Option<String> {
    let line = prompt
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    // Match the client's UTF-16 length without cutting a surrogate pair.
    let mut title = String::new();
    let mut remaining = 60;
    let mut space = false;
    for ch in line.chars() {
        if ch.is_whitespace() {
            space = true;
            continue;
        }
        let cost = ch.len_utf16() + usize::from(space);
        if cost > remaining {
            break;
        }
        if space {
            title.push(' ');
        }
        title.push(ch);
        remaining -= cost;
        space = false;
    }
    Some(title)
}

pub(crate) fn initial_prompt(request: &Value) -> Result<Option<&str>> {
    let Some(value) = request.get("initialPrompt") else {
        return Ok(None);
    };
    let prompt = value
        .as_str()
        .filter(|s| !s.is_empty() && s.len() <= INITIAL_PROMPT_BYTES)
        .ok_or_else(|| {
            DispatchError::invalid("Initial prompt must contain 1..1048576 text bytes")
        })?;
    // Control characters may expand sixfold. Leave room for the turn envelope,
    // IDs and attachment metadata within one provider frame and timeline page.
    let budget = paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES - 32 * 1024;
    if prompt.len() * 6 + 2 > budget
        && serde_json::to_vec(prompt).expect("JSON text").len() > budget
    {
        return Err(DispatchError::invalid(
            "Initial prompt exceeds encoded frame budget",
        ));
    }
    Ok(Some(prompt))
}

fn validate_env(value: Option<&Value>) -> Result<Option<BTreeMap<String, String>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    let map: BTreeMap<String, String> = serde_json::from_value(value.clone())
        .map_err(|_| DispatchError::invalid("Invalid environment map"))?;
    if map.len() > 128 {
        return Err(DispatchError::invalid("Too many environment variables"));
    }
    for (k, v) in &map {
        if k.is_empty()
            || k.len() > 256
            || k.contains(['=', '\0'])
            || v.len() > 16 * 1024
            || v.contains('\0')
        {
            return Err(DispatchError::invalid("Invalid environment entry"));
        }
    }
    Ok(Some(map))
}

#[cfg(test)]
#[path = "dispatch_error_tests.rs"]
mod dispatch_error_tests;

#[cfg(test)]
mod storage_metrics_tests {
    use super::is_storage_backed_rpc;

    #[test]
    fn storage_metric_excludes_control_only_requests() {
        assert!(is_storage_backed_rpc("project.list.request"));
        assert!(is_storage_backed_rpc("agent.queue.promote.request"));
        assert!(!is_storage_backed_rpc("daemon.get_status.request"));
        assert!(!is_storage_backed_rpc(
            "session.events.set_subscription.request"
        ));
        assert!(!is_storage_backed_rpc(
            "agent.timeline.set_subscription.request"
        ));
        assert!(!is_storage_backed_rpc("not-a-request"));
    }
}

#[cfg(test)]
mod host_operator_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[tokio::test]
    async fn standalone_dispatch_cannot_claim_a_remote_producer() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let mut request = json!({"type":"send_agent_message_request","requestId":"standalone",
            "agentId":"absent","sourceAgentServerId":"remote","text":"must not send"});
        for (sender, expected) in [
            (None, "INVALID_REQUEST"),
            (Some(" sender"), "INVALID_REQUEST"),
            (Some("sender"), "permission_denied"),
        ] {
            if let Some(sender) = sender {
                request["sourceAgentId"] = json!(sender);
            }
            let error = dispatcher.dispatch(request.clone()).await;
            assert_eq!(error["type"], "rpc_error");
            assert_eq!(error["payload"]["requestId"], "standalone");
            assert_eq!(error["payload"]["code"], expected);
        }
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn provenance_advertisement_requires_native_batch_confirmation() {
        use paseo_protocol::host_operator::{MessageOrigin, delivery::MarkedDelivery};

        // Submit actual admission rows to the writer. Keep the prompt binding
        // separate from the client receipt and check it again after reopening.
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let id = Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":"new",
            "agentId":id,"config":{"provider":"claude","cwd":home.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response");
        let features = &dispatcher.initial_state()["payload"]["features"];
        let advertised =
            features["agentMessageProvenance"] == true || features["agentMessageBatching"] == true;
        let writer = &dispatcher.timeline;
        let mut results = Vec::new();
        for layout in ["A", "AU", "UU", "UAU"] {
            let native = format!("native-{layout}");
            let mut events = Vec::new();
            for (index, kind) in layout.bytes().enumerate() {
                let key = format!("{layout}-{index}");
                let item = if kind == b'A' {
                    let origin = MessageOrigin::Agent {
                        id: "sender",
                        server: Some("manager"),
                    };
                    MarkedDelivery::new(origin, &key, "offline", None)
                        .unwrap()
                        .timeline_item()
                } else {
                    json!({"type":"user_message","text":"human prompt","messageId":key,"clientMessageId":key})
                };
                let event =
                    json!({"type":"timeline","turnId":layout,"provider":"claude","item":item});
                let fingerprint = request_fingerprint(&event);
                events.push((event, fingerprint));
            }
            let token = writer.begin_batch(&id, events).await.unwrap();
            let record = dispatcher.storage().agents.get(&id).unwrap();
            if layout == "A" {
                assert!(!record.extra.contains_key("lastUserMessageAt"));
                assert!(!record.extra.contains_key("title"));
            } else {
                assert!(record.extra.contains_key("lastUserMessageAt"));
                assert_eq!(record.extra["title"], "human prompt");
            }
            assert_eq!(
                writer
                    .confirm_prompt(&id, token, "wrong", &native)
                    .await
                    .unwrap_err()
                    .code,
                "CONFLICT"
            );
            let confirmed = match writer.confirm_prompt(&id, token, layout, &native).await {
                Ok(value) => value,
                Err(e) => {
                    assert_eq!(e.code, "INVALID_REQUEST");
                    false
                }
            };
            if confirmed {
                assert!(
                    writer
                        .confirm_prompt(&id, token, layout, &native)
                        .await
                        .unwrap()
                );
                assert!(
                    writer
                        .confirm_prompt(&id, token, layout, "other")
                        .await
                        .is_err()
                );
            }
            results.push((layout, native, confirmed));
            writer
                .finish_run(
                    &id,
                    token,
                    json!({"type":"turn_completed","turnId":layout,"provider":"claude"}),
                )
                .await
                .unwrap();
        }
        dispatcher.shutdown().await;
        drop(dispatcher);

        let reopened = SessionDispatcher::open(home.path()).await.unwrap();
        let snapshot = reopened.storage().timelines.snapshot(&id).await.unwrap();
        let mut rows = Vec::new();
        snapshot
            .scan(|row| {
                rows.push(row.clone());
                Ok(())
            })
            .unwrap();
        for (layout, native, confirmed) in results {
            let members: Vec<_> = rows
                .iter()
                .filter(|row| row.entry.extra.get("turnId").and_then(Value::as_str) == Some(layout))
                .collect();
            assert_eq!(members.len(), layout.len());
            let mut bound = 0;
            for (row, kind) in members.iter().zip(layout.bytes()) {
                assert_eq!(
                    row.entry.item["type"],
                    if kind == b'A' {
                        "tool_call"
                    } else {
                        "user_message"
                    }
                );
                if let Some(value) = row.entry.extra.get("providerMessageId") {
                    assert_eq!(value, &native);
                    bound += 1;
                }
                let receipt = paseo_protocol::host_operator::delivery::agent_receipt(
                    &row.entry.item,
                    &row.entry.extra,
                );
                assert_eq!(receipt.is_some(), kind == b'A');
            }
            eprintln!(
                "native layout={layout} confirmed={confirmed} bound={bound}/{}",
                members.len()
            );
            if advertised || layout == "UU" {
                assert!(confirmed && bound == members.len());
                if members.len() > 1 {
                    for row in &members {
                        assert_eq!(
                            row.entry.extra["providerPromptBatchStartSeq"],
                            members[0].seq
                        );
                    }
                }
            }
        }
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn provenance_advertisement_requires_actual_queued_delivery() {
        use paseo_protocol::host_operator::delivery::MarkedDelivery;

        // Exercise the provider below the wire admission gate. Keep the first
        // turn open to inspect the durable sender before promoting the message.
        let home = tempfile::tempdir().unwrap();
        let peer = home.path().join("pi-offline");
        std::fs::write(
            &peer,
            include_bytes!("../../../tests/node_compat/controlled-provider.py"),
        )
        .unwrap();
        std::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700)).unwrap();
        let config = ProviderLaunchConfig {
            pi: peer,
            claude: home.path().join("no-claude"),
            codex: home.path().join("no-codex"),
            antigravity: home.path().join("no-agy"),
            ..ProviderLaunchConfig::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        let id = Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(json!({"type":"agent.create.request","requestId":"new",
            "agentId":id,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(created["type"], "agent.create.response");
        let send = |key: &str, text: &str| {
            json!({"type":"send_agent_message_request",
            "requestId":key,"agentId":id,"text":text,"messageId":key})
        };
        let held = dispatcher.dispatch(send("hold", "compat-hold")).await;
        assert_eq!(held["payload"]["accepted"], true);
        let mut request = json!({"type":"send_agent_message_request", "agentId":id,
            "requestId":"qualified", "text":"from a remote agent", "sourceAgentId":"sender",
            "sourceAgentServerId":"manager", "activeTurnBehavior":"steer"});
        let runs = &dispatcher.providers;
        let queued = dispatcher
            .host_agent_request(&request, Some("manager"), false)
            .await
            .unwrap();
        assert_eq!(queued["payload"]["deliveryStatus"], "queued");
        assert_eq!(queued["payload"]["activeTurnBehavior"], "queue");
        let key = queued["payload"]["messageId"].as_str().unwrap();
        assert!(Uuid::parse_str(key).is_ok());
        let pending = runs.queue().list(&id).await.unwrap();
        assert_eq!(pending.len(), 1);
        let turn = &pending[0];
        assert_eq!(turn.id, key);
        assert_eq!(
            turn.sender,
            json!({"kind":"agent_message","agentId":"sender","serverId":"manager"})
        );
        let delivery = MarkedDelivery::from_queued(&turn.sender, &turn.id, &turn.text, false)
            .unwrap()
            .unwrap();
        // A newer client can retry the same logical steer on a fresh channel.
        request["messageId"] = json!(key);
        request["requestId"] = json!("retry");
        let retry = dispatcher
            .host_agent_request(&request, Some("manager"), true)
            .await
            .unwrap();
        assert_eq!(retry["payload"]["messageId"], key);
        request["sourceAgentServerId"] = json!("another-manager");
        request["requestId"] = json!("conflict");
        assert_eq!(
            dispatcher.route(&request, true, None).await.unwrap()["payload"]["accepted"],
            false
        );
        assert_eq!(runs.queue().list(&id).await.unwrap().len(), 1);
        let promoted = dispatcher
            .dispatch(json!({"type":"agent.queue.promote.request",
            "agentId":id,"requestId":"promote","messageId":key,"activeTurnBehavior":"interrupt"}))
            .await;
        assert_eq!(promoted["payload"]["promoted"], true);
        let finished = dispatcher
            .dispatch(json!({"type":"wait_for_finish_request",
            "agentId":id,"requestId":"wait","timeoutMs":10000}))
            .await;
        assert_eq!(finished["payload"]["status"], "idle");
        let rows = dispatcher
            .storage()
            .timelines
            .tail(&id, 30)
            .await
            .unwrap()
            .rows;
        let inputs: Vec<_> = rows
            .iter()
            .filter(|row| row.entry.extra.contains_key("messageFingerprint"))
            .collect();
        assert_eq!(inputs.len(), 2);
        let item = &inputs[1].entry.item;
        let projected = item == &delivery.timeline_item();
        let user_row = item["type"] == "user_message";
        let log = std::fs::read_to_string(home.path().join("peer.jsonl")).unwrap();
        let prompts: Vec<_> = log
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["kind"] == "prompt" && event["text"] != "compat-hold")
            .collect();
        assert_eq!(prompts.len(), 1);
        let marked = prompts[0]["text"] == delivery.prompt();
        let raw = prompts[0]["text"] == turn.text;
        let removed = runs.queue().list(&id).await.unwrap().is_empty();
        let features = &dispatcher.initial_state()["payload"]["features"];
        let advertised =
            features["agentMessageProvenance"] == true || features["agentMessageBatching"] == true;
        dispatcher.shutdown().await;
        eprintln!(
            "queued origin=true projected={projected} marked={marked} removed={removed} userRow={user_row} rawPrompt={raw}"
        );
        assert!(!advertised || (projected && marked && removed));
    }
}

#[cfg(test)]
#[path = "dispatch_boundary_tests.rs"]
mod dispatch_boundary_tests;

#[cfg(test)]
#[path = "session_mutation_boundary_tests.rs"]
mod session_mutation_boundary_tests;

#[cfg(test)]
#[path = "attention_boundary_tests.rs"]
mod attention_boundary_tests;

#[cfg(test)]
#[path = "directory_filter_boundary_tests.rs"]
mod directory_filter_boundary_tests;

#[cfg(test)]
#[path = "agent_worktree_boundary_tests.rs"]
mod agent_worktree_boundary_tests;

#[cfg(test)]
#[path = "dispatch_subscription_tests.rs"]
mod dispatch_subscription_tests;

#[cfg(test)]
#[path = "dispatch_receipt_tests.rs"]
mod dispatch_receipt_tests;

#[cfg(test)]
#[path = "dispatch_directory_tests.rs"]
mod dispatch_directory_tests;

#[cfg(test)]
#[path = "dispatch_edge_tests.rs"]
mod dispatch_edge_tests;

#[cfg(test)]
#[path = "dispatch_storage_edge_tests.rs"]
mod dispatch_storage_edge_tests;

#[cfg(test)]
#[path = "isolated_home_tests.rs"]
mod isolated_home_tests;
