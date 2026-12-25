//! Public, bounded provider discovery. PRD: docs/prd/rp-3i-provider-catalog-compat.md.
//! Each instance fixes the trusted home/config; only provider/canonical cwd vary.
use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use paseo_protocol::{
    AgentSnapshotAvailableModesItem as Mode, ListProviderModelsResponsePayloadModelsItem as Model,
};
use paseo_providers::{
    AgentProvider, AntigravityCatalog, PiModel, PiProvider, ProviderError, ProviderKind,
    ProviderLimits, SessionConfig, SessionSpec, Singleflight, discover_native_catalog,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore, broadcast, watch};

use crate::{
    dispatch::{DispatchError, Result, now, reply, text},
    provider_runs::ProviderLaunchConfig,
    sharded::ShardedIndex,
};

const PROVIDERS: [&str; 4] = ["pi", "claude", "codex", "antigravity"];
const SHARDS: usize = 16;
const KEYS_PER_SHARD: usize = 16;
const ERROR_TTL: Duration = Duration::from_millis(250);

pub(crate) fn is_request(kind: &str) -> bool {
    matches!(
        kind,
        "list_provider_models_request"
            | "list_provider_modes_request"
            | "list_available_providers_request"
            | "get_providers_snapshot_request"
            | "refresh_providers_snapshot_request"
            | "list_provider_features_request"
            | "provider.controls.list.request"
    )
}

#[path = "provider_catalog/events.rs"]
mod events;
#[cfg(test)]
#[path = "provider_catalog/tests.rs"]
mod tests;

#[derive(Clone, Hash, PartialEq, Eq)]
struct Key {
    provider: String,
    cwd: PathBuf,
}
struct Discovery {
    models: Vec<Model>,
    modes: Vec<Mode>,
    fetched_at: String,
}
struct Slot(Singleflight<Discovery>, Key);
#[derive(Default)]
struct Activity {
    count: AtomicUsize,
    idle: Notify,
}
struct Active(Arc<Activity>);
impl Active {
    fn new(activity: Arc<Activity>) -> Self {
        activity.count.fetch_add(1, Ordering::SeqCst);
        Self(activity)
    }
}
impl Drop for Active {
    fn drop(&mut self) {
        self.0.count.fetch_sub(1, Ordering::SeqCst);
        self.0.idle.notify_waiters();
    }
}

pub(crate) struct ProviderCatalog {
    home: PathBuf,
    config: ProviderLaunchConfig,
    processes: Arc<Semaphore>,
    startup_processes: Arc<Semaphore>,
    supervisor: Option<paseo_providers::ProcessSupervisor>,
    slots: ShardedIndex<Key, Arc<Slot>>,
    stopping: watch::Sender<bool>,
    activity: Arc<Activity>,
    events: broadcast::Sender<Arc<Value>>,
    published: ShardedIndex<(PathBuf, bool), (Instant, u64)>,
}
impl ProviderCatalog {
    pub(crate) async fn new(
        home: &Path,
        config: ProviderLaunchConfig,
        processes: Arc<Semaphore>,
        startup_processes: Arc<Semaphore>,
        supervisor: Option<paseo_providers::ProcessSupervisor>,
    ) -> Result<Self> {
        let home = home.join("provider-home");
        tokio::fs::create_dir_all(&home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        let home = tokio::fs::canonicalize(home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        Ok(Self {
            home,
            config,
            processes,
            startup_processes,
            supervisor,
            slots: ShardedIndex::new(SHARDS),
            stopping: watch::channel(false).0,
            activity: Arc::new(Activity::default()),
            events: broadcast::channel(16).0,
            published: ShardedIndex::new(SHARDS),
        })
    }

    /// Shared work survives an individual cancelled waiter, but never daemon shutdown.
    /// Existing bounded probes finish their process-group teardown before we return.
    pub(crate) async fn shutdown(&self) {
        self.stopping.send_replace(true);
        loop {
            let idle = self.activity.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.activity.count.load(Ordering::SeqCst) == 0 {
                return;
            }
            idle.await;
        }
    }

    async fn cwd(&self, request: &Value) -> Result<PathBuf> {
        let path = match request.get("cwd") {
            None => self.home.clone(),
            Some(Value::String(value))
                if !value.is_empty()
                    && value.len() <= 4096
                    && !value.contains('\0')
                    && Path::new(value).is_absolute() =>
            {
                PathBuf::from(value)
            }
            _ => {
                return Err(DispatchError::invalid(
                    "Catalog cwd must be an absolute directory",
                ));
            }
        };
        let path = tokio::fs::canonicalize(path)
            .await
            .map_err(|_| DispatchError::invalid("Catalog cwd is not accessible"))?;
        if !tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_dir()) {
            return Err(DispatchError::invalid("Catalog cwd must be a directory"));
        }
        Ok(path)
    }

    async fn discover(
        &self,
        provider: &str,
        cwd: PathBuf,
    ) -> std::result::Result<Arc<Discovery>, ProviderError> {
        self.discover_since(provider, cwd, None).await
    }

    async fn discover_since(
        &self,
        provider: &str,
        cwd: PathBuf,
        since: Option<Instant>,
    ) -> std::result::Result<Arc<Discovery>, ProviderError> {
        let active = Active::new(self.activity.clone());
        if *self.stopping.borrow() {
            return Err(ProviderError::TaskStopped);
        }
        if !PROVIDERS.contains(&provider) {
            return Err(ProviderError::Config("Unknown provider".into()));
        }
        let key = Key {
            provider: provider.into(),
            cwd: cwd.clone(),
        };
        let slot = self
            .slots
            .write(&key, |entries| {
                if let Some(slot) = entries.get(&key) {
                    return Ok(slot.clone());
                }
                if entries.len() >= KEYS_PER_SHARD {
                    // Only evict idle slots. A loader holds a lease even if all callers cancel.
                    let idle = entries
                        .iter()
                        .find(|(_, slot)| Arc::strong_count(slot) == 1)
                        .map(|(key, _)| key.clone());
                    if let Some(idle) = idle {
                        entries.remove(&idle);
                    } else {
                        return Err(ProviderError::Config(
                            "Provider catalog cache is busy".into(),
                        ));
                    }
                }
                let slot = Arc::new(Slot(
                    Singleflight::new(Duration::from_secs(300), ERROR_TTL),
                    key.clone(),
                ));
                entries.insert(key.clone(), slot.clone());
                Ok(slot)
            })
            .await?;
        let config = self.config.clone();
        let home = self.home.clone();
        let processes = self.processes.clone();
        let startup_processes = self.startup_processes.clone();
        let supervisor = self.supervisor.clone();
        let mut stopping = self.stopping.subscribe();
        let lease = slot.clone();
        let provider = provider.to_owned();
        slot.0.get_or_refresh_since(since, move || async move {
            let (_active, _lease) = (active, lease);
            if *stopping.borrow() { return Err(ProviderError::TaskStopped); }
            let _permit = tokio::select! {
                biased;
                _ = stopping.changed() => return Err(ProviderError::TaskStopped),
                permit = tokio::time::timeout(config.startup_timeout, processes.acquire_owned()) => permit.map_err(|_| ProviderError::Timeout)?.map_err(|_| ProviderError::TaskStopped)?,
            };
            let _startup_permit = tokio::select! {
                biased;
                _ = stopping.changed() => return Err(ProviderError::TaskStopped),
                permit = tokio::time::timeout(config.startup_timeout, startup_processes.acquire_owned()) => permit.map_err(|_| ProviderError::Config("Provider startup queue admission timed out".into()))?.map_err(|_| ProviderError::TaskStopped)?,
            };
            let limits = ProviderLimits {
                request_timeout: config.startup_timeout,
                shutdown_grace: config.shutdown_timeout.min(Duration::from_millis(500)),
                catalog_error_ttl: ERROR_TTL,
                ..ProviderLimits::default()
            };
            let (models, modes) = if provider == "pi" {
                let mut session = SessionConfig::new(cwd, home, "");
                session.env = config.env;
                let pi = PiProvider::new(config.pi, session, limits)?;
                let catalog = pi.catalog().await?;
                let models = catalog.models.iter().map(|m| map_model(m, "pi", catalog.runtime.model.as_deref())).collect::<std::result::Result<Vec<_>, _>>()?;
                // Upstream Pi fetchCatalog explicitly returns modes:[], listControls: [].
                (models, vec![])
            } else if matches!(provider.as_str(), "claude" | "codex") {
                let kind = if provider == "claude" { ProviderKind::Claude } else { ProviderKind::Codex };
                let binary = if provider == "claude" { config.claude } else { config.codex };
                let mut spec = SessionSpec::new(kind, binary, cwd);
                spec.clear_env = false;
                spec.supervisor = supervisor;
                spec.env = config.env;
                for (key, path) in [("HOME", home.clone()), ("CODEX_HOME", home.join(".codex")), ("CLAUDE_CONFIG_DIR", home.join(".claude"))] {
                    spec.env.insert(key.into(), path.to_string_lossy().into_owned());
                }
                let models = discover_native_catalog(spec, limits, stopping).await?;
                // Advertise only the intersection of real upstream modes and executable
                // parse_permission_mode/codec policies. No classifier/full-access aliases.
                let modes: Vec<Mode> = serde_json::from_value(if provider == "claude" { json!([
                    {"id":"plan","label":"Plan Mode"}, {"id":"default","label":"Always Ask"},
                    {"id":"acceptEdits","label":"Accept File Edits"}, {"id":"bypassPermissions","label":"Bypass"}
                ]) } else { json!([{"id":"auto","label":"Default"}]) }).map_err(|_| ProviderError::InvalidFrame)?;
                (models, modes)
            } else {
                let mut spec = SessionSpec::new(ProviderKind::Antigravity, config.antigravity, cwd);
                spec.env = config.env;
                // Match availability and launch for a bare `agy`, keeping env_clear
                // so discovery never inherits unrelated credentials, while preserving
                // standard proxy variables needed to reach remote model catalogs.
                for key in [
                    "PATH",
                    "HTTP_PROXY",
                    "HTTPS_PROXY",
                    "ALL_PROXY",
                    "NO_PROXY",
                    "http_proxy",
                    "https_proxy",
                    "all_proxy",
                    "no_proxy",
                ] {
                    if !spec.env.contains_key(key)
                        && let Ok(value) = std::env::var(key)
                    {
                        spec.env.insert(key.into(), value);
                    }
                }
                spec.env.insert("HOME".into(), home.to_string_lossy().into_owned());
                let catalog = AntigravityCatalog::new(spec, limits)?;
                catalog.available().await?;
                let models = catalog.models().await?.iter().map(|m| map_model(m, "antigravity", None)).collect::<std::result::Result<Vec<_>, _>>()?;
                // These are implemented by AntigravityCodec; not inferred from Pi.
                let modes: Vec<Mode> = serde_json::from_value(json!([
                    {"id":"default","label":"Default"}, {"id":"acceptEdits","label":"Accept edits"},
                    {"id":"plan","label":"Plan"}, {"id":"bypassPermissions","label":"Bypass permissions"}
                ])).map_err(|_| ProviderError::InvalidFrame)?;
                (models, modes)
            };
            Ok(Discovery { models, modes, fetched_at: now() })
        }).await
    }

    pub(crate) async fn route(&self, request: &Value) -> Result<Value> {
        let kind = text(request, "type")?;
        let id = text(request, "requestId")?;
        if id.is_empty() || id.len() > 512 {
            return Err(DispatchError::invalid("Invalid catalog request ID"));
        }
        if *self.stopping.borrow() {
            return Err(DispatchError::coded(
                "SHUTTING_DOWN",
                "Provider catalog is shutting down",
            ));
        }
        match kind {
            "list_provider_models_request" | "list_provider_modes_request" => {
                let provider = text(request, "provider")?;
                let cwd = self.cwd(request).await?;
                let mut payload = json!({"provider":provider,"fetchedAt":now(),"requestId":id});
                match self.discover(provider, cwd).await {
                    Ok(catalog) => {
                        payload[if kind == "list_provider_models_request" {
                            "models"
                        } else {
                            "modes"
                        }] = if kind == "list_provider_models_request" {
                            json!(catalog.models)
                        } else {
                            json!(catalog.modes)
                        };
                        payload["fetchedAt"] = json!(catalog.fetched_at);
                        payload["error"] = Value::Null;
                    }
                    Err(error) => payload["error"] = json!(public_error(&error)),
                }
                Ok(reply(
                    if kind == "list_provider_models_request" {
                        "list_provider_models_response"
                    } else {
                        "list_provider_modes_response"
                    },
                    payload,
                ))
            }
            "list_provider_features_request" | "provider.controls.list.request" => {
                let draft = &request["draftConfig"];
                let provider = text(draft, "provider")?;
                let _cwd = self.cwd(draft).await?;
                let mut payload = json!({"provider":provider,"fetchedAt":now(),"requestId":id});
                // Empty is truthful only for Pi, whose real adapter exposes no controls.
                // Refuse unknown settings rather than promising to apply them.
                let unsupported = ["featureValues", "providerOptions"].iter().any(|k| {
                    draft
                        .get(k)
                        .is_some_and(|v| v.as_object().is_none_or(|v| !v.is_empty()))
                }) || draft.get("modeId").is_some();
                if provider == "pi" && !unsupported {
                    payload["error"] = Value::Null;
                    if kind == "list_provider_features_request" {
                        payload["features"] = json!([]);
                    } else {
                        payload["controls"] = json!([]);
                        payload["options"] = json!({});
                    }
                } else {
                    payload["error"] = json!(if !PROVIDERS.contains(&provider) {
                        "Unknown provider"
                    } else {
                        "Provider controls are not supported for this draft"
                    });
                }
                Ok(reply(
                    if kind == "list_provider_features_request" {
                        "list_provider_features_response"
                    } else {
                        "provider.controls.list.response"
                    },
                    payload,
                ))
            }
            "list_available_providers_request" => {
                let (pi, claude, codex, agy) = tokio::join!(
                    self.available("pi"),
                    self.available("claude"),
                    self.available("codex"),
                    self.available("antigravity")
                );
                Ok(reply(
                    "list_available_providers_response",
                    json!({"providers":[pi,claude,codex,agy],"error":null,"fetchedAt":now(),"requestId":id}),
                ))
            }
            "get_providers_snapshot_request" => {
                let cwd = self.cwd(request).await?;
                let mut payload = self.snapshot(&cwd, request.get("cwd").is_some()).await;
                payload["requestId"] = json!(id);
                Ok(reply("get_providers_snapshot_response", payload))
            }
            "refresh_providers_snapshot_request" => {
                let since = Instant::now();
                let cwd = self.cwd(request).await?;
                let providers = match request.get("providers") {
                    None => PROVIDERS.to_vec(),
                    Some(Value::Array(values)) if values.len() <= PROVIDERS.len() => {
                        let mut selected = Vec::new();
                        for value in values {
                            let provider = value
                                .as_str()
                                .filter(|p| PROVIDERS.contains(p))
                                .ok_or_else(|| {
                                    DispatchError::invalid("Invalid catalog refresh providers")
                                })?;
                            if !selected.contains(&provider) {
                                selected.push(provider);
                            }
                        }
                        if selected.is_empty() {
                            PROVIDERS.to_vec()
                        } else {
                            selected
                        }
                    }
                    _ => return Err(DispatchError::invalid("Invalid catalog refresh providers")),
                };
                let scoped = request.get("cwd").is_some();
                let mut scopes = if scoped {
                    vec![]
                } else {
                    self.slots.collect(|slot| slot.1.cwd.clone()).await
                };
                scopes.sort();
                scopes.dedup();
                scopes.retain(|path| path != &cwd);
                scopes.insert(0, cwd);
                // Limit the whole manual RPC as well as each individual process.
                // Dropping a waiter leaves only already-admitted Singleflight work,
                // which remains tracked and bounded by its process deadline.
                tokio::time::timeout(
                    self.config
                        .startup_timeout
                        .saturating_add(self.config.shutdown_timeout)
                        .saturating_mul(4),
                    async {
                        for cwd in scopes {
                            if !tokio::fs::metadata(&cwd).await.is_ok_and(|m| m.is_dir()) {
                                continue;
                            }
                            let refresh = async |provider: &str| {
                                if providers.contains(&provider) {
                                    let _ = self
                                        .discover_since(provider, cwd.clone(), Some(since))
                                        .await;
                                }
                            };
                            tokio::join!(
                                refresh("pi"),
                                refresh("claude"),
                                refresh("codex"),
                                refresh("antigravity")
                            );
                            // Full settled entries for every changed scope. No loading placeholders,
                            // fabricated success or compact/reference capability is required.
                            self.snapshot(&cwd, scoped || cwd != self.home).await;
                        }
                    },
                )
                .await
                .map_err(|_| {
                    DispatchError::coded(
                        "PROVIDER_CATALOG_TIMEOUT",
                        "Provider catalog refresh timed out",
                    )
                })?;
                Ok(reply(
                    "refresh_providers_snapshot_response",
                    json!({"acknowledged":true,"requestId":id}),
                ))
            }
            _ => Err(DispatchError::unsupported(
                "Provider catalog request is not supported",
            )),
        }
    }

    async fn snapshot(&self, cwd: &Path, scoped: bool) -> Value {
        let started = Instant::now();
        let (pi, claude, codex, agy) = tokio::join!(
            self.entry("pi", cwd.into()),
            self.entry("claude", cwd.into()),
            self.entry("codex", cwd.into()),
            self.entry("antigravity", cwd.into())
        );
        let mut payload = json!({"entries":[pi,claude,codex,agy],"generatedAt":now()});
        if scoped {
            payload["cwd"] = json!(cwd);
        }
        self.publish((cwd.to_path_buf(), scoped), started, &payload)
            .await;
        payload
    }

    async fn available(&self, provider: &str) -> Value {
        let binary = match provider {
            "pi" => &self.config.pi,
            "claude" => &self.config.claude,
            "codex" => &self.config.codex,
            _ => &self.config.antigravity,
        }
        .clone();
        let path = self
            .config
            .env
            .get("PATH")
            .cloned()
            .or_else(|| std::env::var("PATH").ok())
            .unwrap_or_default();
        let available = tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::PermissionsExt;
            let executable = |path: &Path| {
                std::fs::metadata(path)
                    .is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
            };
            if binary.is_absolute() {
                executable(&binary)
            } else if binary.components().count() == 1 {
                std::env::split_paths(&path)
                    .filter(|p| p.is_absolute())
                    .any(|p| executable(&p.join(&binary)))
            } else {
                false
            }
        })
        .await
        .unwrap_or(false);
        json!({"provider":provider,"available":available})
    }

    async fn entry(&self, provider: &str, cwd: PathBuf) -> Value {
        if self.available(provider).await["available"] == false {
            return json!({"provider":provider,"enabled":true,"status":"unavailable","error":"Provider executable is not available"});
        }
        match self.discover(provider, cwd).await {
            Ok(catalog) => {
                json!({"provider":provider,"enabled":true,"status":"ready","models":catalog.models,"modes":catalog.modes,"fetchedAt":catalog.fetched_at})
            }
            Err(error) => {
                json!({"provider":provider,"enabled":true,"status":"error","error":public_error(&error)})
            }
        }
    }
}

fn public_error(error: &ProviderError) -> &'static str {
    match error {
        ProviderError::Timeout => "Provider catalog discovery timed out",
        ProviderError::TaskStopped => "Provider catalog discovery stopped",
        ProviderError::Config(message)
            if message == "Provider startup queue admission timed out" =>
        {
            "Provider catalog startup queue timed out"
        }
        ProviderError::Config(message) if message == "Unknown provider" => "Unknown provider",
        ProviderError::Config(message)
            if message == "Provider catalog discovery is not supported" =>
        {
            "Provider catalog discovery is not supported"
        }
        _ => "Provider catalog discovery failed",
    }
}

fn map_model(
    model: &PiModel,
    provider: &str,
    default_model: Option<&str>,
) -> std::result::Result<Model, ProviderError> {
    if model.id.is_empty()
        || model.id.len() > 1024
        || model.provider.is_empty()
        || model.provider.len() > 256
    {
        return Err(ProviderError::InvalidFrame);
    }
    let id = if provider == "pi" {
        model.qualified_id()
    } else {
        model.id.clone()
    };
    let label = ["name", "displayName"]
        .iter()
        .find_map(|k| model.metadata.get(*k).and_then(Value::as_str))
        .unwrap_or(&model.id);
    let mut wire = json!({"provider":provider,"id":id,"label":label});
    if provider == "pi" {
        wire["description"] = json!(id);
        wire["metadata"] = json!({"provider":model.provider,"modelId":model.id});
        if default_model == Some(&id) {
            wire["isDefault"] = json!(true);
        }
        if model.metadata.get("reasoning") == Some(&json!(true)) {
            let mapping = model.metadata.get("thinkingLevelMap");
            let options: Vec<_> = ["off", "minimal", "low", "medium", "high", "xhigh", "max"]
                .into_iter()
                .filter(|id| {
                    let mapped = mapping.and_then(|m| m.get(id));
                    mapped != Some(&Value::Null)
                        && (!matches!(*id, "xhigh" | "max") || mapped.is_some())
                })
                .collect();
            let default = options
                .iter()
                .find(|id| ["medium", "high", "xhigh", "max"].contains(id))
                .or(options.last())
                .copied();
            wire["thinkingOptions"] = json!(
                options
                    .iter()
                    .map(|id| json!({"id":id,"label":id,"isDefault":Some(*id) == default}))
                    .collect::<Vec<_>>()
            );
            if let Some(default) = default {
                wire["defaultThinkingOptionId"] = json!(default);
            }
        }
    }
    if let Some(window) = model.metadata.get("contextWindow").and_then(Value::as_u64) {
        wire["contextWindowMaxTokens"] = json!(window);
    }
    serde_json::from_value(wire).map_err(|_| ProviderError::InvalidFrame)
}
