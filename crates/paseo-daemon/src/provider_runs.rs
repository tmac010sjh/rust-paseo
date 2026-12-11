//! Real provider process ownership, bounded admission, queueing, permissions, and cancellation outside event queues.
use std::{
    collections::{BTreeMap, VecDeque},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use paseo_providers::{
    AgentProvider, CodecEvent, Command, PermissionDecision, PermissionMode, PiProvider,
    ProviderKind, ProviderLimits, ProviderRegistry, ProviderSession, SessionConfig, SessionHandle,
    SessionSpec, TurnOutcome,
};
use paseo_storage::{AgentRecord, Storage, request_fingerprint};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{
    dispatch::{DispatchError, Result},
    durable_timeline::DurableTimeline,
    manager::RunToken,
    resource_locks::ResourceLocks,
    sharded::ShardedIndex,
};

const MAX_QUEUED_TURNS_PER_AGENT: usize = 16;
const MAX_PENDING_PERMISSIONS: usize = 16;
const MAX_IMAGES_PER_MESSAGE: usize = 8;
const MAX_IMAGE_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct DecodedImage {
    pub(crate) mime_type: String,
    pub(crate) ext: &'static str,
    pub(crate) bytes: Vec<u8>,
}

pub(crate) fn parse_permission_mode(mode_id: &str) -> Result<PermissionMode> {
    match mode_id {
        "default" | "auto" => Ok(PermissionMode::Default),
        "acceptEdits" | "accept-edits" | "accept_edits" => Ok(PermissionMode::AcceptEdits),
        "plan" => Ok(PermissionMode::Plan),
        "bypassPermissions" | "bypass" | "bypass_permissions" => Ok(PermissionMode::Bypass),
        _ => Err(DispatchError::invalid("Unsupported agent mode")),
    }
}

pub(crate) fn validate_images(value: Option<&Value>) -> Result<Vec<DecodedImage>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    if value.is_null() {
        return Ok(Vec::new());
    }
    let items = value
        .as_array()
        .ok_or_else(|| DispatchError::invalid("Invalid images list"))?;
    if items.len() > MAX_IMAGES_PER_MESSAGE {
        return Err(DispatchError::invalid("Too many images attached"));
    }
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let raw_data = item["data"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DispatchError::invalid("Invalid image payload"))?;
        let mut data = raw_data;
        let mut mime = item["mimeType"]
            .as_str()
            .ok_or_else(|| DispatchError::invalid("Invalid image mimeType"))?;
        if let Some(rest) = data.strip_prefix("data:")
            && let Some((prefix_mime, encoded)) = rest.split_once(";base64,")
            && prefix_mime.len() < 128
        {
            mime = prefix_mime;
            data = encoded;
        }
        let ext = match mime {
            "image/png" => "png",
            "image/jpeg" => "jpg",
            "image/gif" => "gif",
            "image/webp" => "webp",
            _ => return Err(DispatchError::invalid("Unsupported image mimeType")),
        };
        if data.len() > MAX_IMAGE_BYTES.div_ceil(3) * 4 + 256 {
            return Err(DispatchError::invalid("Image exceeds maximum size"));
        }
        let bytes = decode_base64(data)
            .ok_or_else(|| DispatchError::invalid("Invalid base64 image data"))?;
        if bytes.is_empty() || bytes.len() > MAX_IMAGE_BYTES {
            return Err(DispatchError::invalid("Image exceeds maximum size"));
        }
        out.push(DecodedImage {
            mime_type: mime.to_owned(),
            ext,
            bytes,
        });
    }
    Ok(out)
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::with_capacity(input.len());
    let mut seen_pad = false;
    for b in input.bytes() {
        if b.is_ascii_whitespace() {
            continue;
        }
        if b == b'=' {
            seen_pad = true;
            continue;
        }
        if seen_pad {
            return None;
        }
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' | b'-' => 62,
            b'/' | b'_' => 63,
            _ => return None,
        };
        vals.push(v);
    }
    if vals.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity((vals.len() * 3) / 4);
    let (chunks, remainder) = vals.as_chunks::<4>();
    for c in chunks {
        out.push((c[0] << 2) | (c[1] >> 4));
        out.push((c[1] << 4) | (c[2] >> 2));
        out.push((c[2] << 6) | c[3]);
    }
    match remainder {
        [] => {}
        [a, b] => out.push((a << 2) | (b >> 4)),
        [a, b, c] => {
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        }
        _ => return None,
    }
    Some(out)
}

async fn materialize_images(
    home: &Path,
    agent_id: &str,
    images: Vec<DecodedImage>,
) -> Result<Vec<Value>> {
    if images.is_empty() {
        return Ok(Vec::new());
    }
    let dir = home.join("attachments").join(agent_id);
    let dir_clone = dir.clone();
    tokio::task::spawn_blocking(move || {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&dir_clone)
    })
    .await
    .map_err(|_| DispatchError::internal("Image storage initialization failed"))?
    .map_err(|_| DispatchError::internal("Image storage initialization failed"))?;

    let mut uploaded = Vec::with_capacity(images.len());
    for img in images {
        let id = format!("img_{}", uuid::Uuid::new_v4().simple());
        let file_name = format!("{id}.{}", img.ext);
        let path = dir.join(&file_name);
        let size = img.bytes.len() as i64;
        tokio::fs::write(&path, &img.bytes)
            .await
            .map_err(|_| DispatchError::internal("Failed to persist image attachment"))?;
        let _ = tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).await;
        uploaded.push(json!({
            "id": id,
            "fileName": file_name,
            "mimeType": img.mime_type,
            "size": size,
            "path": path.to_string_lossy(),
        }));
    }
    Ok(uploaded)
}

fn format_provider_prompt(text: &str, images: &[Value]) -> String {
    if images.is_empty() {
        return text.to_owned();
    }
    let mut prompt = String::from(text);
    for img in images {
        if let Some(path) = img["path"].as_str() {
            let mime = img["mimeType"].as_str().unwrap_or("image/png");
            prompt.push_str(&format!("\n\n[Attached image: {path} ({mime})]"));
        }
    }
    prompt
}

fn check_executable(binary: &Path, path_env: Option<&str>) -> bool {
    let is_exec = |p: &Path| {
        std::fs::metadata(p)
            .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
            .unwrap_or(false)
    };
    if binary.components().count() > 1 {
        return is_exec(binary);
    }
    let search_path = path_env
        .map(std::ffi::OsString::from)
        .or_else(|| std::env::var_os("PATH"));
    let Some(search_path) = search_path else {
        return false;
    };
    std::env::split_paths(&search_path).any(|dir| is_exec(&dir.join(binary)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendOutcome {
    Started { behavior: Option<&'static str> },
    Queued { behavior: &'static str },
    Replayed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TurnBehavior {
    Interrupt,
    Queue,
}

struct QueuedTurn {
    text: String,
    message_id: Option<String>,
    images: Vec<Value>,
    fingerprint: String,
}

struct PermissionReplyCmd {
    request_id: String,
    decision: PermissionDecision,
    resolution: Value,
    ack: oneshot::Sender<Result<()>>,
}

/// Trusted, host-side launch settings. Never populated from a WebSocket request.
#[derive(Clone)]
pub struct ProviderLaunchConfig {
    pub pi: PathBuf,
    pub claude: PathBuf,
    pub codex: PathBuf,
    pub antigravity: PathBuf,
    /// Executable supporting the internal guardian entry point; host setting only.
    pub supervisor_binary: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub max_processes: usize,
    pub startup_timeout: Duration,
    pub shutdown_timeout: Duration,
}

impl Default for ProviderLaunchConfig {
    fn default() -> Self {
        Self {
            pi: "pi".into(),
            claude: "claude".into(),
            codex: "codex".into(),
            antigravity: "agy".into(),
            supervisor_binary: None,
            env: BTreeMap::new(),
            max_processes: 32,
            startup_timeout: Duration::from_secs(15),
            shutdown_timeout: Duration::from_secs(5),
        }
    }
}

struct ActiveRun {
    id: String,
    token: RunToken,
    provider_name: String,
    stop: watch::Sender<bool>,
    perm_tx: mpsc::Sender<PermissionReplyCmd>,
    pending_permissions: Arc<Mutex<BTreeMap<String, Value>>>,
    task: JoinHandle<()>,
}
impl ActiveRun {
    async fn close(mut self) {
        self.stop.send_replace(true);
        // Provider runtimes own their bounded process-group teardown. Do not
        // abort this owner before it has joined and reaped its child processes.
        let _ = (&mut self.task).await;
    }
}
impl Drop for ActiveRun {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

struct ProviderRunsInner {
    storage: Storage,
    timeline: Arc<DurableTimeline>,
    agent_locks: Arc<ResourceLocks>,
    config: ProviderLaunchConfig,
    supervisor: Option<paseo_providers::ProcessSupervisor>,
    processes: Arc<Semaphore>,
    active: ShardedIndex<String, ActiveRun>,
    queues: ShardedIndex<String, VecDeque<QueuedTurn>>,
    shutting_down: AtomicBool,
}

#[derive(Clone)]
pub(crate) struct ProviderRuns {
    inner: Arc<ProviderRunsInner>,
}

impl ProviderRuns {
    pub(crate) fn new(
        storage: Storage,
        timeline: Arc<DurableTimeline>,
        agent_locks: Arc<ResourceLocks>,
        config: ProviderLaunchConfig,
        supervisor: Option<paseo_providers::ProcessSupervisor>,
    ) -> Result<Self> {
        if config.max_processes == 0
            || config.startup_timeout.is_zero()
            || config.shutdown_timeout.is_zero()
        {
            return Err(DispatchError::invalid("Invalid provider process limits"));
        }
        // Codec runtimes also enable subreaping. Set it before Pi can spawn so
        // its orphaned descendants have a known owner in mixed-provider daemons.
        #[cfg(target_os = "linux")]
        if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
            return Err(DispatchError::internal(
                "Provider reaper initialization failed",
            ));
        }
        Ok(Self {
            inner: Arc::new(ProviderRunsInner {
                storage,
                timeline,
                agent_locks,
                processes: Arc::new(Semaphore::new(config.max_processes)),
                supervisor,
                config,
                active: ShardedIndex::new(32),
                queues: ShardedIndex::new(32),
                shutting_down: AtomicBool::new(false),
            }),
        })
    }

    /// Trusted settings and the same process budget used by running agents.
    pub(crate) fn catalog_launch(
        &self,
    ) -> (
        ProviderLaunchConfig,
        Arc<Semaphore>,
        Option<paseo_providers::ProcessSupervisor>,
    ) {
        (
            self.inner.config.clone(),
            self.inner.processes.clone(),
            self.inner.supervisor.clone(),
        )
    }

    /// Caller holds only this agent's request lock through admission/launch.
    pub(crate) async fn send(&self, request: &Value) -> Result<SendOutcome> {
        let id = request["agentId"].as_str().expect("validated request");
        let text = request["text"].as_str().expect("validated request");
        if text.is_empty() || text.len() > 16 * 1024 {
            return Err(DispatchError::invalid(
                "Message must contain 1..16384 text bytes",
            ));
        }
        let behavior = match request["activeTurnBehavior"].as_str() {
            None | Some("interrupt") => TurnBehavior::Interrupt,
            Some("queue") => TurnBehavior::Queue,
            Some("steer") => {
                return Err(DispatchError::unsupported(
                    "This message delivery option is not integrated yet",
                ));
            }
            Some(_) => return Err(DispatchError::invalid("Invalid active turn behavior")),
        };
        if ["sourceAgentServerId", "sessionMode"]
            .iter()
            .any(|key| request.get(key).is_some())
            || request["attachments"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        {
            return Err(DispatchError::unsupported(
                "This message delivery option is not integrated yet",
            ));
        }
        let decoded_images = validate_images(request.get("images"))?;
        let message_id = request["messageId"].as_str();
        if message_id.is_some_and(|id| id.is_empty() || id.len() > 512) {
            return Err(DispatchError::invalid("Invalid message ID"));
        }
        let behavior_str = match behavior {
            TurnBehavior::Interrupt => "interrupt",
            TurnBehavior::Queue => "queue",
        };
        let mut fingerprint = request.clone();
        let fields = fingerprint.as_object_mut().expect("request object");
        fields.remove("requestId");
        fields.remove("messageId");
        fields.insert("activeTurnBehavior".into(), json!(behavior_str));
        let fingerprint = request_fingerprint(&fingerprint);
        // Check durable timeline receipts AND pending queued receipts before any
        // interrupt or launch side effect.
        if let Some(key) = message_id {
            if self.inner.timeline.receipt(id, key, &fingerprint).await? {
                return Ok(SendOutcome::Replayed);
            }
            let queued_match = self
                .inner
                .queues
                .read(&id.to_owned(), |queue| {
                    queue.and_then(|q| {
                        q.iter()
                            .find(|item| item.message_id.as_deref() == Some(key))
                            .map(|item| item.fingerprint == fingerprint)
                    })
                })
                .await;
            match queued_match {
                Some(true) => return Ok(SendOutcome::Replayed),
                Some(false) => {
                    return Err(DispatchError::conflict(
                        "Message ID was used with different input",
                    ));
                }
                None => {}
            }
        }
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let uploaded_images =
            materialize_images(self.inner.storage.home.path(), id, decoded_images).await?;
        match behavior {
            TurnBehavior::Interrupt => {
                self.cancel(id).await?;
                self.start_turn_locked(
                    id,
                    text,
                    message_id.map(str::to_owned),
                    uploaded_images,
                    fingerprint,
                )
                .await?;
                Ok(SendOutcome::Started { behavior: None })
            }
            TurnBehavior::Queue => {
                let is_running = self
                    .inner
                    .active
                    .read(&id.to_owned(), |run| {
                        run.is_some_and(|active| !active.task.is_finished())
                    })
                    .await;
                if is_running {
                    let queued = self
                        .inner
                        .queues
                        .write(&id.to_owned(), |map| {
                            let queue = map.entry(id.to_owned()).or_default();
                            if queue.len() >= MAX_QUEUED_TURNS_PER_AGENT {
                                return false;
                            }
                            queue.push_back(QueuedTurn {
                                text: text.to_owned(),
                                message_id: message_id.map(str::to_owned),
                                images: uploaded_images,
                                fingerprint,
                            });
                            true
                        })
                        .await;
                    if !queued {
                        return Err(DispatchError::conflict("Agent message queue is full"));
                    }
                    return Ok(SendOutcome::Queued { behavior: "queue" });
                }
                // Reap any already-finished handle before launching immediately.
                if let Some(finished) = self
                    .inner
                    .active
                    .write(&id.to_owned(), |map| map.remove(id))
                    .await
                {
                    finished.close().await;
                }
                self.start_turn_locked(
                    id,
                    text,
                    message_id.map(str::to_owned),
                    uploaded_images,
                    fingerprint,
                )
                .await?;
                Ok(SendOutcome::Started {
                    behavior: Some("queue"),
                })
            }
        }
    }

    pub(crate) async fn availability(&self) -> Vec<Value> {
        let cfg = self.inner.config.clone();
        tokio::task::spawn_blocking(move || {
            let path_env = cfg.env.get("PATH").map(String::as_str);
            [
                ("pi", cfg.pi.as_path()),
                ("claude", cfg.claude.as_path()),
                ("codex", cfg.codex.as_path()),
                ("antigravity", cfg.antigravity.as_path()),
            ]
            .into_iter()
            .map(|(provider, bin)| {
                let available = check_executable(bin, path_env);
                json!({
                    "provider": provider,
                    "available": available,
                    "error": if available { Value::Null } else { json!("Executable not found") },
                })
            })
            .collect()
        })
        .await
        .unwrap_or_default()
    }

    async fn start_turn_locked(
        &self,
        id: &str,
        text: &str,
        message_id: Option<String>,
        images: Vec<Value>,
        fingerprint: String,
    ) -> Result<()> {
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        let permit = self
            .inner
            .processes
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::conflict("Provider process limit reached"))?;
        let turn_id = uuid::Uuid::new_v4().to_string();
        let mut item = json!({"type":"user_message","text":text});
        if let Some(key) = &message_id {
            item["messageId"] = json!(key);
            item["clientMessageId"] = json!(key);
        }
        if !images.is_empty() {
            item["images"] = json!(images);
        }
        let event =
            json!({"type":"timeline","provider":record.provider,"turnId":turn_id,"item":item});
        let token = self
            .inner
            .timeline
            .begin_run(id, event, fingerprint)
            .await?;
        let provider_prompt = format_provider_prompt(text, &images);
        // User admission is durable before any prompt can reach a provider.
        let provider = match self
            .launch(&record, &provider_prompt, &turn_id, token)
            .await
        {
            Ok(provider) => provider,
            Err(_) => {
                let _ = self
                    .inner
                    .timeline
                    .finish_run(
                        id,
                        token,
                        json!({"type":"turn_failed","provider":record.provider,"turnId":turn_id,"error":"Provider startup failed"}),
                    )
                    .await;
                return Err(DispatchError::internal("Provider startup failed"));
            }
        };
        let (stop, stopped) = watch::channel(false);
        let (perm_tx, perm_rx) = mpsc::channel(MAX_PENDING_PERMISSIONS);
        let pending_permissions = Arc::new(Mutex::new(BTreeMap::new()));
        let runs = self.clone();
        let timeline = self.inner.timeline.clone();
        let agent_id = id.to_owned();
        let provider_name = record.provider.clone();
        let run_pending = pending_permissions.clone();
        let task = tokio::spawn(async move {
            drive(
                provider,
                Run {
                    runs,
                    timeline,
                    agent_id,
                    provider_name,
                    turn_id,
                    token,
                    stopped,
                    pending_permissions: run_pending,
                    _permit: permit,
                },
                perm_rx,
            )
            .await;
        });
        self.inner
            .active
            .write(&id.to_owned(), |map| {
                map.insert(
                    id.to_owned(),
                    ActiveRun {
                        id: id.to_owned(),
                        token,
                        provider_name: record.provider.clone(),
                        stop,
                        perm_tx,
                        pending_permissions,
                        task,
                    },
                );
            })
            .await;
        Ok(())
    }

    fn drain_next_queued(
        self,
        id: String,
        finished_token: RunToken,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        Box::pin(async move {
            if self.inner.shutting_down.load(Ordering::Acquire) {
                return;
            }
            let _guard = self.inner.agent_locks.lock(id.clone()).await;
            if self.inner.shutting_down.load(Ordering::Acquire) {
                return;
            }
            // Only remove our own finished run entry; never disturb a replacement run.
            let still_ours = self
                .inner
                .active
                .write(&id, |map| {
                    if map.get(&id).is_some_and(|run| run.token == finished_token) {
                        map.remove(&id);
                        true
                    } else {
                        map.get(&id).is_none()
                    }
                })
                .await;
            if !still_ours {
                return;
            }
            let next = self
                .inner
                .queues
                .write(&id, |map| {
                    let item = map.get_mut(&id).and_then(VecDeque::pop_front);
                    if map.get(&id).is_some_and(VecDeque::is_empty) {
                        map.remove(&id);
                    }
                    item
                })
                .await;
            let Some(next) = next else {
                return;
            };
            let _ = self
                .start_turn_locked(
                    &id,
                    &next.text,
                    next.message_id,
                    next.images,
                    next.fingerprint,
                )
                .await;
        })
    }

    pub(crate) async fn reply_permission(
        &self,
        id: &str,
        request_id: &str,
        response: Value,
    ) -> Result<()> {
        let decision = match response["behavior"].as_str() {
            Some("allow") => PermissionDecision::Allow {
                updated_input: response.get("updatedInput").cloned(),
            },
            Some("deny") => PermissionDecision::Deny {
                message: response["message"].as_str().map(str::to_owned),
            },
            _ => return Err(DispatchError::invalid("Invalid permission response")),
        };
        let active = self
            .inner
            .active
            .read(&id.to_owned(), |run| {
                run.map(|active| (active.provider_name.clone(), active.perm_tx.clone()))
            })
            .await;
        let Some((provider_name, perm_tx)) = active else {
            return Err(DispatchError::not_found(
                "No active run waiting for permission",
            ));
        };
        if provider_name == "codex"
            && matches!(
                decision,
                PermissionDecision::Allow {
                    updated_input: Some(_)
                }
            )
        {
            return Err(DispatchError::invalid(
                "Codex approvals cannot rewrite tool input",
            ));
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        perm_tx
            .send(PermissionReplyCmd {
                request_id: request_id.to_owned(),
                decision,
                resolution: response,
                ack: ack_tx,
            })
            .await
            .map_err(|_| DispatchError::conflict("Active provider run already ended"))?;
        match timeout(Duration::from_secs(5), ack_rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(DispatchError::conflict(
                "Active provider run closed before resolving permission",
            )),
            Err(_) => Err(DispatchError::internal(
                "Timed out waiting for provider permission response",
            )),
        }
    }

    pub(crate) async fn pending_permissions(&self, id: &str) -> Vec<Value> {
        let pending = self
            .inner
            .active
            .read(&id.to_owned(), |run| {
                run.map(|active| active.pending_permissions.clone())
            })
            .await;
        let Some(pending) = pending else {
            return Vec::new();
        };
        pending.lock().await.values().cloned().collect()
    }

    pub(crate) async fn cancel(&self, id: &str) -> Result<()> {
        // Clear any pending queued turns before stopping the active turn so
        // cancellation never drains stale messages afterward.
        self.inner
            .queues
            .write(&id.to_owned(), |map| {
                map.remove(id);
            })
            .await;
        let active = self
            .inner
            .active
            .write(&id.to_owned(), |map| map.remove(id))
            .await;
        // Signal process cleanup even if a disk write prevents cancel persistence.
        if let Some(active) = &active {
            active.stop.send_replace(true);
        }
        let result = self.inner.timeline.cancel_run(id).await;
        if let Some(active) = active {
            active.close().await;
        }
        result
    }

    pub(crate) async fn shutdown(&self) {
        self.inner.shutting_down.store(true, Ordering::Release);
        self.inner.processes.close();
        let queued_ids = self.inner.queues.collect(|_| ()).await;
        let _ = queued_ids;
        let ids = self.inner.active.collect(|run| run.id.clone()).await;
        for id in &ids {
            self.inner
                .queues
                .write(id, |map| {
                    map.remove(id);
                })
                .await;
            self.inner
                .active
                .read(id, |run| {
                    if let Some(run) = run {
                        run.stop.send_replace(true);
                    }
                })
                .await;
        }
        let mut tasks = tokio::task::JoinSet::new();
        for id in ids {
            if let Some(run) = self.inner.active.write(&id, |map| map.remove(&id)).await {
                let timeline = self.inner.timeline.clone();
                tasks.spawn(async move {
                    let _ = timeline.cancel_run(&run.id).await;
                    run.close().await;
                });
            }
        }
        while tasks.join_next().await.is_some() {}
    }

    async fn launch(
        &self,
        record: &AgentRecord,
        text: &str,
        turn_id: &str,
        token: RunToken,
    ) -> Result<RunningProvider> {
        let provider_home = self.inner.storage.home.path().join("provider-home");
        tokio::fs::create_dir_all(&provider_home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        let agent_env: BTreeMap<String, String> = record
            .extra
            .get("env")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        if record.provider == "pi" {
            let sessions = self.inner.storage.home.path().join("provider-sessions");
            tokio::fs::create_dir_all(&sessions)
                .await
                .map_err(|_| DispatchError::internal("Provider session initialization failed"))?;
            let mut config = SessionConfig::new(&record.cwd, provider_home, text);
            config.supervisor = self.inner.supervisor.clone();
            config.env = self.inner.config.env.clone();
            for (k, v) in agent_env {
                if !matches!(k.as_str(), "HOME" | "PI_CODING_AGENT_DIR") {
                    config.env.insert(k, v);
                }
            }
            config.model = record
                .extra
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_owned);
            config.thinking = record
                .extra
                .get("thinkingOptionId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            config.session_file = Some(sessions.join(format!("{}.jsonl", record.id)));
            let limits = ProviderLimits {
                request_timeout: self.inner.config.startup_timeout,
                shutdown_grace: self
                    .inner
                    .config
                    .shutdown_timeout
                    .min(Duration::from_millis(500)),
                ..ProviderLimits::default()
            };
            let provider = PiProvider::new(&self.inner.config.pi, config.clone(), limits)
                .map_err(|_| DispatchError::invalid("Invalid Pi configuration"))?;
            return provider
                .start_session(config)
                .await
                .map(|session| RunningProvider::Pi(Box::new(session)))
                .map_err(|_| DispatchError::internal("Pi startup failed"));
        }
        let kind = ProviderKind::try_from(record.provider.as_str())
            .map_err(|_| DispatchError::invalid("Unsupported provider"))?;
        let binary = match kind {
            ProviderKind::Claude => &self.inner.config.claude,
            ProviderKind::Codex => &self.inner.config.codex,
            ProviderKind::Antigravity => &self.inner.config.antigravity,
        };
        let mut spec = SessionSpec::new(kind, binary, &record.cwd);
        spec.supervisor = self.inner.supervisor.clone();
        // Preserve the host's PATH/locale/proxy settings, while all provider
        // authentication and session files resolve under the explicit home.
        spec.clear_env = false;
        spec.env = self.inner.config.env.clone();
        for (k, v) in agent_env {
            spec.env.insert(k, v);
        }
        for key in ["HOME", "CODEX_HOME", "CLAUDE_CONFIG_DIR"] {
            let path = match key {
                "CODEX_HOME" => provider_home.join(".codex"),
                "CLAUDE_CONFIG_DIR" => provider_home.join(".claude"),
                _ => provider_home.clone(),
            };
            spec.env
                .insert(key.into(), path.to_string_lossy().into_owned());
        }
        if let Some(mode_id) = record.extra.get("modeId").and_then(Value::as_str) {
            spec.permission_mode = parse_permission_mode(mode_id)?;
        }
        spec.model = record
            .extra
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        spec.effort = record
            .extra
            .get("thinkingOptionId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        spec.max_frame_bytes = 1024 * 1024;
        spec.handshake_timeout = self.inner.config.startup_timeout;
        spec.shutdown_timeout = self.inner.config.shutdown_timeout;
        if let Some(resume) = record.extra.get("providerResume") {
            spec.resume = Some(
                serde_json::from_value(resume.clone())
                    .map_err(|_| DispatchError::internal("Invalid provider resume state"))?,
            );
        }
        let mut handle = ProviderRegistry::new()
            .spawn(spec)
            .await
            .map_err(|_| DispatchError::internal("Provider startup failed"))?;
        // These codecs reject Send until their actual handshake has completed.
        // Keep ownership of the handle outside timeout so every failure joins
        // process cleanup instead of leaving a detached startup task behind.
        let ready = timeout(self.inner.config.startup_timeout, async {
            loop {
                match handle.events.recv().await {
                    Some(CodecEvent::Ready) => return Ok(()),
                    Some(CodecEvent::PersistenceUpdated(resume)) => {
                        self.inner
                            .timeline
                            .resume_run(
                                &record.id,
                                token,
                                serde_json::to_value(resume).expect("resume handle"),
                            )
                            .await?;
                    }
                    _ => return Err(DispatchError::internal("Provider handshake failed")),
                }
            }
        })
        .await;
        if !matches!(ready, Ok(Ok(()))) {
            let _ = handle.close().await;
            return Err(DispatchError::internal("Provider handshake failed"));
        }
        if handle
            .send(Command::Send {
                turn_id: turn_id.into(),
                text: text.into(),
            })
            .await
            .is_err()
        {
            let _ = handle.close().await;
            return Err(DispatchError::internal("Provider send failed"));
        }
        Ok(RunningProvider::Codec(handle))
    }
}

enum RunningProvider {
    Pi(Box<ProviderSession>),
    Codec(SessionHandle),
}

struct Run {
    runs: ProviderRuns,
    timeline: Arc<DurableTimeline>,
    agent_id: String,
    provider_name: String,
    turn_id: String,
    token: RunToken,
    stopped: watch::Receiver<bool>,
    pending_permissions: Arc<Mutex<BTreeMap<String, Value>>>,
    _permit: OwnedSemaphorePermit,
}

async fn handle_permission_reply(
    provider: &mut RunningProvider,
    run: &Run,
    cmd: PermissionReplyCmd,
) {
    let exists = {
        let map = run.pending_permissions.lock().await;
        map.contains_key(&cmd.request_id)
    };
    if !exists {
        let _ = cmd.ack.send(Err(DispatchError::not_found(
            "Pending permission request not found",
        )));
        return;
    }
    let send_res = match provider {
        RunningProvider::Codec(session) => session
            .send(Command::ReplyPermission {
                request_id: cmd.request_id.clone(),
                decision: cmd.decision,
            })
            .await
            .map_err(|_| {
                DispatchError::conflict("Provider closed before receiving permission reply")
            }),
        RunningProvider::Pi(_) => Err(DispatchError::unsupported(
            "Pi provider does not support interactive permission prompts",
        )),
    };
    if let Err(err) = send_res {
        let _ = cmd.ack.send(Err(err));
        return;
    }
    run.pending_permissions.lock().await.remove(&cmd.request_id);
    let _ = run
        .timeline
        .publish_run(
            &run.agent_id,
            run.token,
            json!({
                "type": "permission_resolved",
                "provider": run.provider_name,
                "requestId": cmd.request_id,
                "resolution": cmd.resolution,
            }),
        )
        .await;
    let _ = cmd.ack.send(Ok(()));
}

async fn drive(
    mut provider: RunningProvider,
    run: Run,
    mut perm_rx: mpsc::Receiver<PermissionReplyCmd>,
) {
    let mut stopped = run.stopped.clone();
    let mut terminal = json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider stopped before completing the turn"});
    loop {
        if *stopped.borrow() {
            break;
        }
        let event = tokio::select! {
            biased;
            _ = stopped.changed() => break,
            reply = perm_rx.recv() => {
                if let Some(cmd) = reply {
                    handle_permission_reply(&mut provider, &run, cmd).await;
                }
                continue;
            }
            event = next_event(&mut provider, &run) => match event {
                Ok(Some(event)) => event,
                _ => break,
            }
        };
        if matches!(
            event["type"].as_str(),
            Some("turn_completed" | "turn_failed" | "turn_canceled")
        ) {
            terminal = event;
            break;
        }
        if run
            .timeline
            .publish_run(&run.agent_id, run.token, event)
            .await
            .is_err()
        {
            terminal["error"] = json!("Provider event could not be committed");
            break;
        }
    }
    run.pending_permissions.lock().await.clear();
    match &mut provider {
        RunningProvider::Pi(session) => {
            let pgid = session.pid() as i32;
            session.cancel();
            let _ = session.wait().await;
            reap_pi_group(pgid).await;
        }
        RunningProvider::Codec(session) => {
            let _ = session.close().await;
        }
    }
    let was_stopped = *stopped.borrow();
    // Token validation in the writer drops this completion after cancel/archive,
    // even when the process had a buffered terminal event before it was killed.
    let _ = run
        .timeline
        .finish_run(&run.agent_id, run.token, terminal)
        .await;
    let runs = run.runs.clone();
    let agent_id = run.agent_id.clone();
    let token = run.token;
    // Release process permit BEFORE spawning queued-turn drain so max_processes=1
    // agents can immediately reuse their own slot for the next queued turn.
    drop(run._permit);
    if !was_stopped && !runs.inner.shutting_down.load(Ordering::Acquire) {
        tokio::spawn(async move {
            runs.drain_next_queued(agent_id, token).await;
        });
    }
}

async fn reap_pi_group(pgid: i32) {
    #[cfg(target_os = "linux")]
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let mut status = 0;
            // WNOHANG never blocks a Tokio worker and a negative PGID restricts
            // collection to descendants of this one already-terminated run.
            let result = unsafe { libc::waitpid(-pgid, &mut status, libc::WNOHANG) };
            if result < 0 || tokio::time::Instant::now() >= deadline {
                break;
            }
            if result == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = pgid;
}

async fn next_event(provider: &mut RunningProvider, run: &Run) -> Result<Option<Value>> {
    match provider {
        RunningProvider::Pi(session) => Ok(session
            .recv_protocol_event()
            .await
            .map_err(|_| DispatchError::internal("Invalid Pi stream"))?
            .map(|event| {
                let mut event = serde_json::to_value(event).expect("protocol event");
                event["turnId"] = json!(run.turn_id);
                event
            })),
        RunningProvider::Codec(session) => loop {
            let Some(event) = session.events.recv().await else {
                return Ok(None);
            };
            let value = match event {
                CodecEvent::Ready => continue,
                CodecEvent::PersistenceUpdated(handle) => {
                    let handle = serde_json::to_value(handle).expect("resume handle");
                    run.timeline
                        .resume_run(&run.agent_id, run.token, handle)
                        .await?;
                    continue;
                }
                CodecEvent::TextDelta {
                    turn_id,
                    message_id,
                    text,
                } => {
                    if turn_id != run.turn_id || text.is_empty() {
                        continue;
                    }
                    let mut item = json!({"type":"assistant_message","text":text});
                    if let Some(message_id) = message_id {
                        item["messageId"] = json!(message_id);
                    }
                    json!({"type":"timeline","provider":run.provider_name,"turnId":run.turn_id,"item":item})
                }
                CodecEvent::ThinkingDelta { turn_id, text, .. } => {
                    if turn_id != run.turn_id || text.is_empty() {
                        continue;
                    }
                    json!({"type":"timeline","provider":run.provider_name,"turnId":run.turn_id,"item":{"type":"reasoning","text":text}})
                }
                CodecEvent::ToolCall {
                    turn_id,
                    tool_id,
                    name,
                    input,
                } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    json!({"type":"timeline","provider":run.provider_name,"turnId":run.turn_id,
                        "item":{"type":"tool_call","callId":tool_id,"name":name,"status":"running","detail":{"type":"unknown","input":input,"output":null},"error":null}})
                }
                CodecEvent::ToolResult {
                    turn_id,
                    tool_id,
                    result,
                    is_error,
                } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    let status = if is_error { "failed" } else { "completed" };
                    let error = if is_error {
                        json!({"message": result.as_str().unwrap_or("Tool call failed")})
                    } else {
                        Value::Null
                    };
                    json!({"type":"timeline","provider":run.provider_name,"turnId":run.turn_id,
                        "item":{"type":"tool_call","callId":tool_id,"name":"tool","status":status,"detail":{"type":"unknown","input":null,"output":result},"error":error}})
                }
                CodecEvent::PermissionDenied {
                    turn_id,
                    action,
                    display_name,
                } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    let label = display_name.as_deref().unwrap_or(action.as_str());
                    json!({"type":"timeline","provider":run.provider_name,"turnId":run.turn_id,
                        "item":{"type":"error","message":format!("Permission denied for {label}")}})
                }
                CodecEvent::PermissionRequest {
                    request_id,
                    tool_name,
                    input,
                    ..
                } => {
                    let mut perm_req = json!({
                        "id": request_id,
                        "provider": run.provider_name,
                        "name": tool_name,
                        "kind": "tool",
                    });
                    if input.is_object() {
                        perm_req["input"] = input;
                    } else if !input.is_null() {
                        perm_req["input"] = json!({"value": input});
                    }
                    let mut pending = run.pending_permissions.lock().await;
                    if pending.len() >= MAX_PENDING_PERMISSIONS
                        && !pending.contains_key(&request_id)
                    {
                        json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Pending permission queue overflow"})
                    } else {
                        pending.insert(request_id, perm_req.clone());
                        drop(pending);
                        json!({
                            "type": "permission_requested",
                            "provider": run.provider_name,
                            "request": perm_req,
                        })
                    }
                }
                CodecEvent::TurnFinished { turn_id, outcome } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    match outcome {
                        TurnOutcome::Completed => {
                            json!({"type":"turn_completed","provider":run.provider_name,"turnId":run.turn_id})
                        }
                        TurnOutcome::Interrupted => {
                            json!({"type":"turn_canceled","provider":run.provider_name,"turnId":run.turn_id,"reason":"aborted"})
                        }
                        TurnOutcome::Failed { .. } => {
                            json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider turn failed"})
                        }
                    }
                }
                CodecEvent::SessionFailed { .. } => {
                    json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider session failed"})
                }
            };
            return Ok(Some(value));
        },
    }
}
