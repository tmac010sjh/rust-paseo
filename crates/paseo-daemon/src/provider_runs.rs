//! Real provider process ownership, bounded admission, queueing, permissions, and cancellation outside event queues.
use std::{
    collections::BTreeMap,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use paseo_protocol::host_operator::{MessageOrigin, delivery::MarkedDelivery};
use paseo_providers::{
    CodecEvent, Command, PermissionDecision, PiProvider, PiSession, PiTurn, ProviderKind,
    ProviderLimits, ProviderRegistry, SessionConfig, SessionHandle, SessionSpec, TurnOutcome,
};
use paseo_storage::{AgentRecord, Storage, request_fingerprint};
use serde_json::{Value, json};
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};

use crate::{
    dispatch::{
        DispatchError, Result,
        send_ack::{Phase as SendPhase, SendAck},
    },
    durable_queue::{DurableQueue, QueuedTurn},
    durable_timeline::{DurableTimeline, RUN_TEXT_BYTES, RUN_TEXT_ROWS},
    manager::RunToken,
    provider_modes::parse_permission_mode,
    resource_locks::{ResourceLocks, ResourceTable},
    sharded::ShardedIndex,
};

#[path = "launch_control.rs"]
mod launch_control;
use launch_control::{LaunchState, START_CANCELED};

#[path = "provider_startup.rs"]
pub(crate) mod startup;

#[path = "provider_questions.rs"]
mod questions;

#[cfg(test)]
#[path = "provider_runs_tests.rs"]
mod tests;

// Admit bounded native tool results before the durable event budget truncates
// them. This matches the default relay wire limit, independently of page size.
const PROVIDER_FRAME_BYTES: usize = 4 * paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES;
const MAX_PENDING_PERMISSIONS: usize = 16;
const ACTIVE_RUN_CLOSE_OVERHEAD: Duration = Duration::from_secs(3);
/// Hard ceiling for driver close, independent of the configured grace.
///
/// The CLI watchdog kills `paseo archive` after 15s, and archive spends that
/// budget on the pre-flight snapshot, the run fence, and the durable writes.
/// A host that raises `shutdown_timeout` must not be able to push provider
/// teardown past the caller's budget, so the derived deadline is clamped here.
const MAX_ACTIVE_RUN_CLOSE: Duration = Duration::from_secs(10);
/// A genuinely silent provider run must fail before the outer worker's 480s
/// no-log watchdog fires, leaving room to publish diagnostics and reap it.
const PROVIDER_TOOL_IDLE_TIMEOUT: Duration = Duration::from_secs(450);
/// Keep idle Codex app-server processes warm across turns to avoid ~3s cold
/// starts and full thread/resume replay on every user message.
const WARM_CODEX_IDLE_TTL: Duration = Duration::from_secs(600);
const MAX_WARM_CODEX_SESSIONS: usize = 8;
const MAX_IMAGES_PER_MESSAGE: usize = 8;
pub(crate) const MAX_MESSAGE_TEXT_BYTES: usize = 1024 * 1024;
const MAX_IMAGE_BYTES: usize = 16 * 1024 * 1024;

pub(crate) struct DecodedImage {
    pub(crate) mime_type: String,
    pub(crate) ext: &'static str,
    pub(crate) bytes: Vec<u8>,
}

fn validate_message_text(text: &str) -> Result<()> {
    if text.is_empty() || text.len() > MAX_MESSAGE_TEXT_BYTES {
        return Err(DispatchError::invalid(
            "Message must contain 1..1048576 text bytes",
        ));
    }
    Ok(())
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
    Steer,
}

enum SteerCmd {
    Message(String),
    Question {
        text: String,
        ack: oneshot::Sender<Result<()>>,
    },
}

struct PermissionReplyCmd {
    request_id: String,
    decision: PermissionDecision,
    resolution: Value,
    ack: oneshot::Sender<Result<Value>>,
}

/// Trusted, host-side launch settings. Never populated from a WebSocket request.
#[derive(Clone)]
pub struct ProviderLaunchConfig {
    pub pi: PathBuf,
    pub claude: PathBuf,
    pub codex: PathBuf,
    pub antigravity: PathBuf,
    pub opencode: PathBuf,
    /// Executable supporting the internal guardian entry point; host setting only.
    pub supervisor_binary: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub max_processes: usize,
    /// Bound simultaneous provider initialization independently of long-lived process capacity.
    pub max_starting_processes: usize,
    pub startup_timeout: Duration,
    pub shutdown_timeout: Duration,
    /// Maximum time without provider timeline activity before the daemon fails a worker turn.
    pub worker_idle_timeout: Duration,
}

impl Default for ProviderLaunchConfig {
    fn default() -> Self {
        Self {
            pi: "pi".into(),
            claude: "claude".into(),
            codex: "codex".into(),
            antigravity: "agy".into(),
            opencode: "opencode".into(),
            supervisor_binary: None,
            env: BTreeMap::new(),
            // High-concurrency default (>= 32). Upstream LLM account concurrency is governed
            // per-provider by model-pool; NEVER lower this default to work around upstream 429/quota errors.
            // Hosts can tune this via PASEO_MAX_PROVIDER_PROCESSES (1..=256).
            max_processes: 64,
            // Heavy provider runtimes must not all cold-start at once on small hosts.
            max_starting_processes: 4,
            // Generous startup budget for cold-starting providers and first-turn admission
            // under heavy host CPU load. Tunable via PASEO_PROVIDER_STARTUP_TIMEOUT_SECS (5..=300).
            startup_timeout: Duration::from_secs(45),
            shutdown_timeout: Duration::from_secs(5),
            worker_idle_timeout: PROVIDER_TOOL_IDLE_TIMEOUT,
        }
    }
}

// Begin is owned by the durable writer even if its reply is dropped. Arm
// before submitting it; transfer responsibility only at driver registration.
struct PendingLaunch {
    turn_id: String,
    agent_id: String,
    timeline: Option<Arc<DurableTimeline>>,
    runtime: tokio::runtime::Handle,
}

impl Drop for PendingLaunch {
    fn drop(&mut self) {
        if let Some(timeline) = self.timeline.take() {
            let id = std::mem::take(&mut self.agent_id);
            let turn = std::mem::take(&mut self.turn_id);
            self.runtime.spawn(async move {
                let _ = timeline.cancel_if_turn(&id, Some(turn)).await;
            });
        }
    }
}

struct ActiveRun {
    id: String,
    token: RunToken,
    provider_name: String,
    stop: watch::Sender<bool>,
    perm_tx: mpsc::Sender<PermissionReplyCmd>,
    steer_tx: mpsc::Sender<SteerCmd>,
    pending_permissions: Arc<Mutex<BTreeMap<String, Value>>>,
    task: JoinHandle<Result<()>>,
    closed: Option<Result<()>>,
}
impl ActiveRun {
    async fn join(&mut self) -> Result<()> {
        self.stop.send_replace(true);
        if self.closed.is_none() {
            self.closed = Some((&mut self.task).await.unwrap_or_else(|_| {
                Err(DispatchError::coded(
                    "STOP_FAILED",
                    "Provider owner failed; termination is not confirmed",
                ))
            }));
        }
        self.closed.clone().expect("joined provider owner")
    }

    // Archive and bulk shutdown retain their independent driver watchdog.
    // An admitted cancel RPC must instead keep ownership through a real join.
    async fn close_bounded(&mut self, deadline: Duration) -> Result<()> {
        match timeout(deadline, self.join()).await {
            Ok(result) => result,
            Err(_) => {
                self.task.abort();
                let _ = (&mut self.task).await;
                Ok(())
            }
        }
    }
}
impl Drop for ActiveRun {
    fn drop(&mut self) {
        self.stop.send_replace(true);
    }
}

struct AdmissionLedger {
    limit: usize,
    queued: AtomicUsize,
    inflight: AtomicUsize,
    total_admitted: AtomicUsize,
    total_cancelled: AtomicUsize,
}

struct QueueTicket(Arc<AdmissionLedger>);

impl Drop for QueueTicket {
    fn drop(&mut self) {
        self.0.queued.fetch_sub(1, Ordering::AcqRel);
    }
}

struct ProcessPermit {
    _permit: OwnedSemaphorePermit,
    ledger: Arc<AdmissionLedger>,
    completed: bool,
}

impl ProcessPermit {
    fn complete(&mut self) {
        self.completed = true;
    }
}

impl Drop for ProcessPermit {
    fn drop(&mut self) {
        self.ledger.inflight.fetch_sub(1, Ordering::AcqRel);
        if !self.completed {
            self.ledger.total_cancelled.fetch_add(1, Ordering::Relaxed);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WarmCodexKey {
    cwd: String,
    model: Option<String>,
    effort: Option<String>,
    mode_id: Option<String>,
    native_id: Option<String>,
    env: BTreeMap<String, String>,
}

impl WarmCodexKey {
    fn from_record(record: &AgentRecord, agent_env: &BTreeMap<String, String>) -> Self {
        let native_id = record
            .extra
            .get("providerResume")
            .and_then(|v| v.get("native_id"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        Self {
            cwd: record.cwd.clone(),
            model: record
                .extra
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_owned),
            effort: record
                .extra
                .get("thinkingOptionId")
                .and_then(Value::as_str)
                .map(str::to_owned),
            mode_id: record
                .extra
                .get("modeId")
                .and_then(Value::as_str)
                .map(str::to_owned),
            native_id,
            env: agent_env.clone(),
        }
    }
}

struct WarmCodexSession {
    key: WarmCodexKey,
    handle: SessionHandle,
    persistence: Option<Value>,
    parked_at: Instant,
    generation: u64,
}

struct ProviderRunsInner {
    storage: Storage,
    timeline: Arc<DurableTimeline>,
    agent_locks: Arc<ResourceLocks>,
    launches: ResourceTable<watch::Sender<LaunchState>>,
    config: ProviderLaunchConfig,
    supervisor: Option<paseo_providers::ProcessSupervisor>,
    processes: Arc<Semaphore>,
    admission: Arc<AdmissionLedger>,
    startup_processes: Arc<Semaphore>,
    active: ShardedIndex<String, ActiveRun>,
    warm_codex: Mutex<BTreeMap<String, WarmCodexSession>>,
    warm_codex_gen: AtomicU64,
    pub(crate) queues: Arc<DurableQueue>,
    shutting_down: AtomicBool,
    startup_log: std::sync::OnceLock<crate::lifecycle::log_worker::LogHandle>,
    metrics: std::sync::OnceLock<Arc<crate::lifecycle::metrics::RuntimeMetrics>>,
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
            || config.max_starting_processes == 0
            || config.max_starting_processes > 256
            || config.startup_timeout.is_zero()
            || config.shutdown_timeout.is_zero()
            || config.worker_idle_timeout.is_zero()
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
                queues: Arc::new(DurableQueue::new(storage.home.path().join("agent-queues"))),
                storage,
                timeline,
                agent_locks,
                launches: ResourceTable::default(),
                processes: Arc::new(Semaphore::new(config.max_processes)),
                admission: Arc::new(AdmissionLedger {
                    limit: config.max_processes,
                    queued: AtomicUsize::new(0),
                    inflight: AtomicUsize::new(0),
                    total_admitted: AtomicUsize::new(0),
                    total_cancelled: AtomicUsize::new(0),
                }),
                startup_processes: Arc::new(Semaphore::new(
                    config.max_starting_processes.min(config.max_processes),
                )),
                supervisor,
                config,
                active: ShardedIndex::new(32),
                warm_codex: Mutex::new(BTreeMap::new()),
                warm_codex_gen: AtomicU64::new(1),
                shutting_down: AtomicBool::new(false),
                startup_log: std::sync::OnceLock::new(),
                metrics: std::sync::OnceLock::new(),
            }),
        })
    }

    pub(crate) fn inner_log(
        &self,
        log: crate::lifecycle::log_worker::LogHandle,
    ) -> std::result::Result<(), crate::lifecycle::log_worker::LogHandle> {
        self.inner.startup_log.set(log)
    }

    pub(crate) fn set_metrics(
        &self,
        metrics: Arc<crate::lifecycle::metrics::RuntimeMetrics>,
    ) -> std::result::Result<(), Arc<crate::lifecycle::metrics::RuntimeMetrics>> {
        self.inner.metrics.set(metrics)
    }

    pub(crate) fn record_storage_operation(&self) {
        if let Some(metrics) = self.inner.metrics.get() {
            metrics.add_storage_operations(1);
        }
    }

    /// Trusted settings and the same process budget used by running agents.
    pub(crate) fn catalog_launch(
        &self,
    ) -> (
        ProviderLaunchConfig,
        Arc<Semaphore>,
        Arc<Semaphore>,
        Option<paseo_providers::ProcessSupervisor>,
    ) {
        (
            self.inner.config.clone(),
            self.inner.processes.clone(),
            self.inner.startup_processes.clone(),
            self.inner.supervisor.clone(),
        )
    }

    async fn acquire_process(&self) -> Result<ProcessPermit> {
        // A finite queue prevents arbitrary request fan-out from becoming an
        // unbounded memory/latency sink. Semaphore waiters are FIFO; agent locks
        // serialize submissions for each individual agent.
        let queue_limit = self.inner.admission.limit.saturating_mul(8).max(32);
        self.inner
            .admission
            .queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                (queued < queue_limit).then_some(queued + 1)
            })
            .map_err(|_| DispatchError::conflict("Provider admission queue is full; retry"))?;
        let queued = QueueTicket(self.inner.admission.clone());
        let result = timeout(
            Duration::from_secs(30),
            self.inner.processes.clone().acquire_owned(),
        )
        .await;
        drop(queued);
        let permit = match result {
            Ok(Ok(permit)) => permit,
            Ok(Err(_)) => {
                return Err(DispatchError::conflict("Provider process admission closed"));
            }
            Err(_) => {
                return Err(DispatchError::conflict(
                    "Provider admission deadline expired; retry",
                ));
            }
        };
        self.inner.admission.inflight.fetch_add(1, Ordering::AcqRel);
        self.inner
            .admission
            .total_admitted
            .fetch_add(1, Ordering::Relaxed);
        Ok(ProcessPermit {
            _permit: permit,
            ledger: self.inner.admission.clone(),
            completed: false,
        })
    }

    /// Admission counters are exposed for deterministic unit/integration assertions.
    #[cfg(test)]
    fn admission_snapshot(&self) -> Value {
        json!({
            "inflight": self.inner.admission.inflight.load(Ordering::Acquire),
            "queued": self.inner.admission.queued.load(Ordering::Acquire),
            "limit": self.inner.admission.limit,
            "total_admitted": self.inner.admission.total_admitted.load(Ordering::Acquire),
            "total_cancelled": self.inner.admission.total_cancelled.load(Ordering::Acquire),
        })
    }

    async fn acquire_startup(&self, provider: &str) -> Result<OwnedSemaphorePermit> {
        let queued = Instant::now();
        match timeout(
            self.inner.config.startup_timeout,
            self.inner.startup_processes.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => Ok(permit),
            Ok(Err(_)) => Err(DispatchError::conflict("Provider startup queue is closed")),
            Err(_) => Err(self.startup_error(
                provider,
                paseo_providers::startup::StartupFailure::new(
                    paseo_providers::startup::StartupCategory::Timeout,
                    paseo_providers::startup::StartupStage::StartupQueue,
                    "provider startup queue admission timed out",
                )
                .with_elapsed(queued.elapsed()),
            )),
        }
    }

    async fn begin_handshake(
        &self,
        provider: &str,
        resuming: bool,
        admitted: Option<&SendAck>,
    ) -> Result<OwnedSemaphorePermit> {
        SendAck::committed(admitted, SendPhase::Admitted("startup_queue"));
        let permit = self.acquire_startup(provider).await?;
        let phase = if resuming {
            "resume_handshake"
        } else {
            "provider_handshake"
        };
        SendAck::committed(admitted, SendPhase::Admitted(phase));
        Ok(permit)
    }

    #[cfg(test)]
    pub(crate) async fn send(&self, request: &Value) -> Result<SendOutcome> {
        self.send_with_receipt(request, true, None)
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Caller holds only this agent's request lock through admission/launch.
    /// Return the actual queue key even when the caller left it to the daemon.
    pub(crate) async fn send_with_receipt(
        &self,
        request: &Value,
        active_turn_behaviors: bool,
        ack: Option<&SendAck>,
    ) -> Result<(SendOutcome, String)> {
        let text = request["text"].as_str().expect("validated request");
        validate_message_text(text)?;
        let key = request["messageId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let outcome = self
            .send_validated(request, &key, active_turn_behaviors, ack)
            .await?;
        Ok((outcome, key))
    }

    /// Creation already checked the initial prompt before reserving resources.
    pub(crate) async fn send_initial(&self, request: &Value) -> Result<SendOutcome> {
        let key = request["messageId"].as_str().expect("initial prompt key");
        self.send_validated(request, key, true, None).await
    }

    async fn has_send_receipt(
        &self,
        id: &str,
        key: &str,
        fingerprint: &str,
        ack: Option<&SendAck>,
    ) -> Result<bool> {
        SendAck::before(ack, SendPhase::Preparing("queue_reconcile"))?;
        let active = self.has_active_run(id).await;
        if active {
            SendAck::before(ack, SendPhase::Waiting("queue_receipt"))?;
        }
        let queue = async {
            let receipt = self.inner.queues.receipt(id, key).await?;
            // Claiming a turn never changes its committed input. Reject a
            // conflicting retry before it can wait for history or recover claims.
            if receipt
                .as_ref()
                .is_some_and(|item| item.fingerprint != fingerprint)
            {
                return Err(DispatchError::conflict(
                    "Message ID was used with different input",
                ));
            }
            Ok(receipt)
        };
        let history = async {
            SendAck::before(ack, SendPhase::Waiting("timeline_receipt"))?;
            self.inner.timeline.receipt(id, key, fingerprint).await
        };
        tokio::pin!(queue, history);
        let queued = tokio::select! {
            biased;
            receipt = &mut queue => {
                let receipt = receipt?;
                // The queue already proves admission, even if a live turn's
                // completion write failed and left its claim in place.
                if receipt.is_none() && history.await? {
                    return Ok(true);
                }
                // Only idle claims need recovery. An unclaimed retry must not
                // wait for unrelated claims, even if stop failed to hold it.
                if !active && receipt.as_ref().is_none_or(|item| item.dispatching) {
                    SendAck::before(ack, SendPhase::Preparing("queue_reconcile"))?;
                    self.reconcile_claims(id).await?;
                }
                receipt
            }
            // A live turn can also be replayed while a queue write is pending.
            // A miss still needs both lookups before any new admission.
            replayed = &mut history, if active => {
                if replayed? {
                    return Ok(true);
                }
                SendAck::before(ack, SendPhase::Waiting("queue_receipt"))?;
                queue.await?
            }
        };
        Ok(queued.is_some())
    }

    async fn send_validated(
        &self,
        request: &Value,
        key: &str,
        active_turn_behaviors: bool,
        ack: Option<&SendAck>,
    ) -> Result<SendOutcome> {
        let id = request["agentId"].as_str().expect("validated request");
        let text = request["text"].as_str().expect("validated request");
        let origin = MessageOrigin::parse(request).map_err(DispatchError::invalid)?;
        let is_agent = matches!(origin, MessageOrigin::Agent { .. });
        let behavior = match request["activeTurnBehavior"].as_str() {
            None if is_agent => TurnBehavior::Steer,
            None | Some("interrupt") => TurnBehavior::Interrupt,
            Some("queue") => TurnBehavior::Queue,
            Some("steer") => TurnBehavior::Steer,
            Some(_) => return Err(DispatchError::invalid("Invalid active turn behavior")),
        };
        self.visible_queue_agent(id)?;
        if request.get("sessionMode").is_some()
            || request["attachments"]
                .as_array()
                .is_some_and(|items| !items.is_empty())
        {
            return Err(DispatchError::unsupported(
                "This message delivery option is not integrated yet",
            ));
        }
        let decoded_images = validate_images(request.get("images"))?;
        if key.is_empty() || key.len() > 512 {
            return Err(DispatchError::invalid("Invalid message ID"));
        }
        let behavior_str = match behavior {
            TurnBehavior::Interrupt => "interrupt",
            TurnBehavior::Queue => "queue",
            TurnBehavior::Steer => "steer",
        };
        let mut fingerprint = request.clone();
        let fields = fingerprint.as_object_mut().expect("request object");
        fields.remove("requestId");
        fields.remove("messageId");
        fields.insert("activeTurnBehavior".into(), json!(behavior_str));
        let fingerprint = request_fingerprint(&fingerprint);
        if self.has_send_receipt(id, key, &fingerprint, ack).await? {
            return Ok(SendOutcome::Replayed);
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
        SendAck::before(ack, SendPhase::Preparing("message_input"))?;
        let uploaded_images =
            materialize_images(self.inner.storage.home.path(), id, decoded_images).await?;
        let sender = match origin {
            MessageOrigin::Person => json!({"kind":"user"}),
            MessageOrigin::Agent { id: source, server } => {
                let mut sender = json!({"kind":"agent_message","agentId":source});
                if let Some(server) = server {
                    sender["serverId"] = json!(server);
                } else if let Some(agent) = self.inner.storage.agents.get(source)
                    && let Some(title) = agent.extra.get("title").and_then(Value::as_str)
                {
                    sender["title"] = json!(title);
                }
                sender
            }
        };
        let turn = QueuedTurn {
            id: key.to_owned(),
            seq: 0,
            enqueued_at: crate::dispatch::now(),
            text: text.to_owned(),
            message_id: Some(key.to_owned()),
            images: uploaded_images,
            fingerprint,
            sender,
            held: false,
            dispatching: false,
            urgent: false,
            provider_switch: None,
            session_mode: None,
        };
        let running = self
            .inner
            .active
            .read(&id.to_owned(), |run| {
                run.is_some_and(|r| !r.task.is_finished())
            })
            .await;
        // Every agent message belongs to the durable queue, including an
        // interrupt. Without native steering, never preempt a live turn for steer.
        if is_agent || behavior == TurnBehavior::Queue {
            // A live turn without native steering, or a legacy agent, falls
            // back to queue. The fingerprint retains the requested behavior.
            let delivered_as =
                if (!active_turn_behaviors || running) && behavior == TurnBehavior::Steer {
                    "queue"
                } else {
                    behavior_str
                };
            SendAck::before(ack, SendPhase::Writing("queue_write"))?;
            self.inner.queues.enqueue(id, turn).await?;
            SendAck::committed(ack, SendPhase::Queued(delivered_as));
            self.inner.queues.hold(id, false).await?;
            if !running || behavior == TurnBehavior::Interrupt {
                self.stop_active(id).await?;
                let batch = self.claim_after_run(id, None).await?;
                self.dispatch_batch(id, &batch).await?;
            }
            return Ok(SendOutcome::Queued {
                behavior: delivered_as,
            });
        }
        if behavior == TurnBehavior::Steer && running && request.get("sourceAgentId").is_none() {
            let codex_steer = self
                .inner
                .active
                .read(&id.to_owned(), |run| {
                    run.filter(|r| !r.task.is_finished() && r.provider_name == "codex")
                        .map(|r| r.steer_tx.clone())
                })
                .await;
            SendAck::before(ack, SendPhase::Waiting("steer"))?;
            if let Some(tx) = codex_steer
                && tx.try_send(SteerCmd::Message(text.to_owned())).is_ok()
            {
                return Ok(SendOutcome::Started {
                    behavior: Some("steer"),
                });
            }
        }
        // Human steers are direct "Send now" requests and may replace a turn on
        // providers without steering. Preserve pending FIFO before the new text.
        SendAck::before(ack, SendPhase::Preparing("stop_active"))?;
        self.stop_active(id).await?;
        SendAck::before(ack, SendPhase::Waiting("queue_list"))?;
        let pending = self.inner.queues.list(id).await?;
        if pending.is_empty() {
            self.start_plain_batch_locked(id, &[turn], ack).await?;
        } else {
            SendAck::before(ack, SendPhase::Writing("queue_write"))?;
            self.inner.queues.enqueue(id, turn).await?;
            SendAck::committed(ack, SendPhase::Queued(behavior_str));
            self.inner.queues.hold(id, false).await?;
            let batch = self.claim_after_run(id, Some(key)).await?;
            self.dispatch_batch(id, &batch).await?;
        }
        Ok(SendOutcome::Started { behavior: None })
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
                ("opencode", cfg.opencode.as_path()),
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

    async fn start_batch_locked(&self, id: &str, batch: &[QueuedTurn]) -> Result<()> {
        if batch.iter().any(|turn| turn.session_mode.is_some()) {
            return Err(DispatchError::unsupported(
                "Queued session modes are not integrated yet",
            ));
        }
        if batch.iter().any(|turn| turn.provider_switch.is_some()) {
            if batch.len() != 1 {
                return Err(DispatchError::internal("Invalid provider switch batch"));
            }
            return self.run_queued_switch(id, &batch[0]).await;
        }
        self.start_plain_batch_locked(id, batch, None).await
    }

    async fn start_plain_batch_locked(
        &self,
        id: &str,
        batch: &[QueuedTurn],
        ack: Option<&SendAck>,
    ) -> Result<()> {
        SendAck::before(ack, SendPhase::Preparing("rewind_reconcile"))?;
        self.inner.timeline.reconcile_claude_rewind(id).await?;
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        SendAck::before(ack, SendPhase::Waiting("process_admission"))?;
        let permit = self.wait_for_launch(id, self.acquire_process()).await?;
        // A pending rewind blocks begin_run: resume and settle before admitting
        // the next receipt, then reuse that same native session for the send.
        SendAck::before(ack, SendPhase::Waiting("rewind_control"))?;
        let pending = self.inner.storage.timelines.control(id).await?.rewind;
        let recovered = if matches!(record.provider.as_str(), "codex" | "claude" | "pi")
            && record.extra.contains_key("providerResume")
            && (pending.is_some() || record.extra.contains_key("providerFreshSessionId"))
        {
            SendAck::before(ack, SendPhase::Preparing("provider_recovery"))?;
            Some(
                // Recovery precedes the durable write. Its handshake must
                // never produce an admitted receipt.
                self.prepare(&record, None)
                    .await
                    .map_err(|error| self.ensure_startup_error(&record.provider, error))?,
            )
        } else {
            None
        };
        let admission = async {
            SendAck::before(ack, SendPhase::Writing("timeline_write"))?;
            self.admit_batch(&record, batch).await
        }
        .await;
        let (token, launch, provider_prompt) = match admission {
            Ok(admitted) => admitted,
            Err(error) => {
                if let Some(prepared) = recovered {
                    prepared.close().await;
                }
                return Err(error);
            }
        };
        // User admission is durable before any prompt can reach a provider.
        SendAck::committed(ack, SendPhase::Admitted("provider_prepare"));
        let launched = async {
            let prepared = match recovered {
                Some(prepared) => prepared,
                None => self.prepare(&record, ack).await?,
            };
            self.send_prepared(
                &record,
                prepared,
                &provider_prompt,
                &launch.turn_id,
                token,
                ack,
            )
            .await
        }
        .await;
        let provider = match launched {
            Ok(provider) => provider,
            // PendingLaunch fences cancellation to the admitted turn. The stop
            // owner also waits for timeline cancellation before acknowledging.
            Err(error) if error.code == START_CANCELED => return Err(error),
            Err(error) => {
                let error = self.ensure_startup_error(&record.provider, error);
                if ack.is_some() {
                    SendAck::committed(ack, SendPhase::Failed(error.message.clone()));
                }
                let _ = self
                    .inner
                    .timeline
                    .finish_run(
                        id,
                        token,
                        json!({"type":"turn_failed","provider":record.provider,"turnId":launch.turn_id,"error":error.message}),
                    )
                    .await;
                return Err(error);
            }
        };
        SendAck::committed(ack, SendPhase::Admitted("activation"));
        self.activate(&record, provider, token, launch, permit)
            .await
    }

    async fn admit_batch(
        &self,
        record: &AgentRecord,
        batch: &[QueuedTurn],
    ) -> Result<(RunToken, PendingLaunch, String)> {
        let id = &record.id;
        let turn_id = uuid::Uuid::new_v4().to_string();
        let mut events = Vec::with_capacity(batch.len());
        let mut prompts = Vec::with_capacity(batch.len());
        for turn in batch {
            let key = turn.message_id.as_deref().unwrap_or(&turn.id);
            let marked =
                MarkedDelivery::from_queued(&turn.sender, key, &turn.text, batch.len() > 1)
                    .map_err(DispatchError::invalid)?;
            let item = if turn.sender["kind"] == "user" {
                // Preserve original user text and attachments, even when the
                // provider needs an envelope to disambiguate a pasted marker.
                let mut item = json!({"type":"user_message","text":turn.text});
                if let Some(key) = &turn.message_id {
                    item["messageId"] = json!(key);
                    item["clientMessageId"] = json!(key);
                }
                if !turn.images.is_empty() {
                    item["images"] = json!(turn.images);
                }
                item
            } else {
                marked
                    .as_ref()
                    .ok_or_else(|| DispatchError::invalid("Missing sender"))?
                    .timeline_item()
            };
            prompts.push(
                marked
                    .as_ref()
                    .map_or_else(|| turn.text.clone(), MarkedDelivery::prompt),
            );
            events.push((
                json!({"type":"timeline","provider":record.provider,"turnId":turn_id,"item":item}),
                turn.fingerprint.clone(),
            ));
        }
        // Process admission can precede a slow control read or session recovery.
        // Recheck before committing the receipt, never race the durable write.
        let state = self.inner.launches.get(id.clone()).await;
        state.borrow().check()?;
        let launch = PendingLaunch {
            turn_id,
            agent_id: id.clone(),
            timeline: Some(self.inner.timeline.clone()),
            runtime: tokio::runtime::Handle::current(),
        };
        let token = if events.len() == 1 {
            let (event, fingerprint) = events.pop().unwrap();
            self.inner
                .timeline
                .begin_run(id, event, fingerprint)
                .await?
        } else {
            self.inner.timeline.begin_batch(id, events).await?
        };
        let images = batch
            .iter()
            .flat_map(|t| t.images.clone())
            .collect::<Vec<_>>();
        let text = prompts.join("\n\n");
        Ok((token, launch, format_provider_prompt(&text, &images)))
    }

    async fn activate(
        &self,
        record: &AgentRecord,
        provider: RunningProvider,
        token: RunToken,
        mut launch: PendingLaunch,
        permit: ProcessPermit,
    ) -> Result<()> {
        let id = &record.id;
        let rejected = self
            .inner
            .active
            .write(id, |map| {
                // Shutdown sets the flag before reading this shard. The scan
                // either takes ownership of this run, or registration rejects it.
                if self.inner.shutting_down.load(Ordering::Acquire) {
                    return Some((provider, permit));
                }
                let (stop, stopped) = watch::channel(false);
                let (perm_tx, perm_rx) = mpsc::channel(MAX_PENDING_PERMISSIONS);
                let (steer_tx, steer_rx) = mpsc::channel(16);
                let pending_permissions = Arc::new(Mutex::new(BTreeMap::new()));
                // No cancellation point between spawning and publishing ownership.
                let task = tokio::spawn(drive(
                    provider,
                    Run {
                        runs: self.clone(),
                        timeline: self.inner.timeline.clone(),
                        agent_id: id.clone(),
                        provider_name: record.provider.clone(),
                        turn_id: launch.turn_id.clone(),
                        token,
                        stopped,
                        pending_permissions: pending_permissions.clone(),
                        metrics: self.inner.metrics.get().cloned(),
                        _permit: permit,
                    },
                    perm_rx,
                    steer_rx,
                ));
                map.insert(
                    id.clone(),
                    ActiveRun {
                        id: id.to_owned(),
                        token,
                        provider_name: record.provider.clone(),
                        stop,
                        perm_tx,
                        steer_tx,
                        pending_permissions,
                        task,
                        closed: None,
                    },
                );
                launch.timeline = None;
                None
            })
            .await;
        if let Some((mut provider, _permit)) = rejected {
            // Close the actual process even if the writer is busy. Keep the
            // launch guard armed until the exact admitted turn is settled.
            let (canceled, cleanup) = tokio::join!(
                self.inner
                    .timeline
                    .cancel_if_turn(id, Some(launch.turn_id.clone())),
                provider.close()
            );
            cleanup?;
            canceled?;
            launch.timeline = None;
            return Err(DispatchError::conflict("Provider process admission closed"));
        }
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
                        false
                    }
                })
                .await;
            if !still_ours {
                return;
            }
            let Ok(batch) = self.claim_after_run(&id, None).await else {
                return;
            };
            if !batch.is_empty() {
                let _ = self.dispatch_batch(&id, &batch).await;
            }
        })
    }

    pub(crate) async fn reply_permission(
        &self,
        id: &str,
        request_id: &str,
        response: Value,
    ) -> Result<Value> {
        let decision = match response["behavior"].as_str() {
            Some("allow") => PermissionDecision::Allow {
                updated_input: response.get("updatedInput").cloned(),
            },
            Some("deny") if response["interrupt"] == true => PermissionDecision::Cancel,
            Some("deny") => PermissionDecision::Deny {
                message: response["message"].as_str().map(str::to_owned),
            },
            _ => return Err(DispatchError::invalid("Invalid permission response")),
        };
        if let Some(request) = self
            .async_questions(id)
            .into_iter()
            .find(|r| r["id"] == request_id)
        {
            return self
                .reply_async_question(id, request_id, &request, &response)
                .await;
        }
        let active = self
            .inner
            .active
            .read(&id.to_owned(), |run| {
                run.map(|active| active.perm_tx.clone())
            })
            .await;
        let Some(perm_tx) = active else {
            return Err(DispatchError::not_found(
                "No active run waiting for permission",
            ));
        };
        let (ack_tx, ack_rx) = oneshot::channel();
        timeout(Duration::from_secs(5), async {
            perm_tx
                .send(PermissionReplyCmd {
                    request_id: request_id.to_owned(),
                    decision,
                    resolution: response,
                    ack: ack_tx,
                })
                .await
                .map_err(|_| DispatchError::conflict("Active provider run already ended"))?;
            ack_rx.await.map_err(|_| {
                DispatchError::conflict("Active provider run closed before resolving permission")
            })?
        })
        .await
        .map_err(|_| {
            DispatchError::internal("Timed out waiting for provider permission response")
        })?
    }

    pub(crate) async fn pending_permissions(&self, id: &str) -> Vec<Value> {
        let pending = self
            .inner
            .active
            .read(&id.to_owned(), |run| {
                run.map(|active| active.pending_permissions.clone())
            })
            .await;
        let mut requests = self.async_questions(id);
        if let Some(pending) = pending {
            requests.extend(pending.lock().await.values().cloned());
        }
        requests
    }

    pub(crate) fn queue(&self) -> Arc<DurableQueue> {
        self.inner.queues.clone()
    }

    pub(crate) fn visible_queue_agent(&self, id: &str) -> Result<()> {
        let record = self
            .inner
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() || record.extra.get("internal") == Some(&json!(true)) {
            return Err(DispatchError::conflict("Agent is archived or internal"));
        }
        Ok(())
    }

    pub(crate) async fn sync_queue(&self, request: &Value) -> Result<Value> {
        let id = request["args"]["agentId"]
            .as_str()
            .expect("validated queue args");
        self.visible_queue_agent(id)?;
        self.reconcile_queue(id).await?;
        self.inner.queues.sync(id, &request["sync"]).await
    }

    pub(crate) async fn withdraw_queue(&self, request: &Value) -> Result<Value> {
        let id = request["agentId"].as_str().expect("validated queue agent");
        self.visible_queue_agent(id)?;
        self.inner
            .queues
            .withdraw(
                id,
                request["messageId"].as_str().expect("validated message ID"),
            )
            .await
    }

    pub(crate) async fn promote_queue(&self, request: &Value) -> Result<Value> {
        let id = request["agentId"].as_str().expect("validated queue agent");
        self.visible_queue_agent(id)?;
        self.reconcile_queue(id).await?;
        let target = match self
            .inner
            .queues
            .promote(
                id,
                request["messageId"].as_str().expect("validated message ID"),
            )
            .await?
        {
            Ok(ids) => ids.last().cloned(),
            Err(reason) => return Ok(json!({"promoted":false,"reason":reason,"error":null})),
        };
        // A direct human promotion releases the prefix even for non-steering
        // providers (upstream sweepsHumanQueued / allowReplace).
        self.stop_active(id).await?;
        let batch = self.claim_after_run(id, target.as_deref()).await?;
        let dispatched = self.dispatch_batch(id, &batch).await?;
        Ok(json!({"promoted":true,"dispatchedIds":dispatched,"reason":null,"error":null}))
    }

    /// Under the agent lock, after the old owner has finished or been joined.
    /// A failed completion write can leave a dispatched prefix blocking FIFO.
    /// Retry the claim once if recovery removed such a prefix. An unconfirmed
    /// turn stays held and must not be redelivered automatically.
    async fn claim_after_run(&self, id: &str, through: Option<&str>) -> Result<Vec<QueuedTurn>> {
        let batch = self.inner.queues.claim_batch(id, through).await?;
        if batch.is_empty() && self.reconcile_claims(id).await? {
            return self.inner.queues.claim_batch(id, through).await;
        }
        Ok(batch)
    }

    async fn dispatch_batch(&self, id: &str, batch: &[QueuedTurn]) -> Result<Vec<String>> {
        if batch.is_empty() {
            return Ok(Vec::new());
        }
        let result = self.start_batch_locked(id, batch).await;
        let mut dispatched = Vec::new();
        for turn in batch {
            let admitted = self
                .inner
                .timeline
                .receipt(
                    id,
                    turn.message_id.as_deref().unwrap_or(&turn.id),
                    &turn.fingerprint,
                )
                .await?;
            if admitted {
                self.inner.queues.complete(id, &turn.id).await?;
                dispatched.push(turn.id.clone());
            } else {
                self.inner.queues.retry(id, &turn.id).await?;
            }
        }
        if result.is_err() {
            // A rejected turn start pauses the entire remaining inbox, including
            // later boundary groups. A new prompt or promotion may reopen it.
            self.inner.queues.hold(id, true).await?;
        }
        result?;
        Ok(dispatched)
    }

    async fn has_active_run(&self, id: &str) -> bool {
        self.inner
            .active
            .read(&id.to_owned(), |run| run.is_some())
            .await
    }

    async fn reconcile_queue(&self, id: &str) -> Result<()> {
        if !self.has_active_run(id).await {
            self.reconcile_claims(id).await?;
        }
        Ok(())
    }

    /// Called under the agent lock when no active run owns the claims.
    /// Returns whether a confirmed delivery was removed from the queue.
    async fn reconcile_claims(&self, id: &str) -> Result<bool> {
        let mut removed = false;
        for turn in self.inner.queues.list(id).await? {
            if !turn.dispatching {
                continue;
            }
            if self
                .inner
                .timeline
                .receipt(
                    id,
                    turn.message_id.as_deref().unwrap_or(&turn.id),
                    &turn.fingerprint,
                )
                .await?
            {
                self.inner.queues.complete(id, &turn.id).await?;
                removed = true;
            } else {
                self.inner.queues.retry(id, &turn.id).await?;
            }
        }
        Ok(removed)
    }

    pub(crate) async fn clear_queue(&self, id: &str) -> Result<()> {
        self.inner.queues.clear(id).await
    }

    async fn signal_stop(&self, id: &str) {
        self.inner
            .active
            .read(&id.to_owned(), |run| {
                if let Some(run) = run {
                    run.stop.send_replace(true);
                }
            })
            .await;
    }

    pub(crate) async fn cancel(&self, id: &str) -> Result<()> {
        self.signal_stop(id).await;
        let held = self.inner.queues.hold(id, true).await;
        let stopped = self.stop_active(id).await;
        self.evict_warm_codex(id).await;
        stopped.and(held)?;
        self.dismiss_async_questions(id).await
    }

    pub(crate) async fn cancel_traced(
        &self,
        id: &str,
        trace: &crate::dispatch::stop::StopTrace,
    ) -> Result<()> {
        self.signal_stop(id).await;
        let held = self.inner.queues.hold(id, true).await;
        let stopped = self.stop_active_traced(id, Some(trace)).await;
        self.evict_warm_codex(id).await;
        stopped.and(held)?;
        self.dismiss_async_questions(id).await
    }

    fn active_run_close_deadline(&self) -> Duration {
        // Provider shutdown is bounded internally; Pi process-group reaping can
        // continue for two more seconds, so leave a small scheduling margin.
        self.inner
            .config
            .shutdown_timeout
            .saturating_add(ACTIVE_RUN_CLOSE_OVERHEAD)
            .min(MAX_ACTIVE_RUN_CLOSE)
    }

    async fn stop_active(&self, id: &str) -> Result<()> {
        self.stop_active_traced(id, None).await
    }

    async fn stop_active_traced(
        &self,
        id: &str,
        trace: Option<&crate::dispatch::stop::StopTrace>,
    ) -> Result<()> {
        let active = self
            .inner
            .active
            .write(&id.to_owned(), |map| map.remove(id))
            .await;
        // Cleanup is signalled before disk work and still joined after disk errors.
        if let Some(active) = &active {
            active.stop.send_replace(true);
        }
        if let Some(trace) = trace {
            trace.enter(2);
        }
        let persisted = self.inner.timeline.cancel_run(id).await;
        if let Some(trace) = trace {
            trace.enter(3);
        }
        if let Some(mut active) = active {
            let joined = if trace.is_some() {
                active.join().await
            } else {
                active.close_bounded(self.active_run_close_deadline()).await
            };
            let Err(error) = joined else {
                return persisted;
            };
            // The caller holds the agent lock. Retain failed completion so
            // concurrent/retried stops cannot report success.
            self.inner
                .active
                .write(&id.to_owned(), |map| {
                    map.insert(id.to_owned(), active);
                })
                .await;
            return Err(error);
        }
        persisted
    }

    pub(crate) async fn shutdown(&self) {
        self.inner.shutting_down.store(true, Ordering::Release);
        self.inner.processes.close();
        let ids = self.inner.active.collect(|run| run.id.clone()).await;
        for id in &ids {
            let _ = self.inner.queues.hold(id, true).await;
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
        let close_deadline = self.active_run_close_deadline();
        for id in ids {
            if let Some(mut run) = self.inner.active.write(&id, |map| map.remove(&id)).await {
                let timeline = self.inner.timeline.clone();
                tasks.spawn(async move {
                    let _ = timeline.cancel_run(&run.id).await;
                    let _ = run.close_bounded(close_deadline).await;
                });
            }
        }
        while tasks.join_next().await.is_some() {}
        self.close_all_warm_codex().await;
    }

    pub(super) async fn evict_warm_codex(&self, id: &str) {
        let removed = self.inner.warm_codex.lock().await.remove(id);
        if let Some(mut session) = removed {
            let _ = session.handle.close().await;
        }
    }

    async fn close_all_warm_codex(&self) {
        let sessions: Vec<WarmCodexSession> = {
            let mut map = self.inner.warm_codex.lock().await;
            std::mem::take(&mut *map).into_values().collect()
        };
        let mut tasks = tokio::task::JoinSet::new();
        for mut session in sessions {
            tasks.spawn(async move {
                let _ = session.handle.close().await;
            });
        }
        while tasks.join_next().await.is_some() {}
    }

    async fn take_warm_codex(
        &self,
        record: &AgentRecord,
        agent_env: &BTreeMap<String, String>,
    ) -> Option<PreparedCodec> {
        let pending_rewind = self
            .inner
            .storage
            .timelines
            .control(&record.id)
            .await
            .ok()
            .and_then(|c| c.rewind)
            .is_some();
        let mut candidate = self.inner.warm_codex.lock().await.remove(&record.id)?;
        let expected = WarmCodexKey::from_record(record, agent_env);
        let reusable = !pending_rewind
            && !self.inner.shutting_down.load(Ordering::Acquire)
            && candidate.parked_at.elapsed() < WARM_CODEX_IDLE_TTL
            && candidate.key == expected
            && !candidate.handle.events.is_closed()
            && matches!(
                candidate.handle.events.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            );
        if reusable {
            Some(PreparedCodec {
                handle: candidate.handle,
                persistence: candidate.persistence,
            })
        } else {
            let _ = candidate.handle.close().await;
            None
        }
    }

    async fn park_warm_codex(&self, agent_id: &str, mut handle: SessionHandle) -> bool {
        if self.inner.shutting_down.load(Ordering::Acquire) || handle.events.is_closed() {
            let _ = handle.close().await;
            return false;
        }
        if !matches!(
            handle.events.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ) {
            let _ = handle.close().await;
            return false;
        }
        let Some(record) = self.inner.storage.agents.get(agent_id) else {
            let _ = handle.close().await;
            return false;
        };
        if record.archived_at.is_some() || record.provider != "codex" {
            let _ = handle.close().await;
            return false;
        }
        let agent_env: BTreeMap<String, String> = record
            .extra
            .get("env")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        let key = WarmCodexKey::from_record(&record, &agent_env);
        let persistence = handle
            .latest_persistence()
            .and_then(|h| serde_json::to_value(h).ok())
            .or_else(|| record.extra.get("providerResume").cloned());
        let cap = self.inner.config.max_processes.min(MAX_WARM_CODEX_SESSIONS);
        let generation = self.inner.warm_codex_gen.fetch_add(1, Ordering::AcqRel);
        let mut evicted: Vec<SessionHandle> = Vec::new();
        {
            let mut map = self.inner.warm_codex.lock().await;
            if self.inner.shutting_down.load(Ordering::Acquire) {
                drop(map);
                let _ = handle.close().await;
                return false;
            }
            if let Some(prev) = map.remove(agent_id) {
                evicted.push(prev.handle);
            }
            let now = Instant::now();
            let expired_ids: Vec<String> = map
                .iter()
                .filter(|(_, s)| now.saturating_duration_since(s.parked_at) >= WARM_CODEX_IDLE_TTL)
                .map(|(k, _)| k.clone())
                .collect();
            for id in expired_ids {
                if let Some(s) = map.remove(&id) {
                    evicted.push(s.handle);
                }
            }
            while map.len() >= cap {
                let oldest = map
                    .iter()
                    .min_by_key(|(_, s)| s.parked_at)
                    .map(|(k, _)| k.clone());
                let Some(oldest_id) = oldest else { break };
                if let Some(s) = map.remove(&oldest_id) {
                    evicted.push(s.handle);
                }
            }
            map.insert(
                agent_id.to_owned(),
                WarmCodexSession {
                    key,
                    handle,
                    persistence,
                    parked_at: now,
                    generation,
                },
            );
        }
        for mut old in evicted {
            let _ = old.close().await;
        }
        // An idle timer must not keep the daemon owner alive after shutdown.
        let owner = Arc::downgrade(&self.inner);
        let agent_key = agent_id.to_owned();
        tokio::spawn(async move {
            tokio::time::sleep(WARM_CODEX_IDLE_TTL).await;
            let expired = {
                let Some(owner) = owner.upgrade() else {
                    return;
                };
                let mut map = owner.warm_codex.lock().await;
                if map
                    .get(&agent_key)
                    .is_some_and(|s| s.generation == generation)
                {
                    map.remove(&agent_key)
                } else {
                    None
                }
            };
            if let Some(mut session) = expired {
                let _ = session.handle.close().await;
            }
        });
        true
    }

    async fn prepare(
        &self,
        record: &AgentRecord,
        admitted: Option<&SendAck>,
    ) -> Result<PreparedTarget> {
        if record.provider != "claude" && record.extra.contains_key("providerFreshSessionId") {
            return Err(DispatchError::internal("Invalid fresh provider state"));
        }
        // Both adapters create their own home before acquiring a startup slot.
        // Pi also prepares its own environment from the record.
        if record.provider == "pi" {
            return Ok(PreparedTarget::Pi(Box::new(
                self.prepare_pi_with_ack(record, false, admitted).await?,
            )));
        }
        let provider_home = self.inner.storage.home.path().join("provider-home");
        let agent_env: BTreeMap<String, String> = record
            .extra
            .get("env")
            .and_then(|v| serde_json::from_value(v.clone()).ok())
            .unwrap_or_default();
        self.prepare_codec_with_ack(record, provider_home, agent_env, admitted)
            .await
            .map(PreparedTarget::Codec)
    }

    async fn send_prepared(
        &self,
        record: &AgentRecord,
        prepared: PreparedTarget,
        text: &str,
        turn_id: &str,
        token: RunToken,
        ack: Option<&SendAck>,
    ) -> Result<RunningProvider> {
        // A blocked resume write precedes the prompt. Do not attribute that
        // time to the provider's first-turn acknowledgement.
        SendAck::committed(ack, SendPhase::Admitted("resume_write"));
        if let PreparedTarget::Pi(prepared) = prepared {
            let mut prepared = *prepared;
            if let Err(error) = self
                .inner
                .timeline
                .resume_run(&record.id, token, prepared.persistence)
                .await
            {
                SendAck::startup_failed(ack);
                let _ = prepared.session.close().await;
                return Err(error);
            }
            // Pi can block writing the prompt before it returns a turn to observe.
            SendAck::committed(ack, SendPhase::Admitted("prompt_submit"));
            let first_turn = Instant::now();
            let admission = async {
                let mut turn = prepared.session.send(text).await?;
                SendAck::committed(ack, SendPhase::Admitted("first_turn"));
                timeout(self.inner.config.startup_timeout, turn.wait_started())
                    .await
                    .map_err(|_| paseo_providers::ProviderError::Timeout)??;
                Ok(turn)
            };
            let accepted = tokio::select! {
                biased;
                error = self.launch_interrupted(&record.id) => {
                    let _ = prepared.session.close().await;
                    return Err(error);
                }
                result = admission => result,
            };
            let turn = match accepted {
                Ok(turn) => turn,
                Err(error) => {
                    let elapsed = first_turn.elapsed();
                    SendAck::startup_failed(ack);
                    let _ = prepared.session.close().await;
                    let failure = prepared
                        .session
                        .startup_failure(&error)
                        .with_elapsed(elapsed);
                    return Err(self.startup_error(&record.provider, failure));
                }
            };
            return Ok(RunningProvider::Pi {
                session: Box::new(prepared.session),
                prompt_identity: turn.prompt_identity(),
                identity_pending: true,
                turn: Box::new(turn),
            });
        }
        let PreparedTarget::Codec(mut prepared) = prepared else {
            unreachable!()
        };
        if let Some(handle) = prepared.persistence.take()
            && let Err(error) = self
                .inner
                .timeline
                .resume_run(&record.id, token, handle)
                .await
        {
            SendAck::startup_failed(ack);
            let _ = prepared.handle.close().await;
            return Err(error);
        }
        SendAck::committed(ack, SendPhase::Admitted("prompt_submit"));
        let first_turn = Instant::now();
        let admission = async {
            prepared
                .handle
                .send(Command::Send {
                    turn_id: turn_id.into(),
                    text: text.into(),
                })
                .await?;
            SendAck::committed(ack, SendPhase::Admitted("first_turn"));
            timeout(
                self.inner.config.startup_timeout,
                prepared.handle.wait_turn_started(turn_id),
            )
            .await
            .unwrap_or(Err(paseo_providers::CodecError::Timeout("first turn")))
        };
        let accepted = tokio::select! {
            biased;
            error = self.launch_interrupted(&record.id) => Err(error),
            result = admission => Ok(result),
        };
        let elapsed = first_turn.elapsed();
        // Never keep a timed-out process group alive behind a durable identity
        // write. The watch still owns the final observations after the join.
        let admission = match accepted {
            Err(error) => {
                prepared.handle.events.close();
                let _ = prepared.handle.close().await;
                Err(error)
            }
            Ok(Ok(())) => {
                SendAck::committed(ack, SendPhase::Admitted("confirmation_write"));
                Ok(())
            }
            Ok(Err(error)) => {
                SendAck::startup_failed(ack);
                let fallback = paseo_providers::startup::StartupFailure::codec(
                    &error,
                    paseo_providers::startup::StartupStage::FirstTurn,
                );
                let failure = startup::codec_failure(&mut prepared.handle, fallback, elapsed).await;
                Err(self.startup_error(&record.provider, failure))
            }
        };
        // Claude may describe its native identity after Ready but before the
        // first prompt is accepted or rejected. Preserve that real handle even
        // when the target cannot start, without consuming or losing its events.
        if let Some(handle) = prepared.handle.latest_persistence()
            && let Err(error) = self
                .inner
                .timeline
                .resume_run(
                    &record.id,
                    token,
                    serde_json::to_value(handle).expect("native handle"),
                )
                .await
        {
            SendAck::startup_failed(ack);
            let _ = prepared.handle.close().await;
            return Err(error);
        }
        // Native submission is a distinct internal confirmation: preserve the
        // client receipt and never infer the UUID from an assistant response.
        // This also records a locally queued prompt if native admission failed.
        if let Some(prompt_id) = prepared.handle.submitted_prompt_id(turn_id)
            && let Err(error) = self
                .inner
                .timeline
                .confirm_prompt(&record.id, token, turn_id, &prompt_id)
                .await
        {
            SendAck::startup_failed(ack);
            let _ = prepared.handle.close().await;
            return Err(error);
        }
        admission?;
        Ok(RunningProvider::Codec(prepared.handle))
    }

    /// Pi preparation uses the persistent RPC actor, never the single-prompt
    /// adapter. A fresh target owns a different file even when returning to Pi.
    async fn prepare_pi(&self, record: &AgentRecord, fresh: bool) -> Result<PreparedPi> {
        self.prepare_pi_with_ack(record, fresh, None).await
    }

    async fn prepare_pi_with_ack(
        &self,
        record: &AgentRecord,
        fresh: bool,
        admitted: Option<&SendAck>,
    ) -> Result<PreparedPi> {
        let home = self.inner.storage.home.path();
        let file = if fresh {
            home.join("provider-sessions").join(format!(
                "{}-{}.jsonl",
                record.id,
                uuid::Uuid::new_v4()
            ))
        } else {
            crate::pi_sessions::session_file(home, record)?
        };
        // A fresh switch may still carry the source session's handle.
        let resume = record.extra.get("providerResume").filter(|_| !fresh);
        if let Some(resume) = resume {
            let handle =
                crate::pi_sessions::normalize_resume(home, &record.id, &record.cwd, resume)?;
            let pending = self
                .inner
                .storage
                .timelines
                .control(&record.id)
                .await?
                .rewind;
            if pending.as_ref().is_some_and(|intent| intent.cut.is_none()) {
                // SessionManager migrates v1/v2 on load. Validate the complete
                // source before spawning, so unknown evidence stays untouched.
                let evidence = paseo_providers::read_pi_prompt_history(
                    file.clone(),
                    handle["native_id"]
                        .as_str()
                        .expect("normalized identity")
                        .to_owned(),
                    PathBuf::from(&record.cwd),
                );
                if !matches!(
                    tokio::time::timeout(self.inner.config.startup_timeout, evidence).await,
                    Ok(Ok(_))
                ) {
                    return Err(DispatchError::conflict(
                        "Agent history operation is pending",
                    ));
                }
            }
            // Validation already opens and prepares the existing file. Only
            // sessions without a resume handle may create a new file.
            crate::pi_sessions::validate_resume_file(&handle).await?;
        } else {
            crate::pi_sessions::prepare_file(file.clone(), fresh, false).await?;
        }
        let provider_home = home.join("provider-home");
        tokio::fs::create_dir_all(&provider_home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        let mut config = SessionConfig::new(&record.cwd, provider_home, "");
        config.supervisor = self.inner.supervisor.clone();
        config.env = self.inner.config.env.clone();
        let agent_env: BTreeMap<String, String> = record
            .extra
            .get("env")
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .unwrap_or_default();
        for (key, value) in agent_env {
            if !matches!(key.as_str(), "HOME" | "PI_CODING_AGENT_DIR") {
                config.env.insert(key, value);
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
        config.session_file = Some(file);
        let limits = ProviderLimits {
            max_frame_bytes: PROVIDER_FRAME_BYTES,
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
        // Bound concurrent cold-starts only across local process spawn + RPC handshake;
        // never hold a startup slot across upstream network waits in send_prepared().
        let startup_permit = self
            .wait_for_launch(
                &record.id,
                self.begin_handshake(&record.provider, resume.is_some(), admitted),
            )
            .await?;
        let opened = provider
            .open_session_until(config, self.launch_interrupted(&record.id))
            .await
            .map_err(|error| {
                self.startup_error(
                    &record.provider,
                    paseo_providers::startup::StartupFailure::pi(
                        &error,
                        paseo_providers::startup::StartupStage::Handshake,
                    ),
                )
            })?;
        let mut session = match opened {
            std::ops::ControlFlow::Continue(session) => session,
            std::ops::ControlFlow::Break(error) => return Err(error),
        };
        // get_state is complete. File sync and rewind reconciliation can each
        // block independently; only the long-lived process permit belongs there.
        drop(startup_permit);
        SendAck::committed(admitted, SendPhase::Admitted("session_validation"));
        use paseo_providers::startup::{StartupCategory, StartupFailure, StartupStage};
        let preparation_failure = |cause: &str| {
            StartupFailure::new(
                StartupCategory::Preparation,
                StartupStage::Preparation,
                cause,
            )
        };
        let persistence = async {
            let handle = session
                .describe_persistence()
                .map_err(|error| StartupFailure::pi(&error, StartupStage::Preparation))?;
            let handle = serde_json::to_value(handle)
                .map_err(|_| preparation_failure("invalid native session state"))?;
            let handle =
                crate::pi_sessions::normalize_resume(home, &record.id, &record.cwd, &handle)
                    .map_err(|error| preparation_failure(&error.message))?;
            if resume.is_some_and(|previous| {
                previous["native_id"] != handle["native_id"]
                    && previous["sessionId"] != handle["native_id"]
            }) {
                return Err(preparation_failure("invalid native session state"));
            }
            crate::pi_sessions::validate_resume_file(&handle)
                .await
                .map_err(|error| preparation_failure(&error.message))?;
            Ok(handle)
        }
        .await;
        let persistence = match persistence {
            Ok(handle) => handle,
            Err(failure) => {
                SendAck::startup_failed(admitted);
                let _ = session.close().await;
                let evidence =
                    session.startup_failure(&paseo_providers::ProviderError::TaskStopped);
                return Err(self.startup_error(
                    &record.provider,
                    failure.with_evidence(evidence.exit_code, evidence.stderr),
                ));
            }
        };
        if resume.is_some()
            && let Err(error) = self
                .inner
                .timeline
                .settle_pi_rewind(&record.id, &session.control())
                .await
        {
            SendAck::startup_failed(admitted);
            let _ = session.close().await;
            return Err(error);
        }
        Ok(PreparedPi {
            session,
            persistence,
        })
    }

    /// Preparation owns a fresh or resumed native session, but cannot send a
    /// prompt or mutate the source Agent. A switch can commit its marker only
    /// after this boundary; ordinary sends persist their receipt before it.
    async fn prepare_codec(
        &self,
        record: &AgentRecord,
        provider_home: PathBuf,
        agent_env: BTreeMap<String, String>,
    ) -> Result<PreparedCodec> {
        self.prepare_codec_with_ack(record, provider_home, agent_env, None)
            .await
    }

    async fn prepare_codec_with_ack(
        &self,
        record: &AgentRecord,
        provider_home: PathBuf,
        agent_env: BTreeMap<String, String>,
        admitted: Option<&SendAck>,
    ) -> Result<PreparedCodec> {
        tokio::fs::create_dir_all(&provider_home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        let kind = ProviderKind::try_from(record.provider.as_str())
            .map_err(|_| DispatchError::invalid("Unsupported provider"))?;
        if kind == ProviderKind::Codex
            && let Some(warm) = self.take_warm_codex(record, &agent_env).await
        {
            return Ok(warm);
        }
        // When max_processes is tight, evict any unrelated warm Codex process
        // before spawning a new one so we stay within the configured process cap.
        if self.inner.config.max_processes <= 1 {
            self.close_all_warm_codex().await;
        }
        let binary = match kind {
            ProviderKind::Claude => &self.inner.config.claude,
            ProviderKind::Codex => &self.inner.config.codex,
            ProviderKind::Antigravity => &self.inner.config.antigravity,
            ProviderKind::OpenCode => &self.inner.config.opencode,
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
        if kind == ProviderKind::OpenCode {
            paseo_providers::opencode::isolate_home(&mut spec, &provider_home);
        }
        if let Some(mode_id) = record.extra.get("modeId").and_then(Value::as_str) {
            spec.permission_mode = parse_permission_mode(&record.provider, mode_id)?;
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
        spec.max_frame_bytes = PROVIDER_FRAME_BYTES;
        spec.handshake_timeout = self.inner.config.startup_timeout;
        spec.request_timeout = self.inner.config.startup_timeout;
        spec.shutdown_timeout = self.inner.config.shutdown_timeout;
        if let Some(resume) = record.extra.get("providerResume") {
            spec.resume = Some(
                serde_json::from_value(resume.clone())
                    .map_err(|_| DispatchError::internal("Invalid provider resume state"))?,
            );
        }
        crate::durable_timeline::configure_claude_fresh(record, &mut spec).await?;
        // Bound concurrent cold-starts only across local process spawn + handshake;
        // never hold a startup slot while waiting for upstream LLM responses.
        let startup_permit = self
            .wait_for_launch(
                &record.id,
                self.begin_handshake(&record.provider, spec.resume.is_some(), admitted),
            )
            .await?;
        let mut handle = ProviderRegistry::new().spawn(spec).await.map_err(|error| {
            self.startup_error(
                &record.provider,
                paseo_providers::startup::StartupFailure::codec(
                    &error,
                    paseo_providers::startup::StartupStage::Spawn,
                ),
            )
        })?;
        // These codecs reject Send until their actual handshake has completed.
        // Keep ownership of the handle outside timeout so every failure joins
        // process cleanup instead of leaving a detached startup task behind.
        let mut persistence = None;
        let handshake = Instant::now();
        // The codec rejects Ready after its handshake deadline. Do not race
        // its timeout with Close while it reaps the group and publishes failure.
        let report_budget = self
            .inner
            .config
            .startup_timeout
            .saturating_add(self.inner.config.shutdown_timeout)
            .saturating_add(Duration::from_millis(250));
        let waiting = timeout(report_budget, async {
            loop {
                match handle.events.recv().await {
                    Some(CodecEvent::Ready) => return Ok(()),
                    Some(CodecEvent::PersistenceUpdated(resume)) => {
                        persistence = Some(serde_json::to_value(resume).expect("resume handle"));
                    }
                    Some(CodecEvent::SessionFailed { message }) => return Err(message),
                    _ => return Err("Provider handshake failed".to_owned()),
                }
            }
        });
        let ready = tokio::select! {
            biased;
            error = self.launch_interrupted(&record.id) => {
                handle.events.close();
                let _ = handle.close().await;
                return Err(error);
            }
            result = waiting => result,
        };
        if !matches!(ready, Ok(Ok(()))) {
            use paseo_providers::startup::{StartupCategory, StartupFailure, StartupStage};
            // Joining the failed process can outlast the receipt deadline.
            SendAck::startup_failed(admitted);
            let fallback = match ready {
                Err(_) => StartupFailure::new(
                    StartupCategory::Timeout,
                    StartupStage::Handshake,
                    "handshake deadline exceeded",
                ),
                Ok(Err(message)) => StartupFailure::new(
                    StartupCategory::rejection(&message),
                    StartupStage::Handshake,
                    &message,
                ),
                _ => unreachable!(),
            };
            let failure = startup::codec_failure(&mut handle, fallback, handshake.elapsed()).await;
            return Err(self.startup_error(&record.provider, failure));
        }
        // Ready ends the cold start. A pending history read has its own
        // deadline and must not starve unrelated sends of startup capacity.
        drop(startup_permit);
        SendAck::committed(admitted, SendPhase::Admitted("session_validation"));
        if matches!(kind, ProviderKind::Codex | ProviderKind::Claude)
            && record.extra.contains_key("providerResume")
            && let Err(error) = self.inner.timeline.settle_rewind(&record.id, &handle).await
        {
            SendAck::startup_failed(admitted);
            let _ = handle.close().await;
            return Err(error);
        }
        Ok(PreparedCodec {
            handle,
            persistence,
        })
    }
}

/// Dropping an unregistered target signals its native runtime to tear down the
/// whole process group. Explicit failure paths also join cleanup before return.
struct PreparedCodec {
    handle: SessionHandle,
    persistence: Option<Value>,
}

struct PreparedPi {
    session: PiSession,
    persistence: Value,
}

#[path = "provider_switch_runs.rs"]
mod switches;

enum PreparedTarget {
    Codec(PreparedCodec),
    Pi(Box<PreparedPi>),
}
impl PreparedTarget {
    fn persistence(&self) -> Option<Value> {
        match self {
            Self::Codec(prepared) => prepared.persistence.clone(),
            Self::Pi(prepared) => Some(prepared.persistence.clone()),
        }
    }

    async fn close(mut self) {
        match &mut self {
            Self::Codec(prepared) => {
                let _ = prepared.handle.close().await;
            }
            Self::Pi(prepared) => {
                let _ = prepared.session.close().await;
            }
        }
    }
}

enum RunningProvider {
    Pi {
        session: Box<PiSession>,
        turn: Box<PiTurn>,
        prompt_identity: watch::Receiver<Option<String>>,
        identity_pending: bool,
    },
    Codec(SessionHandle),
}

impl RunningProvider {
    async fn close(&mut self) -> Result<()> {
        let confirmed = match self {
            Self::Pi { session, .. } => {
                let pgid = session.pid() as i32;
                let joined = session.close().await;
                reap_pi_group(pgid).await;
                joined.is_ok()
                    && unsafe { libc::kill(-pgid, 0) } < 0
                    && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            }
            Self::Codec(session) => session
                .close()
                .await
                .is_ok_and(|report| report.processes_reaped),
        };
        if confirmed {
            Ok(())
        } else {
            Err(DispatchError::coded(
                "STOP_FAILED",
                "Provider process cleanup was not confirmed",
            ))
        }
    }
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
    metrics: Option<Arc<crate::lifecycle::metrics::RuntimeMetrics>>,
    _permit: ProcessPermit,
}

async fn handle_permission_reply(
    provider: &mut RunningProvider,
    run: &Run,
    cmd: PermissionReplyCmd,
) {
    if cmd.ack.is_closed() {
        return;
    }
    let pending = run
        .pending_permissions
        .lock()
        .await
        .get(&cmd.request_id)
        .cloned();
    let Some(request) = pending else {
        let _ = cmd.ack.send(Err(DispatchError::not_found(
            "Pending permission request not found",
        )));
        return;
    };
    let send_res = match provider {
        RunningProvider::Codec(session) => timeout(
            Duration::from_secs(4),
            session.send(Command::ReplyPermission {
                request_id: cmd.request_id.clone(),
                decision: cmd.decision,
            }),
        )
        .await
        .map_err(|_| DispatchError::conflict("Provider did not accept permission reply"))
        .and_then(|result| {
            result.map_err(|error| match error {
                paseo_providers::CodecError::Protocol(message) => {
                    DispatchError::coded("INVALID_REQUEST", message)
                }
                _ => DispatchError::conflict("Provider closed before receiving permission reply"),
            })
        }),
        RunningProvider::Pi { .. } => Err(DispatchError::unsupported(
            "Pi provider does not support interactive permission prompts",
        )),
    };
    if let Err(err) = send_res {
        let _ = cmd.ack.send(Err(err));
        return;
    }
    run.pending_permissions.lock().await.remove(&cmd.request_id);
    let history = questions::question_history(&request, Some(&cmd.resolution));
    let resolution = if request["kind"] == "question" {
        questions::question_resolution(&cmd.resolution)
    } else {
        cmd.resolution
    };
    let _ = run
        .timeline
        .publish_run(
            &run.agent_id,
            run.token,
            questions::resolution_event(&run.provider_name, &cmd.request_id, &resolution),
        )
        .await;
    if let Some(mut event) = history {
        event["turnId"] = json!(run.turn_id);
        let _ = run
            .timeline
            .publish_run(&run.agent_id, run.token, event)
            .await;
    }
    let _ = cmd.ack.send(Ok(resolution));
}

fn provider_event_is_activity(event: &Value) -> bool {
    matches!(
        event["type"].as_str(),
        Some("timeline" | "permission_requested" | "assistant_message" | "reasoning")
    )
}

fn idle_deadline_after_event(
    event: &Value,
    now: tokio::time::Instant,
    deadline: tokio::time::Instant,
    idle_timeout: Duration,
) -> tokio::time::Instant {
    if provider_event_is_activity(event) {
        now + idle_timeout
    } else {
        deadline
    }
}

fn unix_time_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

async fn next_event_before_tool_deadline<F>(
    future: F,
    deadline: tokio::time::Instant,
    provider: &str,
    worker_id: &str,
    turn_id: &str,
    last_activity_at_unix_ms: u64,
) -> Result<Option<Value>>
where
    F: std::future::Future<Output = Result<Option<Value>>>,
{
    match tokio::time::timeout_at(deadline, future).await {
        Ok(result) => result,
        Err(_) => {
            let diagnostic = crate::failure_diagnostics::WorkerIdle::new(
                worker_id,
                turn_id,
                last_activity_at_unix_ms,
            );
            Ok(Some(json!({
                "type":"turn_failed",
                "provider":provider,
                "turnId":turn_id,
                "code":"WORKER_LIVENESS_TIMEOUT",
                "diagnostic":serde_json::to_string(&diagnostic).expect("worker diagnostic serializes"),
                "error":diagnostic.summary(),
            })))
        }
    }
}

async fn drive(
    mut provider: RunningProvider,
    mut run: Run,
    mut perm_rx: mpsc::Receiver<PermissionReplyCmd>,
    mut steer_rx: mpsc::Receiver<SteerCmd>,
) -> Result<()> {
    let _provider_process = run
        .metrics
        .as_ref()
        .map(|metrics| metrics.provider_process());
    let mut stopped = run.stopped.clone();
    let mut first_event_started = Some(std::time::Instant::now());
    let idle_timeout = run.runs.inner.config.worker_idle_timeout;
    let mut tool_deadline = tokio::time::Instant::now() + idle_timeout;
    let mut last_activity_at_unix_ms = unix_time_millis();
    let mut terminal = json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider stopped before completing the turn"});
    loop {
        if *stopped.borrow() {
            break;
        }
        let mut event = tokio::select! {
            biased;
            _ = stopped.changed() => break,
            // Keep the deadline branch ahead of permission replies: `select!`
            // is biased, and a sustained reply stream must not starve the idle
            // timeout while the provider itself remains silent.
            event = next_event_before_tool_deadline(
                next_event(&mut provider, &run),
                tool_deadline,
                &run.provider_name,
                &run.agent_id,
                &run.turn_id,
                last_activity_at_unix_ms,
            ) => match event {
                Ok(Some(event)) => event,
                Ok(None) => break,
                Err(error) => {
                    terminal["error"] = json!(error.message);
                    break;
                }
            },
            reply = perm_rx.recv() => {
                if let Some(cmd) = reply {
                    handle_permission_reply(&mut provider, &run, cmd).await;
                }
                continue;
            }
            steer_text = steer_rx.recv() => {
                match (steer_text, &mut provider) {
                    (Some(SteerCmd::Message(text)), RunningProvider::Codec(session)) => {
                        let _ = session.send(Command::Steer { text }).await;
                    }
                    (Some(SteerCmd::Question { text, ack }), RunningProvider::Codec(session)) if !ack.is_closed() => {
                        let result = timeout(Duration::from_secs(4), session.send(Command::SteerQuestion { text })).await;
                        let _ = ack.send(match result {
                            Ok(Ok(())) => Ok(()),
                            _ => Err(DispatchError::conflict("The active Codex turn did not accept the answer. Retry sending your answer.")),
                        });
                    }
                    _ => {}
                }
                continue;
            }
        };
        if event["type"] == "permission_requested" {
            let request = &event["request"];
            let id = request["id"]
                .as_str()
                .expect("provider permission id")
                .to_owned();
            if questions::is_async(request) {
                match run
                    .runs
                    .remember_async_question(&run.agent_id, request.clone())
                    .await
                {
                    Ok(Some(request)) => event["request"] = request,
                    Ok(None) => continue,
                    Err(error) => {
                        terminal["error"] = json!(error.message);
                        break;
                    }
                }
            } else {
                let mut pending = run.pending_permissions.lock().await;
                if pending.contains_key(&id) {
                    continue;
                }
                if pending.len() >= MAX_PENDING_PERMISSIONS {
                    terminal["error"] = json!("Pending permission queue overflow");
                    break;
                }
                pending.insert(id, request.clone());
            }
            if let Some(mut history) = questions::question_history(&event["request"], None) {
                history["turnId"] = json!(run.turn_id);
                if let Err(error) = run
                    .timeline
                    .publish_run(&run.agent_id, run.token, history)
                    .await
                {
                    terminal["error"] = json!(error.message);
                    break;
                }
            }
        } else if event["type"] == "permission_resolved" {
            let id = event["requestId"].as_str().expect("provider permission id");
            if run.pending_permissions.lock().await.remove(id).is_none() {
                continue;
            }
        }
        if matches!(
            event["type"].as_str(),
            Some("turn_completed" | "turn_failed" | "turn_canceled")
        ) {
            terminal = event;
            break;
        }
        let next_deadline = idle_deadline_after_event(
            &event,
            tokio::time::Instant::now(),
            tool_deadline,
            idle_timeout,
        );
        if next_deadline != tool_deadline {
            tool_deadline = next_deadline;
            last_activity_at_unix_ms = unix_time_millis();
        }
        // Observe before the timeline commit so the latency excludes storage
        // time and is visible to anyone who has already seen the committed row.
        if (event["type"] == "assistant_message"
            || (event["type"] == "timeline" && event["item"]["type"] == "assistant_message"))
            && let Some(started) = first_event_started.take()
            && let Some(metrics) = &run.metrics
        {
            metrics.observe_stream_first_byte(started.elapsed());
        }
        // Storage may have stalled while Pi kept producing. Drain only the
        // already available text prefix, with no batching delay or extra task.
        // The next permission, image, terminal or pending prompt identity
        // remains owned by the regular event loop.
        if let RunningProvider::Pi {
            turn,
            identity_pending,
            ..
        } = &mut provider
            && event["type"] == "timeline"
            && event["item"]["type"] == "assistant_message"
            && !*stopped.borrow()
            && turn.has_queued_events()
            && DurableTimeline::encoded_len(&event) <= RUN_TEXT_BYTES
            && let Some(next) = turn.try_recv_protocol_text(*identity_pending, RUN_TEXT_BYTES)
        {
            let to_event = |text| {
                let mut value = serde_json::to_value(text).expect("protocol text");
                value["turnId"] = json!(run.turn_id);
                value
            };
            let mut events = vec![event, to_event(next)];
            while events.len() < RUN_TEXT_ROWS && !*stopped.borrow() {
                let Some(text) = turn.try_recv_protocol_text(*identity_pending, RUN_TEXT_BYTES)
                else {
                    break;
                };
                events.push(to_event(text));
            }
            if let Err(error) = run
                .timeline
                .publish_run_text(&run.agent_id, run.token, events)
                .await
            {
                terminal["error"] = json!(format!(
                    "Provider event could not be committed: {}",
                    error.message
                ));
                break;
            }
            continue;
        }
        if let Err(error) = run
            .timeline
            .publish_run(&run.agent_id, run.token, event)
            .await
        {
            terminal["error"] = json!(format!(
                "Provider event could not be committed: {}",
                error.message
            ));
            break;
        }
    }
    // Stop admitting steers before publishing idle. Cleanup can outlive the
    // provider turn, so the driver task alone cannot indicate steer readiness.
    steer_rx.close();
    let remaining = std::mem::take(&mut *run.pending_permissions.lock().await);
    // There is one driver per agent. Replacement waits for this driver to join,
    // but the explicit stop path can already have retired its run token.
    for (id, request) in remaining {
        let resolution = json!({"behavior":"deny","interrupt":true});
        if let Some(mut history) = questions::question_history(&request, Some(&resolution)) {
            history["turnId"] = json!(run.turn_id);
            let _ = run
                .timeline
                .publish_question_history(&run.agent_id, history)
                .await;
        }
        let _ = run
            .timeline
            .publish(
                &run.agent_id,
                questions::resolution_event(&run.provider_name, &id, &resolution),
            )
            .await;
    }
    let keep_warm_codex = run.provider_name == "codex"
        && !*stopped.borrow()
        && !run.runs.inner.shutting_down.load(Ordering::Acquire)
        && terminal["type"] == "turn_completed";
    let cleanup = if keep_warm_codex {
        match provider {
            RunningProvider::Codec(handle) => {
                let _ = run.runs.park_warm_codex(&run.agent_id, handle).await;
                Ok(())
            }
            mut other => other.close().await,
        }
    } else {
        provider.close().await
    };
    if *stopped.borrow() {
        // Stop signals precede queue persistence. If the driver wins that race,
        // settle only its own turn instead of reporting a synthetic EOF failure.
        // The writer makes this a no-op after cancellation or replacement.
        let canceled = run
            .timeline
            .cancel_if_turn(&run.agent_id, Some(run.turn_id))
            .await;
        return cleanup.and(canceled);
    }
    run._permit.complete();
    // Token validation still fences a cancellation racing this completion.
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
    if cleanup.is_ok() && !runs.inner.shutting_down.load(Ordering::Acquire) {
        tokio::spawn(async move {
            runs.drain_next_queued(agent_id, token).await;
        });
    }
    cleanup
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
        RunningProvider::Pi {
            turn,
            prompt_identity,
            identity_pending,
            ..
        } => loop {
            let event = match turn.recv_protocol_event().await {
                Ok(event) => event,
                Err(error) => {
                    return Ok(Some(
                        json!({"type":"turn_failed","provider":run.provider_name,
                        "turnId":run.turn_id,"error":format!("Pi stream failed: {error}")}),
                    ));
                }
            };
            // Do not race identity notifications against protocol translation:
            // translation can materialize images asynchronously and must not be
            // canceled by a capture arriving midway through that event.
            let identity = prompt_identity.borrow_and_update().clone();
            if *identity_pending && let Some(identity) = identity {
                run.timeline
                    .confirm_prompt(&run.agent_id, run.token, &run.turn_id, &identity)
                    .await?;
                *identity_pending = false;
            }
            let Some(event) = event else {
                return Ok(None);
            };
            let mut event = serde_json::to_value(event).expect("protocol event");
            // The durable writer already published turn_started at receipt
            // admission. PiTurn also serves standalone callers and owns its
            // own start event; only one may cross the Daemon wire boundary.
            if event["type"] == "turn_started" {
                continue;
            }
            event["turnId"] = json!(run.turn_id);
            return Ok(Some(event));
        },
        RunningProvider::Codec(session) => loop {
            let Some(event) = session.events.recv().await else {
                return Ok(None);
            };
            let value = match event {
                CodecEvent::Ready => continue,
                CodecEvent::ProviderSubagent { turn_id, event } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    run.timeline
                        .publish_child(&run.agent_id, run.token, &run.provider_name, event)
                        .await?;
                    continue;
                }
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
                    turn_id,
                    tool_name,
                    input,
                    ..
                } => {
                    // Permission requests may be emitted after a turn has
                    // been replaced. A request with an explicit old turn id
                    // must not occupy the active turn's permission queue or
                    // leak a prompt to the client. A missing turn id is the
                    // session-level form and remains valid.
                    if turn_id
                        .as_deref()
                        .is_some_and(|turn_id| turn_id != run.turn_id.as_str())
                    {
                        continue;
                    }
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
                    questions::request_event(&run.provider_name, perm_req)
                }
                CodecEvent::InteractiveRequest { turn_id, request } => {
                    if turn_id != run.turn_id {
                        continue;
                    }
                    questions::request_event(&run.provider_name, request)
                }
                CodecEvent::PermissionCancelled { request_id } => questions::resolution_event(
                    &run.provider_name,
                    &request_id,
                    &json!({"behavior":"deny","interrupt":true}),
                ),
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
                        TurnOutcome::Failed { message } => {
                            json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":message})
                        }
                    }
                }
                CodecEvent::SessionFailed { message } => {
                    json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":message})
                }
            };
            return Ok(Some(value));
        },
    }
}
