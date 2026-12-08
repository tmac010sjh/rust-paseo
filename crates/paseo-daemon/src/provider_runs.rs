//! Real provider process ownership, bounded admission, and cancellation outside event queues.
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};

use paseo_providers::{
    AgentProvider, CodecEvent, Command, PiProvider, ProviderKind, ProviderLimits, ProviderRegistry,
    ProviderSession, SessionConfig, SessionHandle, SessionSpec, TurnOutcome,
};
use paseo_storage::{AgentRecord, Storage, request_fingerprint};
use serde_json::{Value, json};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{
    dispatch::{DispatchError, Result},
    durable_timeline::DurableTimeline,
    manager::RunToken,
    sharded::ShardedIndex,
};

/// Trusted, host-side launch settings. Never populated from a WebSocket request.
#[derive(Clone)]
pub struct ProviderLaunchConfig {
    pub pi: PathBuf,
    pub claude: PathBuf,
    pub codex: PathBuf,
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
            env: BTreeMap::new(),
            max_processes: 32,
            startup_timeout: Duration::from_secs(15),
            shutdown_timeout: Duration::from_secs(5),
        }
    }
}

struct ActiveRun {
    id: String,
    stop: watch::Sender<bool>,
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

pub(crate) struct ProviderRuns {
    storage: Storage,
    timeline: Arc<DurableTimeline>,
    config: ProviderLaunchConfig,
    processes: Arc<Semaphore>,
    active: ShardedIndex<String, ActiveRun>,
}

impl ProviderRuns {
    pub(crate) fn new(
        storage: Storage,
        timeline: Arc<DurableTimeline>,
        config: ProviderLaunchConfig,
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
            storage,
            timeline,
            processes: Arc::new(Semaphore::new(config.max_processes)),
            config,
            active: ShardedIndex::new(32),
        })
    }

    /// Caller holds only this agent's request lock through admission/launch.
    /// Returns true for a replay of an existing durable admission.
    pub(crate) async fn send(&self, request: &Value) -> Result<bool> {
        let id = request["agentId"].as_str().expect("validated request");
        let text = request["text"].as_str().expect("validated request");
        if text.is_empty() || text.len() > 16 * 1024 {
            return Err(DispatchError::invalid(
                "Message must contain 1..16384 text bytes",
            ));
        }
        if ["sourceAgentId", "sourceAgentServerId", "sessionMode"]
            .iter()
            .any(|key| request.get(key).is_some())
            || ["images", "attachments"].iter().any(|key| {
                request[*key]
                    .as_array()
                    .is_some_and(|items| !items.is_empty())
            })
            || request["activeTurnBehavior"]
                .as_str()
                .is_some_and(|v| v != "interrupt")
        {
            return Err(DispatchError::unsupported(
                "This message delivery option is not integrated yet",
            ));
        }
        let message_id = request["messageId"].as_str();
        if message_id.is_some_and(|id| id.is_empty() || id.len() > 512) {
            return Err(DispatchError::invalid("Invalid message ID"));
        }
        let mut fingerprint = request.clone();
        let fields = fingerprint.as_object_mut().expect("request object");
        fields.remove("requestId");
        fields.remove("messageId");
        fields.insert("activeTurnBehavior".into(), json!("interrupt"));
        let fingerprint = request_fingerprint(&fingerprint);
        // Check before cancelling any active turn. A retry is an observation of
        // the original admission, never a new interrupt or provider invocation.
        if let Some(key) = message_id
            && self.timeline.receipt(id, key, &fingerprint).await?
        {
            return Ok(true);
        }
        let record = self
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        if record.archived_at.is_some() {
            return Err(DispatchError::conflict("Agent is archived"));
        }
        self.cancel(id).await?;
        let record = self
            .storage
            .agents
            .get(id)
            .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
        let permit = self
            .processes
            .clone()
            .try_acquire_owned()
            .map_err(|_| DispatchError::conflict("Provider process limit reached"))?;
        let turn_id = uuid::Uuid::new_v4().to_string();
        let mut item = json!({"type":"user_message","text":text});
        if let Some(key) = message_id {
            item["messageId"] = json!(key);
            item["clientMessageId"] = json!(key);
        }
        let event =
            json!({"type":"timeline","provider":record.provider,"turnId":turn_id,"item":item});
        let token = self.timeline.begin_run(id, event, fingerprint).await?;
        // User admission is durable before any prompt can reach a provider.
        let provider = match self.launch(&record, text, &turn_id, token).await {
            Ok(provider) => provider,
            Err(_) => {
                let _ = self.timeline.finish_run(id, token, json!({"type":"turn_failed","provider":record.provider,"turnId":turn_id,"error":"Provider startup failed"})).await;
                return Err(DispatchError::internal("Provider startup failed"));
            }
        };
        let (stop, stopped) = watch::channel(false);
        let timeline = self.timeline.clone();
        let agent_id = id.to_owned();
        let provider_name = record.provider.clone();
        let task = tokio::spawn(async move {
            drive(
                provider,
                Run {
                    timeline,
                    agent_id,
                    provider_name,
                    turn_id,
                    token,
                    stopped,
                    _permit: permit,
                },
            )
            .await;
        });
        self.active
            .write(&id.to_owned(), |map| {
                map.insert(
                    id.to_owned(),
                    ActiveRun {
                        id: id.to_owned(),
                        stop,
                        task,
                    },
                );
            })
            .await;
        Ok(false)
    }

    pub(crate) async fn cancel(&self, id: &str) -> Result<()> {
        let active = self
            .active
            .write(&id.to_owned(), |map| map.remove(id))
            .await;
        // Signal process cleanup even if a disk write prevents cancel persistence.
        if let Some(active) = &active {
            active.stop.send_replace(true);
        }
        let result = self.timeline.cancel_run(id).await;
        if let Some(active) = active {
            active.close().await;
        }
        result
    }

    pub(crate) async fn shutdown(&self) {
        self.processes.close();
        let ids = self.active.collect(|run| run.id.clone()).await;
        // Signal everybody before joining one process, so shutdown latency does
        // not grow by one timeout for each active agent.
        for id in &ids {
            self.active
                .read(id, |run| {
                    if let Some(run) = run {
                        run.stop.send_replace(true);
                    }
                })
                .await;
        }
        let mut tasks = tokio::task::JoinSet::new();
        for id in ids {
            if let Some(run) = self.active.write(&id, |map| map.remove(&id)).await {
                let timeline = self.timeline.clone();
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
        let provider_home = self.storage.home.path().join("provider-home");
        tokio::fs::create_dir_all(&provider_home)
            .await
            .map_err(|_| DispatchError::internal("Provider home initialization failed"))?;
        if record.provider == "pi" {
            let sessions = self.storage.home.path().join("provider-sessions");
            tokio::fs::create_dir_all(&sessions)
                .await
                .map_err(|_| DispatchError::internal("Provider session initialization failed"))?;
            let mut config = SessionConfig::new(&record.cwd, provider_home, text);
            config.env = self.config.env.clone();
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
                request_timeout: self.config.startup_timeout,
                shutdown_grace: self.config.shutdown_timeout.min(Duration::from_millis(500)),
                ..ProviderLimits::default()
            };
            let provider = PiProvider::new(&self.config.pi, config.clone(), limits)
                .map_err(|_| DispatchError::invalid("Invalid Pi configuration"))?;
            return provider
                .start_session(config)
                .await
                .map(RunningProvider::Pi)
                .map_err(|_| DispatchError::internal("Pi startup failed"));
        }
        let kind = ProviderKind::try_from(record.provider.as_str())
            .map_err(|_| DispatchError::invalid("Unsupported provider"))?;
        let binary = match kind {
            ProviderKind::Claude => &self.config.claude,
            ProviderKind::Codex => &self.config.codex,
        };
        let mut spec = SessionSpec::new(kind, binary, &record.cwd);
        // Preserve the host's PATH/locale/proxy settings, while all provider
        // authentication and session files resolve under the explicit home.
        spec.clear_env = false;
        spec.env = self.config.env.clone();
        for key in ["HOME", "CODEX_HOME", "CLAUDE_CONFIG_DIR"] {
            let path = match key {
                "CODEX_HOME" => provider_home.join(".codex"),
                "CLAUDE_CONFIG_DIR" => provider_home.join(".claude"),
                _ => provider_home.clone(),
            };
            spec.env
                .insert(key.into(), path.to_string_lossy().into_owned());
        }
        spec.model = record
            .extra
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        spec.max_frame_bytes = 1024 * 1024;
        spec.handshake_timeout = self.config.startup_timeout;
        spec.shutdown_timeout = self.config.shutdown_timeout;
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
        let ready = timeout(self.config.startup_timeout, async {
            loop {
                match handle.events.recv().await {
                    Some(CodecEvent::Ready) => return Ok(()),
                    Some(CodecEvent::PersistenceUpdated(resume)) => {
                        self.timeline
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
    Pi(ProviderSession),
    Codec(SessionHandle),
}

struct Run {
    timeline: Arc<DurableTimeline>,
    agent_id: String,
    provider_name: String,
    turn_id: String,
    token: RunToken,
    stopped: watch::Receiver<bool>,
    _permit: OwnedSemaphorePermit,
}

async fn drive(mut provider: RunningProvider, run: Run) {
    let mut stopped = run.stopped.clone();
    let mut terminal = json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider stopped before completing the turn"});
    loop {
        if *stopped.borrow() {
            break;
        }
        let event = tokio::select! {
            biased;
            _ = stopped.changed() => break,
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
    // Token validation in the writer drops this completion after cancel/archive,
    // even when the process had a buffered terminal event before it was killed.
    let _ = run
        .timeline
        .finish_run(&run.agent_id, run.token, terminal)
        .await;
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
                CodecEvent::PermissionRequest { .. } => {
                    json!({"type":"turn_failed","provider":run.provider_name,"turnId":run.turn_id,"error":"Provider permission requests are not integrated yet"})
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
