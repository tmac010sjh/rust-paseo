//! Persistent Pi RPC actor. One owner per process, bounded turn queue, no global locks.
use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use paseo_protocol::{AgentSnapshotRuntimeInfo, AgentStreamEvent};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout},
};

use crate::{
    PiEventTranslator, PiLaunch, PiMode, PiProtocolAdapter, ProviderError, ProviderEvent,
    ProviderLimits, RuntimeInfo, SessionConfig, SessionExit, TurnStatus, process::PiProcess,
};

#[cfg(all(test, target_os = "linux"))]
#[path = "startup_verdict_tests.rs"]
pub(crate) mod verdict;

#[cfg(all(test, target_os = "linux"))]
#[path = "async_lifetime_tests.rs"]
mod async_lifetime;

type Reply = oneshot::Sender<Result<Value, ProviderError>>;
type Initialized = oneshot::Receiver<Result<(), ProviderError>>;

enum Command {
    Send {
        message: String,
        reply: oneshot::Sender<Result<PiTurn, ProviderError>>,
    },
    Rewind {
        message_id: String,
        reply: Reply,
    },
    ReadHistory {
        reply: oneshot::Sender<Result<crate::contract::NativePromptHistory, ProviderError>>,
    },
    Request {
        kind: &'static str,
        fields: Value,
        reply: Reply,
    },
}

/// Cloneable control plane; it stays responsive while a turn's event queue is full.
#[derive(Clone)]
pub struct PiSessionControl {
    commands: mpsc::Sender<Command>,
    stop: watch::Sender<bool>,
    info: watch::Receiver<RuntimeInfo>,
}

impl PiSessionControl {
    pub async fn send(&self, message: impl Into<String>) -> Result<PiTurn, ProviderError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(Command::Send {
                message: message.into(),
                reply,
            })
            .await
            .map_err(|_| ProviderError::TaskStopped)?;
        rx.await.map_err(|_| ProviderError::TaskStopped)?
    }

    async fn request(&self, kind: &'static str, fields: Value) -> Result<Value, ProviderError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(Command::Request {
                kind,
                fields,
                reply,
            })
            .await
            .map_err(|_| ProviderError::TaskStopped)?;
        rx.await.map_err(|_| ProviderError::TaskStopped)?
    }

    /// Rewind before an exact native user entry, retaining the same session file and identity.
    /// Only a confirmed navigation returns a cut. Timeout/protocol errors leave the outcome
    /// unknown and close the native process; the caller must recover before retiring rows.
    pub async fn rewind_conversation(
        &self,
        message_id: impl Into<String>,
    ) -> Result<Value, ProviderError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(Command::Rewind {
                message_id: message_id.into(),
                reply,
            })
            .await
            .map_err(|_| ProviderError::TaskStopped)?;
        rx.await.map_err(|_| ProviderError::TaskStopped)?
    }

    /// Full persisted active ancestry, serialized against all native mutations.
    pub async fn read_prompt_history(
        &self,
    ) -> Result<crate::contract::NativePromptHistory, ProviderError> {
        let (reply, rx) = oneshot::channel();
        self.commands
            .send(Command::ReadHistory { reply })
            .await
            .map_err(|_| ProviderError::TaskStopped)?;
        rx.await.map_err(|_| ProviderError::TaskStopped)?
    }

    pub async fn steer(&self, message: impl Into<String>) -> Result<(), ProviderError> {
        self.request("steer", json!({"message":message.into()}))
            .await
            .map(|_| ())
    }

    /// Cancel the active turn while retaining a cooperative RPC process for the next send.
    /// Unresponsive aborts expire and reclaim the entire process group.
    pub async fn interrupt(&self) -> Result<(), ProviderError> {
        match self.request("clear_queue", json!({})).await {
            Ok(_) => {}
            Err(ProviderError::Rpc(message)) if message == "Unknown command: clear_queue" => {}
            Err(error) => return Err(error),
        }
        self.request("abort", json!({})).await.map(|_| ())
    }

    /// Refresh actual Pi state and return the official snapshot runtimeInfo type.
    pub async fn inspect(&self) -> Result<AgentSnapshotRuntimeInfo, ProviderError> {
        let state = self.request("get_state", json!({})).await?;
        RuntimeInfo::from_state(&state).as_protocol()
    }

    pub fn runtime_info(&self) -> RuntimeInfo {
        self.info.borrow().clone()
    }
    pub fn close(&self) {
        self.stop.send_replace(true);
    }
}

/// Owner of a long-lived RPC process. Dropping this owner always starts group cleanup.
pub struct PiSession {
    control: PiSessionControl,
    task: Option<JoinHandle<Result<SessionExit, ProviderError>>>,
    result: Option<Result<SessionExit, ProviderError>>,
    pid: u32,
    config: SessionConfig,
    diagnostics: watch::Receiver<Option<crate::startup::StartupFailure>>,
}

impl PiSession {
    pub(crate) async fn open<T>(
        executable: PathBuf,
        config: SessionConfig,
        limits: ProviderLimits,
        interrupt: impl Future<Output = T>,
    ) -> Result<std::ops::ControlFlow<T, Self>, ProviderError> {
        let (mut session, initialized) = Self::start_open(executable, config, limits)?;
        tokio::select! {
            biased;
            reason = interrupt => {
                let _ = session.close().await;
                Ok(std::ops::ControlFlow::Break(reason))
            }
            result = initialized => {
                if let Err(error) = result.unwrap_or(Err(ProviderError::TaskStopped)) {
                    let _ = session.close().await;
                    return Err(error);
                }
                Ok(std::ops::ControlFlow::Continue(session))
            }
        }
    }

    fn start_open(
        executable: PathBuf,
        config: SessionConfig,
        limits: ProviderLimits,
    ) -> Result<(Self, Initialized), ProviderError> {
        if config.mode != PiMode::Rpc {
            return Err(ProviderError::Config(
                "persistent sessions require RPC mode".into(),
            ));
        }
        // Only persistent actors need the bridge; leave one-shot and catalog launches unchanged.
        let mut extension = tempfile::Builder::new().suffix(".mjs").tempfile()?;
        std::io::Write::write_all(&mut extension, PI_REWIND_EXTENSION.as_bytes())?;
        let mut launch = PiLaunch::build(executable, &config)?;
        launch
            .args
            .extend(["--extension".into(), extension.path().as_os_str().into()]);
        let process = PiProcess::spawn(&launch, &limits)?;
        let (info_tx, info) = watch::channel(RuntimeInfo::default());
        let (diagnostics_tx, diagnostics) = watch::channel(None);
        let (commands, rx) = mpsc::channel(limits.event_capacity);
        let (stop, mut stopped) = watch::channel(false);
        let (ready, initialized) = oneshot::channel();
        let pid = process.pid()?;
        let attachment_dir = config.home.join(".paseo/paseo-attachments");
        // The actor owns the process before the first await. Dropping/canceling
        // open sends stop through the temporary owner below and still joins
        // bounded teardown, including adopted descendants during a handshake.
        let deadline = Instant::now() + limits.request_timeout;
        let actor_config = config.clone();
        let task = tokio::spawn(async move {
            let _extension = extension;
            let mut process = process;
            let handshake = Instant::now();
            let state = tokio::select! {
                biased;
                _ = stop_signal(&mut stopped) => Err(ProviderError::TaskStopped),
                result = process.request_until("open-state", "get_state", deadline) => result,
            }
            .and_then(|state| {
                let info = RuntimeInfo::from_state(&state);
                process.check_open(deadline, || *stopped.borrow() || ready.is_closed())?;
                Ok(info)
            });
            match state {
                Ok(info) => {
                    info_tx.send_replace(info);
                    if ready.send(Ok(())).is_ok() {
                        return run(
                            process,
                            actor_config,
                            attachment_dir,
                            limits,
                            rx,
                            stopped,
                            (info_tx, diagnostics_tx),
                        )
                        .await;
                    }
                }
                Err(error) => {
                    let elapsed = handshake.elapsed();
                    let error = process.before_shutdown(error);
                    process.shutdown(false, limits.shutdown_grace).await;
                    let failure = process
                        .startup_failure(&error, crate::startup::StartupStage::Handshake)
                        .with_elapsed(elapsed);
                    let _ = ready.send(Err(ProviderError::Startup(Box::new(failure))));
                    return Err(ProviderError::TaskStopped);
                }
            }
            process.shutdown(false, limits.shutdown_grace).await;
            Err(ProviderError::TaskStopped)
        });
        let session = Self {
            control: PiSessionControl {
                commands,
                stop,
                info,
            },
            task: Some(task),
            result: None,
            pid,
            config,
            diagnostics,
        };
        Ok((session, initialized))
    }

    /// Available after close joins cleanup; contains only sanitized evidence.
    pub fn startup_failure(&self, error: &ProviderError) -> crate::startup::StartupFailure {
        let mut failure =
            crate::startup::StartupFailure::pi(error, crate::startup::StartupStage::FirstTurn);
        if let Some(evidence) = self.diagnostics.borrow().as_ref() {
            // Keep a real protocol/I/O failure, otherwise the caller's deadline
            // explains why it explicitly closed an otherwise running actor.
            if evidence.category != crate::startup::StartupCategory::Stopped {
                failure = evidence.clone();
            } else {
                failure.exit_code = evidence.exit_code;
                failure.stderr = evidence.stderr.clone();
            }
        }
        failure
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }
    pub fn control(&self) -> PiSessionControl {
        self.control.clone()
    }
    pub async fn send(&self, message: impl Into<String>) -> Result<PiTurn, ProviderError> {
        self.control.send(message).await
    }
    pub async fn steer(&self, message: impl Into<String>) -> Result<(), ProviderError> {
        self.control.steer(message).await
    }
    pub async fn interrupt(&self) -> Result<(), ProviderError> {
        self.control.interrupt().await
    }
    pub async fn inspect(&self) -> Result<AgentSnapshotRuntimeInfo, ProviderError> {
        self.control.inspect().await
    }
    pub fn runtime_info(&self) -> RuntimeInfo {
        self.control.runtime_info()
    }

    pub fn describe_persistence(
        &self,
    ) -> Result<paseo_protocol::ResumeAgentRequestHandle, ProviderError> {
        let info = self.runtime_info();
        let session_id = info
            .session_id
            .ok_or_else(|| ProviderError::Config("Pi has no session identity".into()))?;
        let file = self
            .config
            .session_file
            .as_ref()
            .ok_or_else(|| ProviderError::Config("session has no persistence file".into()))?;
        let mut metadata = serde_json::Map::new();
        metadata.insert("cwd".into(), json!(self.config.cwd));
        if let Some(model) = &self.config.model {
            metadata.insert("model".into(), json!(model));
        }
        if let Some(thinking) = info.thinking_option_id {
            metadata.insert("thinkingOptionId".into(), json!(thinking));
        }
        serde_json::from_value(json!({"provider":"pi", "sessionId":session_id, "nativeHandle":file, "metadata":metadata}))
            .map_err(|_| ProviderError::Protocol("invalid Pi persistence handle".into()))
    }

    /// Caller-owned metadata: store this with Paseo's storage service, then resume with the same home.
    /// This in-memory helper contains the caller's environment; persist describe_persistence instead.
    pub fn resume_config(&self) -> Result<SessionConfig, ProviderError> {
        if self.config.session_file.is_none() {
            return Err(ProviderError::Config(
                "session has no persistence file".into(),
            ));
        }
        let mut config = self.config.clone();
        config.prompt.clear();
        Ok(config)
    }

    pub async fn close(&mut self) -> Result<SessionExit, ProviderError> {
        self.control.close();
        if let Some(task) = &mut self.task {
            let result = task.await.unwrap_or(Err(ProviderError::TaskStopped));
            self.task = None;
            self.result = Some(result);
        }
        self.result
            .clone()
            .unwrap_or(Err(ProviderError::TaskStopped))
    }
}

impl Drop for PiSession {
    fn drop(&mut self) {
        self.control.close();
    }
}

/// One turn on a persistent session. The terminal travels out of band, so closing a
/// saturated stream never blocks cleanup and emits exactly one terminal after draining.
pub struct PiTurn {
    id: String,
    admission: oneshot::Receiver<Result<Value, ProviderError>>,
    rx: mpsc::Receiver<ProviderEvent>,
    terminal: oneshot::Receiver<VecDeque<ProviderEvent>>,
    prompt_identity: watch::Receiver<Option<String>>,
    buffered: Option<ProviderEvent>,
    tail: Option<VecDeque<ProviderEvent>>,
    protocol: PiProtocolAdapter,
    protocol_pending: VecDeque<AgentStreamEvent>,
}

impl PiTurn {
    /// Native prompt acknowledgement, independent of streamed output and queue pressure.
    pub async fn wait_started(&mut self) -> Result<(), ProviderError> {
        let data = (&mut self.admission)
            .await
            .map_err(|_| ProviderError::TaskStopped)??;
        if data["agentInvoked"] == false {
            return Err(ProviderError::Rpc("Pi prompt started no turn".into()));
        }
        Ok(())
    }

    /// First exact native user entry captured for this send. Steers never replace it.
    /// A separate watch keeps identity available even when the event queue is full.
    pub fn prompt_identity(&self) -> watch::Receiver<Option<String>> {
        self.prompt_identity.clone()
    }

    pub fn id(&self) -> &str {
        &self.id
    }
    pub async fn recv(&mut self) -> Option<ProviderEvent> {
        if let Some(event) = self.buffered.take() {
            return Some(event);
        }
        if let Some(event) = self.rx.recv().await {
            return Some(event);
        }
        // Active sends the final batch before dropping the last queue sender.
        // No wait or additional buffer is needed, even for a saturated channel.
        self.tail
            .get_or_insert_with(|| {
                self.terminal.try_recv().unwrap_or_else(|_| {
                    VecDeque::from([ProviderEvent::TurnEnd {
                        status: TurnStatus::Failed,
                    }])
                })
            })
            .pop_front()
    }
    /// A non-blocking hint for consumers that can coalesce ready writes.
    pub fn has_queued_events(&self) -> bool {
        !self.rx.is_empty()
    }

    /// Drain at most one already queued text delta (and its optional message
    /// start). Never poll an async translation: a tool may own image I/O.
    /// Leave all other events for the normal ordered receiver.
    pub fn try_recv_protocol_text(
        &mut self,
        identity_pending: bool,
        max_bytes: usize,
    ) -> Option<AgentStreamEvent> {
        if self.buffered.is_some() || !self.protocol_pending.is_empty() {
            return None;
        }
        for _ in 0..2 {
            let event = self.rx.try_recv().ok()?;
            if (identity_pending && self.prompt_identity.borrow().is_some())
                || !matches!(
                    event,
                    ProviderEvent::MessageStart { .. } | ProviderEvent::Text { .. }
                )
            {
                self.buffered = Some(event);
                return None;
            }
            // Neither arm performs I/O or can fail protocol conversion.
            if let Some(text) = self.protocol.translate(event).expect("Pi text translation") {
                if serde_json::to_vec(&text).expect("protocol text").len() > max_bytes {
                    self.protocol_pending.push_back(text);
                    return None;
                }
                return Some(text);
            }
        }
        None
    }

    pub async fn recv_protocol_event(&mut self) -> Result<Option<AgentStreamEvent>, ProviderError> {
        loop {
            if let Some(event) = self.protocol_pending.pop_front() {
                return Ok(Some(event));
            }
            let Some(event) = self.recv().await else {
                return Ok(None);
            };
            self.protocol_pending
                .extend(self.protocol.translate_all(event).await?);
        }
    }
}

struct Active {
    id: String,
    tx: mpsc::Sender<ProviderEvent>,
    terminal: oneshot::Sender<VecDeque<ProviderEvent>>,
    prompt_identity: watch::Sender<Option<String>>,
    translator: PiEventTranslator,
    queued: VecDeque<ProviderEvent>,
    interrupted: Option<Instant>,
    last_activity: Instant,
}

impl Active {
    fn translate(&mut self, frame: &Value) {
        self.queued.extend(
            self.translator
                .translate(frame)
                .into_iter()
                .filter(|e| !matches!(e, ProviderEvent::TurnEnd { .. })),
        );
    }
    fn fail(&mut self, end: crate::PiStreamEnd, error: &str) {
        self.queued.extend(
            self.translator
                .fail_with_stream_end(end, error)
                .into_iter()
                .filter(|e| !matches!(e, ProviderEvent::TurnEnd { .. })),
        );
    }
    fn finish(mut self, status: TurnStatus) {
        self.queued.push_back(ProviderEvent::TurnEnd { status });
        let _ = self.terminal.send(self.queued);
    }
}

struct Pending {
    kind: &'static str,
    reply: Reply,
    deadline: Instant,
}

const PI_REWIND_EXTENSION: &str = r#"
export default function(pi) {
  const submitted = [];
  function capture(ctx) {
    const entries = ctx.sessionManager.getEntries();
    for (let i = 0; i < submitted.length; i++) {
      const entry = entries.find(e => e.type === "message" && e.message === submitted[i]);
      if (!entry) continue;
      submitted.splice(i--, 1);
      ctx.ui.notify("paseo_submitted_user_entry " + JSON.stringify({ id: entry.id }), "info");
    }
  }
  pi.on("message_end", event => {
    if (event.message?.role === "user") submitted.push(event.message);
  });
  pi.on("message_start", (event, ctx) => {
    if (event.message?.role === "assistant") capture(ctx);
  });
  pi.on("turn_end", (_event, ctx) => capture(ctx));
  pi.on("agent_end", (_event, ctx) => capture(ctx));
  pi.registerCommand("paseo_rewind", { handler: async (args, ctx) => {
    const { targetId, requestId } = JSON.parse(Buffer.from(args, "base64url").toString("utf8"));
    let result;
    let notApplied = true;
    try {
      if (!ctx.isIdle() || ctx.hasPendingMessages()) throw new Error("Pi session is not idle");
      if (!ctx.sessionManager.getSessionFile()) throw new Error("Pi session is not persistent");
      const target = ctx.sessionManager.getEntries().find(e =>
        e.id === targetId && e.type === "message" && e.message?.role === "user");
      if (!target) throw new Error("RewindNotAppliedError: user entry not found");
      const oldLeaf = ctx.sessionManager.getLeafId();
      notApplied = false;
      const navigation = await ctx.navigateTree(target.id, { summarize: false });
      if (navigation.cancelled) {
        notApplied = ctx.sessionManager.getLeafId() === oldLeaf;
        throw new Error("RewindNotAppliedError: navigation was cancelled");
      }
      if (ctx.sessionManager.getLeafId() !== (target.parentId ?? null))
        throw new Error("Pi rewind navigation was not confirmed");
      pi.appendEntry("paseo_rewind", { targetId });
      result = { ok: true, cut: { kind: "at_target" } };
    } catch (error) { result = { ok: false, notApplied, error: String(error.message ?? error) }; }
    ctx.ui.notify("paseo_rewind_result " + JSON.stringify({ requestId, ...result }), "info");
  }});
}
"#;

async fn stop_signal(stop: &mut watch::Receiver<bool>) {
    if *stop.borrow_and_update() {
        return;
    }
    let _ = stop.changed().await;
}

async fn run(
    mut process: PiProcess,
    config: SessionConfig,
    attachment_dir: PathBuf,
    limits: ProviderLimits,
    mut commands: mpsc::Receiver<Command>,
    mut stop: watch::Receiver<bool>,
    signals: (
        watch::Sender<RuntimeInfo>,
        watch::Sender<Option<crate::startup::StartupFailure>>,
    ),
) -> Result<SessionExit, ProviderError> {
    let (info, diagnostics) = signals;
    let mut active: Option<Active> = None;
    let mut pending: HashMap<String, Pending> = HashMap::new();
    let mut sequence: u64 = 0;
    let mut exit_status = TurnStatus::Completed;
    let mut failure = None;
    loop {
        if active.as_ref().is_some_and(|a| {
            a.translator.status().is_some()
                && a.queued.is_empty()
                && !(a.interrupted.is_some() && pending.values().any(|p| p.kind == "abort"))
        }) {
            let turn = active.take().unwrap();
            let status = if turn.interrupted.is_some() {
                TurnStatus::Canceled
            } else {
                turn.translator.status().unwrap()
            };
            turn.finish(status);
        }
        let deadline = pending
            .values()
            .map(|p| p.deadline)
            .chain(active.as_ref().and_then(|a| a.interrupted))
            .chain(
                active
                    .as_ref()
                    .filter(|a| a.queued.is_empty())
                    .map(|a| a.last_activity + limits.turn_idle_timeout),
            )
            .min()
            .unwrap_or_else(|| Instant::now() + std::time::Duration::from_secs(86400));
        let forward = active
            .as_ref()
            .filter(|a| !a.queued.is_empty())
            .map(|a| a.tx.clone());
        let turn_tx = active.as_ref().map(|a| a.tx.clone());
        let can_read = active.as_ref().is_none_or(|a| a.queued.is_empty());
        tokio::select! {
            _ = stop_signal(&mut stop) => { exit_status = TurnStatus::Canceled; break; }
            _ = async { if let Some(tx) = &turn_tx { tx.closed().await; } else { std::future::pending::<()>().await; } } => {
                // An abandoned active stream must not leave a model consuming resources.
                exit_status = TurnStatus::Canceled;
                break;
            }
            _ = sleep_until(deadline) => {
                // A timed-out RPC may have been partially accepted. Reuse is unsafe.
                failure = Some(ProviderError::Timeout);
                exit_status = TurnStatus::Failed;
                break;
            }
            command = commands.recv() => {
                let Some(command) = command else { exit_status = TurnStatus::Canceled; break; };
                sequence += 1;
                let id = format!("rpc-{sequence}");
                match command {
                    Command::Rewind { message_id, reply } => {
                        if active.is_some() || !pending.is_empty() {
                            let _ = reply.send(Err(ProviderError::Rpc("Pi session is busy".into()))); continue;
                        }
                        let payload = URL_SAFE_NO_PAD.encode(json!({"targetId":message_id, "requestId":id}).to_string());
                        let frame = json!({"id":id, "type":"prompt", "message":format!("/paseo_rewind {payload}")});
                        if serde_json::to_vec(&frame).map_or(true, |b| b.len() > limits.max_frame_bytes) {
                            let _ = reply.send(Err(ProviderError::FrameTooLarge)); continue;
                        }
                        // No turn/pending requests exist: serialize capture, navigation and its
                        // durable marker without losing streaming events or accepting another send.
                        let result = tokio::select! {
                            biased;
                            _ = stop_signal(&mut stop) => Err(ProviderError::TaskStopped),
                            result = timeout(limits.request_timeout, async {
                                process.send(&frame).await?;
                                let mut acknowledged = false;
                                let mut confirmed = None;
                                while let Some(frame) = process.next().await? {
                                    if frame["type"] == "response" && frame["id"] == id {
                                        if frame["success"] != true {
                                            return Err(ProviderError::Protocol("Pi rewind command failed; outcome unknown".into()));
                                        }
                                        acknowledged = true;
                                    }
                                    if frame["type"] == "extension_ui_request" && frame["method"] == "notify"
                                        && let Some(data) = frame["message"].as_str().and_then(|s| s.strip_prefix("paseo_rewind_result "))
                                    {
                                        let result: Value = serde_json::from_str(data).map_err(|_| ProviderError::InvalidFrame)?;
                                        if result["requestId"] != id { continue; }
                                        confirmed = Some(if result["ok"] == true && result["cut"] == json!({"kind":"at_target"}) {
                                            Ok(result["cut"].clone())
                                        } else if result["ok"] == false && result["notApplied"] == true {
                                            Err(ProviderError::Rpc("RewindNotAppliedError: Pi navigation rejected".into()))
                                        } else {
                                            Err(ProviderError::Protocol("Pi rewind was not confirmed; outcome unknown".into()))
                                        });
                                    }
                                    if acknowledged && let Some(result) = confirmed.take() { return result; }
                                }
                                Err(ProviderError::EarlyExit(process.exit_code()))
                            }) => result.unwrap_or(Err(ProviderError::Timeout)),
                        };
                        let fatal = result.as_ref().err().filter(|e| !matches!(e, ProviderError::Rpc(_))).cloned();
                        let _ = reply.send(result);
                        if let Some(error) = fatal { failure = Some(error); break; }
                    }
                    Command::ReadHistory { reply } => {
                        let persistence = config.session_file.clone().zip(info.borrow().session_id.clone());
                        let result = if active.is_some() || !pending.is_empty() {
                            Err(ProviderError::Rpc("Pi session is busy".into()))
                        } else if let Some((path, session_id)) = persistence {
                            tokio::select! {
                                biased;
                                _ = stop_signal(&mut stop) => Err(ProviderError::TaskStopped),
                                result = timeout(limits.request_timeout, crate::pi_history::read(path, session_id, config.cwd.clone())) => result.unwrap_or(Err(ProviderError::Timeout)),
                            }
                        } else {
                            Err(ProviderError::Config("Pi has no persistent identity".into()))
                        };
                        let _ = reply.send(result);
                    }
                    Command::Send { message, reply } => {
                        if active.is_some() { let _ = reply.send(Err(ProviderError::Rpc("Pi session already has an active turn".into()))); continue; }
                        // next() may already have reaped the leader while draining
                        // inherited stdout when this select branch wins.
                        let pid = match process.pid() {
                            Ok(pid) => pid,
                            Err(error) => {
                                let _ = reply.send(Err(error.clone()));
                                failure = Some(error);
                                break;
                            }
                        };
                        let turn_id = format!("pi-{pid}-{sequence}");
                        let (tx, rx) = mpsc::channel(limits.event_capacity);
                        let (terminal, terminal_rx) = oneshot::channel();
                        let (prompt_identity, prompt_identity_rx) = watch::channel(None);
                        let mut protocol = PiProtocolAdapter::new(attachment_dir.clone());
                        protocol.set_turn_id(turn_id.clone());
                        let started = AgentStreamEvent::TurnStarted(Box::new(paseo_protocol::AgentStreamEventTurnStarted {
                            r#type: paseo_protocol::AgentStreamEventTurnStartedType::TurnStarted,
                            provider: "pi".into(), turn_id: turn_id.clone().into(),
                        }));
                        let (ack, admission) = oneshot::channel();
                        let turn = PiTurn { id: turn_id.clone(), admission, rx, terminal: terminal_rx, prompt_identity: prompt_identity_rx, buffered: None, tail: None, protocol, protocol_pending: VecDeque::from([started]) };
                        let frame = json!({"id":id, "type":"prompt", "message":message, "streamingBehavior":"followUp"});
                        if serde_json::to_vec(&frame).map_or(true, |b| b.len() > limits.max_frame_bytes) {
                            let _ = reply.send(Err(ProviderError::FrameTooLarge)); continue;
                        }
                        active = Some(Active { id: id.clone(), tx, terminal, prompt_identity, translator: PiEventTranslator::default(), queued: VecDeque::new(), interrupted: None, last_activity: Instant::now() });
                        let sent = tokio::select! {
                            biased;
                            _ = stop_signal(&mut stop) => Err(ProviderError::TaskStopped),
                            result = timeout(limits.request_timeout, process.send(&frame)) => result.unwrap_or(Err(ProviderError::Timeout)),
                        };
                        if let Err(error) = sent { let _ = reply.send(Err(error.clone())); failure = Some(error); break; }
                        // Expose the prompt acknowledgement separately from the stream:
                        // ordinary persistent callers keep their existing early PiTurn,
                        // while transactional callers can await actual native admission.
                        pending.insert(id, Pending { kind: "prompt", reply: ack, deadline: Instant::now() + limits.request_timeout });
                        let _ = reply.send(Ok(turn));
                    }
                    Command::Request { kind, fields, reply } => {
                        if (kind == "steer" || kind == "abort") && active.is_none() {
                            let _ = reply.send(Err(ProviderError::Rpc("Pi session has no active turn".into()))); continue;
                        }
                        if pending.len() >= limits.event_capacity {
                            let _ = reply.send(Err(ProviderError::Rpc("Pi control queue is full".into()))); continue;
                        }
                        if kind == "abort" && let Some(turn) = &mut active { turn.interrupted = Some(Instant::now() + limits.request_timeout); }
                        let mut frame = fields;
                        frame["id"] = json!(id);
                        frame["type"] = json!(kind);
                        if serde_json::to_vec(&frame).map_or(true, |b| b.len() > limits.max_frame_bytes) {
                            let _ = reply.send(Err(ProviderError::FrameTooLarge)); continue;
                        }
                        let sent = tokio::select! {
                            biased;
                            _ = stop_signal(&mut stop) => Err(ProviderError::TaskStopped),
                            result = timeout(limits.request_timeout, process.send(&frame)) => result.unwrap_or(Err(ProviderError::Timeout)),
                        };
                        if let Err(error) = sent { let _ = reply.send(Err(error.clone())); failure = Some(error); break; }
                        pending.insert(id, Pending { kind, reply, deadline: Instant::now() + limits.request_timeout });
                    }
                }
            }
            permit = async { if let Some(tx) = forward { tx.reserve_owned().await.ok() } else { std::future::pending().await } } => {
                if let (Some(permit), Some(turn)) = (permit, &mut active) { permit.send(turn.queued.pop_front().unwrap());
                    if turn.queued.is_empty() {
                        turn.last_activity = Instant::now();
                    } }
            }
            frame = process.next(), if can_read => {
                match frame {
                    Ok(Some(frame)) if frame["type"] == "response" => {
                        if let Some(turn) = &mut active {
                            turn.last_activity = Instant::now();
                        }
                        if let Some(id) = frame["id"].as_str() && let Some(request) = pending.remove(id) {
                            let result = if frame["success"] == true { Ok(frame["data"].clone()) } else {
                                Err(ProviderError::Rpc(frame["error"].as_str().unwrap_or("Pi command rejected").into()))
                            };
                            if request.kind == "get_state" && let Ok(state) = &result { info.send_replace(RuntimeInfo::from_state(state)); }
                            if request.kind == "prompt" && let Some(turn) = &mut active && turn.id == id {
                                match &result {
                                    Err(error) => turn.fail(crate::PiStreamEnd::PromptRejected, &error.to_string()),
                                    Ok(data) if data["agentInvoked"] == false => { turn.translate(&json!({"type":"agent_end", "messages":[]})); }
                                    _ => {}
                                }
                            }
                            if request.kind == "abort" && result.is_err() && let Some(turn) = &mut active { turn.interrupted = None; }
                            let _ = request.reply.send(result);
                        }
                    }
                    Ok(Some(frame)) => {
                        if let Some(turn) = &mut active {
                            turn.last_activity = Instant::now();
                        }
                        if frame["type"] == "extension_ui_request" && frame["method"] == "notify"
                            && let Some(payload) = frame["message"].as_str().and_then(|s| s.strip_prefix("paseo_submitted_user_entry "))
                        {
                            let entry = serde_json::from_str::<Value>(payload).ok();
                            let id = entry.as_ref().and_then(|e| e["id"].as_str()).filter(|id| !id.is_empty() && id.len() <= 1024);
                            let Some(id) = id else {
                                failure = Some(ProviderError::Protocol("Invalid Pi prompt identity".into()));
                                break;
                            };
                            if let Some(turn) = &active && turn.prompt_identity.borrow().is_none() {
                                turn.prompt_identity.send_replace(Some(id.to_owned()));
                            }
                            continue;
                        }
                        if frame["type"] == "thinking_level_changed" {
                            let mut state = info.borrow().clone(); state.thinking_option_id = frame["level"].as_str().map(str::to_owned); info.send_replace(state);
                        }
                        if let Some(turn) = &mut active { turn.translate(&frame); }
                    }
                    other => {
                        failure = Some(match other { Err(e) => e, _ => ProviderError::EarlyExit(process.exit_code()) });
                        exit_status = TurnStatus::Failed;
                        break;
                    }
                }
            }
        }
    }
    if failure.is_some() {
        exit_status = TurnStatus::Failed;
    }
    let error = process.before_shutdown(failure.unwrap_or(ProviderError::TaskStopped));
    for request in pending.into_values() {
        let _ = request.reply.send(Err(error.clone()));
    }
    // Move the already-buffered final batch out-of-band. try_send used to
    // silently drop the error after a synthetic result filled the last slot.
    if let Some(mut turn) = active {
        if exit_status == TurnStatus::Failed {
            let end = match error {
                ProviderError::EarlyExit(_) => crate::PiStreamEnd::Eof,
                _ => crate::PiStreamEnd::StreamError,
            };
            turn.fail(end, &error.to_string());
        } else {
            // Preserve best-effort delivery and discard excess on cancellation.
            for event in turn.queued.drain(..) {
                let _ = turn.tx.try_send(event);
            }
        }
        turn.finish(exit_status);
    }
    commands.close();
    while let Some(command) = commands.recv().await {
        match command {
            Command::Send { reply, .. } => {
                let _ = reply.send(Err(error.clone()));
            }
            Command::ReadHistory { reply } => {
                let _ = reply.send(Err(error.clone()));
            }
            Command::Rewind { reply, .. } | Command::Request { reply, .. } => {
                let _ = reply.send(Err(error.clone()));
            }
        }
    }
    let exit_code = process
        .shutdown(exit_status == TurnStatus::Canceled, limits.shutdown_grace)
        .await;
    diagnostics.send_replace(Some(
        process.startup_failure(&error, crate::startup::StartupStage::FirstTurn),
    ));
    Ok(SessionExit {
        status: exit_status,
        exit_code,
    })
}

#[cfg(test)]
mod ready_text_tests {
    use super::*;

    #[tokio::test]
    async fn ready_text_keeps_identity_tool_size_and_terminal_boundaries() {
        let (tx, rx) = mpsc::channel(16);
        let (finish, terminal) = oneshot::channel();
        let (identity, prompt_identity) = watch::channel(None);
        let mut turn = PiTurn {
            id: "t".into(),
            admission: oneshot::channel().1,
            rx,
            terminal,
            prompt_identity,
            buffered: None,
            tail: None,
            protocol: PiProtocolAdapter::default(),
            protocol_pending: VecDeque::new(),
        };
        turn.protocol.set_turn_id("t".into());
        let delta = |s: &str| ProviderEvent::Text {
            content_index: 0,
            text: s.to_owned(),
        };
        assert!(turn.try_recv_protocol_text(false, 512).is_none());
        tx.try_send(ProviderEvent::MessageStart {
            message_id: Some("m".into()),
        })
        .unwrap();
        tx.try_send(delta("first")).unwrap();
        tx.try_send(delta("long")).unwrap();
        tx.try_send(ProviderEvent::Thinking {
            content_index: 0,
            text: "wait".into(),
        })
        .unwrap();
        tx.try_send(delta("later")).unwrap();
        let first = serde_json::to_value(turn.try_recv_protocol_text(true, 512).unwrap()).unwrap();
        assert_eq!(first["item"]["messageId"], "m");
        assert_eq!(first["item"]["text"], "first");
        assert!(turn.try_recv_protocol_text(false, 1).is_none());
        assert!(turn.try_recv_protocol_text(false, 512).is_none());
        let long =
            serde_json::to_value(turn.recv_protocol_event().await.unwrap().unwrap()).unwrap();
        assert_eq!(long["item"]["text"], "long");
        assert!(turn.try_recv_protocol_text(false, 512).is_none());
        assert!(turn.try_recv_protocol_text(false, 512).is_none());
        assert!(matches!(
            turn.recv().await,
            Some(ProviderEvent::Thinking { .. })
        ));
        identity.send_replace(Some("id".into()));
        assert!(turn.try_recv_protocol_text(true, 512).is_none());
        let later =
            serde_json::to_value(turn.recv_protocol_event().await.unwrap().unwrap()).unwrap();
        assert_eq!(later["item"]["text"], "later");
        finish
            .send(VecDeque::from([ProviderEvent::TurnEnd {
                status: TurnStatus::Failed,
            }]))
            .unwrap();
        drop(tx);
        assert!(turn.try_recv_protocol_text(false, 512).is_none());
        assert!(matches!(
            turn.recv().await,
            Some(ProviderEvent::TurnEnd { .. })
        ));
        assert!(turn.recv().await.is_none());
    }
}
