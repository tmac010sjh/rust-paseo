//! Bounded Tokio actor shared by both protocols. Cancellation never traverses an I/O queue.
use crate::contract::*;
use std::{
    collections::{HashSet, VecDeque},
    process::{ExitStatus, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command as ProcessCommand,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, timeout},
};

#[derive(Debug, Clone)]
pub struct ExitReport {
    /// The leader was waited and the owned process group no longer exists.
    pub processes_reaped: bool,
    pub code: Option<i32>,
    pub pending_count: usize,
    pub stderr_bytes: u64,
    /// Sanitized, bounded stderr tail, including an explicitly closed startup.
    pub stderr: String,
    pub error: Option<String>,
    pub startup_failure: Option<crate::startup::StartupFailure>,
}
#[derive(Debug, Clone, Copy, Default)]
struct Control {
    interrupt: u64,
    close: bool,
}
enum NativeRequest {
    Rewind {
        message_id: String,
        reply: oneshot::Sender<std::result::Result<RewindResult, RewindFailure>>,
    },
    PromptHistory {
        reply: oneshot::Sender<PromptHistoryResult>,
    },
}
enum NativeReply {
    Rewind(oneshot::Sender<std::result::Result<RewindResult, RewindFailure>>),
    PromptHistory(oneshot::Sender<PromptHistoryResult>),
}
impl NativeReply {
    async fn closed(&mut self) {
        match self {
            Self::Rewind(reply) => reply.closed().await,
            Self::PromptHistory(reply) => reply.closed().await,
        }
    }
    fn reject(self, in_flight: bool) {
        match self {
            Self::Rewind(reply) => {
                let _ = reply.send(Err(if in_flight {
                    RewindFailure::Unknown
                } else {
                    RewindFailure::NotApplied
                }));
            }
            Self::PromptHistory(reply) => {
                let _ = reply.send(Err(if in_flight {
                    PromptHistoryFailure::Unavailable
                } else {
                    PromptHistoryFailure::Busy
                }));
            }
        }
    }
    fn timeout_context(&self) -> &'static str {
        match self {
            Self::Rewind(_) => "native rewind",
            Self::PromptHistory(_) => "native prompt history",
        }
    }
}
impl NativeRequest {
    fn prepare(self, id: u64, deadline: Instant) -> (PendingNative, Command) {
        let (reply, command) = match self {
            Self::Rewind { message_id, reply } => (
                NativeReply::Rewind(reply),
                Command::RewindConversation {
                    request_id: id,
                    message_id,
                },
            ),
            Self::PromptHistory { reply } => (
                NativeReply::PromptHistory(reply),
                Command::ReadPromptHistory { request_id: id },
            ),
        };
        (
            PendingNative {
                id,
                deadline,
                reply,
            },
            command,
        )
    }
}
struct PendingNative {
    id: u64,
    deadline: Instant,
    reply: NativeReply,
}
struct QueuedCommand {
    command: Command,
    reply: Option<oneshot::Sender<Result<()>>>,
}

pub struct SessionHandle {
    pub events: mpsc::Receiver<ProviderEvent>,
    commands: mpsc::Sender<QueuedCommand>,
    native: mpsc::Sender<NativeRequest>,
    control: watch::Sender<Control>,
    turn_started: watch::Receiver<NativeAdmission>,
    task: Option<JoinHandle<ExitReport>>,
}
impl SessionHandle {
    /// A native chat-only transaction. The caller must persist the returned
    /// handle before retiring Paseo rows; Unknown must be judged after resume.
    pub async fn rewind_conversation(
        &self,
        message_id: impl Into<String>,
    ) -> std::result::Result<RewindResult, RewindFailure> {
        let message_id = message_id.into();
        if message_id.is_empty() || message_id.len() > 1024 {
            return Err(RewindFailure::NotApplied);
        }
        let (reply, result) = oneshot::channel();
        self.native
            .try_send(NativeRequest::Rewind { message_id, reply })
            .map_err(|_| RewindFailure::NotApplied)?;
        result.await.unwrap_or(Err(RewindFailure::Unknown))
    }
    /// Read the complete native index and replay IDs without changing the handle.
    /// Recovery must use replay_prompt_ids, not the globally unique fork index.
    /// Partial histories never escape this control plane as recovery evidence.
    pub async fn read_prompt_history(&self) -> PromptHistoryResult {
        let (reply, result) = oneshot::channel();
        self.native
            .try_send(NativeRequest::PromptHistory { reply })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => PromptHistoryFailure::Busy,
                mpsc::error::TrySendError::Closed(_) => PromptHistoryFailure::Unavailable,
            })?;
        result
            .await
            .unwrap_or(Err(PromptHistoryFailure::Unavailable))
    }
    pub async fn send(&self, command: Command) -> Result<()> {
        match command {
            Command::ReadPromptHistory { .. } | Command::RewindConversation { .. } => Err(
                ProviderError::Protocol("Use the typed native control".into()),
            ),
            Command::Interrupt => self.interrupt(),
            Command::Close => {
                self.control.send_modify(|v| v.close = true);
                Ok(())
            }
            command => {
                let (reply, result) = if matches!(
                    command,
                    Command::ReplyPermission { .. } | Command::SteerQuestion { .. }
                ) {
                    let (reply, result) = oneshot::channel();
                    (Some(reply), Some(result))
                } else {
                    (None, None)
                };
                self.commands
                    .send(QueuedCommand { command, reply })
                    .await
                    .map_err(|_| ProviderError::Closed)?;
                if let Some(result) = result {
                    result.await.map_err(|_| ProviderError::Closed)?
                } else {
                    Ok(())
                }
            }
        }
    }
    /// Wait for the native protocol's admission, preserving the bounded event FIFO.
    /// The owning caller supplies its deadline and closes the process on failure.
    pub async fn wait_turn_started(&self, turn_id: &str) -> Result<()> {
        let mut started = self.turn_started.clone();
        loop {
            {
                let admission = started.borrow_and_update();
                match &admission.turn {
                    Some(TurnAdmission::Started(id)) if id == turn_id => return Ok(()),
                    Some(TurnAdmission::Rejected(id, category)) if id == turn_id => {
                        return Err(ProviderError::TurnRejected(*category));
                    }
                    _ => {}
                }
            }
            started.changed().await.map_err(|_| ProviderError::Closed)?;
        }
    }

    /// The latest locally submitted native UUID, scoped to its exact turn.
    /// This is a write-queue acknowledgement, not proof of provider execution.
    pub fn submitted_prompt_id(&self, turn_id: &str) -> Option<String> {
        self.turn_started
            .borrow()
            .prompt
            .as_ref()
            .and_then(|(turn, id)| (turn == turn_id).then(|| id.clone()))
    }

    pub fn latest_persistence(&self) -> Option<ResumeHandle> {
        self.turn_started.borrow().persistence.clone()
    }

    pub fn interrupt(&self) -> Result<()> {
        if self.control.is_closed() {
            return Err(ProviderError::Closed);
        }
        self.control
            .send_modify(|v| v.interrupt = v.interrupt.wrapping_add(1));
        Ok(())
    }
    /// Request shutdown and collect the report once. Dropping an unfinished
    /// wait leaves the shutdown request in force and allows another waiter.
    pub async fn close(&mut self) -> Result<ExitReport> {
        self.control.send_modify(|v| v.close = true);
        let result = self.task.as_mut().ok_or(ProviderError::Closed)?.await;
        self.task = None;
        result.map_err(|e| ProviderError::Protocol(format!("actor join: {e}")))
    }
}
impl Drop for SessionHandle {
    fn drop(&mut self) {
        self.control.send_modify(|v| v.close = true);
    }
}

pub async fn spawn_session(
    mut spec: SessionSpec,
    mut codec: Box<dyn Codec>,
) -> Result<SessionHandle> {
    spec.validate()?;
    codec.configure(&mut spec)?;
    spec.validate()?;
    if spec.supervisor.is_some() {
        // The guardian has its own 250ms escalation, including escaped children.
        spec.shutdown_timeout = spec.shutdown_timeout.max(Duration::from_secs(1));
    }
    let initial = codec.start(&spec)?;
    let mut process = ProcessCommand::from(crate::supervisor::command(
        spec.supervisor.as_ref(),
        &spec.binary,
        &spec.args,
    ));
    process
        .current_dir(&spec.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(spec.supervisor.is_none());
    if spec.clear_env {
        process.env_clear();
    }
    process.envs(&spec.env);
    #[cfg(unix)]
    process.process_group(0);
    // Adopt only descendants of our children. Reaping below always targets this session's group.
    #[cfg(target_os = "linux")]
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let child = crate::process::spawn_with_emfile_recovery(&mut process)?;
    // Construct ownership before spawning the task: cancelling an unpolled actor
    // must still notify the guardian rather than leave it alive under this daemon.
    let group = ProcessGroup(
        child.id().expect("spawned child PID") as i32,
        spec.supervisor.is_some(),
    );
    let process = SpawnedProcess {
        child,
        group,
        handshake: Instant::now() + spec.handshake_timeout,
    };
    let (commands, command_rx) = mpsc::channel(spec.queue_capacity);
    let (native, native_rx) = mpsc::channel(1);
    let (events_tx, events) = mpsc::channel(spec.queue_capacity);
    let (control, control_rx) = watch::channel(Control::default());
    let (started_tx, turn_started) = watch::channel(NativeAdmission::default());
    let task = tokio::spawn(run_actor(
        spec,
        codec,
        process,
        initial,
        (command_rx, native_rx),
        (events_tx, started_tx),
        control_rx,
    ));
    Ok(SessionHandle {
        events,
        commands,
        native,
        control,
        turn_started,
        task: Some(task),
    })
}

pub(crate) struct ProcessGroup(pub(crate) i32, pub(crate) bool);
impl ProcessGroup {
    pub(crate) fn signal(&self, signal: i32) {
        let signal = if self.1 && signal == libc::SIGKILL {
            libc::SIGTERM
        } else {
            signal
        };
        #[cfg(unix)]
        unsafe {
            libc::kill(-self.0, signal);
        }
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.signal(libc::SIGKILL);
    }
}
enum Input {
    Frame(Vec<u8>),
    Eof,
    Error(String),
}

async fn read_frames(
    mut stdout: tokio::process::ChildStdout,
    tx: mpsc::Sender<Input>,
    limit: usize,
) {
    let mut chunk = [0u8; 8192];
    let mut line = Vec::new();
    loop {
        match stdout.read(&mut chunk).await {
            Ok(0) => {
                let message = if line.is_empty() {
                    Input::Eof
                } else {
                    Input::Error("partial frame at EOF".into())
                };
                let _ = tx.send(message).await;
                return;
            }
            Ok(n) => {
                for segment in chunk[..n].split_inclusive(|b| *b == b'\n') {
                    let newline = segment.last() == Some(&b'\n');
                    let bytes = if newline {
                        &segment[..segment.len() - 1]
                    } else {
                        segment
                    };
                    if line.len().saturating_add(bytes.len()) > limit {
                        let _ = tx
                            .send(Input::Error("stdout frame exceeds limit".into()))
                            .await;
                        return;
                    }
                    line.extend_from_slice(bytes);
                    if newline {
                        if line.last() == Some(&b'\r') {
                            line.pop();
                        }
                        if !line.is_empty()
                            && tx
                                .send(Input::Frame(std::mem::take(&mut line)))
                                .await
                                .is_err()
                        {
                            return;
                        }
                    }
                }
            }
            Err(e) => {
                let _ = tx.send(Input::Error(format!("stdout: {e}"))).await;
                return;
            }
        }
    }
}

#[derive(Clone)]
enum TurnAdmission {
    Started(String),
    Rejected(String, crate::startup::StartupCategory),
}

#[derive(Default, Clone)]
struct NativeAdmission {
    turn: Option<TurnAdmission>,
    persistence: Option<ResumeHandle>,
    prompt: Option<(String, String)>,
}

struct Actions {
    question_steer: Option<oneshot::Sender<Result<()>>>,
    outbox: VecDeque<ProviderEvent>,
    startup_handles: Vec<ResumeHandle>,
    writes: VecDeque<Vec<u8>>,
    active: HashSet<String>,
    finished: VecDeque<String>,
    ready: bool,
    failure: Option<String>,
    close: bool,
    turn_started: watch::Sender<NativeAdmission>,
    native: Option<PendingNative>,
    history_task: Option<JoinHandle<(u64, PromptHistoryResult)>>,
}
impl Actions {
    fn emit(&mut self, event: ProviderEvent) {
        match &event {
            ProviderEvent::PersistenceUpdated(handle) => {
                self.turn_started
                    .send_modify(|state| state.persistence = Some(handle.clone()));
            }
            ProviderEvent::Ready => self.ready = true,
            ProviderEvent::TurnFinished { turn_id, .. } => {
                if self.finished.contains(turn_id) {
                    return;
                }
                self.finished.push_back(turn_id.clone());
                if self.finished.len() > 256 {
                    self.finished.pop_front();
                }
                self.active.remove(turn_id);
            }
            ProviderEvent::SessionFailed { message } => {
                if self.failure.is_some() {
                    return;
                }
                self.failure = Some(message.clone());
            }
            _ => {}
        }
        self.outbox.push_back(event);
    }
    fn apply(&mut self, actions: Vec<Action>, spec: &SessionSpec) -> Result<()> {
        let bound = spec.queue_capacity;
        let max_frame_bytes = spec.max_frame_bytes;
        // A codec cannot use one input frame to grow the bounded runtime without limit.
        if self
            .outbox
            .len()
            .saturating_add(self.startup_handles.len())
            .saturating_add(actions.len())
            > bound * 4 + 16
        {
            return Err(ProviderError::Backpressure("codec actions"));
        }
        for action in actions {
            match action {
                Action::ReadClaudePromptHistory {
                    request_id,
                    session_id,
                } => {
                    if spec.provider != ProviderKind::Claude
                        || self.history_task.is_some()
                        || !self.native.as_ref().is_some_and(|pending| {
                            pending.id == request_id
                                && matches!(pending.reply, NativeReply::PromptHistory(_))
                        })
                    {
                        return Err(ProviderError::Protocol(
                            "Unexpected Claude file effect".into(),
                        ));
                    }
                    let spec = spec.clone();
                    self.history_task = Some(tokio::spawn(async move {
                        (
                            request_id,
                            crate::claude_native::read_history(spec, session_id).await,
                        )
                    }));
                }
                Action::PromptHistoryComplete { request_id, result } => {
                    if self.native.as_ref().is_some_and(|pending| {
                        pending.id == request_id
                            && matches!(pending.reply, NativeReply::PromptHistory(_))
                    }) && let NativeReply::PromptHistory(reply) =
                        self.native.take().expect("matched history").reply
                    {
                        let _ = reply.send(result);
                    }
                }
                Action::RewindComplete { request_id, result } => {
                    if self.native.as_ref().is_some_and(|pending| {
                        pending.id == request_id && matches!(pending.reply, NativeReply::Rewind(_))
                    }) {
                        if let Ok(result) = &result {
                            self.turn_started.send_modify(|state| {
                                state.persistence = Some(result.persistence.clone())
                            });
                        }
                        if let NativeReply::Rewind(reply) =
                            self.native.take().expect("matched rewind").reply
                        {
                            let _ = reply.send(result);
                        }
                    }
                }
                Action::QuestionSteered { accepted } => {
                    if let Some(reply) = self.question_steer.take() {
                        let result = if accepted {
                            Ok(())
                        } else {
                            Err(ProviderError::Protocol("The active Codex turn did not accept the answer. Retry sending your answer.".into()))
                        };
                        let _ = reply.send(result);
                    }
                }
                Action::WriteJson(value) => {
                    let mut data = serde_json::to_vec(&value)
                        .map_err(|e| ProviderError::Protocol(e.to_string()))?;
                    if data.len() > max_frame_bytes {
                        return Err(ProviderError::Protocol("stdin frame exceeds limit".into()));
                    }
                    data.push(b'\n');
                    if self.writes.len() >= bound.saturating_add(1) {
                        return Err(ProviderError::Backpressure("stdin"));
                    }
                    self.writes.push_back(data);
                }
                Action::PromptSubmitted {
                    turn_id,
                    message_id,
                } => {
                    if !self.active.contains(&turn_id)
                        || message_id.is_empty()
                        || message_id.len() > 1024
                    {
                        return Err(ProviderError::Protocol(
                            "Invalid submitted prompt identity".into(),
                        ));
                    }
                    self.turn_started
                        .send_modify(|state| state.prompt = Some((turn_id, message_id)));
                }
                Action::TurnStarted { turn_id } => {
                    if !self.active.contains(&turn_id) {
                        return Err(ProviderError::Protocol(
                            "turn admission without an active command".into(),
                        ));
                    }
                    self.turn_started
                        .send_modify(|state| state.turn = Some(TurnAdmission::Started(turn_id)));
                }
                // Claude can identify its session in an earlier frame than
                // the initialize reply. Do not publish it on a failed open.
                Action::Emit(ProviderEvent::PersistenceUpdated(handle)) if !self.ready => {
                    if self.startup_handles.len() >= bound {
                        return Err(ProviderError::Backpressure("handshake persistence"));
                    }
                    self.startup_handles.push(handle);
                }
                Action::Emit(ProviderEvent::Ready) => {
                    if self.ready {
                        continue;
                    }
                    for handle in std::mem::take(&mut self.startup_handles) {
                        self.emit(ProviderEvent::PersistenceUpdated(handle));
                    }
                    self.emit(ProviderEvent::Ready);
                }
                Action::Emit(event) => {
                    // Only a codec response can reject admission. Synthetic failures
                    // emitted during process cleanup must keep their exit/timeout cause.
                    if let ProviderEvent::TurnFinished {
                        turn_id,
                        outcome: TurnOutcome::Failed { message },
                    } = &event
                        && self.active.contains(turn_id)
                    {
                        self.turn_started.send_if_modified(|state| {
                            if matches!(&state.turn, Some(TurnAdmission::Started(id)) if id == turn_id) {
                                return false;
                            }
                            state.turn = Some(TurnAdmission::Rejected(
                                turn_id.clone(),
                                crate::startup::StartupCategory::rejection(message),
                            ));
                            true
                        });
                    }
                    self.emit(event);
                }
                Action::Close => self.close = true,
            }
        }
        Ok(())
    }
}

// Keep the spawned child and its cancellation guard under one actor owner.
struct SpawnedProcess {
    child: tokio::process::Child,
    group: ProcessGroup,
    handshake: Instant,
}

async fn run_actor(
    spec: SessionSpec,
    mut codec: Box<dyn Codec>,
    process: SpawnedProcess,
    initial: Vec<Action>,
    input: (mpsc::Receiver<QueuedCommand>, mpsc::Receiver<NativeRequest>),
    output: (mpsc::Sender<ProviderEvent>, watch::Sender<NativeAdmission>),
    mut control: watch::Receiver<Control>,
) -> ExitReport {
    let (mut commands, mut native) = input;
    let (events, turn_started) = output;
    let SpawnedProcess {
        mut child,
        group,
        handshake,
    } = process;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stderr_bytes = Arc::new(AtomicU64::new(0));
    let bytes = stderr_bytes.clone();
    let stderr_tail = crate::startup::StderrCapture::default();
    let tail = stderr_tail.clone();
    let stderr_task = tokio::spawn(async move {
        let mut buf = [0u8; 8192];
        while let Ok(n) = stderr.read(&mut buf).await {
            if n == 0 {
                break;
            }
            bytes.fetch_add(n as u64, Ordering::Relaxed);
            tail.append(&buf[..n]);
        }
    });
    let (write_tx, mut write_rx) = mpsc::channel::<Vec<u8>>(spec.queue_capacity);
    let (io_tx, mut io_rx) = mpsc::channel::<String>(1);
    let mut writer = tokio::spawn(async move {
        while let Some(data) = write_rx.recv().await {
            if let Err(e) = stdin.write_all(&data).await {
                let _ = io_tx.send(format!("stdin: {e}")).await;
                return;
            }
        }
    });
    let (input_tx, mut input_rx) = mpsc::channel(spec.queue_capacity);
    let reader = tokio::spawn(read_frames(stdout, input_tx, spec.max_frame_bytes));
    let mut state = Actions {
        question_steer: None,
        outbox: VecDeque::new(),
        startup_handles: Vec::new(),
        writes: VecDeque::new(),
        active: HashSet::new(),
        finished: VecDeque::new(),
        ready: false,
        failure: None,
        close: false,
        turn_started,
        native: None,
        history_task: None,
    };
    let mut native_id = 0;
    let mut startup_failure = None;
    let mut error = None;
    let mut initial = Some(initial);
    let mut status: Option<ExitStatus> = None;
    let mut exit_deadline = None;
    let mut interrupt = 0;
    let mut interrupt_deadline = None;
    let mut turn_idle_deadline = None;
    while error.is_none() && !state.close {
        let native_pending = state.native.is_some();
        let native_deadline = state.native.as_ref().map(|p| p.deadline);
        let native_context = state
            .native
            .as_ref()
            .map(|p| p.reply.timeout_context())
            .unwrap_or("native control");
        // EOF is an observation on the pipe, not a property of an error
        // message. In particular, nonzero exits include their code in it.
        let mut stdout_eof = false;
        let mut actions: Result<Vec<Action>> = tokio::select! {
            biased;
            // Initial local readiness uses the same publication check as RPC replies.
            () = std::future::ready(()), if initial.is_some() => Ok(initial.take().expect("guarded start")),
            changed = control.changed() => {
                if changed.is_err() { break; }
                let signal = *control.borrow_and_update();
                if signal.close { state.close = true; codec.on_command(Command::Close) }
                else if signal.interrupt != interrupt {
                    interrupt = signal.interrupt;
                    if !state.active.is_empty() && interrupt_deadline.is_none() {
                        interrupt_deadline = Some(Instant::now() + spec.shutdown_timeout);
                    }
                    codec.on_command(Command::Interrupt)
                } else { Ok(vec![]) }
            }
            _ = async { if let Some(deadline) = interrupt_deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } }, if !state.active.is_empty() => {
                Err(ProviderError::Timeout("interrupt"))
            }
            _ = async { if let Some(deadline) = turn_idle_deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } }, if !state.active.is_empty() && state.outbox.is_empty() => {
                Err(ProviderError::Timeout("provider turn idle"))
            }
            _ = async { if let Some(deadline) = native_deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } } => {
                Err(ProviderError::Timeout(native_context))
            }
            _ = async { if let Some(pending) = &mut state.native { pending.reply.closed().await } else { std::future::pending::<()>().await } } => {
                Err(ProviderError::Protocol("Native control caller cancelled".into()))
            }
            history = async { state.history_task.as_mut().expect("guarded file effect").await }, if state.history_task.is_some() => {
                state.history_task = None;
                match history {
                    Ok((request_id, result)) => Ok(vec![Action::PromptHistoryComplete { request_id, result }]),
                    Err(_) => Err(ProviderError::Protocol("Claude file effect failed".into())),
                }
            }
            request = native.recv(), if !native.is_closed() || !native.is_empty() => {
                match request {
                    Some(request) => {
                        native_id += 1;
                        let (pending, command) = request.prepare(native_id, Instant::now() + spec.request_timeout);
                        if native_pending || !state.active.is_empty() || !state.ready {
                            pending.reply.reject(false);
                            Ok(vec![])
                        } else {
                            state.native = Some(pending);
                            codec.on_command(command)
                        }
                    }
                    None => Ok(vec![]),
                }
            }
            _ = tokio::time::sleep_until(handshake), if !state.ready => Err(ProviderError::Timeout("handshake")),
            _ = async { if let Some(deadline) = exit_deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } } => {
                Err(ProviderError::Timeout("process stdout drain"))
            }
            result = child.wait(), if status.is_none() => {
                match result { Ok(s) => { status = Some(s); group.signal(libc::SIGTERM); exit_deadline = Some(Instant::now() + spec.shutdown_timeout); Ok(vec![]) }, Err(e) => Err(e.into()) }
            }
            permit = write_tx.reserve(), if !state.writes.is_empty() => {
                match permit {
                    Ok(permit) => { permit.send(state.writes.pop_front().unwrap()); Ok(vec![]) }
                    Err(_) => Err(ProviderError::Closed),
                }
            }
            permit = events.reserve(), if !state.outbox.is_empty() => {
                match permit {
                    Ok(permit) => {
                        permit.send(state.outbox.pop_front().unwrap());
                        if state.outbox.is_empty() && !state.active.is_empty() {
                            turn_idle_deadline = Some(Instant::now() + spec.turn_idle_timeout);
                        }
                        Ok(vec![])
                    }
                    Err(_) => break,
                }
            }
            incoming = input_rx.recv(), if (native_pending || state.outbox.len() < spec.queue_capacity) && state.writes.len() < spec.queue_capacity => {
                match incoming {
                    Some(Input::Frame(frame)) => {
                        if !state.active.is_empty() {
                            turn_idle_deadline = Some(Instant::now() + spec.turn_idle_timeout);
                        }
                        codec.on_line(&frame)
                    }
                    Some(Input::Error(e)) => Err(ProviderError::Protocol(e)),
                    // Both protocols keep stdout open for the entire session. A successful
                    // exit code does not make an unsolicited EOF a clean session close.
                    Some(Input::Eof) | None => {
                        stdout_eof = true;
                        // EOF and wait readiness can arrive in either order. Observe
                        // the real exit before cleanup signals can replace its code.
                        if status.is_none()
                            && let Ok(Ok(exited)) = timeout(Duration::from_millis(200), child.wait()).await
                        {
                            status = Some(exited);
                        }
                        let message = match status.and_then(|s| s.code()).filter(|code| *code != 0) {
                            Some(code) => format!("provider process exited with code {code}"),
                            None => "provider stdout closed unexpectedly".into(),
                        };
                        Err(ProviderError::Protocol(message))
                    },
                }
            }
            command = commands.recv(), if !native_pending && state.outbox.len() < spec.queue_capacity && state.writes.len() < spec.queue_capacity => {
                match command {
                    Some(QueuedCommand { command: Command::Send { ref turn_id, .. }, .. }) if state.active.contains(turn_id) || state.finished.contains(turn_id) => Err(ProviderError::Protocol("duplicate turn ID".into())),
                    Some(QueuedCommand { command, reply: Some(reply) }) => {
                        if reply.is_closed() {
                            Ok(vec![])
                        } else if matches!(command, Command::SteerQuestion { .. }) {
                            if state.question_steer.is_some() {
                                let _ = reply.send(Err(ProviderError::Backpressure("question answer")));
                                Ok(vec![])
                            } else {
                                match codec.on_command(command) {
                                    Ok(batch) => {
                                        state.question_steer = Some(reply);
                                        Ok(batch)
                                    }
                                    Err(error) => { let _ = reply.send(Err(error)); Ok(vec![]) }
                                }
                            }
                        } else {
                            match codec.on_command(command) {
                                Ok(batch) => state.apply(batch, &spec).map(|()| {
                                    let _ = reply.send(Ok(()));
                                    vec![]
                                }),
                                Err(error) => {
                                    let _ = reply.send(Err(error));
                                    Ok(vec![])
                                }
                            }
                        }
                    }
                    Some(QueuedCommand { command, reply: None }) => {
                        if let Command::Send { turn_id, .. } = &command {
                            state.active.insert(turn_id.clone());
                            turn_idle_deadline = Some(Instant::now() + spec.turn_idle_timeout);
                        }
                        codec.on_command(command)
                    }
                    None => break,
                }
            }
            io_error = io_rx.recv() => {
                match io_error { Some(message) => Err(ProviderError::Protocol(message)), None => Ok(vec![]) }
            }
        };
        // Check before applying the entire Ready batch, including Codex's
        // persistence prefix. Applying it updates the watch as well as the FIFO.
        if !state.ready
            && let Ok(batch) = &actions
            && batch
                .iter()
                .any(|action| matches!(action, Action::Emit(ProviderEvent::Ready)))
        {
            use crate::startup::{HandshakeVerdict, handshake_verdict};
            match handshake_verdict(&mut child, &mut status, handshake, || {
                control.borrow().close || events.is_closed()
            }) {
                Ok(HandshakeVerdict::Publish) => {}
                // The pre-shutdown snapshot below preserves a known exit and
                // leaves an explicit close to the caller's original diagnosis.
                Ok(HandshakeVerdict::Exited | HandshakeVerdict::Cancelled) => break,
                Ok(HandshakeVerdict::TimedOut) => {
                    actions = Err(ProviderError::Timeout("handshake"))
                }
                Err(e) => actions = Err(e.into()),
            }
        }
        match actions.and_then(|actions| state.apply(actions, &spec)) {
            Ok(()) => {}
            Err(e) => {
                let stage = if state.ready {
                    crate::startup::StartupStage::FirstTurn
                } else {
                    crate::startup::StartupStage::Handshake
                };
                let mut failure = crate::startup::StartupFailure::codec(&e, stage);
                if stdout_eof
                    || (status.is_some()
                        && matches!(&e, ProviderError::Timeout("process stdout drain")))
                {
                    failure = crate::startup::StartupFailure::exited(
                        status.and_then(crate::startup::exit_status_code),
                        stage,
                    );
                }
                startup_failure = Some(failure);
                error = Some(e.to_string());
            }
        }
        if state.active.is_empty() {
            interrupt_deadline = None;
            turn_idle_deadline = None;
        }
    }
    // The handshake timer or the caller's close can win while a descendant
    // holds stdout open. Snapshot the leader before closing stdin or sending
    // cleanup signals; never replace a protocol failure with a cleanup exit.
    if !state.ready
        && startup_failure
            .as_ref()
            .is_none_or(|failure| failure.category == crate::startup::StartupCategory::Timeout)
    {
        status = status.or_else(|| child.try_wait().ok().flatten());
        if let Some(observed) = status {
            let failure = crate::startup::StartupFailure::exited(
                crate::startup::exit_status_code(observed),
                crate::startup::StartupStage::Handshake,
            );
            error = Some(failure.to_string());
            startup_failure = Some(failure);
        }
    }
    if let Some(task) = state.history_task.take() {
        task.abort();
        let _ = task.await;
    }
    commands.close();
    native.close();
    if let Some(pending) = state.native.take() {
        pending.reply.reject(true);
    }
    while let Ok(request) = native.try_recv() {
        request.prepare(0, Instant::now()).0.reply.reject(false);
    }
    drop(write_tx);
    if timeout(Duration::from_millis(150), &mut writer)
        .await
        .is_err()
    {
        writer.abort();
        let _ = writer.await;
    }
    // Always terminate the whole group, including descendants retaining stdout/stderr.
    group.signal(libc::SIGTERM);
    if status.is_none() {
        match timeout(
            spec.shutdown_timeout.min(Duration::from_millis(200)),
            child.wait(),
        )
        .await
        {
            Ok(Ok(s)) => status = Some(s),
            _ => {
                group.signal(libc::SIGKILL);
                if let Ok(Ok(s)) = timeout(spec.shutdown_timeout, child.wait()).await {
                    status = Some(s);
                }
            }
        }
    }
    group.signal(libc::SIGKILL);
    status = reap_group(&mut child, group.0, Duration::from_millis(350))
        .await
        .or(status);
    reader.abort();
    let _ = reader.await;
    let mut stderr_task = stderr_task;
    if timeout(Duration::from_millis(100), &mut stderr_task)
        .await
        .is_err()
    {
        stderr_task.abort();
        let _ = stderr_task.await;
    }
    let code = status.and_then(crate::startup::exit_status_code);
    // Preserve the originating protocol/deadline error over the expected kill signal.
    if let Some(message) = &error {
        state.emit(ProviderEvent::SessionFailed {
            message: message.clone(),
        });
    }
    match codec.on_exit(code) {
        Ok(actions) => {
            for action in actions {
                if let Action::Emit(event) = action {
                    state.emit(event);
                }
            }
        }
        Err(e) => {
            error.get_or_insert_with(|| e.to_string());
        }
    }
    if error.is_none() {
        error = state.failure.clone();
    }
    if error.is_none() && code.is_some_and(|code| code != 0) && !state.active.is_empty() {
        error = Some(format!("process exited with code {code:?}"));
    }
    if let Some(message) = &error {
        state.emit(ProviderEvent::SessionFailed {
            message: message.clone(),
        });
    }
    for turn_id in state.active.clone() {
        let outcome = match &error {
            Some(message) => TurnOutcome::Failed {
                message: message.clone(),
            },
            None => TurnOutcome::Interrupted,
        };
        state.emit(ProviderEvent::TurnFinished { turn_id, outcome });
    }
    // Process cleanup completes even when the consumer has stopped. Preserve bounded tail
    // events in a separate delivery task so close() never waits for the event receiver.
    let pending_count = codec.pending_count();
    if !state.outbox.is_empty() && !events.is_closed() {
        let delivery_budget = spec.shutdown_timeout;
        tokio::spawn(async move {
            let _ = timeout(delivery_budget, async move {
                for event in state.outbox {
                    if events.send(event).await.is_err() {
                        break;
                    }
                }
            })
            .await;
        });
    }
    startup_failure = if group.1 {
        stderr_tail.supervised_spawn_failure().or(startup_failure)
    } else {
        startup_failure
    };
    startup_failure = startup_failure.map(|failure| {
        if failure.stage == crate::startup::StartupStage::Spawn {
            failure
        } else {
            failure.with_evidence(code, stderr_tail.snapshot())
        }
    });
    let processes_reaped = status.is_some()
        && unsafe { libc::kill(-group.0, 0) } < 0
        && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
    ExitReport {
        processes_reaped,
        code,
        pending_count,
        stderr_bytes: stderr_bytes.load(Ordering::Relaxed),
        stderr: stderr_tail.snapshot(),
        error,
        startup_failure,
    }
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn late_leader_exit_survives_group_reaping_after_wait_timeout() {
    use std::os::unix::process::ExitStatusExt;

    let home = tempfile::tempdir().unwrap();
    let mut child = ProcessCommand::new("sleep")
        .arg("30")
        .env("HOME", home.path())
        .current_dir(home.path())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let pgid = child.id().unwrap() as i32;
    assert!(
        timeout(Duration::from_millis(10), child.wait())
            .await
            .is_err()
    );
    child.start_kill().unwrap();
    let status = reap_group(&mut child, pgid, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(status.signal(), Some(libc::SIGKILL));
    assert_eq!(
        child
            .try_wait()
            .expect("group sweep stole the leader's status"),
        Some(status)
    );
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn group_reaping_waits_for_a_late_adopted_descendant_after_short_grace() {
    // Mirror the daemon's subreaper and own just this temporary process group.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    let home = tempfile::tempdir().unwrap();
    let mut leader = ProcessCommand::new("sh")
        .args(["-c", "sleep 30 &"])
        .env("HOME", home.path())
        .current_dir(home.path())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let group = ProcessGroup(leader.id().unwrap() as i32, false);
    assert!(leader.wait().await.unwrap().success());
    // Make the adopted child waitable only after the fixture's 100ms grace.
    // Do not rely on a busy machine to delay kernel exit notification.
    let (_, ()) = tokio::join!(biased;
        reap_group(&mut leader, group.0, Duration::from_millis(100)),
        async {
            tokio::time::sleep(Duration::from_millis(175)).await;
            group.signal(libc::SIGKILL);
        }
    );
    let remaining = unsafe { libc::waitpid(-group.0, std::ptr::null_mut(), libc::WNOHANG) };
    let error = std::io::Error::last_os_error();
    if remaining == 0 {
        // A red run must still clean up the child it just killed.
        let _ = reap_group(&mut leader, group.0, Duration::from_secs(1)).await;
    }
    assert_eq!(remaining, -1, "sweep abandoned an adopted child");
    assert_eq!(error.raw_os_error(), Some(libc::ECHILD));
}

pub(crate) async fn reap_group(
    child: &mut tokio::process::Child,
    pgid: i32,
    budget: Duration,
) -> Option<ExitStatus> {
    // waitpid(-pgid) includes the leader. Collect its status via Tokio first,
    // including when the initial wait timed out. An earlier wait is cached.
    let leader = match timeout(budget, child.wait()).await {
        Ok(Ok(status)) => status,
        _ => child.try_wait().ok().flatten()?,
    };
    #[cfg(unix)]
    {
        // After escalation, adopted children can still be exiting. The TERM
        // grace is not a bound on when the kernel makes them waitable. Allow
        // a separate bounded sweep; ECHILD ends it immediately in steady state.
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            let mut status = 0;
            let result = unsafe { libc::waitpid(-pgid, &mut status, libc::WNOHANG) };
            if result > 0 {
                continue;
            }
            if Instant::now() >= deadline {
                break;
            }
            if result < 0 {
                if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
    Some(leader)
}

#[cfg(test)]
#[path = "runtime_action_tests.rs"]
mod boundary_tests;
