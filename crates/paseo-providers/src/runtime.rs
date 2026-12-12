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
    pub code: Option<i32>,
    pub pending_count: usize,
    pub stderr_bytes: u64,
    pub error: Option<String>,
}
#[derive(Debug, Clone, Copy, Default)]
struct Control {
    interrupt: u64,
    close: bool,
}
struct RewindRequest {
    message_id: String,
    reply: oneshot::Sender<std::result::Result<RewindResult, RewindFailure>>,
}
struct PendingRewind {
    id: u64,
    deadline: Instant,
    reply: oneshot::Sender<std::result::Result<RewindResult, RewindFailure>>,
}
pub struct SessionHandle {
    pub events: mpsc::Receiver<ProviderEvent>,
    commands: mpsc::Sender<Command>,
    rewinds: mpsc::Sender<RewindRequest>,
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
        self.rewinds
            .try_send(RewindRequest { message_id, reply })
            .map_err(|_| RewindFailure::NotApplied)?;
        result.await.unwrap_or(Err(RewindFailure::Unknown))
    }
    pub async fn send(&self, command: Command) -> Result<()> {
        match command {
            Command::RewindConversation { .. } => Err(ProviderError::Protocol(
                "Use the typed native rewind control".into(),
            )),
            Command::Interrupt => self.interrupt(),
            Command::Close => {
                self.control.send_modify(|v| v.close = true);
                Ok(())
            }
            command => self
                .commands
                .send(command)
                .await
                .map_err(|_| ProviderError::Closed),
        }
    }
    /// Wait for the native protocol's admission, preserving the bounded event FIFO.
    /// The owning caller supplies its deadline and closes the process on failure.
    pub async fn wait_turn_started(&self, turn_id: &str) -> Result<()> {
        let mut started = self.turn_started.clone();
        loop {
            if started.borrow_and_update().turn_id.as_deref() == Some(turn_id) {
                return Ok(());
            }
            started.changed().await.map_err(|_| ProviderError::Closed)?;
        }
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
    pub async fn close(&mut self) -> Result<ExitReport> {
        self.control.send_modify(|v| v.close = true);
        let task = self.task.take().ok_or(ProviderError::Closed)?;
        task.await
            .map_err(|e| ProviderError::Protocol(format!("actor join: {e}")))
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
    let child = process.spawn()?;
    // Construct ownership before spawning the task: cancelling an unpolled actor
    // must still notify the guardian rather than leave it alive under this daemon.
    let group = ProcessGroup(
        child.id().expect("spawned child PID") as i32,
        spec.supervisor.is_some(),
    );
    let process = SpawnedProcess { child, group };
    let (commands, command_rx) = mpsc::channel(spec.queue_capacity);
    let (rewinds, rewind_rx) = mpsc::channel(1);
    let (events_tx, events) = mpsc::channel(spec.queue_capacity);
    let (control, control_rx) = watch::channel(Control::default());
    let (started_tx, turn_started) = watch::channel(NativeAdmission::default());
    let task = tokio::spawn(run_actor(
        spec,
        codec,
        process,
        initial,
        (command_rx, rewind_rx),
        (events_tx, started_tx),
        control_rx,
    ));
    Ok(SessionHandle {
        events,
        commands,
        rewinds,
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

#[derive(Default, Clone)]
struct NativeAdmission {
    turn_id: Option<String>,
    persistence: Option<ResumeHandle>,
}

struct Actions {
    outbox: VecDeque<ProviderEvent>,
    writes: VecDeque<Vec<u8>>,
    active: HashSet<String>,
    finished: VecDeque<String>,
    ready: bool,
    failure: Option<String>,
    close: bool,
    turn_started: watch::Sender<NativeAdmission>,
    rewind: Option<PendingRewind>,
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
    fn apply(&mut self, actions: Vec<Action>, bound: usize, max_frame_bytes: usize) -> Result<()> {
        // A codec cannot use one input frame to grow the bounded runtime without limit.
        if self.outbox.len().saturating_add(actions.len()) > bound * 4 + 16 {
            return Err(ProviderError::Backpressure("codec actions"));
        }
        for action in actions {
            match action {
                Action::RewindComplete { request_id, result } => {
                    if self
                        .rewind
                        .as_ref()
                        .is_some_and(|pending| pending.id == request_id)
                    {
                        if let Ok(result) = &result {
                            self.turn_started.send_modify(|state| {
                                state.persistence = Some(result.persistence.clone())
                            });
                        }
                        let _ = self
                            .rewind
                            .take()
                            .expect("matched rewind")
                            .reply
                            .send(result);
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
                Action::TurnStarted { turn_id } => {
                    if !self.active.contains(&turn_id) {
                        return Err(ProviderError::Protocol(
                            "turn admission without an active command".into(),
                        ));
                    }
                    self.turn_started
                        .send_modify(|state| state.turn_id = Some(turn_id));
                }
                Action::Emit(event) => self.emit(event),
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
}

async fn run_actor(
    spec: SessionSpec,
    mut codec: Box<dyn Codec>,
    process: SpawnedProcess,
    initial: Vec<Action>,
    input: (mpsc::Receiver<Command>, mpsc::Receiver<RewindRequest>),
    output: (mpsc::Sender<ProviderEvent>, watch::Sender<NativeAdmission>),
    mut control: watch::Receiver<Control>,
) -> ExitReport {
    let (mut commands, mut rewinds) = input;
    let (events, turn_started) = output;
    let SpawnedProcess { mut child, group } = process;
    let mut stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let stderr_bytes = Arc::new(AtomicU64::new(0));
    let bytes = stderr_bytes.clone();
    let stderr_task = tokio::spawn(async move {
        let mut buf = [0u8; 8192];
        while let Ok(n) = stderr.read(&mut buf).await {
            if n == 0 {
                break;
            }
            bytes.fetch_add(n as u64, Ordering::Relaxed);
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
        outbox: VecDeque::new(),
        writes: VecDeque::new(),
        active: HashSet::new(),
        finished: VecDeque::new(),
        ready: false,
        failure: None,
        close: false,
        turn_started,
        rewind: None,
    };
    let mut rewind_id = 0;
    let mut error = state
        .apply(initial, spec.queue_capacity, spec.max_frame_bytes)
        .err()
        .map(|e| e.to_string());
    let handshake = Instant::now() + spec.handshake_timeout;
    let mut status: Option<ExitStatus> = None;
    let mut exit_deadline = None;
    let mut interrupt = 0;
    let mut interrupt_deadline = None;
    while error.is_none() && !state.close {
        let native_pending = state.rewind.is_some();
        let native_deadline = state.rewind.as_ref().map(|p| p.deadline);
        let actions: Result<Vec<Action>> = tokio::select! {
            biased;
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
            _ = async { if let Some(deadline) = native_deadline { tokio::time::sleep_until(deadline).await } else { std::future::pending::<()>().await } } => {
                Err(ProviderError::Timeout("native rewind"))
            }
            _ = async { if let Some(pending) = &mut state.rewind { pending.reply.closed().await } else { std::future::pending::<()>().await } } => {
                Err(ProviderError::Protocol("Native rewind caller cancelled".into()))
            }
            request = rewinds.recv(), if !rewinds.is_closed() || !rewinds.is_empty() => {
                match request {
                    Some(request) if native_pending || !state.active.is_empty() || !state.ready => {
                        let _ = request.reply.send(Err(RewindFailure::NotApplied));
                        Ok(vec![])
                    }
                    Some(request) => {
                        rewind_id += 1;
                        state.rewind = Some(PendingRewind { id: rewind_id, deadline: Instant::now() + spec.request_timeout, reply: request.reply });
                        codec.on_command(Command::RewindConversation { request_id: rewind_id, message_id: request.message_id })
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
                match permit { Ok(permit) => { permit.send(state.outbox.pop_front().unwrap()); Ok(vec![]) }, Err(_) => break }
            }
            incoming = input_rx.recv(), if (native_pending || state.outbox.len() < spec.queue_capacity) && state.writes.len() < spec.queue_capacity => {
                match incoming {
                    Some(Input::Frame(frame)) => codec.on_line(&frame),
                    Some(Input::Error(e)) => Err(ProviderError::Protocol(e)),
                    // Both protocols keep stdout open for the entire session. A successful
                    // exit code does not make an unsolicited EOF a clean session close.
                    Some(Input::Eof) | None => Err(ProviderError::Protocol("provider stdout closed unexpectedly".into())),
                }
            }
            command = commands.recv(), if !native_pending && state.outbox.len() < spec.queue_capacity && state.writes.len() < spec.queue_capacity => {
                match command {
                    Some(Command::Send { ref turn_id, .. }) if state.active.contains(turn_id) || state.finished.contains(turn_id) => Err(ProviderError::Protocol("duplicate turn ID".into())),
                    Some(command) => {
                        if let Command::Send { turn_id, .. } = &command { state.active.insert(turn_id.clone()); }
                        codec.on_command(command)
                    }
                    None => break,
                }
            }
            io_error = io_rx.recv() => {
                match io_error { Some(message) => Err(ProviderError::Protocol(message)), None => Ok(vec![]) }
            }
        };
        match actions
            .and_then(|actions| state.apply(actions, spec.queue_capacity, spec.max_frame_bytes))
        {
            Ok(()) => {}
            Err(e) => error = Some(e.to_string()),
        }
        if state.active.is_empty() {
            interrupt_deadline = None;
        }
    }
    commands.close();
    rewinds.close();
    if let Some(pending) = state.rewind.take() {
        let _ = pending.reply.send(Err(RewindFailure::Unknown));
    }
    while let Ok(request) = rewinds.try_recv() {
        let _ = request.reply.send(Err(RewindFailure::NotApplied));
    }
    drop(write_tx);
    if timeout(Duration::from_millis(150), &mut writer)
        .await
        .is_err()
    {
        writer.abort();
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
    reap_group(
        group.0,
        spec.shutdown_timeout.min(Duration::from_millis(200)),
    )
    .await;
    reader.abort();
    let mut stderr_task = stderr_task;
    if timeout(Duration::from_millis(100), &mut stderr_task)
        .await
        .is_err()
    {
        stderr_task.abort();
    }
    let code = status.and_then(|s| s.code());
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
    if !state.outbox.is_empty() {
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
    ExitReport {
        code,
        pending_count,
        stderr_bytes: stderr_bytes.load(Ordering::Relaxed),
        error,
    }
}

pub(crate) async fn reap_group(pgid: i32, budget: Duration) {
    #[cfg(unix)]
    {
        let deadline = Instant::now() + budget;
        loop {
            let mut status = 0;
            let result = unsafe { libc::waitpid(-pgid, &mut status, libc::WNOHANG) };
            if result > 0 {
                continue;
            }
            if result < 0 || Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}
