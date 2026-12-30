use std::{
    collections::BTreeMap,
    ffi::OsString,
    io,
    os::fd::{AsRawFd, OwnedFd},
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use tokio::{
    io::{Interest, unix::AsyncFd},
    sync::{broadcast, mpsc, oneshot, watch},
};

use crate::{OutputChunk, Replay, native, replay::ReplayBuffer};

const OUTPUT_CHUNK_BYTES: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TerminalSize {
    pub rows: u16,
    pub cols: u16,
}

impl Default for TerminalSize {
    fn default() -> Self {
        Self { rows: 24, cols: 80 }
    }
}

impl TerminalSize {
    fn validate(self) -> io::Result<()> {
        if self.rows == 0 || self.cols == 0 {
            return Err(invalid("terminal rows/cols must be nonzero"));
        }
        Ok(())
    }
}

/// All output/input queues are bounded per session. Defaults retain 256 KiB of
/// replay, at most 128 live chunks (16 KiB each), and 16 inputs (64 KiB each).
/// The environment inherits the host by default, with TERM supplied if absent.
#[derive(Clone, Debug)]
pub struct SessionOptions {
    pub command: PathBuf,
    pub args: Vec<OsString>,
    pub cwd: PathBuf,
    pub inherit_env: bool,
    pub env: BTreeMap<OsString, OsString>,
    pub size: TerminalSize,
    pub replay_capacity: usize,
    pub broadcast_capacity: usize,
    pub input_queue_capacity: usize,
    pub max_input_bytes: usize,
    pub shutdown_grace: Duration,
}

impl SessionOptions {
    pub fn new(cwd: impl Into<PathBuf>) -> Self {
        Self {
            command: PathBuf::from("/bin/sh"),
            args: vec![],
            cwd: cwd.into(),
            inherit_env: true,
            env: BTreeMap::new(),
            size: TerminalSize::default(),
            replay_capacity: 256 * 1024,
            broadcast_capacity: 128,
            input_queue_capacity: 16,
            max_input_bytes: 64 * 1024,
            shutdown_grace: Duration::from_millis(250),
        }
    }

    fn validate(&self) -> io::Result<()> {
        self.size.validate()?;
        if self.replay_capacity > 64 * 1024 * 1024 {
            return Err(invalid("replay capacity exceeds 64 MiB"));
        }
        if !(1..=65536).contains(&self.broadcast_capacity)
            || !(1..=65536).contains(&self.input_queue_capacity)
        {
            return Err(invalid("queue capacities must be between 1 and 65536"));
        }
        if !(1..=1024 * 1024).contains(&self.max_input_bytes) {
            return Err(invalid(
                "maximum input size must be between 1 byte and 1 MiB",
            ));
        }
        if self.shutdown_grace > Duration::from_secs(30) {
            return Err(invalid("shutdown grace must not exceed 30 seconds"));
        }
        Ok(())
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}
fn closed() -> io::Error {
    io::Error::new(
        io::ErrorKind::BrokenPipe,
        "terminal session is closing or closed",
    )
}

/// Published only after output is drained and the supervisor has reaped the
/// entire terminal process tree (and has itself been reaped by the daemon).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionExit {
    pub code: Option<i32>,
    pub signal: Option<i32>,
    /// Infrastructure/I/O failures, distinct from a nonzero shell exit code.
    pub error: Option<String>,
}

impl SessionExit {
    fn failed(error: impl ToString) -> Self {
        Self {
            code: None,
            signal: None,
            error: Some(error.to_string()),
        }
    }

    pub fn success(&self) -> bool {
        self.code == Some(0) && self.error.is_none()
    }
}

pub struct Subscription {
    pub replay: Replay,
    receiver: broadcast::Receiver<OutputChunk>,
}

impl Subscription {
    /// Chunks start exactly at `replay.end_offset`. After `Lagged`, offsets
    /// identify the missing bytes. `Closed` follows all remaining buffered chunks.
    pub async fn recv(&mut self) -> Result<OutputChunk, broadcast::error::RecvError> {
        self.receiver.recv().await
    }

    pub fn try_recv(&mut self) -> Result<OutputChunk, broadcast::error::TryRecvError> {
        self.receiver.try_recv()
    }
}

struct Output {
    replay: ReplayBuffer,
    sender: Option<broadcast::Sender<OutputChunk>>,
}

struct State {
    control: native::Control,
    stopping: watch::Sender<bool>,
    exit: watch::Sender<Option<SessionExit>>,
    output: Mutex<Output>,
}

impl State {
    fn request_close(&self) {
        self.control.lock().unwrap().take();
        self.stopping.send_replace(true);
    }

    fn publish(&self, data: &[u8]) {
        let mut output = self.output.lock().unwrap();
        let offset = output.replay.push(data);
        if let Some(sender) = &output.sender {
            // No receivers is normal. broadcast::send never waits for viewers.
            let _ = sender.send(OutputChunk {
                offset,
                data: Arc::from(data),
            });
        }
    }

    fn finish(&self, exit: SessionExit) {
        self.output.lock().unwrap().sender.take();
        self.exit.send_if_modified(|current| {
            if current.is_some() {
                false
            } else {
                *current = Some(exit);
                true
            }
        });
    }
}

struct Handle {
    state: Arc<State>,
    master: Weak<AsyncFd<OwnedFd>>,
    input: mpsc::Sender<Input>,
    pid: u32,
    max_input_bytes: usize,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.state.request_close();
    }
}

/// Cloneable handle. The last handle requests cleanup on drop. A subscription
/// alone does not keep a process alive. Use `close().await` for deterministic
/// cleanup; dropping a handle requests cleanup asynchronously.
#[derive(Clone)]
pub struct Session(Arc<Handle>);

impl Session {
    /// Startup survives cancellation so a cancelled caller cannot strand a child.
    /// If its result is abandoned, the resulting handle is dropped and cleaned up.
    pub async fn spawn(options: SessionOptions) -> io::Result<Self> {
        options.validate()?;
        tokio::spawn(Self::spawn_inner(options))
            .await
            .map_err(io::Error::other)?
    }

    async fn spawn_inner(options: SessionOptions) -> io::Result<Self> {
        let replay_capacity = options.replay_capacity;
        let broadcast_capacity = options.broadcast_capacity;
        let input_capacity = options.input_queue_capacity;
        let max_input_bytes = options.max_input_bytes;
        let spawned = tokio::task::spawn_blocking(move || native::spawn(&options))
            .await
            .map_err(io::Error::other)??;
        // SAFETY: these OwnedFds are exclusively owned by their AsyncFd until
        // deregistration/drop, and are never closed or replaced through raw fds.
        let master = Arc::new(unsafe { AsyncFd::register(spawned.master) }?);
        let pidfd = unsafe { AsyncFd::register_with_interest(spawned.pidfd, Interest::READABLE) }?;
        let (sender, _) = broadcast::channel(broadcast_capacity);
        let (input, receiver) = mpsc::channel(input_capacity);
        let (stopping, _) = watch::channel(false);
        let (exit, _) = watch::channel(None);
        let state = Arc::new(State {
            control: spawned.supervisor.control.clone(),
            stopping,
            exit,
            output: Mutex::new(Output {
                replay: ReplayBuffer::new(replay_capacity),
                sender: Some(sender),
            }),
        });
        let session = Self(Arc::new(Handle {
            state: state.clone(),
            master: Arc::downgrade(&master),
            input,
            pid: spawned.shell_pid,
            max_input_bytes,
        }));
        let guard = RunGuard {
            state: state.clone(),
            reaped: spawned.supervisor.completion.clone(),
            publication_handed_off: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
            let (read, (), mut exit) = tokio::join!(
                read_output(master.clone(), &state),
                write_input(master.clone(), &state, receiver),
                monitor(pidfd, spawned.status, spawned.supervisor, &state),
            );
            if let Err(error) = read
                && exit.error.is_none()
            {
                exit.error = Some(error.to_string());
            }
            drop(master);
            if guard.reaped.is_done() {
                state.finish(exit);
            } else {
                // A reactor/I/O failure may have sent the supervisor to its
                // fallback reaper. Preserve the same completion guarantee.
                let reaped = guard.reaped.clone();
                std::thread::spawn(move || {
                    reaped.wait();
                    state.finish(exit);
                });
                guard.publication_handed_off = true;
            }
        });
        Ok(session)
    }

    pub fn pid(&self) -> u32 {
        self.0.pid
    }

    pub fn is_closing(&self) -> bool {
        *self.0.state.stopping.borrow()
    }

    pub fn exit_status(&self) -> Option<SessionExit> {
        self.0.state.exit.borrow().clone()
    }

    /// Waits for space before copying input into the bounded queue, then waits
    /// until it has all been written to the kernel. Only this caller experiences
    /// input backpressure. Cancellation after enqueuing does not retract input.
    pub async fn write(&self, data: &[u8]) -> io::Result<()> {
        if data.len() > self.0.max_input_bytes {
            return Err(invalid("input exceeds maximum chunk size"));
        }
        if self.is_closing() {
            return Err(closed());
        }
        let permit = self.0.input.reserve().await.map_err(|_| closed())?;
        if self.is_closing() {
            return Err(closed());
        }
        let (ack, done) = oneshot::channel();
        permit.send(Input {
            data: data.to_vec(),
            ack,
        });
        done.await.map_err(|_| closed())?
    }

    pub fn resize(&self, size: TerminalSize) -> io::Result<()> {
        size.validate()?;
        if self.is_closing() {
            return Err(closed());
        }
        let master = self.0.master.upgrade().ok_or_else(closed)?;
        native::resize(master.as_raw_fd(), size)
    }

    /// The snapshot and receiver are created under one per-session lock, so the
    /// first live chunk follows the snapshot with no gap or duplicate.
    pub fn attach(&self) -> Subscription {
        let output = self.0.state.output.lock().unwrap();
        let receiver = if let Some(sender) = &output.sender {
            sender.subscribe()
        } else {
            let (sender, receiver) = broadcast::channel(1);
            drop(sender);
            receiver
        };
        Subscription {
            replay: output.replay.snapshot(None).unwrap(),
            receiver,
        }
    }

    pub fn replay(&self) -> Replay {
        self.0
            .state
            .output
            .lock()
            .unwrap()
            .replay
            .snapshot(None)
            .unwrap()
    }

    pub fn replay_from(&self, offset: u64) -> io::Result<Replay> {
        self.0
            .state
            .output
            .lock()
            .unwrap()
            .replay
            .snapshot(Some(offset))
    }

    pub fn request_close(&self) {
        self.0.state.request_close();
    }

    /// Idempotent. TERM is followed by KILL after the configured grace, and all
    /// adopted descendants are reaped before this completes. Output stays usable.
    pub async fn close(&self) -> SessionExit {
        self.request_close();
        self.wait().await
    }

    pub async fn wait(&self) -> SessionExit {
        let mut receiver = self.0.state.exit.subscribe();
        loop {
            if let Some(exit) = receiver.borrow_and_update().clone() {
                return exit;
            }
            if receiver.changed().await.is_err() {
                return SessionExit::failed("terminal task stopped");
            }
        }
    }
}

struct Input {
    data: Vec<u8>,
    ack: oneshot::Sender<io::Result<()>>,
}

struct RunGuard {
    state: Arc<State>,
    reaped: Arc<native::Reaped>,
    publication_handed_off: bool,
}
impl Drop for RunGuard {
    fn drop(&mut self) {
        self.state.request_close();
        if self.publication_handed_off || self.state.exit.borrow().is_some() {
            return;
        }
        let state = self.state.clone();
        let reaped = self.reaped.clone();
        let finish = move || {
            reaped.wait();
            state.finish(SessionExit::failed("terminal task cancelled"));
        };
        if self.reaped.is_done() {
            finish();
        } else {
            // The runtime may already be gone. A fallback thread publishes the
            // failure only after Supervisor's fallback has reaped the whole tree.
            std::thread::spawn(finish);
        }
    }
}

async fn read_output(master: Arc<AsyncFd<OwnedFd>>, state: &State) -> io::Result<()> {
    let mut buffer = [0u8; OUTPUT_CHUNK_BYTES];
    let mut chunks = 0;
    loop {
        let mut ready = master.readable().await?;
        let result = ready.try_io(|fd| {
            // SAFETY: buffer is writable and the master fd is live and nonblocking.
            let count =
                unsafe { libc::read(fd.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
            if count < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(count as usize)
            }
        });
        match result {
            Ok(Ok(0)) => return Ok(()),
            Ok(Ok(count)) => {
                state.publish(&buffer[..count]);
                chunks += 1;
                if chunks % 16 == 0 {
                    tokio::task::yield_now().await;
                }
            }
            // Linux PTY masters return EIO when the last slave closes.
            Ok(Err(error)) if error.raw_os_error() == Some(libc::EIO) => return Ok(()),
            Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
            Ok(Err(error)) => {
                state.request_close();
                return Err(error);
            }
            Err(_) => continue,
        }
    }
}

async fn write_input(
    master: Arc<AsyncFd<OwnedFd>>,
    state: &State,
    mut input: mpsc::Receiver<Input>,
) {
    let mut stopping = state.stopping.subscribe();
    loop {
        if *stopping.borrow() {
            return;
        }
        let message = tokio::select! {
            biased;
            _ = stopping.changed() => return,
            message = input.recv() => match message { Some(message) => message, None => return },
        };
        let result = write_all(&master, &mut stopping, &message.data).await;
        let failed = result.is_err();
        let _ = message.ack.send(result);
        if failed {
            state.request_close();
            return;
        }
    }
}

async fn write_all(
    master: &AsyncFd<OwnedFd>,
    stopping: &mut watch::Receiver<bool>,
    data: &[u8],
) -> io::Result<()> {
    let mut remaining = data;
    while !remaining.is_empty() {
        if *stopping.borrow() {
            return Err(closed());
        }
        let mut ready = tokio::select! {
            biased;
            _ = stopping.changed() => return Err(closed()),
            ready = master.writable() => ready?,
        };
        let result = ready.try_io(|fd| {
            // SAFETY: remaining is readable and master is a live nonblocking fd.
            let count =
                unsafe { libc::write(fd.as_raw_fd(), remaining.as_ptr().cast(), remaining.len()) };
            if count < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(count as usize)
            }
        });
        match result {
            Ok(Ok(0)) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "zero-byte PTY write",
                ));
            }
            Ok(Ok(count)) => remaining = &remaining[count..],
            Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
            Ok(Err(error)) => return Err(error),
            Err(_) => continue,
        }
    }
    Ok(())
}

async fn monitor(
    pidfd: AsyncFd<OwnedFd>,
    status: OwnedFd,
    mut supervisor: native::Supervisor,
    state: &State,
) -> SessionExit {
    let result = async {
        let _ready = pidfd.readable().await?;
        supervisor.reap()?;
        let mut packet = [0i32; 2];
        native::read_packet(status.as_raw_fd(), &mut packet)?;
        let raw = packet[0];
        Ok::<_, io::Error>(SessionExit {
            code: libc::WIFEXITED(raw).then(|| libc::WEXITSTATUS(raw)),
            signal: libc::WIFSIGNALED(raw).then(|| libc::WTERMSIG(raw)),
            error: (packet[1] != 0).then(|| io::Error::from_raw_os_error(packet[1]).to_string()),
        })
    }
    .await;
    state.request_close();
    result.unwrap_or_else(SessionExit::failed)
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
