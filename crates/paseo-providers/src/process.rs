//! Bounded, cancellation-safe JSONL and Unix process-group ownership.
use std::{
    os::unix::process::CommandExt,
    process::{ExitStatus, Stdio},
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};

use crate::{PiLaunch, ProviderError, ProviderLimits};

// EMFILE applies to the whole daemon, not to a particular provider. The
// healthy path is a single atomic load; never hold a lock across fork/exec.
static RETRY_AT_MS: AtomicU64 = AtomicU64::new(0);
const PROBING: u64 = u64::MAX;
const BACKOFF_MS: u64 = 1_000;

fn elapsed_ms() -> u64 {
    static EPOCH: OnceLock<StdInstant> = OnceLock::new();
    EPOCH.get_or_init(StdInstant::now).elapsed().as_millis() as u64
}

pub(crate) fn spawn_with_emfile_recovery(command: &mut Command) -> std::io::Result<Child> {
    let deadline = RETRY_AT_MS.load(Ordering::Acquire);
    if deadline != 0
        && (elapsed_ms() < deadline
            || RETRY_AT_MS
                .compare_exchange(deadline, PROBING, Ordering::AcqRel, Ordering::Acquire)
                .is_err())
    {
        return Err(std::io::Error::from_raw_os_error(libc::EMFILE));
    }
    // Never replay the caller's launch. Only one subsequent request may probe
    // after cooldown, and a late failure of an in-flight spawn wins over reset.
    let result = command.spawn();
    if result
        .as_ref()
        .err()
        .is_some_and(|e| e.raw_os_error() == Some(libc::EMFILE))
    {
        RETRY_AT_MS.store(elapsed_ms() + BACKOFF_MS, Ordering::Release);
    } else if deadline != 0 {
        let _ = RETRY_AT_MS.compare_exchange(PROBING, 0, Ordering::AcqRel, Ordering::Acquire);
    }
    result
}

struct ProcessGroup {
    pgid: Option<i32>,
    supervised: bool,
}

impl ProcessGroup {
    fn signal(&self, signal: i32) {
        if let Some(pgid) = self.pgid {
            // A guardian owns escaped descendants. Send TERM and let its own
            // bounded shutdown path escalate and reap them.
            let signal = if self.supervised && signal == libc::SIGKILL {
                libc::SIGTERM
            } else {
                signal
            };
            // SAFETY: positive child PID was assigned its own process group at spawn.
            // A negative PID targets only that group; ESRCH after an exit is harmless.
            unsafe {
                libc::kill(-pgid, signal);
            }
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.signal(libc::SIGKILL);
    }
}

struct JsonLines {
    reader: BufReader<ChildStdout>,
    partial: Vec<u8>,
    max_bytes: usize,
}

impl JsonLines {
    async fn next(&mut self) -> Result<Option<Value>, ProviderError> {
        loop {
            // partial lives on self, so selecting another branch never loses split frames.
            let data = self.reader.fill_buf().await?;
            let eof = data.is_empty();
            let newline = data.iter().position(|b| *b == b'\n');
            let n = newline.map_or(data.len(), |i| i + 1);
            if self.partial.len().saturating_add(n) > self.max_bytes {
                return Err(ProviderError::FrameTooLarge);
            }
            self.partial.extend_from_slice(&data[..n]);
            self.reader.consume(n);
            if newline.is_some() || eof {
                let bytes = std::mem::take(&mut self.partial);
                if bytes.iter().all(u8::is_ascii_whitespace) {
                    if eof {
                        return Ok(None);
                    }
                    continue;
                }
                // Do not include raw data in parse errors: a frame can contain credentials.
                return serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|_| ProviderError::InvalidFrame);
            }
        }
    }
}

pub(crate) struct PiProcess {
    child: Child,
    stdin: ChildStdin,
    stdout: JsonLines,
    group: ProcessGroup,
    stderr_drain: JoinHandle<()>,
    stderr: crate::startup::StderrCapture,
    exit: Option<ExitStatus>,
}

impl PiProcess {
    pub fn spawn(launch: &PiLaunch, limits: &ProviderLimits) -> Result<Self, ProviderError> {
        let mut command = Command::from(crate::supervisor::command(
            launch.supervisor.as_ref(),
            &launch.executable,
            &launch.args,
        ));
        command
            .current_dir(&launch.cwd)
            .envs(&launch.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(launch.supervisor.is_none());
        command.as_std_mut().process_group(0);
        let mut child = spawn_with_emfile_recovery(&mut command).map_err(|error| {
            ProviderError::Startup(Box::new(crate::startup::StartupFailure::spawn(&error)))
        })?;
        let group = ProcessGroup {
            pgid: child.id().map(|id| id as i32),
            supervised: launch.supervisor.is_some(),
        };
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = JsonLines {
            reader: BufReader::new(child.stdout.take().expect("piped stdout")),
            partial: vec![],
            max_bytes: limits.max_frame_bytes,
        };
        let (stderr, stderr_drain) =
            crate::startup::StderrCapture::drain(child.stderr.take().expect("piped stderr"));
        Ok(Self {
            child,
            stdin,
            stdout,
            group,
            stderr_drain,
            stderr,
            exit: None,
        })
    }

    pub fn pid(&self) -> Result<u32, ProviderError> {
        self.child
            .id()
            .ok_or_else(|| ProviderError::EarlyExit(self.exit_code()))
    }

    pub async fn send(&mut self, frame: &Value) -> Result<(), ProviderError> {
        let mut data = serde_json::to_vec(frame).map_err(|_| ProviderError::InvalidFrame)?;
        data.push(b'\n');
        if let Err(error) = self.stdin.write_all(&data).await {
            // An immediate exit can close the reader before our first write.
            // A live peer may also close stdin, so only prefer an observed exit.
            if error.kind() == std::io::ErrorKind::BrokenPipe
                && let Some(exit) = self.observed_exit()
            {
                return Err(exit);
            }
            return Err(error.into());
        }
        self.stdin.flush().await?;
        Ok(())
    }

    pub async fn next(&mut self) -> Result<Option<Value>, ProviderError> {
        if self.exit.is_none() {
            tokio::select! {
                biased;
                frame = self.stdout.next() => {
                    let frame = frame?;
                    if frame.is_none() {
                        // EOF can precede wait readiness by a scheduler tick. Preserve the
                        // real failure code rather than terminating an already exiting child.
                        if let Ok(Ok(status)) = timeout(Duration::from_millis(200), self.child.wait()).await {
                            self.exit = Some(status);
                        }
                    }
                    return Ok(frame);
                },
                status = self.child.wait() => { self.exit = Some(status?); }
            }
            // A descendant may retain stdout after the leader exits. Reclaim it before draining.
            self.group.signal(libc::SIGTERM);
        }
        timeout(Duration::from_millis(200), self.stdout.next())
            .await
            .unwrap_or(Ok(None))
    }

    pub fn startup_failure(
        &self,
        error: &ProviderError,
        stage: crate::startup::StartupStage,
    ) -> crate::startup::StartupFailure {
        if self.group.supervised
            && let Some(failure) = self.stderr.supervised_spawn_failure()
        {
            return failure;
        }
        crate::startup::StartupFailure::pi(error, stage)
            .with_evidence(self.exit_code(), self.stderr.snapshot())
    }

    pub fn exit_code(&self) -> Option<i32> {
        self.exit.and_then(crate::startup::exit_status_code)
    }

    pub async fn request(
        &mut self,
        id: &str,
        kind: &str,
        deadline: Duration,
    ) -> Result<Value, ProviderError> {
        self.request_until(id, kind, Instant::now() + deadline)
            .await
    }

    /// One-shot requests may legitimately consume a final response from an
    /// exited peer. Persistent opens, however, must still have a live owner.
    pub fn check_open(
        &mut self,
        deadline: Instant,
        cancelled: impl FnOnce() -> bool,
    ) -> Result<(), ProviderError> {
        use crate::startup::{HandshakeVerdict, handshake_verdict};
        match handshake_verdict(&mut self.child, &mut self.exit, deadline, cancelled)? {
            HandshakeVerdict::Publish => Ok(()),
            HandshakeVerdict::Exited => Err(ProviderError::EarlyExit(self.exit_code())),
            HandshakeVerdict::Cancelled => Err(ProviderError::TaskStopped),
            HandshakeVerdict::TimedOut => Err(ProviderError::Timeout),
        }
    }

    pub async fn request_until(
        &mut self,
        id: &str,
        kind: &str,
        deadline: Instant,
    ) -> Result<Value, ProviderError> {
        timeout_at(deadline, async {
            self.send(&serde_json::json!({"id":id, "type":kind}))
                .await?;
            while let Some(frame) = self.next().await? {
                if frame["type"] != "response" || frame["id"] != id {
                    continue;
                }
                if frame["success"] != true {
                    return Err(ProviderError::Rpc(
                        frame["error"]
                            .as_str()
                            .unwrap_or("Pi command rejected")
                            .into(),
                    ));
                }
                return Ok(frame.get("data").cloned().unwrap_or(Value::Null));
            }
            Err(ProviderError::EarlyExit(self.exit_code()))
        })
        .await
        .map_err(|_| self.before_shutdown(ProviderError::Timeout))?
    }

    fn observed_exit(&mut self) -> Option<ProviderError> {
        self.exit = self.exit.or_else(|| self.child.try_wait().ok().flatten());
        self.exit
            .map(|_| ProviderError::EarlyExit(self.exit_code()))
    }

    pub fn before_shutdown(&mut self, error: ProviderError) -> ProviderError {
        // A deadline can interrupt next() while draining an inherited pipe,
        // or win the race with child.wait(). Never wait beyond the deadline.
        if matches!(error, ProviderError::Timeout | ProviderError::TaskStopped)
            && let Some(exit) = self.observed_exit()
        {
            return exit;
        }
        error
    }

    pub async fn shutdown(&mut self, abort: bool, grace: Duration) -> Option<i32> {
        let grace = if self.group.supervised {
            grace.max(Duration::from_millis(350))
        } else {
            grace
        };
        if abort && self.exit.is_none() {
            let _ = timeout(
                grace,
                self.send(&serde_json::json!({"id":"cancel", "type":"abort"})),
            )
            .await;
            // Event forwarding has stopped. A peer may need to flush an in-flight
            // write before it can finish aborting. Discard bytes without parsing
            // frames, and never wait for EOF from a descendant holding the pipe.
            let wait_for_exit = async {
                let mut sink = tokio::io::sink();
                let wait = self.child.wait();
                tokio::pin!(wait);
                tokio::select! {
                    biased;
                    status = &mut wait => status,
                    _ = tokio::io::copy_buf(&mut self.stdout.reader, &mut sink) => wait.await,
                }
            };
            if let Ok(Ok(status)) = timeout(grace, wait_for_exit).await {
                self.exit = Some(status);
            }
        }
        self.group.signal(libc::SIGTERM);
        if self.exit.is_none()
            && let Ok(Ok(status)) = timeout(grace, self.child.wait()).await
        {
            self.exit = Some(status);
        }
        // Kill descendants even if the leader exited gracefully or closed its pipes early.
        self.group.signal(libc::SIGKILL);
        if self.exit.is_none()
            && let Ok(Ok(status)) = timeout(grace, self.child.wait()).await
        {
            self.exit = Some(status);
        }
        if let Some(pgid) = self.group.pgid {
            self.exit = crate::runtime::reap_group(
                &mut self.child,
                pgid,
                grace.max(Duration::from_millis(350)),
            )
            .await
            .or(self.exit);
        }
        if self.exit.is_some() {
            self.group.pgid = None;
        }
        // Give buffered stderr a bounded opportunity to reach the evidence tail.
        if timeout(Duration::from_millis(100), &mut self.stderr_drain)
            .await
            .is_err()
        {
            self.stderr_drain.abort();
        }
        self.exit.and_then(crate::startup::exit_status_code)
    }
}

impl Drop for PiProcess {
    fn drop(&mut self) {
        // Signal before Child's destructor can reap/release the leader PID.
        self.group.signal(libc::SIGKILL);
        self.group.pgid = None;
        self.stderr_drain.abort();
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../../tests/fixtures/provider_nofile.rs"]
mod nofile;

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::BufReader, process::Command, time::timeout};

    // Lower NOFILE only in a fresh test process: lib tests run concurrently and
    // must never change the parent test runner's resource limit.
    #[cfg(target_os = "linux")]
    #[test]
    fn low_nofile_provider_lifecycles_recover_without_fd_growth() {
        if nofile::reexec(
            "process::tests::low_nofile_provider_lifecycles_recover_without_fd_growth",
        )
        .is_some()
        {
            return;
        }
        let _low = nofile::Limit::lower(96);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let home = tempfile::tempdir().unwrap();
                let limits = ProviderLimits::default();
                let launch = |script: &str| PiLaunch {
                    executable: "/bin/sh".into(),
                    args: vec!["-c".into(), script.into()],
                    cwd: home.path().into(),
                    env: Default::default(),
                    supervisor: None,
                };
                let count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
                // Warm Tokio's child signal machinery before measuring.
                let mut warm = PiProcess::spawn(&launch("exit 0"), &limits).unwrap();
                warm.shutdown(false, Duration::from_millis(20)).await;
                drop(warm);
                let baseline = count();
                for _ in 0..32 {
                    let mut processes = Vec::new();
                    for _ in 0..8 {
                        processes.push(PiProcess::spawn(&launch("exit 0"), &limits).unwrap());
                    }
                    for mut process in processes {
                        process.shutdown(false, Duration::from_millis(20)).await;
                    }
                    let missing = PiLaunch {
                        executable: home.path().join("missing"),
                        ..launch("")
                    };
                    assert!(PiProcess::spawn(&missing, &limits).is_err());
                    let mut stalled = PiProcess::spawn(&launch("exec sleep 10"), &limits).unwrap();
                    assert!(matches!(
                        stalled
                            .request("state", "get_state", Duration::from_millis(2))
                            .await,
                        Err(ProviderError::Timeout)
                    ));
                    stalled.shutdown(false, Duration::from_millis(20)).await;
                    drop(stalled);
                    tokio::task::yield_now().await;
                    assert_eq!(
                        count(),
                        baseline,
                        "provider pipes accumulated after cleanup"
                    );
                }
                let mut held = Vec::new();
                loop {
                    match std::fs::File::open("/dev/null") {
                        Ok(file) => held.push(file),
                        Err(error) => {
                            assert_eq!(error.raw_os_error(), Some(libc::EMFILE));
                            break;
                        }
                    }
                }
                for _ in 0..3 {
                    let error = match PiProcess::spawn(&launch("exit 0"), &limits) {
                        Ok(_) => panic!("spawn succeeded with exhausted descriptors"),
                        Err(error) => error,
                    };
                    let ProviderError::Startup(failure) = error else {
                        panic!("{error:?}")
                    };
                    assert_eq!(
                        failure.category,
                        crate::startup::StartupCategory::ResourceExhausted
                    );
                    assert_eq!(failure.stage, crate::startup::StartupStage::Spawn);
                    assert!(failure.cause.contains("Some(24)"), "{failure}");
                    assert!(
                        failure.cause.contains("nofile_soft=96 nofile_hard="),
                        "{failure}"
                    );
                }
                drop(held);
                assert_eq!(
                    count(),
                    baseline,
                    "partial pipe creation leaked descriptors"
                );
                assert!(matches!(
                    PiProcess::spawn(&launch("exit 0"), &limits),
                    Err(ProviderError::Startup(ref failure)) if failure.cause.contains("Some(24)")
                ));
                tokio::time::sleep(Duration::from_millis(BACKOFF_MS + 50)).await;
                let mut recovered = PiProcess::spawn(&launch("exit 0"), &limits).unwrap();
                recovered.shutdown(false, Duration::from_millis(20)).await;
                drop(recovered);
                tokio::task::yield_now().await;
                assert_eq!(count(), baseline, "failed spawns leaked file descriptors");
            });
    }

    // NOFILE is process-wide: run this regression in a private test executable.
    #[cfg(target_os = "linux")]
    #[test]
    fn fd_lifecycle_and_emfile_are_isolated() {
        if nofile::reexec("process::tests::fd_lifecycle_and_emfile_are_isolated").is_some() {
            return;
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let home = tempfile::tempdir().unwrap();
            let launch = PiLaunch {
                executable: "/bin/cat".into(),
                args: vec![],
                cwd: home.path().to_owned(),
                env: [("HOME".into(), home.path().to_string_lossy().into_owned())].into(),
                supervisor: None,
            };
            let limits = ProviderLimits::default();
            let count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
            let mut warm = PiProcess::spawn(&launch, &limits).unwrap();
            warm.shutdown(false, Duration::from_millis(100)).await;
            drop(warm);
            let baseline = count();
            const FANOUT: usize = 8;
            for batch in 0..12 {
                let mut tasks = tokio::task::JoinSet::new();
                let ready = std::sync::Arc::new(tokio::sync::Barrier::new(FANOUT));
                for worker in 0..FANOUT {
                    let launch = launch.clone();
                    let limits = limits.clone();
                    let ready = ready.clone();
                    tasks.spawn(async move {
                        let mut process = PiProcess::spawn(&launch, &limits).unwrap();
                        // Keep every pipe open until all peers have echoed their own frame.
                        let frame = serde_json::json!({"batch": batch, "worker": worker});
                        process.send(&frame).await.unwrap();
                        assert_eq!(process.next().await.unwrap(), Some(frame));
                        ready.wait().await;
                        process.shutdown(false, Duration::from_millis(100)).await;
                    });
                }
                timeout(Duration::from_secs(10), async {
                    while let Some(result) = tasks.join_next().await {
                        result.unwrap();
                    }
                })
                .await
                .expect("concurrent provider round trips or shutdown stalled");
                let mut missing = launch.clone();
                missing.executable = home.path().join("missing");
                assert!(PiProcess::spawn(&missing, &limits).is_err());
                assert_eq!(count(), baseline, "provider FD grew after shutdown/failure");
            }
            let low = nofile::Limit::lower(64);
            // Allow one pipe, but not all three. A failed spawn must also drop
            // the descriptors it managed to allocate before hitting EMFILE.
            let held = low.leave_free(3);
            let pressured = count();
            let start = std::time::Instant::now();
            // The first partial pipe setup hits EMFILE. Further calls during
            // cooldown must also fail promptly and leave the FD count unchanged.
            for _ in 0..20 {
                let Err(ProviderError::Startup(failure)) = PiProcess::spawn(&launch, &limits)
                else {
                    panic!("expected typed EMFILE failure");
                };
                assert_eq!(
                    failure.category,
                    crate::startup::StartupCategory::ResourceExhausted
                );
                assert_eq!(failure.stage, crate::startup::StartupStage::Spawn);
                assert!(failure.cause.contains("Some(24)"));
                assert_eq!(count(), pressured, "partial pipe leaked after EMFILE");
            }
            assert!(start.elapsed() < Duration::from_secs(2));
            drop(held);
            assert_eq!(count(), baseline);
            tokio::time::sleep(Duration::from_millis(BACKOFF_MS + 50)).await;
            let mut recovered = PiProcess::spawn(&launch, &limits).unwrap();
            recovered.shutdown(false, Duration::from_millis(100)).await;
            drop(recovered);
            assert_eq!(count(), baseline);
        });
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn abort_drains_a_full_stdout_pipe_before_reaping_the_child() {
        let home = tempfile::tempdir().unwrap();
        // The tail cannot fit even in an empty pipe. Do not rely on scheduling
        // or sleep to reproduce the stalled writer observed during WS rejoin.
        let peer = r#"
import fcntl, json, sys
print('{}', flush=True)
assert json.loads(input())['type'] == 'abort'
capacity = fcntl.fcntl(1, fcntl.F_GETPIPE_SZ)
sys.stdout.buffer.write(b'x' * (capacity + 1))
sys.stdout.buffer.flush()
sys.exit(17)
"#;
        let launch = PiLaunch {
            executable: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), peer.into()],
            cwd: home.path().into(),
            env: Default::default(),
            supervisor: None,
        };
        let mut process = PiProcess::spawn(&launch, &ProviderLimits::default()).unwrap();
        timeout(Duration::from_secs(5), process.next())
            .await
            .expect("offline peer did not start")
            .unwrap()
            .expect("offline peer exited before readiness");
        let code = timeout(
            Duration::from_secs(5),
            process.shutdown(true, Duration::from_secs(1)),
        )
        .await
        .expect("canceled peer was not reaped");
        assert_eq!(code, Some(17), "peer could not flush its final output");
    }

    #[tokio::test]
    async fn live_peer_with_closed_stdin_keeps_io_failure_after_cleanup() {
        use crate::startup::{StartupCategory, StartupStage};
        use std::os::fd::AsRawFd;

        let home = tempfile::tempdir().unwrap();
        let launch = PiLaunch {
            executable: "/bin/sh".into(),
            args: vec!["-c".into(), "exec /bin/sleep 30 <&-".into()],
            cwd: home.path().into(),
            env: [("HOME".into(), home.path().to_string_lossy().into_owned())].into(),
            supervisor: None,
        };
        let mut process = PiProcess::spawn(&launch, &ProviderLimits::default()).unwrap();
        let budget = Duration::from_secs(5);
        // Another concurrent fork can briefly hold a copy of the read end.
        // Wait for the writer to see the last reader disappear before sending.
        let mut writer = libc::pollfd {
            fd: process.stdin.as_raw_fd(),
            events: 0,
            revents: 0,
        };
        timeout(budget, async {
            loop {
                // SAFETY: the process owns the descriptor and writer is one live pollfd.
                let ready = unsafe { libc::poll(&mut writer, 1, 0) };
                if ready > 0 {
                    assert_ne!(writer.revents & libc::POLLERR, 0);
                    break;
                }
                if ready < 0 {
                    assert_eq!(
                        std::io::Error::last_os_error().kind(),
                        std::io::ErrorKind::Interrupted
                    );
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("stdin still has a reader");
        assert!(process.child.try_wait().unwrap().is_none());
        let error = process
            .request("open", "get_state", budget)
            .await
            .unwrap_err();
        let error = process.before_shutdown(error);
        process.shutdown(false, Duration::from_secs(1)).await;
        let failure = process.startup_failure(&error, StartupStage::Handshake);
        assert!(matches!(error, ProviderError::Io(_)), "{error:?}");
        assert_eq!(failure.category, StartupCategory::Io);
        assert_eq!(failure.exit_code, Some(128 + libc::SIGTERM));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn pi_handshake_deadline_during_stdout_drain_preserves_signal() {
        use crate::startup::{StartupCategory, StartupStage};
        let home = tempfile::tempdir().unwrap();
        for (signal, category) in [
            (9, StartupCategory::Killed),
            (15, StartupCategory::Terminated),
        ] {
            let launch = PiLaunch {
                executable: "/bin/sh".into(),
                args: vec![
                    "-c".into(),
                    format!("echo '{{}}'; read -r req; kill -{signal} $$").into(),
                ],
                cwd: home.path().into(),
                env: Default::default(),
                supervisor: None,
            };
            let mut process = PiProcess::spawn(&launch, &ProviderLimits::default()).unwrap();
            // Synchronize before the short deadline. Retain a writer just like a
            // descendant that inherited stdout but did not die with the leader.
            process.next().await.unwrap().unwrap();
            let held = std::fs::OpenOptions::new()
                .write(true)
                .open(format!("/proc/{}/fd/1", process.pid().unwrap()))
                .unwrap();
            let error = process
                .request("open", "get_state", Duration::from_millis(120))
                .await
                .unwrap_err();
            drop(held);
            process.shutdown(false, Duration::from_millis(200)).await;
            let failure = process.startup_failure(&error, StartupStage::Handshake);
            assert_eq!(failure.category, category, "{failure:?}");
            assert_eq!(failure.exit_code, Some(128 + signal));
        }
    }

    #[tokio::test]
    async fn codec_handshake_deadline_during_stdout_drain_preserves_signal() {
        let home = tempfile::tempdir().unwrap();
        let mut spec = crate::SessionSpec::new(crate::ProviderKind::Codex, "/bin/sh", home.path());
        // The leader dies before the handshake timer. Its child ignores TERM
        // and keeps stdout open longer than that timer, but not the group KILL.
        spec.args = vec![
            "-c".into(),
            "trap '' TERM; sleep 10 & trap - TERM; read -r req; kill -9 $$".into(),
        ];
        spec.handshake_timeout = Duration::from_millis(500);
        spec.shutdown_timeout = Duration::from_secs(2);
        let mut session = crate::ProviderRegistry::new().spawn(spec).await.unwrap();
        let event = timeout(Duration::from_secs(4), session.events.recv())
            .await
            .unwrap();
        assert!(
            matches!(event, Some(crate::CodecEvent::SessionFailed { .. })),
            "{event:?}"
        );
        let report = session.close().await.unwrap();
        let failure = report.startup_failure.unwrap();
        assert_eq!(
            failure.category,
            crate::startup::StartupCategory::Killed,
            "{failure:?}"
        );
        assert_eq!(failure.exit_code, Some(137));
        assert_eq!(report.pending_count, 0);
    }

    #[tokio::test]
    async fn shutdown_does_not_wait_forever_for_an_unresponsive_supervisor() {
        use std::os::unix::process::ExitStatusExt;
        use tokio::io::AsyncReadExt;

        // One stubborn supervisor, without a timer subprocess orphaned by
        // the group's final KILL. Ignored signals survive exec.
        let mut command = Command::new("sh");
        command
            .args(["-c", "trap '' TERM; printf ready; exec sleep 30"])
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.as_std_mut().process_group(0);
        let mut child = command.spawn().unwrap();
        let pgid = child.id().unwrap() as i32;
        let stdin = child.stdin.take().unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let mut ready = [0; 5];
        timeout(Duration::from_secs(3), stdout.read_exact(&mut ready))
            .await
            .expect("supervisor readiness deadline")
            .unwrap();
        assert_eq!(&ready, b"ready");
        // Mirror the real spawn path: the bounded capture keeps draining stderr so
        // a chatty supervisor cannot block on a full pipe while shutdown is judged.
        let (stderr, stderr_drain) =
            crate::startup::StderrCapture::drain(child.stderr.take().unwrap());
        let mut process = PiProcess {
            child,
            stdin,
            stdout: JsonLines {
                reader: BufReader::new(stdout),
                partial: vec![],
                max_bytes: 1024,
            },
            group: ProcessGroup {
                pgid: Some(pgid),
                supervised: true,
            },
            stderr_drain,
            stderr,
            exit: None,
        };
        let shutdown = timeout(
            Duration::from_secs(2),
            process.shutdown(true, Duration::from_millis(1)),
        )
        .await;

        assert!(
            process.exit.is_none(),
            "supervisor exited before forced cleanup"
        );
        assert_eq!(
            process.group.pgid,
            Some(pgid),
            "a still-live leader must retain its process-group cleanup handle"
        );
        // The unreaped leader pins the isolated group created above.
        assert_eq!(unsafe { libc::kill(-pgid, libc::SIGKILL) }, 0);
        let status = timeout(Duration::from_secs(1), process.child.wait())
            .await
            .expect("supervisor cleanup deadline")
            .unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        process.group.pgid = None;
        assert!(
            shutdown.is_ok(),
            "shutdown exceeded its bounded cleanup deadline"
        );
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "pi_process_read_tests.rs"]
mod read_tests;
