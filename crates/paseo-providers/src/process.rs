//! Bounded, cancellation-safe JSONL and Unix process-group ownership.
use std::{
    os::unix::process::CommandExt,
    process::{ExitStatus, Stdio},
    time::Duration,
};

use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

use crate::{PiLaunch, ProviderError, ProviderLimits};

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
        let mut child = command.spawn().map_err(|error| {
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

    pub fn pid(&self) -> u32 {
        self.child.id().expect("live child")
    }

    pub async fn send(&mut self, frame: &Value) -> Result<(), ProviderError> {
        let mut data = serde_json::to_vec(frame).map_err(|_| ProviderError::InvalidFrame)?;
        data.push(b'\n');
        self.stdin.write_all(&data).await?;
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
        timeout(deadline, async {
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
            Err(ProviderError::EarlyExit(
                self.exit.and_then(crate::startup::exit_status_code),
            ))
        })
        .await
        .map_err(|_| ProviderError::Timeout)?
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
            if let Ok(Ok(status)) = timeout(grace, self.child.wait()).await {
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

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{io::BufReader, process::Command, time::timeout};

    #[tokio::test]
    async fn shutdown_does_not_wait_forever_for_an_unresponsive_supervisor() {
        let mut command = Command::new("sh");
        command
            .args(["-c", "trap '' TERM; while :; do sleep 0.01; done"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command.as_std_mut().process_group(0);
        let mut child = command.spawn().unwrap();
        let pgid = child.id().unwrap() as i32;
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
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

        if process.exit.is_none() {
            assert_eq!(
                process.group.pgid,
                Some(pgid),
                "a still-live leader must retain its process-group cleanup handle"
            );
            // The synthetic supervisor intentionally ignores group TERM. Kill this
            // isolated test process group after the assertion window so a failing
            // regression cannot leave its shell or descendants behind.
            // SAFETY: pgid is the isolated process group created for this
            // temporary regression child; it cannot target a host process group.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
            let _ = timeout(Duration::from_secs(1), process.child.wait()).await;
        } else {
            assert_eq!(process.group.pgid, None);
        }
        process.group.pgid = None;
        assert!(
            shutdown.is_ok(),
            "shutdown exceeded its bounded cleanup deadline"
        );
    }
}
