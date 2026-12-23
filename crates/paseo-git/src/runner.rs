use std::{
    ffi::OsString,
    path::Path,
    process::Stdio,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
    sync::Semaphore,
};

use crate::{DiffSummary, GitError, GitServiceOptions, Result, parse::DiffParser};

#[derive(Default)]
pub(crate) struct Counters {
    pub hits: AtomicU64,
    pub joins: AtomicU64,
    pub loads: AtomicU64,
    pub path_resolutions: AtomicU64,
    pub commands: AtomicU64,
    pub active: AtomicUsize,
    pub peak: AtomicUsize,
}

pub(crate) struct Runner {
    pub options: GitServiceOptions,
    permits: Semaphore,
    pub counters: Counters,
}

impl Runner {
    pub fn new(options: GitServiceOptions) -> Self {
        Self {
            permits: Semaphore::new(options.max_concurrency),
            options,
            counters: Counters::default(),
        }
    }

    pub async fn run(
        &self,
        cwd: &Path,
        operation: &'static str,
        args: Vec<OsString>,
    ) -> Result<Vec<u8>> {
        self.run_captured(cwd, operation, args, Vec::new()).await
    }

    pub async fn diff(&self, cwd: &Path, args: Vec<OsString>) -> Result<DiffSummary> {
        self.run_captured(
            cwd,
            "diff",
            args,
            DiffParser::new(crate::parse::MAX_DIFF_ENTRIES),
        )
        .await
    }

    async fn run_captured<C: Capture>(
        &self,
        cwd: &Path,
        operation: &'static str,
        args: Vec<OsString>,
        capture: C,
    ) -> Result<C::Output> {
        // The deadline starts after admission, so a burst of distinct worktrees can
        // wait its turn without creating watcher/subscription-style timeouts.
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| GitError::WorkerStopped)?;
        let mut command = Command::new(&self.options.git_program);
        command
            .args([
                "--no-pager",
                "--no-optional-locks",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "color.ui=false",
            ])
            .args(args)
            .current_dir(cwd)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Ambient Git overrides must never redirect a request into the daemon's
        // repository or production index. Do not inherit user/system config.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("GIT_") {
                command.env_remove(key);
            }
        }
        command
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "/bin/false")
            .env("SSH_ASKPASS", "/bin/false")
            .env("SSH_ASKPASS_REQUIRE", "never")
            .env(
                "GIT_SSH_COMMAND",
                "ssh -oBatchMode=yes -oStrictHostKeyChecking=yes",
            )
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env("LC_ALL", "C");
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.as_std_mut().process_group(0);
        }
        let mut child = command.spawn().map_err(|e| io_error(operation, e))?;
        let mut group = ProcessGroup(child.id());
        self.counters.commands.fetch_add(1, Ordering::Relaxed);
        let active = self.counters.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.counters.peak.fetch_max(active, Ordering::Relaxed);
        let _active = ActiveGuard(&self.counters.active);
        let stdout = child.stdout.take().ok_or(GitError::WorkerStopped)?;
        let stderr = child.stderr.take().ok_or(GitError::WorkerStopped)?;
        let limit = self.options.max_output_bytes;
        let result = tokio::time::timeout(self.options.command_timeout, async {
            let (stdout, stderr) = tokio::try_join!(
                read_captured(stdout, limit, operation, capture),
                read_limited(stderr, limit, operation),
            )?;
            // Reap only after both pipes close. Keeping Git's PID reserved until
            // then prevents PID reuse while a descendant still holds a pipe.
            let status = child.wait().await.map_err(|e| io_error(operation, e))?;
            Ok((stdout, stderr, status))
        })
        .await;
        match result {
            Ok(Ok((stdout, stderr, status))) => {
                group.0 = None;
                if status.success() {
                    stdout.finish()
                } else {
                    Err(GitError::CommandFailed {
                        operation,
                        code: status.code(),
                        stderr: String::from_utf8_lossy(&stderr).into_owned(),
                    })
                }
            }
            error => {
                // Kill/reap the entire process group as well as Git, including any
                // checkout filters which kept a pipe open after Git exited.
                group.kill();
                let _ = child.kill().await;
                let _ = child.wait().await;
                match error {
                    Err(_) => Err(GitError::Timeout { operation }),
                    Ok(Err(e)) => Err(e),
                    Ok(Ok(_)) => unreachable!(),
                }
            }
        }
    }
}

// Also covers worker cancellation during runtime shutdown, when the normal
// timeout/error arm does not run. Child::kill_on_drop handles the direct child.
struct ProcessGroup(Option<u32>);
impl ProcessGroup {
    fn kill(&mut self) {
        if let Some(pid) = self.0.take() {
            #[cfg(unix)]
            // SAFETY: spawn placed this still-unreaped PID in its own process
            // group. A negative PID never targets the daemon's process group.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
            #[cfg(not(unix))]
            let _ = pid;
        }
    }
}
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.kill();
    }
}

struct ActiveGuard<'a>(&'a AtomicUsize);
impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn io_error(operation: &'static str, error: std::io::Error) -> GitError {
    GitError::Io {
        operation,
        message: error.to_string(),
    }
}

pub(crate) async fn read_limited(
    stream: impl AsyncRead + Unpin,
    limit: usize,
    operation: &'static str,
) -> Result<Vec<u8>> {
    read_captured(stream, limit, operation, Vec::new()).await
}

trait Capture: Send {
    type Output;
    fn chunk(&mut self, bytes: &[u8]) -> Result<()>;
    fn finish(self) -> Result<Self::Output>;
}

impl Capture for Vec<u8> {
    type Output = Self;
    fn chunk(&mut self, bytes: &[u8]) -> Result<()> {
        // `read_to_end` doubles Vec capacity and can allocate past the limit even
        // when the input is bounded. Request only the bytes actually admitted.
        self.reserve_exact(bytes.len());
        self.extend_from_slice(bytes);
        Ok(())
    }
    fn finish(self) -> Result<Self> {
        Ok(self)
    }
}

impl Capture for DiffParser {
    type Output = DiffSummary;
    fn chunk(&mut self, bytes: &[u8]) -> Result<()> {
        self.push(bytes)
    }
    fn finish(self) -> Result<DiffSummary> {
        DiffParser::finish(self)
    }
}

async fn read_captured<C: Capture>(
    mut stream: impl AsyncRead + Unpin,
    limit: usize,
    operation: &'static str,
    mut capture: C,
) -> Result<C> {
    let mut buffer = [0; 8192];
    let mut seen = 0;
    loop {
        // Read at most one overflow byte, including when exactly at the limit.
        // Saturation also makes the helper safe with usize::MAX in unit tests.
        let available = (limit - seen).saturating_add(1).min(buffer.len());
        let count = stream
            .read(&mut buffer[..available])
            .await
            .map_err(|e| io_error(operation, e))?;
        if count == 0 {
            return Ok(capture);
        }
        if count > limit - seen {
            return Err(GitError::OutputLimit { operation });
        }
        seen += count;
        capture.chunk(&buffer[..count])?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bounded_capture_checks_chunk_edges_without_consuming_past_probe_byte() {
        for limit in [8191, 8192, 8193, 3 * 8192] {
            let input = vec![b'x'; limit];
            let captured = read_limited(input.as_slice(), limit, "test").await.unwrap();
            assert_eq!(captured, input);

            let input = vec![b'x'; limit + 2];
            let mut remaining = input.as_slice();
            assert!(matches!(
                read_limited(&mut remaining, limit, "test").await,
                Err(GitError::OutputLimit { operation: "test" })
            ));
            assert_eq!(remaining.len(), 1, "limit {limit}: only one probe byte");
        }
    }

    #[tokio::test]
    async fn bounded_capture_accepts_exact_budget_and_rejects_one_extra_byte() {
        assert_eq!(
            read_limited(&b"exact"[..], 5, "test").await.unwrap(),
            b"exact"
        );
        assert!(matches!(
            read_limited(&b"exact!"[..], 5, "test").await,
            Err(GitError::OutputLimit { operation: "test" })
        ));
        assert_eq!(read_limited(&b""[..], 0, "test").await.unwrap(), b"");
        assert!(matches!(
            read_limited(&b"x"[..], 0, "test").await,
            Err(GitError::OutputLimit { operation: "test" })
        ));
    }
}
