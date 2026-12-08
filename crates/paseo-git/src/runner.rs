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

use crate::{GitError, GitServiceOptions, Result};

#[derive(Default)]
pub(crate) struct Counters {
    pub hits: AtomicU64,
    pub joins: AtomicU64,
    pub loads: AtomicU64,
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
            .env("GIT_OPTIONAL_LOCKS", "0")
            .env("LC_ALL", "C");
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.as_std_mut().process_group(0);
        }
        let mut child = command.spawn().map_err(|e| io_error(operation, e))?;
        let pid = child.id();
        self.counters.commands.fetch_add(1, Ordering::Relaxed);
        let active = self.counters.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.counters.peak.fetch_max(active, Ordering::Relaxed);
        let _active = ActiveGuard(&self.counters.active);
        let stdout = child.stdout.take().ok_or(GitError::WorkerStopped)?;
        let stderr = child.stderr.take().ok_or(GitError::WorkerStopped)?;
        let limit = self.options.max_output_bytes;
        let result = tokio::time::timeout(self.options.command_timeout, async {
            tokio::try_join!(
                read_limited(stdout, limit, operation),
                read_limited(stderr, limit, operation),
                async { child.wait().await.map_err(|e| io_error(operation, e)) }
            )
        })
        .await;
        match result {
            Ok(Ok((stdout, stderr, status))) => {
                if status.success() {
                    Ok(stdout)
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
                #[cfg(unix)]
                if let Some(pid) = pid {
                    // SAFETY: this PID was placed in its own group at spawn; a
                    // negative PID targets that group, never the daemon's group.
                    unsafe {
                        libc::kill(-(pid as i32), libc::SIGKILL);
                    }
                }
                #[cfg(not(unix))]
                let _ = pid;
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

async fn read_limited(
    stream: impl AsyncRead + Unpin,
    limit: usize,
    operation: &'static str,
) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    stream
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|e| io_error(operation, e))?;
    if bytes.len() > limit {
        return Err(GitError::OutputLimit { operation });
    }
    Ok(bytes)
}
