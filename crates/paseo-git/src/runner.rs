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
                read_limited(stdout, limit, operation),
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
