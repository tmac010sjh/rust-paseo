//! Shared bounded, process-group scoped CLI discovery.
use crate::{
    ProviderError, ProviderLimits, SessionSpec,
    runtime::{ProcessGroup, reap_group},
};
use std::{process::Stdio, time::Duration};
use tokio::{io::AsyncReadExt, process::Command, time::timeout};

pub(crate) async fn probe(
    spec: &SessionSpec,
    limits: &ProviderLimits,
    arg: &str,
) -> Result<Vec<u8>, ProviderError> {
    let invalid =
        |message: &str| ProviderError::Protocol(format!("{:?} catalog: {message}", spec.provider));
    let mut command = Command::new(&spec.binary);
    command
        .arg(arg)
        .current_dir(&spec.cwd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if spec.clear_env {
        command.env_clear();
    }
    command.envs(&spec.env);
    #[cfg(unix)]
    command.process_group(0);
    #[cfg(target_os = "linux")]
    if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut child = crate::process::spawn_with_emfile_recovery(&mut command)?;
    let group = ProcessGroup(child.id().expect("spawned catalog PID") as i32, false);
    let stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let result = timeout(limits.request_timeout, async {
        let output = async {
            let mut data = Vec::new();
            stdout
                .take(limits.max_frame_bytes as u64 + 1)
                .read_to_end(&mut data)
                .await?;
            if data.len() > limits.max_frame_bytes {
                return Err(invalid("output exceeds limit"));
            }
            Ok(data)
        };
        let drain = async {
            let mut diagnostics = Vec::new();
            if arg == "--help" {
                // agy (Go flag parser) writes successful --help to stderr.
                (&mut stderr)
                    .take(limits.max_frame_bytes as u64 + 1)
                    .read_to_end(&mut diagnostics)
                    .await?;
                if diagnostics.len() > limits.max_frame_bytes {
                    return Err(invalid("help exceeds limit"));
                }
            } else {
                let mut buf = [0u8; 8192];
                while stderr.read(&mut buf).await? != 0 {}
            }
            Ok::<_, ProviderError>(diagnostics)
        };
        let (mut data, diagnostics, status) = tokio::try_join!(output, drain, async {
            child.wait().await.map_err(ProviderError::from)
        })?;
        if !status.success() {
            return Err(invalid("discovery process exited unsuccessfully"));
        }
        if !diagnostics.is_empty() {
            if data.len().saturating_add(diagnostics.len()) > limits.max_frame_bytes {
                return Err(invalid("combined help exceeds limit"));
            }
            data.extend_from_slice(&diagnostics);
        }
        Ok(data)
    })
    .await
    .unwrap_or(Err(ProviderError::Timeout));
    // Always target only this probe's group, including helpers holding pipes open.
    group.signal(libc::SIGTERM);
    let grace = limits.shutdown_grace.min(Duration::from_millis(200));
    if timeout(grace, child.wait()).await.is_err() {
        group.signal(libc::SIGKILL);
        let _ = timeout(Duration::from_secs(1), child.wait()).await;
    }
    group.signal(libc::SIGKILL);
    let _ = reap_group(&mut child, group.0, grace).await;
    result
}
