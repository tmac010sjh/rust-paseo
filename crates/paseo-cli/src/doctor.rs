//! Read-only developer diagnostics for the selected Paseo home and daemon.
use crate::{
    CliError,
    args::{Format, GlobalArgs},
    client::{Client, RPC_TIMEOUT, read_instance},
    lifecycle,
    target::DaemonTarget,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    ffi::CString,
    io::{self, Write},
    path::{Path, PathBuf},
    time::Duration,
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const LOW_DISK_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Status {
    Ok,
    Warning,
    Error,
    Skipped,
}

#[derive(Clone, Debug, Serialize)]
struct Check {
    name: &'static str,
    status: Status,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<Value>,
}

impl Check {
    fn new(name: &'static str, status: Status, message: impl Into<String>) -> Self {
        Self {
            name,
            status,
            message: message.into(),
            details: None,
        }
    }

    fn with_details(mut self, details: Value) -> Self {
        self.details = Some(details);
        self
    }
}

#[derive(Serialize)]
struct Report {
    ok: bool,
    checks: Vec<Check>,
}

impl Report {
    fn new(checks: Vec<Check>) -> Self {
        Self {
            ok: checks.iter().all(|check| check.status != Status::Error),
            checks,
        }
    }
}

/// Run doctor, render one report and return whether there were any error-level findings.
pub async fn execute(
    target: &DaemonTarget,
    auth_home: &Path,
    global: &GlobalArgs,
    offline: bool,
) -> Result<bool, CliError> {
    let mut checks = Vec::new();
    match target {
        DaemonTarget::Local { home } => {
            checks.push(check_home(home));
            checks.push(check_process(home));
            checks.push(check_disk(home));
        }
        DaemonTarget::Endpoint { .. } => {
            checks.push(Check::new(
                "home",
                Status::Skipped,
                "Local home checks are unavailable for a remote --host target.",
            ));
            checks.push(Check::new(
                "processes",
                Status::Skipped,
                "Local process checks are unavailable for a remote --host target.",
            ));
            checks.push(Check::new(
                "disk",
                Status::Skipped,
                "Local disk checks are unavailable for a remote --host target.",
            ));
        }
    }
    checks.push(check_providers());

    if offline {
        checks.push(Check::new(
            "daemon",
            Status::Skipped,
            "Online daemon checks were skipped (--offline).",
        ));
        checks.push(Check::new(
            "relay",
            Status::Skipped,
            "Relay state requires an online daemon check.",
        ));
    } else {
        let (daemon, relay) = check_daemon(target, auth_home).await;
        checks.push(daemon);
        checks.push(relay);
    }

    let report = Report::new(checks);
    render(&report, global.effective_format())
        .map_err(|_| CliError::new("OUTPUT_FAILED", "Cannot write output"))?;
    Ok(report.ok)
}

fn check_home(home: &Path) -> Check {
    let metadata = match std::fs::metadata(home) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Check::new(
                "home",
                Status::Error,
                "Paseo home directory does not exist.",
            )
            .with_details(json!({"path":home}));
        }
        Err(_) => {
            return Check::new(
                "home",
                Status::Error,
                "Paseo home directory cannot be inspected.",
            )
            .with_details(json!({"path":home}));
        }
    };
    if !metadata.is_dir() {
        return Check::new("home", Status::Error, "Paseo home path is not a directory.")
            .with_details(json!({"path":home}));
    }

    let readable = std::fs::read_dir(home).is_ok();
    #[cfg(unix)]
    let (writable, unsafe_permissions) = {
        use std::{os::unix::ffi::OsStrExt, os::unix::fs::PermissionsExt};
        let writable = CString::new(home.as_os_str().as_bytes())
            .ok()
            .is_some_and(|path| unsafe { libc::access(path.as_ptr(), libc::W_OK) == 0 });
        let mode = metadata.permissions().mode() & 0o777;
        (writable, mode & 0o022 != 0)
    };
    #[cfg(not(unix))]
    let (writable, unsafe_permissions) = (!metadata.permissions().readonly(), false);

    if !readable || !writable {
        return Check::new(
            "home",
            Status::Error,
            "Paseo home must be readable and writable by the current user.",
        )
        .with_details(json!({"path":home,"readable":readable,"writable":writable}));
    }
    for name in ["config.json", "daemon-keypair.json"] {
        let file = home.join(name);
        let metadata = match std::fs::symlink_metadata(&file) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => {
                return Check::new("home", Status::Error, format!("Cannot inspect {name}."))
                    .with_details(json!({"path":home,"file":name}));
            }
        };
        if !metadata.file_type().is_file() || metadata.len() > 1024 * 1024 {
            return Check::new(
                "home",
                Status::Error,
                format!("{name} must be a regular file no larger than 1 MiB."),
            )
            .with_details(json!({"path":home,"file":name}));
        }
        let valid_json_object = std::fs::read(&file)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|value| value.is_object());
        if !valid_json_object {
            return Check::new(
                "home",
                Status::Error,
                format!("{name} is not a valid JSON object."),
            )
            .with_details(json!({"path":home,"file":name}));
        }
    }
    if unsafe_permissions {
        return Check::new(
            "home",
            Status::Warning,
            "Paseo home is writable by its group or other users; review its permissions.",
        )
        .with_details(json!({"path":home}));
    }
    Check::new(
        "home",
        Status::Ok,
        "Paseo home exists, is accessible, and its present core JSON files are valid.",
    )
    .with_details(json!({"path":home}))
}

fn check_process(home: &Path) -> Check {
    match read_instance(home) {
        Err(_) => Check::new(
            "processes",
            Status::Warning,
            "Daemon instance metadata is invalid or unreadable; inspect paseo.pid safely.",
        ),
        Ok(None) => Check::new(
            "processes",
            Status::Ok,
            "No daemon instance record exists for this home.",
        ),
        Ok(Some(instance)) if !has_process_identity(&instance) => Check::new(
            "processes",
            Status::Warning,
            "Daemon instance metadata is incomplete; its process identity cannot be verified.",
        ),
        Ok(Some(instance)) if lifecycle::is_alive(&instance) => Check::new(
            "processes",
            Status::Ok,
            "The daemon instance recorded for this home is alive.",
        ),
        Ok(Some(_)) => Check::new(
            "processes",
            Status::Warning,
            "A stale daemon instance record exists; no matching live process was found.",
        ),
    }
}

fn has_process_identity(instance: &Value) -> bool {
    instance["pid"]
        .as_u64()
        .is_some_and(|pid| pid > 1 && pid <= i32::MAX as u64)
        && instance["uid"].as_u64().is_some()
        && instance["bootId"]
            .as_str()
            .is_some_and(|value| !value.is_empty())
        && instance["processStartTicks"]
            .as_str()
            .or_else(|| instance["startTicks"].as_str())
            .is_some_and(|value| !value.is_empty())
}

fn check_providers() -> Check {
    let path = std::env::var_os("PATH").unwrap_or_default();
    let paths: Vec<PathBuf> = std::env::split_paths(&path).collect();
    let (found, missing) = providers_on_paths(&paths);
    let status = if missing.is_empty() {
        Status::Ok
    } else {
        Status::Warning
    };
    let message = if missing.is_empty() {
        format!("Provider CLI(s) found on PATH: {}.", found.join(", "))
    } else {
        format!("Provider CLI(s) not found on PATH: {}.", missing.join(", "))
    };
    Check::new("providers", status, message).with_details(json!({"found":found,"missing":missing}))
}

fn providers_on_paths(paths: &[PathBuf]) -> (Vec<&'static str>, Vec<&'static str>) {
    let mut found = Vec::new();
    let mut missing = Vec::new();
    for name in ["pi", "claude", "codex", "opencode"] {
        let available = paths.iter().any(|dir| {
            let executable = dir.join(name);
            executable.is_file() && executable_accessible(&executable)
        });
        if available {
            found.push(name);
        } else {
            missing.push(name);
        }
    }
    (found, missing)
}

#[cfg(unix)]
fn executable_accessible(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    CString::new(path.as_os_str().as_bytes())
        .ok()
        .is_some_and(|path| unsafe { libc::access(path.as_ptr(), libc::X_OK) == 0 })
}

#[cfg(not(unix))]
fn executable_accessible(_path: &Path) -> bool {
    true
}

#[cfg(unix)]
fn disk_bytes(blocks: impl TryInto<u64>, fragment_size: impl Into<u64>) -> u64 {
    // statvfs field widths vary across Unix targets; widen before multiplying.
    blocks
        .try_into()
        .unwrap_or(0)
        .saturating_mul(fragment_size.into())
}

fn check_disk(home: &Path) -> Check {
    let Some(path) = existing_parent(home) else {
        return Check::new(
            "disk",
            Status::Skipped,
            "Disk space is unavailable because no existing home ancestor was found.",
        );
    };
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
            return Check::new("disk", Status::Skipped, "Disk path cannot be inspected.");
        };
        let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: statvfs writes one initialized statvfs value on success.
        if unsafe { libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) } != 0 {
            return Check::new("disk", Status::Skipped, "Filesystem space is unavailable.");
        }
        // SAFETY: successful statvfs initialized the output structure.
        let stats = unsafe { stats.assume_init() };
        let available = disk_bytes(stats.f_bavail, stats.f_frsize);
        let total = disk_bytes(stats.f_blocks, stats.f_frsize);
        let low = available < LOW_DISK_BYTES
            || (total > 0 && available.saturating_mul(100) < total.saturating_mul(5));
        let message = if low {
            format!("Low disk space: {} bytes are available.", available)
        } else {
            format!("Disk space is sufficient ({} bytes available).", available)
        };
        Check::new(
            "disk",
            if low { Status::Warning } else { Status::Ok },
            message,
        )
        .with_details(json!({"availableBytes":available,"totalBytes":total}))
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Check::new(
            "disk",
            Status::Skipped,
            "Disk space check is not supported on this platform.",
        )
    }
}

fn existing_parent(path: &Path) -> Option<PathBuf> {
    let mut candidate = path;
    loop {
        if candidate.is_dir() {
            return Some(candidate.to_path_buf());
        }
        candidate = candidate.parent()?;
    }
}

async fn check_daemon(target: &DaemonTarget, auth_home: &Path) -> (Check, Check) {
    let client = tokio::time::timeout(PROBE_TIMEOUT, Client::connect(target, auth_home)).await;
    let mut client = match client {
        Ok(Ok(client)) => client,
        Ok(Err(error)) => {
            let (message, category) = match error.code.as_str() {
                "AUTH_FAILED" | "AUTH_REQUIRED" => (
                    "Daemon is reachable but authentication is required or rejected.",
                    "authentication",
                ),
                "DAEMON_NOT_RUNNING" => (
                    "No daemon is running for the selected target.",
                    "not_running",
                ),
                _ => (
                    "Daemon could not be reached or did not complete the protocol handshake.",
                    "unreachable",
                ),
            };
            return (
                Check::new("daemon", Status::Warning, message)
                    .with_details(json!({"category":category})),
                Check::new(
                    "relay",
                    Status::Skipped,
                    "Relay state is unavailable without a daemon status response.",
                ),
            );
        }
        Err(_) => {
            return (
                Check::new(
                    "daemon",
                    Status::Warning,
                    "Daemon probe exceeded the 2-second time limit.",
                ),
                Check::new(
                    "relay",
                    Status::Skipped,
                    "Relay state is unavailable without a daemon status response.",
                ),
            );
        }
    };

    let protocol = client.info["protocolVersion"].as_u64();
    if protocol != Some(1) {
        return (
            Check::new(
                "daemon",
                Status::Error,
                format!(
                    "Daemon protocol version is incompatible (reported {protocol:?}, expected 1)."
                ),
            ),
            Check::new(
                "relay",
                Status::Skipped,
                "Relay state was skipped because the daemon protocol is incompatible.",
            ),
        );
    }
    let version = client.info["version"]
        .as_str()
        .filter(|value| safe_version(value))
        .unwrap_or("unknown");
    let details_supported = client.info["features"]["daemonStatusRpc"] == true;
    let daemon_check = Check::new(
        "daemon",
        if details_supported { Status::Ok } else { Status::Warning },
        if details_supported {
            format!("Daemon is reachable; protocol 1 and status RPC are available (version {version}).")
        } else {
            format!("Daemon is reachable with protocol 1 (version {version}), but status RPC is unavailable.")
        },
    )
    .with_details(json!({"protocolVersion":protocol,"version":version,"statusRpc":details_supported}));
    if !details_supported {
        return (
            daemon_check,
            Check::new(
                "relay",
                Status::Skipped,
                "This daemon does not expose relay status.",
            ),
        );
    }

    let details = match tokio::time::timeout(
        PROBE_TIMEOUT,
        client.request(
            json!({"type":"daemon.get_status.request","includeProviders":false}),
            RPC_TIMEOUT,
        ),
    )
    .await
    {
        Ok(Ok(details)) => details,
        _ => {
            return (
                Check::new(
                    "daemon",
                    Status::Warning,
                    "Daemon handshake succeeded, but status RPC failed or timed out.",
                ),
                Check::new(
                    "relay",
                    Status::Skipped,
                    "Relay state is unavailable because daemon status could not be read.",
                ),
            );
        }
    };
    let relay = details.get("relay").cloned().unwrap_or(Value::Null);
    let connected = relay["connected"].as_bool().unwrap_or(false);
    let relay_enabled = relay["enabled"].as_bool();
    let (relay_status, relay_message) = match (relay_enabled, connected) {
        (Some(false), _) => (
            Status::Ok,
            "Relay is disabled in daemon configuration.".to_owned(),
        ),
        (Some(true), true) => (Status::Ok, "Relay is configured and connected.".to_owned()),
        (Some(true), false) => (
            Status::Warning,
            "Relay is enabled but not currently connected.".to_owned(),
        ),
        (None, _) => (
            Status::Skipped,
            "Daemon did not provide a recognizable relay state.".to_owned(),
        ),
    };
    let safe_relay = json!({
        "enabled": relay_enabled,
        "connected": relay.get("connected").and_then(Value::as_bool),
    });
    (
        daemon_check,
        Check::new("relay", relay_status, relay_message).with_details(safe_relay),
    )
}

fn safe_version(value: &str) -> bool {
    let mut components = value.split('.');
    let valid = components.by_ref().take(3).all(|part| {
        !part.is_empty() && part.len() <= 9 && part.bytes().all(|byte| byte.is_ascii_digit())
    });
    valid && components.next().is_none() && value.matches('.').count() == 2
}

fn render(report: &Report, format: Format) -> io::Result<()> {
    let mut out = io::stdout().lock();
    match format {
        Format::Json => writeln!(
            out,
            "{}",
            serde_json::to_string_pretty(report).expect("doctor report serializes")
        )?,
        Format::Yaml => writeln!(
            out,
            "{}",
            crate::output::yaml(
                &serde_json::to_value(report).expect("doctor report converts to JSON")
            )
        )?,
        Format::Table => {
            writeln!(
                out,
                "Paseo doctor: {}",
                if report.ok { "healthy" } else { "issues found" }
            )?;
            for check in &report.checks {
                let status = match check.status {
                    Status::Ok => "OK",
                    Status::Warning => "WARN",
                    Status::Error => "ERROR",
                    Status::Skipped => "SKIP",
                };
                writeln!(out, "[{status:5}] {:10} {}", check.name, check.message)?;
            }
        }
    }
    out.flush()
}

#[cfg(test)]
#[path = "doctor_tests.rs"]
mod tests;
