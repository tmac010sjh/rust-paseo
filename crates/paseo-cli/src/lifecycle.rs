//! Local lifecycle shares the daemon's PID ownership, JSON logs and shutdown path.
use crate::{
    CliError,
    args::GlobalArgs,
    client::{Client, read_instance},
    output::CommandOutput,
    target::DaemonTarget,
};
use paseo_daemon::{
    lifecycle::{
        pid::{PidLockInfo, boot_id, process_identity, read_pid_lock},
        service::{ForegroundConfig, run_foreground_with_ready},
        shutdown::{ShutdownCoordinator, ShutdownReason},
    },
    provider_runs::ProviderLaunchConfig,
};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::process::CommandExt,
    },
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

fn error(code: &str, message: &str) -> CliError {
    CliError::new(code, message)
}
fn local(target: &DaemonTarget) -> Result<&Path, CliError> {
    match target {
        DaemonTarget::Local { home } => Ok(home),
        _ => Err(error(
            "LOCAL_OPERATION",
            "Daemon lifecycle requires a local --home",
        )),
    }
}
pub fn is_alive(instance: &Value) -> bool {
    let Some(pid) = instance["pid"].as_u64().and_then(|n| u32::try_from(n).ok()) else {
        return false;
    };
    let Ok(identity) = process_identity(pid) else {
        return false;
    };
    let ticks = instance["processStartTicks"]
        .as_str()
        .or_else(|| instance["startTicks"].as_str());
    ticks.is_none_or(|ticks| ticks == identity.start_ticks)
        && instance["bootId"]
            .as_str()
            .is_none_or(|boot| boot == identity.boot_id)
        && instance["uid"]
            .as_u64()
            .is_none_or(|uid| uid == identity.uid as u64)
}
fn owned(instance: &PidLockInfo) -> bool {
    instance.pid > 1
        && instance.pid != std::process::id()
        && instance.uid == unsafe { libc::geteuid() }
        && instance.process_start_ticks.is_some()
        && boot_id().ok().as_ref() == instance.boot_id.as_ref()
        && instance.owner_running().unwrap_or(false)
}
fn read_owned(home: &Path) -> Result<Option<PidLockInfo>, CliError> {
    read_pid_lock(home).map_err(|_| {
        error(
            "DAEMON_FOREIGN_INSTANCE",
            "Invalid or unrecognized daemon ownership record; refusing to signal it",
        )
    })
}
fn render_output(data: Value, global: &GlobalArgs) -> String {
    CommandOutput {
        data,
        quiet_ids: vec!["daemon".into()],
        columns: vec![],
    }
    .render(global)
}
fn output(data: Value, global: &GlobalArgs) -> io::Result<()> {
    let text = render_output(data, global);
    if !text.is_empty() {
        writeln!(io::stdout().lock(), "{text}")?;
    }
    Ok(())
}
fn started(instance: &PidLockInfo, home: &Path, action: &str) -> Value {
    json!({"action":action,"home":home,"pid":instance.pid,"listen":instance.listen,"logPath":home.join("daemon.log")})
}
fn duration(seconds: f64) -> Result<Duration, CliError> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|_| error("INVALID_TIMEOUT", "Invalid lifecycle timeout"))
}

pub async fn start(
    target: &DaemonTarget,
    seconds: f64,
    listen: Option<&str>,
    foreground: bool,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    start_inner(target, seconds, listen, foreground, global, true).await
}

/// Start and wait for readiness without emitting lifecycle status; compound
/// commands such as onboard own their final output document.
pub async fn start_silent(
    target: &DaemonTarget,
    seconds: f64,
    listen: Option<&str>,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    start_inner(target, seconds, listen, false, global, false).await
}

async fn start_inner(
    target: &DaemonTarget,
    seconds: f64,
    listen: Option<&str>,
    foreground: bool,
    global: &GlobalArgs,
    report: bool,
) -> Result<(), CliError> {
    let home = local(target)?;
    let limit = duration(seconds)?;
    if let Some(instance) = read_instance(home)?
        && is_alive(&instance)
    {
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            if matches!(
                tokio::time::timeout_at(deadline, Client::probe(target, home)).await,
                Ok(Ok(_))
            ) {
                let current = read_instance(home)?.unwrap_or(instance.clone());
                if report {
                    output(
                        json!({"action":"already_running","home":home,"pid":current["pid"],"listen":current["listen"],"logPath":home.join("daemon.log")}),
                        global,
                    ).map_err(|_| error("OUTPUT_FAILED", "Cannot write output"))?;
                }
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(error(
                    "DAEMON_NOT_READY",
                    "Existing daemon did not become ready before the start timeout",
                ));
            }
            if !is_alive(&instance) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    let address: std::net::SocketAddr = listen
        .unwrap_or("127.0.0.1:0")
        .parse()
        .map_err(|_| error("INVALID_LISTEN", "Use a loopback IP and port"))?;
    if !address.ip().is_loopback() {
        return Err(error(
            "INVALID_LISTEN",
            "Daemon must listen on a loopback address",
        ));
    }
    if foreground {
        return serve(home, address, Some(global)).await;
    }
    let exe = std::env::current_exe()
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot resolve CLI executable"))?;
    // Only the lifecycle log worker writes daemon.log; raw stderr must never
    // inject non-JSON bytes or hold an old inode across rotation.
    let mut child = Command::new(exe)
        .arg("--home")
        .arg(home)
        .arg("daemon-serve")
        .arg("--listen")
        .arg(address.to_string())
        .env_remove("PASEO_HOST")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot spawn daemon process"))?;
    let deadline = tokio::time::Instant::now() + limit;
    loop {
        // A concurrent start may publish its endpoint before our launcher
        // observes the losing child's exit. Reap our own child before reporting
        // another owner, without waiting for the winning daemon to exit.
        let exited = child
            .try_wait()
            .map_err(|_| error("DAEMON_START_FAILED", "Cannot observe daemon process"))?
            .is_some();
        if let Ok(Some(instance)) = read_owned(home)
            && (instance.pid == child.id() || exited)
            && instance.listen.is_some()
            && owned(&instance)
            && matches!(
                tokio::time::timeout_at(deadline, Client::probe(target, home)).await,
                Ok(Ok(_))
            )
        {
            if report {
                output(
                    started(
                        &instance,
                        home,
                        if instance.pid == child.id() {
                            "started"
                        } else {
                            "already_running"
                        },
                    ),
                    global,
                )
                .map_err(|_| error("OUTPUT_FAILED", "Cannot write output"))?;
            }
            return Ok(());
        }
        if exited
            && !read_owned(home).ok().flatten().as_ref().is_some_and(owned)
            && !home_locked(home)?
        {
            return Err(error(
                "DAEMON_START_FAILED",
                "Daemon exited before readiness; inspect the selected home's daemon.log",
            ));
        }
        if tokio::time::Instant::now() >= deadline {
            // Child is unreaped: this PID cannot have been reused.
            if !exited && matches!(child.try_wait(), Ok(None)) {
                unsafe {
                    libc::kill(child.id() as i32, libc::SIGTERM);
                }
            }
            return Err(error(
                "DAEMON_NOT_READY",
                "Daemon did not become ready before the start timeout",
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A competing child can acquire the stable lock before publishing paseo.pid.
/// Observing that lock avoids mistaking this safe startup window for failure.
pub(crate) fn home_locked(home: &Path) -> Result<bool, CliError> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(home.join("paseo.pid.lock"))
    {
        Ok(file) if file.metadata().is_ok_and(|metadata| metadata.is_file()) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        _ => {
            return Err(error(
                "DAEMON_HOME_ERROR",
                "Cannot inspect daemon ownership lock",
            ));
        }
    };
    match file.try_lock() {
        Ok(()) => {
            let _ = file.unlock();
            Ok(false)
        }
        Err(std::fs::TryLockError::WouldBlock) => Ok(true),
        Err(_) => Err(error(
            "DAEMON_HOME_ERROR",
            "Cannot inspect daemon ownership lock",
        )),
    }
}

pub async fn serve(
    home: &Path,
    listen: std::net::SocketAddr,
    global: Option<&GlobalArgs>,
) -> Result<(), CliError> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| error("SIGNAL_FAILED", "Cannot listen for terminate"))?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|_| error("SIGNAL_FAILED", "Cannot listen for interrupt"))?;
    let shutdown = ShutdownCoordinator::default();
    let _deadline =
        paseo_daemon::lifecycle::shutdown::ProcessWatchdog::start(&shutdown).map_err(|_| {
            error(
                "SHUTDOWN_WATCHDOG_FAILED",
                "Cannot initialize shutdown watchdog",
            )
        })?;
    let signals = shutdown.clone();
    let signal_task = tokio::spawn(async move {
        signals.request(tokio::select! {
            _ = terminate.recv() => ShutdownReason::Sigterm,
            _ = interrupt.recv() => ShutdownReason::Sigint,
        });
    });
    let output_home = home.to_path_buf();
    let global = global.cloned();
    let result = run_foreground_with_ready(
        ForegroundConfig {
            home: home.to_path_buf(),
            listen,
            mcp_listen: None,
            unix_socket: None,
            providers: ProviderLaunchConfig {
                supervisor_binary: Some(std::env::current_exe().map_err(|_| {
                    CliError::new(
                        "DAEMON_EXECUTABLE_FAILED",
                        "Cannot resolve daemon executable",
                    )
                })?),
                max_processes: provider_max_processes_from_env(),
                max_starting_processes: provider_max_startups_from_env(),
                startup_timeout: provider_startup_timeout_from_env(),
                ..ProviderLaunchConfig::default()
            },
            creations: Default::default(),
        },
        shutdown,
        move |instance| {
            if let Some(global) = &global {
                output(started(instance, &output_home, "started"), global)?;
            }
            Ok(())
        },
    )
    .await;
    signal_task.abort();
    let _ = signal_task.await;
    result.map_err(|_| {
        error(
            "DAEMON_SERVE_FAILED",
            "Daemon lifecycle failed; inspect the selected home's daemon.log",
        )
    })
}

pub async fn stop(
    target: &DaemonTarget,
    seconds: f64,
    force: bool,
    keep_terminals: bool,
    kill_seconds: f64,
) -> Result<Value, CliError> {
    let home = local(target)?;
    let limit = duration(seconds)?;
    let kill_limit = duration(kill_seconds)?;
    if keep_terminals {
        return Err(error(
            if force {
                "INVALID_STOP_OPTIONS"
            } else {
                "TERMINALS_KEEP_UNSUPPORTED"
            },
            "This daemon cannot preserve terminals across shutdown",
        ));
    }
    let Some(instance) = read_owned(home)? else {
        return Ok(
            json!({"action":"not_running","pid":null,"forced":false,"usedLifecycleRpc":false}),
        );
    };
    if !instance
        .owner_running()
        .map_err(|_| error("DAEMON_REPLACED", "Cannot verify daemon process identity"))?
    {
        return Ok(
            json!({"action":"not_running","pid":instance.pid,"forced":false,"usedLifecycleRpc":false}),
        );
    }
    if !owned(&instance) {
        return Err(error(
            "DAEMON_FOREIGN_INSTANCE",
            "Refusing to signal a daemon without matching boot, user and process start identity",
        ));
    }
    signal(home, &instance, libc::SIGTERM)?;
    let stopped = wait_exit(home, &instance, limit).await?;
    let mut forced = false;
    if !stopped && force {
        signal(home, &instance, libc::SIGKILL)?;
        forced = true;
    }
    if !stopped && (!force || !wait_exit(home, &instance, kill_limit).await?) {
        return Err(error(
            "STOP_NOT_CONFIRMED",
            "Timed out waiting for daemon shutdown",
        ));
    }
    // A forced crash leaves the PID journal for the next start to reclaim under
    // the kernel lock. Never unlink it here after a check-to-delete race.
    Ok(json!({"action":"stopped","pid":instance.pid,"forced":forced,"usedLifecycleRpc":false}))
}
fn signal(home: &Path, instance: &PidLockInfo, signal: i32) -> Result<(), CliError> {
    if !owned(instance) || read_owned(home)?.as_ref() != Some(instance) {
        return Err(error(
            "DAEMON_REPLACED",
            "Daemon identity changed; refusing to signal it",
        ));
    }
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, instance.pid as i32, 0) } as i32;
    if fd < 0 {
        return Err(error(
            "DAEMON_SIGNAL_FAILED",
            "Cannot pin daemon process for signalling",
        ));
    }
    let fd = unsafe { OwnedFd::from_raw_fd(fd) };
    if !owned(instance) || read_owned(home)?.as_ref() != Some(instance) {
        return Err(error(
            "DAEMON_REPLACED",
            "Daemon identity changed; refusing to signal it",
        ));
    }
    let result = unsafe {
        libc::syscall(
            libc::SYS_pidfd_send_signal,
            fd.as_raw_fd(),
            signal,
            std::ptr::null::<libc::siginfo_t>(),
            0,
        )
    };
    if result < 0 {
        Err(error(
            "DAEMON_SIGNAL_FAILED",
            "Cannot signal the owned daemon",
        ))
    } else {
        Ok(())
    }
}
// A process reaped between open and read of /proc/<pid>/stat yields ESRCH
// instead of ENOENT. Only a fresh negative identity check confirms its exit.
fn recheck_owner_after_signal(instance: &PidLockInfo, cause: io::Error) -> Result<bool, CliError> {
    if cause.raw_os_error() == Some(libc::ESRCH) && matches!(instance.owner_running(), Ok(false)) {
        return Ok(false);
    }
    Err(error(
        "DAEMON_REPLACED",
        "Cannot verify daemon process identity",
    ))
}

async fn wait_exit(home: &Path, instance: &PidLockInfo, limit: Duration) -> Result<bool, CliError> {
    let started = Instant::now();
    while instance
        .owner_running()
        .or_else(|cause| recheck_owner_after_signal(instance, cause))?
    {
        if let Some(current) = read_owned(home)?
            && current != *instance
        {
            return Err(error(
                "DAEMON_REPLACED",
                "Daemon ownership changed while stopping",
            ));
        }
        if started.elapsed() >= limit {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(true)
}

#[cfg(test)]
#[path = "lifecycle_tests.rs"]
mod lifecycle_tests;

fn parse_provider_max_processes(raw: Option<&str>) -> usize {
    const MIN_PROCESSES: usize = 1;
    const MAX_PROCESSES: usize = 256;
    raw.and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| (MIN_PROCESSES..=MAX_PROCESSES).contains(&n))
        .unwrap_or_else(|| ProviderLaunchConfig::default().max_processes)
}

fn provider_max_processes_from_env() -> usize {
    let raw = std::env::var("PASEO_MAX_PROVIDER_PROCESSES").ok();
    parse_provider_max_processes(raw.as_deref())
}

fn parse_provider_max_startups(raw: Option<&str>) -> usize {
    const MIN_STARTUPS: usize = 1;
    const MAX_STARTUPS: usize = 256;
    raw.and_then(|value| value.trim().parse::<usize>().ok())
        .filter(|&value| (MIN_STARTUPS..=MAX_STARTUPS).contains(&value))
        .unwrap_or_else(|| ProviderLaunchConfig::default().max_starting_processes)
}

fn provider_max_startups_from_env() -> usize {
    let raw = std::env::var("PASEO_MAX_PROVIDER_STARTUPS").ok();
    parse_provider_max_startups(raw.as_deref())
}

fn parse_provider_startup_timeout(raw: Option<&str>) -> Duration {
    const MIN_SECS: u64 = 5;
    const MAX_SECS: u64 = 300;
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|&value| (MIN_SECS..=MAX_SECS).contains(&value))
        .map(Duration::from_secs)
        .unwrap_or_else(|| ProviderLaunchConfig::default().startup_timeout)
}

fn provider_startup_timeout_from_env() -> Duration {
    let raw = std::env::var("PASEO_PROVIDER_STARTUP_TIMEOUT_SECS").ok();
    parse_provider_startup_timeout(raw.as_deref())
}

#[cfg(test)]
mod provider_limit_tests {
    use super::*;

    #[test]
    fn provider_max_processes_env_parsing_and_bounds() {
        let def = ProviderLaunchConfig::default().max_processes;
        assert_eq!(def, 64);
        assert_eq!(parse_provider_max_processes(None), def);
        assert_eq!(parse_provider_max_processes(Some("48")), 48);
        assert_eq!(parse_provider_max_processes(Some(" 128 ")), 128);
        assert_eq!(parse_provider_max_processes(Some("0")), def);
        assert_eq!(parse_provider_max_processes(Some("257")), def);
        assert_eq!(parse_provider_max_processes(Some("invalid")), def);
    }

    #[test]
    fn provider_max_startups_env_parsing_and_bounds() {
        let def = ProviderLaunchConfig::default().max_starting_processes;
        assert_eq!(def, 4);
        assert_eq!(parse_provider_max_startups(None), def);
        assert_eq!(parse_provider_max_startups(Some("2")), 2);
        assert_eq!(parse_provider_max_startups(Some(" 256 ")), 256);
        assert_eq!(parse_provider_max_startups(Some("0")), def);
        assert_eq!(parse_provider_max_startups(Some("257")), def);
        assert_eq!(parse_provider_max_startups(Some("invalid")), def);
    }

    #[test]
    fn provider_startup_timeout_env_parsing_and_bounds() {
        let def = ProviderLaunchConfig::default().startup_timeout;
        assert_eq!(def, Duration::from_secs(45));
        assert_eq!(parse_provider_startup_timeout(None), def);
        assert_eq!(
            parse_provider_startup_timeout(Some("5")),
            Duration::from_secs(5)
        );
        assert_eq!(
            parse_provider_startup_timeout(Some(" 120 ")),
            Duration::from_secs(120)
        );
        assert_eq!(
            parse_provider_startup_timeout(Some("300")),
            Duration::from_secs(300)
        );
        assert_eq!(parse_provider_startup_timeout(Some("4")), def);
        assert_eq!(parse_provider_startup_timeout(Some("301")), def);
        assert_eq!(parse_provider_startup_timeout(Some("invalid")), def);
    }
}
