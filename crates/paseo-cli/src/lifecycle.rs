//! Single-binary local lifecycle. Signal only a process whose persisted Linux identity still matches.
use crate::{
    CliError,
    args::GlobalArgs,
    client::{Client, read_instance},
    output::CommandOutput,
    target::DaemonTarget,
};
use fs2::FileExt;
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::{
        fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
        process::CommandExt,
    },
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const OWNER: &str = "rust-cli-daemon.json";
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
fn process_stat(pid: u32) -> Option<(String, bool)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let parts: Vec<_> = stat.rsplit_once(')')?.1.split_whitespace().collect();
    Some((
        parts.get(19)?.to_string(),
        !matches!(*parts.first()?, "Z" | "X"),
    ))
}
pub fn is_alive(instance: &Value) -> bool {
    let Some(pid) = instance["pid"].as_u64().and_then(|n| u32::try_from(n).ok()) else {
        return false;
    };
    let Some((ticks, live)) = process_stat(pid) else {
        return false;
    };
    live && instance["startTicks"]
        .as_str()
        .is_none_or(|expected| expected == ticks)
}
fn owned(instance: &Value) -> bool {
    let Some(pid) = instance["pid"].as_u64().and_then(|n| u32::try_from(n).ok()) else {
        return false;
    };
    if pid <= 1
        || pid == std::process::id()
        || instance["owner"] != "rust-paseo-cli"
        || !is_alive(instance)
    {
        return false;
    }
    let Some((ticks, _)) = process_stat(pid) else {
        return false;
    };
    let Ok(boot) = std::fs::read_to_string("/proc/sys/kernel/random/boot_id") else {
        return false;
    };
    let Ok(exe) = std::fs::metadata(format!("/proc/{pid}/exe")) else {
        return false;
    };
    instance["startTicks"] == ticks
        && instance["bootId"] == boot.trim()
        && instance["exeDevice"].as_u64() == Some(exe.dev())
        && instance["exeInode"].as_u64() == Some(exe.ino())
}
fn read_owned(home: &Path) -> Result<Option<Value>, CliError> {
    match std::fs::read(home.join(OWNER)) {
        Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|_| {
            error(
                "DAEMON_INVALID_INSTANCE",
                "Invalid CLI daemon ownership record",
            )
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(error(
            "DAEMON_INSTANCE_READ_FAILED",
            "Cannot read CLI daemon ownership record",
        )),
    }
}
fn private_file(path: &Path) -> Result<File, CliError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot open private daemon file"))
}
fn publish(home: &Path, name: &str, value: &Value) -> Result<(), CliError> {
    let temporary = home.join(format!(".{name}.{}.tmp", std::process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot publish daemon instance"))?;
    let result = (|| {
        writeln!(file, "{value}")?;
        file.sync_all()?;
        std::fs::rename(&temporary, home.join(name))
    })();
    let _ = std::fs::remove_file(temporary);
    result.map_err(|_| error("DAEMON_HOME_ERROR", "Cannot publish daemon instance"))
}
fn remove_record(home: &Path, name: &str, instance: &Value) {
    if let Ok(bytes) = std::fs::read(home.join(name)) {
        if serde_json::from_slice::<Value>(&bytes).ok().as_ref() == Some(instance) {
            let _ = std::fs::remove_file(home.join(name));
        }
    }
}
fn output(data: Value, global: &GlobalArgs) {
    let text = CommandOutput {
        data,
        quiet_ids: vec!["daemon".into()],
        columns: vec![],
    }
    .render(global);
    if !text.is_empty() {
        println!("{text}");
    }
}

pub async fn start(
    target: &DaemonTarget,
    seconds: f64,
    listen: Option<&str>,
    foreground: bool,
    global: &GlobalArgs,
) -> Result<(), CliError> {
    let home = local(target)?;
    if let Some(instance) = read_instance(home)? {
        if is_alive(&instance) {
            Client::connect(target, home).await?;
            output(
                json!({"action":"already_running","home":home,"pid":instance["pid"],"listen":instance["listen"],"logPath":home.join("daemon.log")}),
                global,
            );
            return Ok(());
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
    std::fs::create_dir_all(home)
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot create daemon home"))?;
    let log = OpenOptions::new()
        .append(true)
        .create(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW)
        .open(home.join("daemon.log"))
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot open daemon log"))?;
    let exe = std::env::current_exe()
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot resolve CLI executable"))?;
    let mut child = Command::new(exe)
        .arg("--home")
        .arg(home)
        .arg("daemon-serve")
        .arg("--listen")
        .arg(address.to_string())
        .env_remove("PASEO_HOST")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(log))
        .process_group(0)
        .spawn()
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot spawn daemon process"))?;
    let limit = Duration::try_from_secs_f64(seconds)
        .map_err(|_| error("INVALID_TIMEOUT", "Invalid start timeout"))?;
    let started = Instant::now();
    loop {
        if let Some(instance) = read_owned(home)? {
            if owned(&instance) && Client::connect(target, home).await.is_ok() {
                output(
                    json!({"action":"started","home":home,"pid":instance["pid"],"listen":instance["listen"],"logPath":home.join("daemon.log")}),
                    global,
                );
                return Ok(());
            }
        }
        if child
            .try_wait()
            .map_err(|_| error("DAEMON_START_FAILED", "Cannot observe daemon process"))?
            .is_some()
        {
            // A simultaneous start may have won the home lock. Observe it without stealing ownership.
            if let Some(instance) = read_owned(home)? {
                if owned(&instance) && Client::connect(target, home).await.is_ok() {
                    output(
                        json!({"action":"already_running","home":home,"pid":instance["pid"],"listen":instance["listen"],"logPath":home.join("daemon.log")}),
                        global,
                    );
                    return Ok(());
                }
            }
            return Err(error(
                "DAEMON_START_FAILED",
                "Daemon exited before readiness; inspect the selected home's daemon.log",
            ));
        }
        if started.elapsed() >= limit {
            // This Child is still our unreaped process, so PID reuse is impossible.
            unsafe {
                libc::kill(child.id() as i32, libc::SIGTERM);
            }
            return Err(error(
                "DAEMON_NOT_READY",
                "Daemon did not become ready before the start timeout",
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub async fn serve(
    home: &Path,
    listen: std::net::SocketAddr,
    global: Option<&GlobalArgs>,
) -> Result<(), CliError> {
    if !listen.ip().is_loopback() {
        return Err(error("INVALID_LISTEN", "Daemon must listen on loopback"));
    }
    std::fs::create_dir_all(home)
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot create daemon home"))?;
    std::fs::set_permissions(home, std::fs::Permissions::from_mode(0o700))
        .map_err(|_| error("DAEMON_HOME_ERROR", "Cannot secure daemon home"))?;
    let _lock = private_file(&home.join("rust-cli-daemon.lock"))?;
    _lock.try_lock_exclusive().map_err(|_| {
        error(
            "DAEMON_ALREADY_RUNNING",
            "Another CLI daemon owns this home",
        )
    })?;
    if let Some(instance) = read_instance(home)? {
        if is_alive(&instance) {
            return Err(error(
                "DAEMON_ALREADY_RUNNING",
                "A daemon already owns this home",
            ));
        }
    }
    // Never overwrite another implementation's instance file, even if its PID is stale.
    if home.join("paseo.pid").exists() {
        let previous = read_owned(home)?.ok_or_else(|| {
            error(
                "DAEMON_FOREIGN_INSTANCE",
                "Home has a foreign daemon instance record",
            )
        })?;
        remove_record(home, "paseo.pid", &previous);
        if home.join("paseo.pid").exists() {
            return Err(error(
                "DAEMON_FOREIGN_INSTANCE",
                "Home has a foreign daemon instance record",
            ));
        }
    }
    let socket = home.join("rust-cli.sock");
    if socket.exists() {
        use std::os::unix::fs::FileTypeExt;
        if read_owned(home)?.is_none()
            || !std::fs::symlink_metadata(&socket).is_ok_and(|m| m.file_type().is_socket())
        {
            return Err(error(
                "DAEMON_SOCKET_EXISTS",
                "Refusing to replace an existing socket",
            ));
        }
        std::fs::remove_file(&socket)
            .map_err(|_| error("DAEMON_SOCKET_EXISTS", "Cannot remove stale CLI socket"))?;
    }
    let dispatcher = SessionDispatcher::open(home)
        .await
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot open daemon storage"))?;
    let token = match dispatcher
        .storage()
        .home
        .read_local_credential()
        .await
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot read local credential"))?
    {
        Some(token) => token,
        None => dispatcher
            .storage()
            .home
            .rotate_local_credential()
            .await
            .map_err(|_| error("DAEMON_START_FAILED", "Cannot initialize local credential"))?,
    };
    let credential = LocalCredential::from_token(&token)
        .map_err(|_| error("DAEMON_START_FAILED", "Invalid local credential"))?;
    let mut config = SessionServerConfig::default();
    config.transport.listen = listen;
    config.transport.unix_socket = Some(socket.clone());
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| error("SIGNAL_FAILED", "Cannot listen for terminate"))?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(|_| error("SIGNAL_FAILED", "Cannot listen for interrupt"))?;
    let info = dispatcher.initial_state()["payload"].clone();
    let server = SessionServer::bind(config, dispatcher, credential)
        .await
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot bind daemon listeners"))?;
    let pid = std::process::id();
    let exe = std::fs::metadata(format!("/proc/{pid}/exe"))
        .map_err(|_| error("DAEMON_START_FAILED", "Cannot identify daemon process"))?;
    let started_at = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now())
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let instance = json!({"owner":"rust-paseo-cli","pid":pid,"startedAt":started_at,"uid":unsafe { libc::geteuid() },
        "hostname":std::env::var("HOSTNAME").unwrap_or_else(|_|"localhost".into()),"serverId":info["serverId"],"listen":format!("unix://{}",socket.display()),"tcpListen":format!("ws://{}/ws",server.local_addr()),
        "startTicks":process_stat(pid).unwrap().0,"bootId":std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap_or_default().trim(),"exeDevice":exe.dev(),"exeInode":exe.ino()});
    publish(home, OWNER, &instance)?;
    publish(home, "paseo.pid", &instance)?;
    if let Some(global) = global {
        output(
            json!({"action":"started","home":home,"pid":pid,"listen":instance["listen"],"logPath":home.join("daemon.log")}),
            global,
        );
    }
    tokio::select! { _ = terminate.recv() => {}, _ = interrupt.recv() => {} }
    let result = server
        .shutdown()
        .await
        .map_err(|_| error("DAEMON_STOP_FAILED", "Daemon shutdown failed"));
    remove_record(home, "paseo.pid", &instance);
    remove_record(home, OWNER, &instance);
    result
}

pub async fn stop(
    target: &DaemonTarget,
    seconds: f64,
    force: bool,
    keep_terminals: bool,
    kill_seconds: f64,
) -> Result<Value, CliError> {
    let home = local(target)?;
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
        if read_instance(home)?.as_ref().is_some_and(is_alive) {
            return Err(error(
                "DAEMON_FOREIGN_INSTANCE",
                "Refusing to stop a daemon not owned by this CLI",
            ));
        }
        return Ok(
            json!({"action":"not_running","pid":null,"forced":false,"usedLifecycleRpc":false}),
        );
    };
    if !is_alive(&instance) {
        remove_record(home, "paseo.pid", &instance);
        remove_record(home, OWNER, &instance);
        return Ok(
            json!({"action":"not_running","pid":instance["pid"],"forced":false,"usedLifecycleRpc":false}),
        );
    }
    if !owned(&instance) {
        return Err(error(
            "DAEMON_REPLACED",
            "Daemon process identity changed; refusing to signal it",
        ));
    }
    signal(&instance, libc::SIGTERM)?;
    let stopped = wait_exit(home, &instance, seconds).await?;
    let mut forced = false;
    if !stopped && force {
        signal(&instance, libc::SIGKILL)?;
        forced = true;
    }
    if !stopped && (!force || !wait_exit(home, &instance, kill_seconds).await?) {
        return Err(error(
            "STOP_NOT_CONFIRMED",
            "Timed out waiting for daemon shutdown",
        ));
    }
    remove_record(home, "paseo.pid", &instance);
    remove_record(home, OWNER, &instance);
    Ok(json!({"action":"stopped","pid":instance["pid"],"forced":forced,"usedLifecycleRpc":false}))
}
fn signal(instance: &Value, signal: i32) -> Result<(), CliError> {
    if !owned(instance) {
        return Err(error(
            "DAEMON_REPLACED",
            "Daemon process identity changed; refusing to signal it",
        ));
    }
    // A pidfd pins process identity across the final check-to-signal boundary.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_pidfd_open,
            instance["pid"].as_u64().unwrap() as i32,
            0,
        )
    } as i32;
    if fd < 0 {
        return Err(error(
            "DAEMON_SIGNAL_FAILED",
            "Cannot pin daemon process for signalling",
        ));
    }
    let result = if owned(instance) {
        unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                fd,
                signal,
                std::ptr::null::<libc::siginfo_t>(),
                0,
            )
        }
    } else {
        -1
    };
    unsafe {
        libc::close(fd);
    }
    if result < 0 {
        Err(error(
            "DAEMON_SIGNAL_FAILED",
            "Cannot signal the owned daemon",
        ))
    } else {
        Ok(())
    }
}
async fn wait_exit(home: &Path, instance: &Value, seconds: f64) -> Result<bool, CliError> {
    let limit = Duration::try_from_secs_f64(seconds)
        .map_err(|_| error("INVALID_TIMEOUT", "Invalid stop timeout"))?;
    let started = Instant::now();
    while is_alive(instance) {
        if let Some(current) = read_owned(home)? {
            if current != *instance {
                return Err(error(
                    "DAEMON_REPLACED",
                    "Daemon ownership changed while stopping",
                ));
            }
        }
        if started.elapsed() >= limit {
            return Ok(false);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(true)
}
