use super::*;
use paseo_daemon::lifecycle::pid::{process_identity, read_pid_lock};
use serde_json::json;
use std::{
    fs::{self, File},
    io::{self, Read},
    net::TcpListener,
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::PermissionsExt,
    },
    process::Stdio,
    time::{Duration, Instant},
};

fn invoke(home: &Home, args: &[&str]) -> Value {
    let out = home.run(args);
    assert_eq!(
        out.status.code(),
        Some(0),
        "command {} ({})",
        args[0],
        failure_category(&out.stderr)
    );
    assert!(out.stderr.is_empty());
    serde_json::from_slice(&out.stdout).unwrap()
}

// Keep pairing data, peer errors and paths out of assertion output. In
// particular, identity lookup and ownership changes share one error code.
fn failure_category(stderr: &[u8]) -> &'static str {
    let Ok(doc) = serde_json::from_slice::<Value>(stderr) else {
        return "no structured error";
    };
    let error = &doc["error"];
    match error["code"].as_str() {
        Some("DAEMON_REPLACED") => match error["message"].as_str() {
            Some("Cannot verify daemon process identity") => "identity unavailable",
            Some("Daemon ownership changed while stopping") => "owner changed during stop",
            Some("Daemon identity changed; refusing to signal it") => "owner changed before signal",
            _ => "unspecified ownership error",
        },
        Some("DAEMON_FOREIGN_INSTANCE") => "foreign or invalid owner",
        Some("DAEMON_SIGNAL_FAILED") => "signal failed",
        Some("STOP_NOT_CONFIRMED") => "exit not confirmed",
        _ => "other failure",
    }
}

fn owner(home: &Home) -> u32 {
    let lock = read_pid_lock(home.path()).unwrap().unwrap();
    assert!(lock.owner_running().unwrap());
    let status = invoke(home, &["daemon", "status", "--json"]);
    assert_eq!(status["localDaemon"], "running");
    assert_eq!(status["connectedDaemon"], "reachable");
    assert_eq!(status["pid"], lock.pid);
    assert_eq!(status["listen"], lock.listen.as_deref().unwrap());
    lock.pid
}
fn wait_for_exit(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_identity(pid).is_ok() {
        assert!(Instant::now() < deadline, "old daemon is still live");
        std::thread::sleep(Duration::from_millis(10));
    }
}

// Drain the terminal while the child is running. Keep pairing output out of diagnostics.
fn terminal(home: &Home, width: u16, columns: &str) -> String {
    let mut master = -1;
    let mut slave = -1;
    let size = libc::winsize {
        ws_row: 40,
        ws_col: width,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: both outputs are writable, and on success we own both new fds.
    let (mut master, slave) = unsafe {
        assert_eq!(
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                &size
            ),
            0
        );
        (File::from_raw_fd(master), File::from_raw_fd(slave))
    };
    for fd in [&master, &slave] {
        assert_eq!(
            unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) },
            0
        );
    }
    let child = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home.path())
        .arg("--home")
        .arg(home.path())
        .args(["onboard", "--relay", "--timeout", "15"])
        .env("COLUMNS", columns)
        .stdout(slave)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut text = Vec::new();
    let mut buf = [0; 4096];
    loop {
        match master.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => text.extend_from_slice(&buf[..n]),
            Err(err) if err.raw_os_error() == Some(libc::EIO) => break,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => panic!("PTY read: {err}"),
        }
        assert!(text.len() < 256 * 1024);
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty());
    String::from_utf8(text).unwrap_or_else(|_| panic!("terminal output is not UTF-8"))
}

#[test]
fn relay_reload_replaces_the_owned_process_and_honors_tty_width() {
    let relay = TcpListener::bind("127.0.0.1:0").unwrap();
    let home = Home::new();
    let config = home.path().join("config.json");
    fs::write(
        &config,
        json!({"version":1,"daemon":{"relay":{
        "enabled":false, "endpoint":relay.local_addr().unwrap().to_string(),
        "useTls":false, "publicEndpoint":"relay.test.invalid:443", "publicUseTls":true
    }}, "preserve":42})
        .to_string(),
    )
    .unwrap();
    let plain = home.run(&[
        "onboard",
        "--port",
        "0",
        "--no-relay",
        "--no-mcp",
        "--hostnames",
        "true",
        "--voice",
        "disable",
        "--timeout",
        "15",
    ]);
    assert_eq!(plain.status.code(), Some(0));
    assert!(plain.stderr.is_empty());
    assert!(
        plain
            .stdout
            .starts_with(b"Relay pairing skipped because --no-relay was provided.\nNext steps:")
    );
    let old = owner(&home);
    let changed = invoke(
        &home,
        &["onboard", "--relay", "--timeout", "15", "--format", "json"],
    );
    assert_eq!(changed["alreadyRunning"], true);
    assert_eq!(changed["relayEnabled"], true);
    let new = owner(&home);
    assert_ne!(old, new);
    assert_eq!(changed["pid"], new);
    wait_for_exit(old);
    let persisted: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    assert_eq!(persisted["daemon"]["hostnames"], true);
    assert_eq!(persisted["daemon"]["listen"], "127.0.0.1:0");
    assert_eq!(persisted["daemon"]["relay"]["enabled"], true);
    assert_eq!(persisted["daemon"]["mcp"]["enabled"], false);
    assert_eq!(persisted["features"]["voiceMode"]["enabled"], false);
    assert_eq!(persisted["preserve"], 42);
    assert_eq!(
        config.metadata().unwrap().permissions().mode() & 0o777,
        0o600
    );
    for (width, columns, want_qr, note) in [
        (0, "bad", false, "terminal width could not be detected"),
        (500, "10", false, "Resize the terminal"),
        (500, "bad", true, "Scan to pair:"),
    ] {
        let rendered = terminal(&home, width, columns);
        assert_eq!(rendered.contains("Scan to pair:"), want_qr);
        assert!(rendered.contains(note));
        assert!(rendered.contains("Pairing link:") && rendered.contains("#offer="));
        assert!(rendered.contains("Treat this pairing link like a password"));
    }
    assert_eq!(owner(&home), new);
    assert_eq!(
        invoke(&home, &["daemon", "stop", "--timeout", "10", "--json"])["forced"],
        false
    );
    wait_for_exit(new);
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert_eq!(
        invoke(&home, &["daemon", "status", "--json"])["localDaemon"],
        "stopped"
    );
}

#[test]
fn lost_stdout_never_restarts_a_ready_daemon_or_leaks_a_foreground_owner() {
    let home = Home::new();
    let broken = |args: &[&str]| {
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        let result = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .current_dir(home.path())
            .args(args)
            .stdout(writer)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(1), "{args:?}");
        assert!(!String::from_utf8_lossy(&result.stderr).contains("panicked"));
        result.stderr
    };
    let failure = |args: &[&str]| {
        let body = broken(args);
        let doc: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            doc,
            json!({"error":{"code":"OUTPUT_FAILED","message":"Cannot write output"}})
        );
    };
    let plain = b"Error: Cannot write output\n";
    assert_eq!(broken(&["onboard", "--help"]), plain);
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    failure(&["daemon", "start", "--listen", "127.0.0.1:0", "--json"]);
    let pid = owner(&home);
    failure(&["daemon", "start", "--json"]);
    assert_eq!(owner(&home), pid);
    // Persist the very same relay and listen settings before checking repeated
    // onboarding. This first change may itself require a legitimate reload.
    failure(&["onboard", "--no-relay", "--port", "0", "--json"]);
    let configured = owner(&home);
    let file = home.path().join("config.json");
    let snapshot = fs::read(&file).unwrap();
    let doc: Value = serde_json::from_slice(&snapshot).unwrap();
    assert_eq!(doc["daemon"]["relay"]["enabled"], false);
    assert_eq!(broken(&["onboard", "--no-relay", "--port", "0"]), plain);
    assert_eq!(owner(&home), configured);
    assert!(fs::read(file).unwrap() == snapshot);
    assert_eq!(
        invoke(&home, &["daemon", "stop", "--timeout", "10", "--json"])["forced"],
        false
    );
    wait_for_exit(configured);
    let body = broken(&[
        "daemon",
        "start",
        "--foreground",
        "--listen",
        "127.0.0.1:0",
        "--json",
    ]);
    let err: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(err["error"]["code"], "DAEMON_SERVE_FAILED");
    assert!(read_pid_lock(home.path()).unwrap().is_none());
    assert_eq!(
        invoke(&home, &["daemon", "status", "--json"])["localDaemon"],
        "stopped"
    );
}

#[tokio::test]
async fn start_takes_over_when_the_previous_owner_exits_during_its_probe() {
    use tokio::{process::Command, time::timeout};

    let home = Home::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = listener.local_addr().unwrap().to_string();
    // The old owner can only exit when this test closes its input. Simulate
    // the final accepted connection before its service goes away.
    let mut old = Command::new("/bin/cat")
        .env_clear()
        .env("HOME", home.path())
        .current_dir(home.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let id = process_identity(old.id().unwrap()).unwrap();
    let record = json!({"pid":id.pid,"uid":id.uid,"bootId":id.boot_id,
        "processStartTicks":id.start_ticks,"startedAt":"2026-12-01T00:00:00Z",
        "hostname":"fixture","listen":listen});
    fs::write(home.path().join("paseo.pid"), record.to_string()).unwrap();
    assert!(
        read_pid_lock(home.path())
            .unwrap()
            .unwrap()
            .owner_running()
            .unwrap()
    );
    let start = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home.path())
        .arg("--home")
        .arg(home.path())
        .args([
            "daemon",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--timeout",
            "15",
            "--json",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let (socket, _) = timeout(Duration::from_secs(8), listener.accept())
        .await
        .unwrap()
        .unwrap();
    let connection = tokio_tungstenite::accept_async(socket).await.unwrap();
    drop(old.stdin.take());
    assert_eq!(old.wait().await.unwrap().code(), Some(0));
    assert!(process_identity(id.pid).is_err());
    drop(connection);

    let output = timeout(Duration::from_secs(20), start.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["action"], "started");
    let replacement = owner(&home);
    assert_ne!(replacement, id.pid);
    assert_eq!(report["pid"], replacement);
    assert_ne!(report["listen"], listen);
    assert_eq!(
        report["listen"],
        read_pid_lock(home.path()).unwrap().unwrap().listen.unwrap()
    );
    let stopped = invoke(&home, &["daemon", "stop", "--timeout", "10", "--json"]);
    assert_eq!(stopped["pid"], replacement);
    assert_eq!(stopped["action"], "stopped");
    assert_eq!(stopped["forced"], false);
    wait_for_exit(replacement);
    assert!(read_pid_lock(home.path()).unwrap().is_none());
}
