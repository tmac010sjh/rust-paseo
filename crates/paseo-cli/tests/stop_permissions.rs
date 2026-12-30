#![cfg(target_os = "linux")]
//! Exercise real CLI commands under a restrictive Linux service policy.
use paseo_daemon::lifecycle::pid::{process_identity, read_pid_lock};
use serde_json::{Value, json};
use std::{
    fs,
    io::{self, Write},
    os::unix::{fs::PermissionsExt, process::CommandExt},
    process::Stdio,
    time::Duration,
};
use tokio::{process::Command, time::timeout};

fn deny_in_child(command: &mut Command, syscall: libc::c_long, arg1: Option<u32>) {
    use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};
    let op = |code: u32, jf, k| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    };
    let mut filter = vec![
        op(BPF_LD | BPF_W | BPF_ABS, 0, 0), // seccomp_data.nr
        op(
            BPF_JMP | BPF_JEQ | BPF_K,
            if arg1.is_some() { 3 } else { 1 },
            syscall as u32,
        ),
    ];
    if let Some(value) = arg1 {
        // Low word of seccomp_data.args[1] on little-endian Linux.
        filter.push(op(BPF_LD | BPF_W | BPF_ABS, 0, 24));
        filter.push(op(BPF_JMP | BPF_JEQ | BPF_K, 1, value));
    }
    filter.extend([
        op(
            BPF_RET | BPF_K,
            0,
            libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
        ),
        op(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_ALLOW),
    ]);
    // SAFETY: only the forked CLI child changes its policy. The array
    // remains live while the kernel copies it. No allocation before exec.
    unsafe {
        command.as_std_mut().pre_exec(move || {
            let program = libc::sock_fprog {
                len: filter.len() as u16,
                filter: filter.as_mut_ptr(),
            };
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0
                || libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) < 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

#[tokio::test]
async fn denied_pidfd_operations_leave_the_owner_alive_and_the_journal_intact() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let mut owner = Command::new("/bin/cat")
        .env_clear()
        .env("HOME", home)
        .current_dir(home)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let id = process_identity(owner.id().unwrap()).unwrap();
    let file = home.join("paseo.pid");
    let record = json!({"pid":id.pid, "uid":id.uid, "bootId":id.boot_id,
        "processStartTicks":id.start_ticks,"startedAt":"2026-12-01T00:00:00Z",
        "hostname":"fixture","listen":null})
    .to_string();
    fs::write(&file, &record).unwrap();
    assert!(
        read_pid_lock(home)
            .unwrap()
            .unwrap()
            .owner_running()
            .unwrap()
    );
    for (call, message) in [
        (
            libc::SYS_pidfd_open,
            "Cannot pin daemon process for signalling",
        ),
        (
            libc::SYS_pidfd_send_signal,
            "Cannot signal the owned daemon",
        ),
    ] {
        let (reader, mut writer) = io::pipe().unwrap();
        let mut cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        cli.env_clear()
            .env("HOME", home)
            .current_dir(home)
            .arg("--home")
            .arg(home)
            .args(["daemon", "stop", "--force", "--timeout", "1", "--json"])
            .stdin(reader)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        deny_in_child(&mut cli, call, None);
        let child = cli.spawn().unwrap();
        let pid = child.id().unwrap();
        drop(cli); // Release the parent's copy of the reader before checking EOF.
        let out = timeout(Duration::from_secs(5), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(out.stdout.is_empty());
        assert!(process_identity(pid).is_err());
        assert_eq!(
            writer.write(b"x").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stderr).unwrap(),
            json!({"error":{"code":"DAEMON_SIGNAL_FAILED","message":message}})
        );
        assert_eq!(fs::read_to_string(&file).unwrap(), record);
        assert_eq!(fs::read_dir(home).unwrap().count(), 1);
        assert!(owner.try_wait().unwrap().is_none());
        assert!(
            read_pid_lock(home)
                .unwrap()
                .unwrap()
                .owner_running()
                .unwrap()
        );
    }
    drop(owner.stdin.take());
    assert_eq!(
        timeout(Duration::from_secs(5), owner.wait())
            .await
            .unwrap()
            .unwrap()
            .code(),
        Some(0)
    );
    assert!(process_identity(id.pid).is_err());
}

async fn restricted_doctor(syscall: libc::c_long) -> std::process::Output {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    fs::set_permissions(home, fs::Permissions::from_mode(0o700)).unwrap();
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    cli.env_clear()
        .env("HOME", home)
        .env("PATH", home)
        .current_dir(home)
        .arg("--home")
        .arg(home)
        .args(["doctor", "--offline", "--json"])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    deny_in_child(&mut cli, syscall, None);
    let out = timeout(Duration::from_secs(5), cli.output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fs::read_dir(home).unwrap().count(), 0);
    out
}

#[tokio::test]
async fn denied_runtime_initialization_reports_an_error_without_writing_home() {
    let out = restricted_doctor(libc::SYS_epoll_create1).await;
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"error":{"code":"RUNTIME_FAILED","message":"Cannot initialize runtime"}})
    );
}

#[tokio::test]
async fn denied_filesystem_stats_skip_only_the_disk_diagnostic() {
    let out = restricted_doctor(libc::SYS_statfs).await;
    assert_eq!(out.status.code(), Some(0));
    assert!(out.stderr.is_empty());
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["ok"], true);
    let checks = report["checks"].as_array().unwrap();
    let check = |name: &str| checks.iter().find(|c| c["name"] == name).unwrap();
    assert_eq!(
        check("disk"),
        &json!({"name":"disk","status":"skipped","message":"Filesystem space is unavailable."})
    );
    assert_eq!(check("home")["status"], "ok");
    assert_eq!(check("processes")["status"], "ok");
    assert_eq!(check("providers")["status"], "warning");
}

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[path = "support/terminal.rs"]
mod terminal;

#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
#[tokio::test]
async fn denied_terminal_setup_or_input_poll_restores_the_original_mode() {
    #[cfg(target_arch = "aarch64")]
    let poll = libc::SYS_ppoll;
    #[cfg(target_arch = "x86_64")]
    let poll = libc::SYS_poll;
    for (call, arg, prompt) in [
        (libc::SYS_ioctl, libc::TCSETSF as u32, ""),
        (poll, 1, "New daemon password: \n"),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let config = home.join("config.json");
        let original = br#"{"version":1,"daemon":{"listen":"127.0.0.1:0"}}"#;
        fs::write(&config, original).unwrap();
        let (_master, slave) = terminal::open();
        let before = terminal::mode(&slave);
        assert_ne!(before.c_lflag & libc::ECHO, 0);
        let mut cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        cli.env_clear()
            .env("HOME", home)
            .current_dir(home)
            .arg("--home")
            .arg(home)
            .args(["daemon", "set-password", "--json"])
            .stdin(slave.try_clone().unwrap())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Deny only TCSETSF or the single-descriptor poll. Startup probes and
        // the initial isatty/tcgetattr calls must still succeed.
        deny_in_child(&mut cli, call, Some(arg));
        let child = cli.spawn().unwrap();
        let pid = child.id().unwrap();
        drop(cli);
        let result = timeout(Duration::from_secs(5), child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.status.code(), Some(1));
        assert!(process_identity(pid).is_err());
        assert!(result.stdout.is_empty());
        let diagnostic = result
            .stderr
            .strip_prefix(prompt.as_bytes())
            .expect("unexpected prompt");
        assert_eq!(
            serde_json::from_slice::<Value>(diagnostic).unwrap(),
            json!({"error":{"code":"PASSWORD_INPUT_FAILED","message":"Cannot read daemon password"}})
        );
        let after = terminal::mode(&slave);
        assert_eq!(after.c_lflag, before.c_lflag);
        assert_eq!(after.c_cc, before.c_cc);
        assert_eq!(fs::read(config).unwrap(), original);
        assert_eq!(fs::read_dir(home).unwrap().count(), 1);
    }
}

#[path = "stop_permissions/replacement.rs"]
mod replacement;

#[tokio::test]
async fn onboard_sync_failure_leaves_only_the_unchanged_original_document() {
    use std::os::unix::fs::MetadataExt;

    let root = tempfile::tempdir().unwrap();
    let home = root.path();
    let config = home.join("config.json");
    let original = br#"{"keep":42}"#;
    fs::write(&config, original).unwrap();
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    let before = config.metadata().unwrap();
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    cli.env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .arg("--home")
        .arg(home)
        .args(["onboard", "--port", "0", "--no-relay", "--json"])
        .stdin(Stdio::null())
        .kill_on_drop(true);
    deny_in_child(&mut cli, libc::SYS_fsync, None);
    let output = timeout(Duration::from_secs(8), cli.output())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stderr).unwrap(),
        json!({
            "error":{"code":"ONBOARD_CONFIG_WRITE_FAILED","message":"Cannot save daemon configuration"}
        })
    );
    let after = config.metadata().unwrap();
    assert_eq!((after.ino(), after.mode()), (before.ino(), before.mode()));
    assert_eq!(fs::read(config).unwrap(), original);
    assert_eq!(fs::read_dir(home).unwrap().count(), 1);
}
