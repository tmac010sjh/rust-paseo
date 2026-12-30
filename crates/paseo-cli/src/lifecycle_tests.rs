use super::*;
use crate::args::GlobalArgs;
use crate::target::DaemonTarget;
use paseo_daemon::lifecycle::pid::{PidLockInfo, boot_id, process_identity};
use serde_json::json;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

fn local_home(path: &Path) -> DaemonTarget {
    DaemonTarget::Local {
        home: path.to_path_buf(),
    }
}

fn current_instance() -> serde_json::Value {
    let identity = process_identity(std::process::id()).unwrap();
    json!({
        "pid": identity.pid,
        "processStartTicks": identity.start_ticks,
        "bootId": identity.boot_id,
        "uid": identity.uid,
    })
}

fn lock_info(pid: u32) -> PidLockInfo {
    PidLockInfo {
        pid,
        started_at: "2026-01-01T00:00:00Z".into(),
        hostname: "test-host".into(),
        uid: unsafe { libc::geteuid() },
        listen: Some("127.0.0.1:0".into()),
        unix_socket: None,
        server_id: None,
        desktop_managed: None,
        heartbeat: None,
        boot_id: Some(boot_id().unwrap()),
        process_start_ticks: None,
    }
}

struct ChildGuard(Option<Child>);

impl ChildGuard {
    fn id(&self) -> u32 {
        self.0.as_ref().unwrap().id()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.0.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn sleeping_child(ignore_sigterm: bool) -> ChildGuard {
    let mut command = Command::new("/bin/sleep");
    command
        .arg("30")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if ignore_sigterm {
        // SAFETY: only installs a signal disposition in the child between fork and exec.
        unsafe {
            command.pre_exec(|| {
                if libc::signal(libc::SIGTERM, libc::SIG_IGN) == libc::SIG_ERR {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    ChildGuard(Some(command.spawn().unwrap()))
}

fn write_owned_child(home: &Path, child: &ChildGuard) {
    let identity = process_identity(child.id()).unwrap();
    let mut info = lock_info(child.id());
    info.uid = identity.uid;
    info.boot_id = Some(identity.boot_id);
    info.process_start_ticks = Some(identity.start_ticks);
    std::fs::write(home.join("paseo.pid"), serde_json::to_vec(&info).unwrap()).unwrap();
}

#[test]
fn lifecycle_pure_helpers_check_target_identity_and_timeout_boundaries() {
    let home = Path::new("/tmp/paseo-test-home");
    assert_eq!(local(&local_home(home)).unwrap(), home);
    assert_eq!(
        local(&DaemonTarget::Endpoint {
            address: "ws://example".into()
        })
        .unwrap_err()
        .code,
        "LOCAL_OPERATION"
    );
    assert_eq!(duration(1.25).unwrap(), Duration::from_secs_f64(1.25));
    assert_eq!(duration(f64::NAN).unwrap_err().code, "INVALID_TIMEOUT");
    assert_eq!(duration(-1.0).unwrap_err().code, "INVALID_TIMEOUT");

    let alive = current_instance();
    assert!(is_alive(&alive));
    for value in [
        json!({}),
        json!({"pid":0}),
        json!({"pid":u64::MAX}),
        json!({"pid":999_999_999}),
        json!({"pid":std::process::id(),"processStartTicks":"0"}),
        json!({"pid":std::process::id(),"bootId":"wrong"}),
        json!({"pid":std::process::id(),"uid":u64::MAX}),
    ] {
        assert!(!is_alive(&value), "unexpectedly accepted {value}");
    }

    let info = lock_info(std::process::id());
    assert_eq!(started(&info, home, "started")["action"], "started");
    assert_eq!(started(&info, home, "started")["listen"], "127.0.0.1:0");
    assert!(
        !owned(&info),
        "the lifecycle must not signal its own test process"
    );
}

#[test]
fn ownership_reader_and_home_lock_report_missing_invalid_and_busy_states() {
    let home = tempfile::tempdir().unwrap();
    assert_eq!(read_owned(home.path()).unwrap(), None);
    std::fs::write(home.path().join("paseo.pid"), "not-json").unwrap();
    assert_eq!(
        read_owned(home.path()).unwrap_err().code,
        "DAEMON_FOREIGN_INSTANCE"
    );
    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::to_vec(&lock_info(std::process::id())).unwrap(),
    )
    .unwrap();
    assert_eq!(
        read_owned(home.path()).unwrap().unwrap().pid,
        std::process::id()
    );

    assert!(!home_locked(home.path()).unwrap());
    let lock_path = home.path().join("paseo.pid.lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&lock_path)
        .unwrap();
    let result = unsafe {
        libc::flock(
            std::os::fd::AsRawFd::as_raw_fd(&file),
            libc::LOCK_EX | libc::LOCK_NB,
        )
    };
    assert_eq!(result, 0);
    assert!(home_locked(home.path()).unwrap());
    unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_UN) };
}

#[tokio::test]
async fn start_stop_reject_remote_invalid_options_and_missing_daemons_without_side_effects() {
    let remote = DaemonTarget::Endpoint {
        address: "ws://127.0.0.1:1".into(),
    };
    assert_eq!(
        start(&remote, 1.0, None, false, &GlobalArgs::default())
            .await
            .unwrap_err()
            .code,
        "LOCAL_OPERATION"
    );
    assert_eq!(
        stop(&remote, 1.0, false, false, 1.0)
            .await
            .unwrap_err()
            .code,
        "LOCAL_OPERATION"
    );

    let home = tempfile::tempdir().unwrap();
    let target = local_home(home.path());
    assert_eq!(
        start(&target, f64::NAN, None, false, &GlobalArgs::default())
            .await
            .unwrap_err()
            .code,
        "INVALID_TIMEOUT"
    );
    assert_eq!(
        start(
            &target,
            1.0,
            Some("not-an-address"),
            false,
            &GlobalArgs::default()
        )
        .await
        .unwrap_err()
        .code,
        "INVALID_LISTEN"
    );
    assert_eq!(
        start(
            &target,
            1.0,
            Some("0.0.0.0:1"),
            false,
            &GlobalArgs::default()
        )
        .await
        .unwrap_err()
        .code,
        "INVALID_LISTEN"
    );
    let child = sleeping_child(false);
    write_owned_child(home.path(), &child);
    assert_eq!(
        start(&target, 0.02, None, false, &GlobalArgs::default())
            .await
            .unwrap_err()
            .code,
        "DAEMON_NOT_READY"
    );
    assert!(process_identity(child.id()).is_ok());
    let child_pid = child.id();
    drop(child);
    assert_eq!(
        stop(&target, f64::NAN, false, false, 1.0)
            .await
            .unwrap_err()
            .code,
        "INVALID_TIMEOUT"
    );
    assert_eq!(
        stop(&target, 1.0, true, true, 1.0).await.unwrap_err().code,
        "INVALID_STOP_OPTIONS"
    );
    assert_eq!(
        stop(&target, 1.0, false, true, 1.0).await.unwrap_err().code,
        "TERMINALS_KEEP_UNSUPPORTED"
    );
    assert_eq!(
        stop(&target, 1.0, false, false, 1.0).await.unwrap(),
        json!({"action":"not_running","pid":child_pid,"forced":false,"usedLifecycleRpc":false})
    );
}

#[tokio::test]
async fn stop_signals_only_owned_child_and_force_escalates_after_timeout() {
    let home = tempfile::tempdir().unwrap();
    let target = local_home(home.path());
    let child = sleeping_child(false);
    write_owned_child(home.path(), &child);
    let result = stop(&target, 1.0, false, false, 1.0).await.unwrap();
    assert_eq!(result["action"], "stopped");
    assert_eq!(result["pid"], child.id());
    assert_eq!(result["forced"], false);
    drop(child);

    let child = sleeping_child(true);
    write_owned_child(home.path(), &child);
    let result = stop(&target, 0.02, true, false, 1.0).await.unwrap();
    assert_eq!(result["action"], "stopped");
    assert_eq!(result["pid"], child.id());
    assert_eq!(result["forced"], true);
}

#[tokio::test]
async fn stop_refuses_malformed_and_foreign_pid_records() {
    let home = tempfile::tempdir().unwrap();
    let target = local_home(home.path());
    std::fs::write(home.path().join("paseo.pid"), "{} ").unwrap();
    assert_eq!(
        stop(&target, 1.0, false, false, 1.0)
            .await
            .unwrap_err()
            .code,
        "DAEMON_FOREIGN_INSTANCE"
    );
    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::to_vec(&lock_info(999_999_999)).unwrap(),
    )
    .unwrap();
    assert_eq!(
        stop(&target, 1.0, false, false, 1.0).await.unwrap(),
        json!({"action":"not_running","pid":999_999_999_u32,"forced":false,"usedLifecycleRpc":false})
    );
}

#[test]
fn lifecycle_output_is_safe_for_table_and_quiet_modes() {
    let data = json!({"daemon":"ready"});
    let render = |data, args| {
        crate::output::CommandOutput {
            data,
            quiet_ids: vec!["daemon".to_owned()],
            columns: vec![],
        }
        .render(args)
    };
    let default_args = GlobalArgs::default();
    assert!(render(data.clone(), &default_args).contains("daemon"));
    assert_eq!(
        render(
            data,
            &GlobalArgs {
                quiet: true,
                ..Default::default()
            }
        ),
        "daemon"
    );
}

#[tokio::test]
async fn start_timeout_with_held_lock_and_home_lock_errors() {
    let quiet = GlobalArgs {
        quiet: true,
        ..Default::default()
    };
    let home = tempfile::tempdir().unwrap();
    let lock_path = home.path().join("paseo.pid.lock");
    std::fs::write(&lock_path, "").unwrap();
    assert!(!home_locked(home.path()).unwrap());
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .unwrap();
    let locked = unsafe {
        libc::flock(
            std::os::fd::AsRawFd::as_raw_fd(&file),
            libc::LOCK_EX | libc::LOCK_NB,
        )
    };
    assert_eq!(locked, 0);
    let target = local_home(home.path());
    assert_eq!(
        start(&target, 0.08, None, false, &quiet)
            .await
            .unwrap_err()
            .code,
        "DAEMON_NOT_READY"
    );
    unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&file), libc::LOCK_UN) };

    let bad_home = tempfile::tempdir().unwrap();
    std::fs::create_dir(bad_home.path().join("paseo.pid.lock")).unwrap();
    assert_eq!(
        home_locked(bad_home.path()).unwrap_err().code,
        "DAEMON_HOME_ERROR"
    );
    assert!(!home_locked(&bad_home.path().join("missing")).unwrap());
}

#[cfg(target_os = "linux")]
#[test]
fn reaped_between_proc_open_and_read_requires_a_fresh_negative_identity_check() {
    use std::{fs::File, io::Read, os::unix::process::ExitStatusExt};

    let home = tempfile::tempdir().unwrap();
    let mut child = sleeping_child(false);
    write_owned_child(home.path(), &child);
    let owner = read_owned(home.path()).unwrap().unwrap();
    let path = format!("/proc/{}/stat", owner.pid);
    let mut stat = File::open(&path).unwrap();
    let mut second = File::open(&path).unwrap();
    signal(home.path(), &owner, libc::SIGTERM).unwrap();
    let status = child.0.as_mut().unwrap().wait().unwrap();
    assert_eq!(status.signal(), Some(libc::SIGTERM));
    assert!(!Path::new(&path).try_exists().unwrap());
    let read_error = |file: &mut File| file.read(&mut [0; 64]).unwrap_err();
    let gone = read_error(&mut stat);
    assert_eq!(gone.raw_os_error(), Some(libc::ESRCH));
    assert!(!recheck_owner_after_signal(&owner, gone).unwrap());
    assert_eq!(read_owned(home.path()).unwrap().as_ref(), Some(&owner));

    let mut write_only = File::create(home.path().join("write-only")).unwrap();
    let bad_fd = read_error(&mut write_only);
    assert_eq!(bad_fd.raw_os_error(), Some(libc::EBADF));
    let expected = CliError::new("DAEMON_REPLACED", "Cannot verify daemon process identity");
    assert_eq!(
        recheck_owner_after_signal(&owner, bad_fd).unwrap_err(),
        expected
    );

    let live = sleeping_child(false);
    write_owned_child(home.path(), &live);
    let replacement = read_owned(home.path()).unwrap().unwrap();
    let stale = read_error(&mut second);
    assert_eq!(stale.raw_os_error(), Some(libc::ESRCH));
    assert_eq!(
        recheck_owner_after_signal(&replacement, stale).unwrap_err(),
        expected
    );
    assert!(replacement.owner_running().unwrap());
}

#[tokio::test]
async fn stop_covers_foreign_instance_unconfirmed_and_signal_errors() {
    let home = tempfile::tempdir().unwrap();
    let target = local_home(home.path());

    // Owner running but identity incomplete -> foreign instance.
    let child = sleeping_child(false);
    let identity = process_identity(child.id()).unwrap();
    let mut info = lock_info(child.id());
    info.uid = identity.uid;
    info.boot_id = Some(identity.boot_id);
    info.process_start_ticks = None;
    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::to_vec(&info).unwrap(),
    )
    .unwrap();
    assert_eq!(
        stop(&target, 1.0, false, false, 1.0)
            .await
            .unwrap_err()
            .code,
        "DAEMON_FOREIGN_INSTANCE"
    );
    drop(child);

    // Force disabled leaves a SIGTERM-ignoring daemon unconfirmed.
    let child = sleeping_child(true);
    write_owned_child(home.path(), &child);
    assert_eq!(
        stop(&target, 0.02, false, false, 1.0)
            .await
            .unwrap_err()
            .code,
        "STOP_NOT_CONFIRMED"
    );

    // Invalid signal number reports a signalling failure after pinning.
    let child2 = sleeping_child(false);
    write_owned_child(home.path(), &child2);
    let instance = read_owned(home.path()).unwrap().unwrap();
    assert_eq!(
        signal(home.path(), &instance, 9999).unwrap_err().code,
        "DAEMON_SIGNAL_FAILED"
    );

    // Changed ownership record between planning and signalling is rejected.
    std::fs::write(
        home.path().join("paseo.pid"),
        serde_json::to_vec(&lock_info(std::process::id())).unwrap(),
    )
    .unwrap();
    assert_eq!(
        signal(home.path(), &instance, libc::SIGTERM)
            .unwrap_err()
            .code,
        "DAEMON_REPLACED"
    );
    assert_eq!(
        wait_exit(home.path(), &instance, Duration::from_millis(50))
            .await
            .unwrap_err()
            .code,
        "DAEMON_REPLACED"
    );
    drop(child);
    drop(child2);
}

#[tokio::test]
async fn serve_reports_bind_failure_and_foreground_start_collects_output() {
    let quiet = GlobalArgs {
        quiet: true,
        ..Default::default()
    };
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let home = tempfile::tempdir().unwrap();
    assert_eq!(
        serve(home.path(), address, Some(&quiet))
            .await
            .unwrap_err()
            .code,
        "DAEMON_SERVE_FAILED"
    );
    drop(listener);

    // Foreground start drives serve until the timeout drops it after startup.
    let home = tempfile::tempdir().unwrap();
    let target = local_home(home.path());
    let result = tokio::time::timeout(
        Duration::from_millis(600),
        start(&target, 1.0, Some("127.0.0.1:0"), true, &quiet),
    )
    .await;
    assert!(result.is_err());
}

#[test]
fn ownership_checks_reject_untrusted_records_before_touching_the_child() {
    let home = tempfile::tempdir().unwrap();
    let mut child = ChildGuard(Some(
        Command::new("/bin/sleep")
            .arg("30")
            .env_clear()
            .env("HOME", home.path())
            .current_dir(home.path())
            .spawn()
            .unwrap(),
    ));
    write_owned_child(home.path(), &child);
    let original = read_owned(home.path()).unwrap().unwrap();
    assert!(owned(&original));
    for case in ["init", "uid", "boot", "start"] {
        let mut info = original.clone();
        match case {
            "init" => info.pid = 1,
            "uid" => info.uid ^= 1,
            "boot" => info.boot_id = Some("other-boot".into()),
            "start" => info.process_start_ticks = Some("0".into()),
            _ => unreachable!(),
        }
        assert!(!owned(&info));
        // Signal zero is a permission probe, never a request to stop a process.
        assert_eq!(
            signal(home.path(), &info, 0).unwrap_err().code,
            "DAEMON_REPLACED"
        );
        assert!(child.0.as_mut().unwrap().try_wait().unwrap().is_none());
        assert_eq!(read_owned(home.path()).unwrap().as_ref(), Some(&original));
    }
    signal(home.path(), &original, 0).unwrap();
    assert!(child.0.as_mut().unwrap().try_wait().unwrap().is_none());
}

#[tokio::test]
async fn silent_start_reuses_an_existing_ready_endpoint_without_replacing_the_lock() {
    let _guard = crate::test_env_lock().lock().await;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    let home = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut instance = current_instance();
    instance["listen"] = json!(listener.local_addr().unwrap().to_string());
    let file = home.path().join("paseo.pid");
    std::fs::write(&file, instance.to_string()).unwrap();
    let peer = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        let hello = ws.next().await.unwrap().unwrap();
        let hello: Value = serde_json::from_str(hello.to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        assert!(hello.get("auth").is_none());
        ws.send(Message::text(json!({"type":"session","message":{"type":"status","payload":{"status":"server_info"}}}).to_string())).await.unwrap();
    };
    let target = local_home(home.path());
    let global = GlobalArgs::default();
    let (result, ()) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(start_silent(&target, 4.0, None, &global), peer)
    })
    .await
    .unwrap();
    result.unwrap();
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        instance.to_string()
    );
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 1);
}

#[cfg(target_os = "linux")]
#[path = "pidfd_handover_tests.rs"]
mod pidfd_handover;
