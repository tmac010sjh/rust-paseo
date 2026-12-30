#![cfg(target_os = "linux")]
//! Keep the real daemon unready after it has registered its shutdown handler.
use paseo_daemon::lifecycle::pid::{process_identity, read_pid_lock};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    process::{ExitStatus, Stdio},
    time::{Duration, Instant},
};
use tokio::{process::Command, time::timeout};

fn descriptors() -> BTreeMap<u32, PathBuf> {
    let dir = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let target = fs::read_link(entry.path()).unwrap();
            (entry.file_name().to_str().unwrap().parse().unwrap(), target)
        })
        .filter(|(_, target)| target != &dir)
        .collect()
}

// This test binary has one test. It adopts the daemon after the CLI exits.
struct Adopted(i32);

impl Adopted {
    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        use std::os::unix::process::ExitStatusExt;

        let mut status = 0;
        loop {
            match unsafe { libc::waitpid(self.0, &mut status, libc::WNOHANG) } {
                0 => return Ok(None),
                -1 => {
                    let error = std::io::Error::last_os_error();
                    if error.kind() != std::io::ErrorKind::Interrupted {
                        return Err(error);
                    }
                }
                _ => {
                    self.0 = 0;
                    return Ok(Some(ExitStatus::from_raw(status)));
                }
            }
        }
    }
}

impl Drop for Adopted {
    fn drop(&mut self) {
        if self.0 > 0 && matches!(self.try_wait(), Ok(None)) {
            // The unreaped PID identifies our own child even if it just exited.
            unsafe {
                libc::kill(self.0, libc::SIGKILL);
                while libc::waitpid(self.0, std::ptr::null_mut(), 0) < 0
                    && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted
                {
                }
            }
        }
    }
}

#[tokio::test]
async fn onboard_times_out_before_readiness_and_reaps_the_stopped_daemon() {
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0,
        "{}",
        std::io::Error::last_os_error()
    );
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    // Warm the process waiter before recording open descriptors.
    assert_eq!(
        Command::new("/bin/true").status().await.unwrap().code(),
        Some(0)
    );
    let initial = descriptors();
    let projects = home.join("projects");
    fs::create_dir(&projects).unwrap();
    // The daemon reads the workspace label catalog before exposing a listener.
    // It has installed SIGTERM handling and published its pending PID by then.
    let gate = File::create(projects.join("workspace-labels.lock")).unwrap();
    gate.try_lock().unwrap();
    let started = Instant::now();
    let cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .arg("--home")
        .arg(home)
        .args(["--json", "onboard", "--no-relay", "--timeout", "2"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let cli_pid = cli.id().unwrap();
    let out = timeout(Duration::from_secs(10), cli.wait_with_output())
        .await
        .expect("onboard did not enforce its readiness deadline")
        .unwrap();
    let record = read_pid_lock(home)
        .unwrap()
        .expect("daemon reached startup");
    let mut daemon = Adopted(i32::try_from(record.pid).unwrap());
    assert!(daemon.try_wait().unwrap().is_none());
    assert!(record.owner_running().unwrap());
    assert_eq!(
        process_identity(record.pid).unwrap().process_group,
        record.pid
    );
    assert!(record.listen.is_none());
    assert!(record.unix_socket.is_none());
    assert!(started.elapsed() >= Duration::from_secs(2));
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"error":{"code":"ONBOARD_DAEMON_NOT_READY","message":"Daemon did not become ready for onboarding"}})
    );
    assert!(!Path::new(&format!("/proc/{cli_pid}")).try_exists().unwrap());
    let config = fs::read(home.join("config.json")).unwrap();
    let settings: Value = serde_json::from_slice(&config).unwrap();
    assert_eq!(settings["daemon"]["listen"], "127.0.0.1:0");
    assert_eq!(settings["daemon"]["relay"]["enabled"], false);
    gate.unlock().unwrap();
    drop(gate);
    let status = timeout(Duration::from_secs(8), async {
        loop {
            if let Some(status) = daemon.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("daemon did not stop after the startup gate was released");
    assert_eq!(status.code(), Some(0));
    assert!(
        !Path::new(&format!("/proc/{}", record.pid))
            .try_exists()
            .unwrap()
    );
    assert!(read_pid_lock(home).unwrap().is_none());
    let owner_lock = File::open(home.join("paseo.pid.lock")).unwrap();
    owner_lock
        .try_lock()
        .expect("daemon retained its ownership lock");
    drop(owner_lock);
    assert_eq!(fs::read(home.join("config.json")).unwrap(), config);
    assert_eq!(descriptors(), initial);
}
