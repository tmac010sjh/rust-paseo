//! A graceful stop can overlap a handover to a different owner.
use super::*;
use std::path::Path;
use tokio::{io::AsyncReadExt, process::Child};

fn start(home: &Path, program: &str, args: &[&str]) -> Child {
    Command::new(program)
        .args(args)
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

fn record(pid: u32) -> Vec<u8> {
    let id = process_identity(pid).unwrap();
    serde_json::to_vec(&json!({
        "pid": id.pid, "uid": id.uid, "bootId": id.boot_id,
        "processStartTicks": id.start_ticks, "startedAt":"2026-12-01T00:00:00Z",
        "hostname":"fixture", "listen":null
    }))
    .unwrap()
}

#[tokio::test]
async fn force_stop_refuses_a_new_owner_published_after_term() {
    handover(&["stop"]).await;
}

#[tokio::test]
async fn restart_refuses_a_new_owner_published_after_term() {
    handover(&["restart", "--listen", "127.0.0.1:0"]).await;
}

async fn handover(command: &[&str]) {
    timeout(Duration::from_secs(12), async {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let journal = home.join("paseo.pid");
        let mut replacement = start(home, "/bin/cat", &[]);
        // The trap runs only after the CLI's pidfd signal. exec keeps the
        // original PID alive while the CLI observes the new journal.
        let mut first = start(home, "/bin/sh", &["-ec", r#"
            trap 'mv new paseo.pid || exit 3; printf changed; exec /bin/cat' TERM
            printf ready
            read line
            exit 42
        "#]);
        let mut ready = [0; 5];
        first.stdout.as_mut().unwrap().read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready");
        let new_pid = replacement.id().unwrap();
        let new = record(new_pid);
        fs::write(home.join("new"), &new).unwrap();
        fs::write(&journal, record(first.id().unwrap())).unwrap();
        let (reader, mut writer) = io::pipe().unwrap();
        let cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home)
            .current_dir(home)
            .arg("--home")
            .arg(home)
            .arg("daemon")
            .args(command)
            .args(["--force", "--timeout", "5", "--json"])
            .stdin(reader)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn().unwrap();
        let cli_pid = cli.id().unwrap();
        let out = cli.wait_with_output().await.unwrap();
        assert_eq!(out.status.code(), Some(1));
        assert!(!Path::new(&format!("/proc/{cli_pid}")).try_exists().unwrap());
        assert_eq!(writer.write(b"x").unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert!(out.stdout.is_empty());
        assert_eq!(serde_json::from_slice::<Value>(&out.stderr).unwrap(), json!({
            "error":{"code":"DAEMON_REPLACED","message":"Daemon ownership changed while stopping"}
        }));
        assert!(first.try_wait().unwrap().is_none());
        assert!(replacement.try_wait().unwrap().is_none());
        let current = read_pid_lock(home).unwrap().unwrap();
        assert_eq!(current.pid, new_pid);
        assert!(current.owner_running().unwrap());
        assert_eq!(fs::read_dir(home).unwrap().count(), 1);
        assert_eq!(fs::read(&journal).unwrap(), new);
        for (mut child, expected) in [(first, b"changed".as_slice()), (replacement, b"")] {
            let pid = child.id().unwrap();
            drop(child.stdin.take());
            let output = child.wait_with_output().await.unwrap();
            assert_eq!(output.status.code(), Some(0));
            assert_eq!(output.stdout, expected);
            assert!(output.stderr.is_empty());
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        }
        assert_eq!(fs::read(&journal).unwrap(), new);
    }).await.expect("owner handover or cleanup stalled");
}

#[tokio::test]
async fn restart_never_launches_a_second_owner_after_a_stop_timeout() {
    timeout(Duration::from_secs(8), async {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let journal = home.join("paseo.pid");
        let mut owner = start(
            home,
            "/bin/sh",
            &["-ec", "trap 'printf received; exec /bin/cat' TERM; printf ready; read line; exit 42"],
        );
        let mut ready = [0; 5];
        owner.stdout.as_mut().unwrap().read_exact(&mut ready).await.unwrap();
        assert_eq!(&ready, b"ready");
        let pid = owner.id().unwrap();
        let original = record(pid);
        fs::write(&journal, &original).unwrap();
        let before = journal.metadata().unwrap();
        let started = std::time::Instant::now();
        let cli = start(home, env!("CARGO_BIN_EXE_rust-paseo"), &[
            "--home", home.to_str().unwrap(), "daemon", "restart", "--listen", "127.0.0.1:0",
            "--timeout", "0.1", "--json",
        ]);
        let cli_pid = cli.id().unwrap();
        let output = cli.wait_with_output().await.unwrap();
        assert!(started.elapsed() >= Duration::from_millis(100));
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert_eq!(serde_json::from_slice::<Value>(&output.stderr).unwrap(), json!({
            "error":{"code":"STOP_NOT_CONFIRMED","message":"Timed out waiting for daemon shutdown"}
        }));
        assert!(!Path::new(&format!("/proc/{cli_pid}")).try_exists().unwrap());
        assert!(owner.try_wait().unwrap().is_none());
        let current = read_pid_lock(home).unwrap().unwrap();
        assert_eq!(current.pid, pid);
        assert!(current.owner_running().unwrap());
        drop(owner.stdin.take());
        let result = owner.wait_with_output().await.unwrap();
        assert_eq!(result.status.code(), Some(0));
        assert_eq!(result.stdout, b"received");
        assert!(result.stderr.is_empty());
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        assert_eq!(fs::read_dir(home).unwrap().count(), 1);
        assert_eq!(fs::read(&journal).unwrap(), original);
        use std::os::unix::fs::MetadataExt;
        let after = journal.metadata().unwrap();
        assert_eq!(before.ino(), after.ino());
        assert_eq!(before.modified().unwrap(), after.modified().unwrap());
    }).await.expect("restart timeout or owner cleanup stalled");
}
