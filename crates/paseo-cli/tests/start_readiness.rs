#![cfg(target_os = "linux")]
//! A slow local owner's failed readiness probe must leave the owner in place.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::lifecycle::pid::process_identity;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::{Duration, Instant},
};
use tokio::{io::AsyncReadExt, net::TcpListener, process::Command, time::timeout};
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn descriptors() -> BTreeMap<i32, PathBuf> {
    let directory = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().to_str().unwrap().parse().unwrap(),
                fs::read_link(entry.path()).unwrap(),
            )
        })
        .filter(|(_, target)| target != &directory)
        .collect()
}

fn command(program: &str, home: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home)
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn live_but_silent_owner_can_be_recognized_on_the_next_start() {
    timeout(Duration::from_secs(15), async {
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen = listener.local_addr().unwrap().to_string();
        // Initialize the process waiter before taking the inventory.
        assert_eq!(command("/bin/true", home).status().await.unwrap().code(), Some(0));
        let baseline = descriptors();
        let mut owner = command("/bin/cat", home).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
        let pid = owner.id().unwrap();
        let identity = process_identity(pid).unwrap();
        let record = serde_json::to_vec(&json!({
            "pid": pid, "uid": identity.uid, "bootId": identity.boot_id,
            "processStartTicks": identity.start_ticks, "listen": listen
        })).unwrap();
        let journal = home.join("paseo.pid");
        fs::write(&journal, &record).unwrap();
        let original = journal.metadata().unwrap();

        for ready in [false, true] {
            let start = Instant::now();
            let cli = command(env!("CARGO_BIN_EXE_rust-paseo"), home)
                .arg("--home").arg(home)
                .args(["daemon", "start", "--listen", "127.0.0.1:0", "--timeout", if ready { "5" } else { "1.5" }, "--json"])
                .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
            let cli_pid = cli.id().unwrap();
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let message = ws.next().await.unwrap().unwrap();
            let hello: Value = serde_json::from_str(message.to_text().unwrap()).unwrap();
            assert_eq!(hello["type"], "hello");
            assert!(hello.get("auth").is_none());
            if ready {
                ws.send(Message::text(json!({
                    "type":"session", "message":{"type":"status", "payload":{
                        "status":"server_info", "protocolVersion":1, "version":"0.21.0"
                    }}
                }).to_string())).await.unwrap();
            }
            let out = cli.wait_with_output().await.unwrap();
            assert!(
                !Path::new(&format!("/proc/{cli_pid}")).try_exists().unwrap()
            );
            let mut unexpected = [0];
            assert_eq!(ws.get_mut().read(&mut unexpected).await.unwrap(), 0);
            if ready {
                assert_eq!(out.status.code(), Some(0));
                assert!(out.stderr.is_empty());
                assert_eq!(serde_json::from_slice::<Value>(&out.stdout).unwrap(), json!({
                    "action":"already_running", "home":home, "pid":pid,
                    "listen":listen, "logPath":home.join("daemon.log")
                }));
            } else {
                assert!(start.elapsed() >= Duration::from_millis(1500));
                assert_eq!(out.status.code(), Some(1));
                assert!(out.stdout.is_empty());
                assert_eq!(serde_json::from_slice::<Value>(&out.stderr).unwrap(), json!({
                    "error":{"code":"DAEMON_NOT_READY", "message":"Existing daemon did not become ready before the start timeout"}
                }));
            }
            assert!(owner.try_wait().unwrap().is_none());
            assert_eq!(fs::read(&journal).unwrap(), record);
            let after = journal.metadata().unwrap();
            assert_eq!(after.ino(), original.ino());
            assert_eq!(after.modified().unwrap(), original.modified().unwrap());
            assert_eq!(fs::read_dir(home).unwrap().count(), 1);
            assert!(timeout(Duration::from_millis(50), listener.accept()).await.is_err(), "unexpected additional connection");
        }

        drop(owner.stdin.take());
        let output = owner.wait_with_output().await.unwrap();
        assert_eq!(output.status.code(), Some(0));
        assert!(output.stdout.is_empty());
        assert!(output.stderr.is_empty());
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        assert_eq!(descriptors(), baseline);
    }).await.expect("readiness probe or process cleanup stalled");
}
