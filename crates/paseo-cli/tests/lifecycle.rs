#![cfg(target_os = "linux")]
//! End-to-end lifecycle through the shipped single CLI binary, isolated homes only.
use paseo_daemon::lifecycle::pid::{process_identity, read_pid_lock};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpStream,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

#[path = "lifecycle/agent_identity.rs"]
mod agent_identity;
#[path = "lifecycle/listener_health.rs"]
mod listener_health;
#[path = "lifecycle/pi_supervision.rs"]
mod pi_supervision;
#[path = "lifecycle/terminal.rs"]
mod terminal;

struct Fixture {
    home: tempfile::TempDir,
}
impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        std::fs::create_dir(home.path().join("bin")).unwrap();
        let peer = home.path().join("bin/pi");
        std::fs::write(&peer, include_str!("fixtures/lifecycle_peer.py")).unwrap();
        std::fs::set_permissions(peer, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self { home }
    }
    fn home(&self) -> &Path {
        self.home.path()
    }
    fn command(&self, args: &[&str]) -> Command {
        self.command_with_binary(Path::new(env!("CARGO_BIN_EXE_rust-paseo")), args)
    }
    fn command_with_binary(&self, binary: &Path, args: &[&str]) -> Command {
        let mut command = Command::new(binary);
        command
            .env_clear()
            .env("HOME", self.home())
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.home().join("bin").display()),
            )
            .current_dir(self.home())
            .arg("--home")
            .arg(self.home())
            .args(args);
        command
    }
    fn invoke(&self, args: &[&str]) -> Value {
        success(self.command(args).output().unwrap())
    }
    fn start(&self) -> Value {
        self.invoke(&["daemon", "start", "--timeout", "10", "--json"])
    }
    fn journal(&self) -> Value {
        serde_json::from_slice(&std::fs::read(self.home().join("daemon-execution.json")).unwrap())
            .unwrap()
    }
    fn health(&self, authorized: bool) -> (u16, Value) {
        let instance = read_pid_lock(self.home()).unwrap().unwrap();
        let mut stream = TcpStream::connect(instance.listen.unwrap()).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let auth = if authorized {
            format!(
                "Authorization: Bearer {}\r\n",
                std::fs::read_to_string(self.home().join("local-credential"))
                    .unwrap()
                    .trim()
            )
        } else {
            String::new()
        };
        write!(
            stream,
            "GET /health HTTP/1.1\r\nHost: localhost\r\n{auth}Connection: close\r\n\r\n"
        )
        .unwrap();
        let mut bytes = String::new();
        stream.read_to_string(&mut bytes).unwrap();
        let (head, body) = bytes.split_once("\r\n\r\n").unwrap();
        (
            head.split_whitespace().nth(1).unwrap().parse().unwrap(),
            serde_json::from_str(body).unwrap(),
        )
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(&["daemon", "stop", "--force", "--timeout", "1", "--json"])
            .output();
    }
}
fn success(result: Output) -> Value {
    assert!(
        result.status.success(),
        "CLI failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    serde_json::from_slice(&result.stdout).unwrap()
}
fn failed(result: Output, code: &str) {
    assert!(!result.status.success());
    let error: Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["error"]["code"], code);
}
fn wait_dead(pid: u32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_identity(pid).is_ok() {
        assert!(Instant::now() < deadline, "owned process did not stop");
        std::thread::sleep(Duration::from_millis(10));
    }
}
fn agent_path(home: &Path, id: &str) -> PathBuf {
    let mut dirs = vec![home.join("agents")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                dirs.push(entry.path());
            } else if entry.file_name() == format!("{id}.json").as_str() {
                return entry.path();
            }
        }
    }
    panic!("persisted agent missing");
}

#[test]
fn cli_sigkill_recovery_commits_owner_error_before_ready_and_preserves_history() {
    let f = Fixture::new();
    let first = f.start();
    assert_eq!(first["action"], "started");
    let old = f.journal();
    assert_eq!(f.health(false), (401, json!({"error":"unauthorized"})));
    assert_eq!(f.health(true).1["recoveredSessions"], 0);
    let created = f.invoke(&[
        "run",
        "hold",
        "--provider",
        "pi",
        "--cwd",
        f.home().to_str().unwrap(),
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    let persisted: Value =
        serde_json::from_slice(&std::fs::read(agent_path(f.home(), id)).unwrap()).unwrap();
    assert_eq!(persisted["lastStatus"], "running");
    assert_eq!(persisted["ownerExecutionId"], old["executionId"]);
    assert_eq!(persisted["ownerServerId"], old["serverId"]);
    let history = f.invoke(&["logs", id, "--json", "--tail", "200"]);
    let pid = first["pid"].as_u64().unwrap() as u32;
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    wait_dead(pid);
    assert!(read_pid_lock(f.home()).unwrap().is_some());
    assert_ne!(f.start()["pid"], first["pid"]);
    assert_ne!(f.journal()["executionId"], old["executionId"]);
    assert_eq!(f.health(true).1["recoveredSessions"], 1);
    let recovered: Value =
        serde_json::from_slice(&std::fs::read(agent_path(f.home(), id)).unwrap()).unwrap();
    assert_eq!(recovered["lastStatus"], "error");
    assert_eq!(
        recovered["lastError"],
        "Daemon interrupted before the session completed"
    );
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "error");
    assert_eq!(f.invoke(&["logs", id, "--json", "--tail", "200"]), history);
    f.invoke(&["daemon", "restart", "--timeout", "10", "--json"]);
    assert_eq!(f.health(true).1["recoveredSessions"], 0);
    assert_eq!(f.invoke(&["inspect", id, "--json"])["Status"], "error");
    assert_eq!(
        f.invoke(&["send", id, "resume", "--json"])["status"],
        "completed"
    );
    let resumed: Value =
        serde_json::from_slice(&std::fs::read(agent_path(f.home(), id)).unwrap()).unwrap();
    assert_eq!(resumed["lastStatus"], "idle");
    assert!(resumed.get("lastError").is_none());
    assert_eq!(resumed["ownerExecutionId"], f.journal()["executionId"]);
    let stopping = Instant::now();
    assert_eq!(f.invoke(&["daemon", "stop", "--json"])["forced"], false);
    assert!(stopping.elapsed() < Duration::from_secs(15));
    assert!(read_pid_lock(f.home()).unwrap().is_none());
    for line in std::fs::read_to_string(f.home().join("daemon.log"))
        .unwrap()
        .lines()
    {
        assert!(serde_json::from_str::<Value>(line).is_ok());
    }
}

#[test]
fn concurrent_cli_starts_share_one_owner_and_stop_requires_force_after_timeout() {
    let f = Fixture::new();
    let a = f
        .command(&["daemon", "start", "--timeout", "10", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let b = f.start();
    let a = success(a.wait_with_output().unwrap());
    assert_eq!(a["pid"], b["pid"]);
    assert_eq!(
        f.invoke(&["daemon", "status", "--json"])["localDaemon"],
        "running"
    );
    let pid = a["pid"].as_u64().unwrap() as u32;
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGSTOP) }, 0);
    failed(
        f.command(&["daemon", "stop", "--timeout", "0.1", "--json"])
            .output()
            .unwrap(),
        "STOP_NOT_CONFIRMED",
    );
    assert!(process_identity(pid).is_ok());
    let result = f.invoke(&["daemon", "stop", "--force", "--timeout", "0.1", "--json"]);
    assert_eq!(result["forced"], true);
    wait_dead(pid);
    assert!(read_pid_lock(f.home()).unwrap().is_some());
    let replacement = f.invoke(&["daemon", "restart", "--timeout", "10", "--json"]);
    assert_ne!(replacement["pid"], a["pid"]);
}

#[test]
fn foreground_json_ready_and_sigint_use_the_same_pid_log_and_health_runtime() {
    let f = Fixture::new();
    let mut child = f
        .command(&["daemon", "start", "--foreground", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let mut document = String::new();
    let ready: Value = loop {
        let mut line = String::new();
        assert!(
            stdout.read_line(&mut line).unwrap() > 0,
            "foreground exited before ready"
        );
        document.push_str(&line);
        if let Ok(ready) = serde_json::from_str(&document) {
            break ready;
        }
        assert!(document.len() < 16 * 1024);
    };
    assert_eq!(ready["action"], "started");
    assert_eq!(ready["pid"], child.id());
    assert_eq!(f.health(true).0, 200);
    assert!(!f.home().join("rust-cli-daemon.json").exists());
    let started = Instant::now();
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGINT) }, 0);
    loop {
        if let Some(exit) = child.try_wait().unwrap() {
            assert!(exit.success());
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(15));
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(read_pid_lock(f.home()).unwrap().is_none());
    let mut extra = String::new();
    stdout.read_to_string(&mut extra).unwrap();
    assert!(extra.is_empty());
    let log: Vec<Value> = std::fs::read_to_string(f.home().join("daemon.log"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(log.first().unwrap()["event"], "started");
    assert_eq!(log.last().unwrap()["event"], "stopped");
}
