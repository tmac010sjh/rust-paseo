#![cfg(target_os = "linux")]
//! bug-20261218-2232ef: real CLI/daemon processes, isolated home and ephemeral port.
//! Only the external gateway failure is supplied by an offline Pi RPC process.
use serde_json::Value;
use std::{
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::Command,
    time::{Duration, Instant},
};

struct Fixture {
    home: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let bin = home.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let pi = bin.join("pi");
        std::fs::write(&pi, include_str!("fixtures/settled_error_peer.py")).unwrap();
        std::fs::set_permissions(pi, std::fs::Permissions::from_mode(0o700)).unwrap();
        Self { home }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        command
            .env_clear()
            .env("HOME", self.home.path())
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.home.path().join("bin").display()),
            )
            .current_dir(self.home.path())
            .arg("--home")
            .arg(self.home.path())
            .args(args);
        command
    }

    fn invoke(&self, args: &[&str]) -> Value {
        let output = self.command(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?} exited {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty(), "unexpected CLI diagnostics");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn start(&self) {
        let ready = self.invoke(&[
            "daemon",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--timeout",
            "15",
            "--json",
        ]);
        let listen: SocketAddr = ready["listen"].as_str().unwrap().parse().unwrap();
        assert!(listen.ip().is_loopback());
        assert_ne!(listen.port(), 0);
        assert_ne!(listen.port(), 6767);
        assert_ne!(listen.port(), 6768);
    }

    fn agent_path(&self, id: &str) -> PathBuf {
        let mut dirs = vec![self.home.path().join("agents")];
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
        panic!("agent record missing");
    }

    fn record(&self, id: &str) -> Value {
        serde_json::from_slice(&std::fs::read(self.agent_path(id)).unwrap()).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(&["daemon", "stop", "--force", "--timeout", "2", "--json"])
            .output();
    }
}

#[test]
fn settled_provider_error_survives_cli_stop_archive_and_daemon_restart() {
    let fixture = Fixture::new();
    fixture.start();
    let created = fixture.invoke(&[
        "run",
        "controlled gateway rejection",
        "--provider",
        "pi",
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let inspected = fixture.invoke(&["inspect", id, "--json"]);
        if inspected["Status"] == "error" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "provider never settled: {inspected}"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let failed = fixture.record(id);
    assert_eq!(failed["lastStatus"], "error");
    assert_eq!(
        failed["metadata"]["paseo.lastFailure"]["code"],
        "PROVIDER_QUOTA_EXHAUSTED"
    );
    assert!(
        failed["lastError"]
            .as_str()
            .unwrap()
            .contains("om API error (403): insufficient balance"),
        "provider failure was not propagated: {failed}"
    );
    for _ in 0..2 {
        fixture.invoke(&["stop", id, "--json"]);
        assert_eq!(
            fixture.invoke(&["inspect", id, "--json"])["Status"],
            "error"
        );
        assert_eq!(fixture.record(id), failed, "stop mutated a settled failure");
    }
    let history = fixture.invoke(&["logs", id, "--tail", "200", "--json"]);
    assert_eq!(
        fixture.invoke(&["archive", id, "--json"])["status"],
        "archived"
    );
    let archived = fixture.record(id);
    assert_eq!(archived["lastStatus"], "error");
    assert_eq!(archived["lastError"], failed["lastError"]);
    assert!(archived["archivedAt"].is_string());
    assert_eq!(fixture.invoke(&["inspect", id, "--json"])["Archived"], true);

    // A real process restart must not turn the archived failure into idle or
    // reconstruct it as an interrupted running turn with a different lastError.
    fixture.invoke(&["daemon", "stop", "--timeout", "15", "--json"]);
    fixture.start();
    assert_eq!(fixture.record(id), archived);
    let recovered = fixture.invoke(&["inspect", id, "--json"]);
    assert_eq!(recovered["Status"], "closed");
    assert_eq!(recovered["Archived"], true);
    assert_eq!(recovered["LastError"], failed["lastError"]);
    assert_eq!(
        recovered["LastFailure"],
        failed["metadata"]["paseo.lastFailure"]
    );
    assert_eq!(
        fixture.invoke(&["logs", id, "--tail", "200", "--json"]),
        history
    );
}
