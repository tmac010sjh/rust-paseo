#![cfg(target_os = "linux")]
//! bug-20261220-b2141a: real CLI/daemon processes, isolated home and ephemeral port.
//! Replays the incident's provider quota/rate-limit failure (an offline Pi RPC peer)
//! and pins that `paseo inspect --json` exposes the persisted provider cause.
//!
//! Production impact: the supervisor reads `LastError` from `inspect --json` to
//! attribute a failed round. When it was omitted, every exhausted-quota session was
//! reported as a generic "session became error" fault.
use serde_json::Value;
use std::{
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    process::Command,
    time::{Duration, Instant},
};

const CAUSE: &str = "ed API error (429)";

struct Fixture {
    home: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let bin = home.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let pi = bin.join("pi");
        std::fs::write(&pi, include_str!("fixtures/quota_429_pi.py")).unwrap();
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

    fn record(&self, id: &str) -> Value {
        let mut dirs = vec![self.home.path().join("agents")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    dirs.push(entry.path());
                } else if entry.file_name() == format!("{id}.json").as_str() {
                    let bytes = std::fs::read(entry.path()).unwrap();
                    return serde_json::from_slice(&bytes).unwrap();
                }
            }
        }
        panic!("agent record missing");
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
fn inspect_reports_persisted_provider_error_before_and_after_archival() {
    let fixture = Fixture::new();
    fixture.start();
    let created = fixture.invoke(&[
        "run",
        "quota 429 replay",
        "--provider",
        "pi",
        "--no-wait",
        "--json",
    ]);
    let id = created["agentId"].as_str().unwrap();
    let deadline = Instant::now() + Duration::from_secs(15);
    let inspected = loop {
        let inspected = fixture.invoke(&["inspect", id, "--json"]);
        if inspected["Status"] == "error" {
            break inspected;
        }
        assert!(
            Instant::now() < deadline,
            "provider never settled: {inspected}"
        );
        std::thread::sleep(Duration::from_millis(10));
    };

    // The daemon already persisted the provider's rejection; the CLI must expose it
    // instead of hiding it behind a generic status transition.
    let stored = fixture.record(id);
    let persisted = stored["lastError"]
        .as_str()
        .expect("persisted provider cause");
    assert!(
        persisted.contains(CAUSE),
        "unexpected stored cause: {stored}"
    );
    assert_eq!(inspected["LastError"], persisted, "{inspected}");
    let reported = inspected["LastError"].as_str().unwrap();
    assert!(reported.contains("gift_api_limited"), "{inspected}");
    assert_eq!(inspected["LastFailure"]["code"], "PROVIDER_RATE_LIMITED");
    assert_eq!(
        inspected["LastFailure"],
        stored["metadata"]["paseo.lastFailure"]
    );
    for raw in [
        "stopReason=",
        "deepseek-v4.1-flash-1214",
        "account's concurrent request limit",
    ] {
        assert!(!reported.contains(raw));
        assert!(!inspected["LastFailure"].to_string().contains(raw));
    }

    // Auto-archival (the incident's "已自动归档" step) must keep the cause readable.
    assert_eq!(
        fixture.invoke(&["archive", id, "--json"])["status"],
        "archived"
    );
    let archived = fixture.invoke(&["inspect", id, "--json"]);
    assert_eq!(archived["Status"], "closed", "{archived}");
    assert_eq!(archived["Archived"], true, "{archived}");
    assert_eq!(archived["LastError"], persisted, "{archived}");
    assert_eq!(archived["LastFailure"], inspected["LastFailure"]);
}
