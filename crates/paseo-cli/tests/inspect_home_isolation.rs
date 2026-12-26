#![cfg(target_os = "linux")]
//! An explicit home wins over PASEO_HOME even when its agent or daemon is absent.
use serde_json::{Value, json};
use std::{
    fs,
    net::SocketAddr,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    process::{Command, Output},
};

struct Daemon {
    root: tempfile::TempDir,
    home: PathBuf,
}

impl Daemon {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("daemon");
        let peer = root.path().join("pi");
        fs::write(&peer, include_bytes!("fixtures/lifecycle_peer.py")).unwrap();
        fs::set_permissions(peer, fs::Permissions::from_mode(0o700)).unwrap();
        Self { root, home }
    }

    // Keep HOME, cwd and PASEO_HOME fixed when adding or removing --home.
    fn command(&self, explicit: Option<&Self>) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        cmd.env_clear()
            .env("HOME", self.root.path())
            .env(
                "PATH",
                format!("{}:/usr/bin:/bin", self.root.path().display()),
            )
            .env("PASEO_HOME", &self.home)
            .current_dir(self.root.path());
        if let Some(selected) = explicit {
            cmd.arg("--home").arg(&selected.home);
        }
        cmd
    }

    fn invoke(&self, args: &[&str]) -> Value {
        success(
            self.command(Some(self))
                .args(args)
                .arg("--json")
                .output()
                .unwrap(),
        )
    }

    fn start(&self) -> SocketAddr {
        let ready = self.invoke(&[
            "daemon",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--timeout",
            "10",
        ]);
        assert_eq!(ready["action"], "started");
        assert_eq!(ready["home"], json!(self.home));
        let address: SocketAddr = ready["listen"].as_str().unwrap().parse().unwrap();
        assert!(address.ip().is_loopback());
        assert!(!matches!(address.port(), 0 | 6767));
        address
    }

    fn stop(&self) {
        let stopped = self.invoke(&["daemon", "stop", "--timeout", "10"]);
        assert_eq!(stopped["action"], "stopped");
        assert_eq!(stopped["forced"], false);
    }

    fn create(&self, title: &'static str) -> Agent<'_> {
        let created = self.invoke(&[
            "run",
            title,
            "--provider",
            "pi",
            "--title",
            title,
            "--cwd",
            self.home.to_str().unwrap(),
            "--wait-timeout",
            "10s",
        ]);
        assert_eq!(created["status"], "completed");
        let id = created["agentId"].as_str().unwrap().to_owned();
        Agent {
            daemon: self,
            id,
            title,
            archived_at: None,
        }
    }

    fn inspect(&self, explicit: Option<&Self>, id: &str) -> Output {
        self.command(explicit)
            .args(["inspect", id, "--json"])
            .output()
            .unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self
            .command(Some(self))
            .args(["daemon", "stop", "--force", "--timeout", "2", "--json"])
            .output();
    }
}

#[track_caller]
fn success(output: Output) -> Value {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    serde_json::from_slice(&output.stdout).unwrap()
}

#[track_caller]
fn failure(output: Output, code: &str) -> Value {
    assert_eq!(output.status.code(), Some(1), "expected {code}");
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["error"]["code"], code);
    error
}

struct Agent<'a> {
    daemon: &'a Daemon,
    id: String,
    title: &'static str,
    archived_at: Option<String>,
}

impl Agent<'_> {
    fn archive(&mut self) {
        let archived = self.daemon.invoke(&["archive", &self.id]);
        assert_eq!(archived["agentId"], self.id);
        assert_eq!(archived["status"], "archived");
        self.archived_at = Some(archived["archivedAt"].as_str().unwrap().to_owned());
    }

    fn assert_visible(&self, output: Output) {
        let row = success(output);
        assert_eq!(row["Id"], self.id);
        assert_eq!(row["Name"], self.title);
        assert_eq!(row["Cwd"], json!(self.daemon.home));
        assert_eq!(row["Provider"], "pi");
        let archived = self.archived_at.is_some();
        assert_eq!(row["Archived"], archived);
        assert_eq!(row["ArchivedAt"], json!(self.archived_at));
        assert_eq!(row["Status"], if archived { "closed" } else { "idle" });
    }

    fn assert_isolated_from(&self, other: &Self) {
        // Select this daemon both explicitly against the other environment and by env alone.
        for (env, explicit) in [(other.daemon, Some(self.daemon)), (self.daemon, None)] {
            self.assert_visible(env.inspect(explicit, &self.id));
            let missing = failure(env.inspect(explicit, &other.id), "AGENT_NOT_FOUND");
            assert_eq!(
                missing["error"]["message"],
                format!("Agent not found: {}", other.id)
            );
        }
    }
}

#[test]
fn inspect_stays_in_the_selected_home_across_archive_stop_and_restart() {
    let a = Daemon::new();
    let b = Daemon::new();
    let address_a = a.start();
    let address_b = b.start();
    assert_ne!(address_a, address_b);
    let mut left = a.create("offline-left");
    let right = b.create("offline-right");
    assert_ne!(left.id, right.id);
    left.assert_isolated_from(&right);
    right.assert_isolated_from(&left);

    left.archive();
    left.assert_isolated_from(&right);
    right.assert_isolated_from(&left);

    a.stop();
    // Even a valid ID on the live environment daemon cannot rescue the stopped selection.
    for id in [&left.id, &right.id] {
        failure(b.inspect(Some(&a), id), "DAEMON_NOT_RUNNING");
    }
    right.assert_isolated_from(&left);

    assert_ne!(a.start(), address_b);
    left.assert_isolated_from(&right);
    right.assert_isolated_from(&left);
    a.stop();
    b.stop();
}
