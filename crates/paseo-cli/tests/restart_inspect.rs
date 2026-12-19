#![cfg(target_os = "linux")]
//! PRD bug-20261216-65d8b1: real CLI, offline Pi, disposable storage and ports.
use paseo_storage::{AgentRecord, write_json_atomic};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, path::PathBuf, process::Command};

struct Fixture {
    home: tempfile::TempDir,
    binary: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let bin = home.path().join("bin");
        std::fs::create_dir(&bin).unwrap();
        let peer = bin.join("pi");
        std::fs::write(&peer, include_str!("fixtures/lifecycle_peer.py")).unwrap();
        std::fs::set_permissions(peer, std::fs::Permissions::from_mode(0o700)).unwrap();
        // An explicit override lets the identical regression exercise incident
        // binaries. All commands still use this fixture's isolated home.
        let binary = std::env::var_os("RUST_PASEO_RESTART_TEST_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_rust-paseo")));
        assert!(binary.is_absolute());
        Self { home, binary }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(&self.binary);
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
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn start(&self) {
        let ready = self.invoke(&[
            "daemon",
            "start",
            "--listen",
            "127.0.0.1:0",
            "--timeout",
            "10",
            "--json",
        ]);
        assert_eq!(ready["action"], "started");
    }

    fn stop(&self) {
        assert_eq!(
            self.invoke(&["daemon", "stop", "--timeout", "10", "--json"])["forced"],
            false
        );
    }

    fn record_path(&self, id: &str) -> PathBuf {
        self.home
            .path()
            .join("agents")
            .join(AgentRecord::project_directory(
                self.home.path().to_str().unwrap(),
            ))
            .join(format!("{id}.json"))
    }

    fn record(&self, id: &str) -> Value {
        serde_json::from_slice(&std::fs::read(self.record_path(id)).unwrap()).unwrap()
    }

    fn assert_missing(&self, id: &str) {
        let output = self.command(&["inspect", id, "--json"]).output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        let error: Value = serde_json::from_slice(&output.stderr).unwrap();
        assert_eq!(error["error"]["code"], "AGENT_NOT_FOUND", "{error}");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = self
            .command(&["daemon", "stop", "--force", "--timeout", "1", "--json"])
            .output();
    }
}

#[test]
fn successful_create_then_immediate_normal_restart_preserves_active_and_finished_inspect() {
    let f = Fixture::new();
    f.start();
    for prompt in ["hold", "complete"] {
        let mut args = vec![
            "run",
            prompt,
            "--provider",
            "pi",
            "--cwd",
            f.home.path().to_str().unwrap(),
            "--json",
        ];
        if prompt == "hold" {
            args.push("--no-wait");
        }
        let created = f.invoke(&args);
        let id = created["agentId"].as_str().unwrap();
        // Inspect the durable ACK before stopping; don't wait for a model or a
        // persistence timer before restarting the active worker.
        let before = f.record(id);
        assert_eq!(before["id"], id);
        if prompt == "hold" {
            assert_eq!(before["lastStatus"], "running");
        } else {
            assert_eq!(before["lastStatus"], "idle");
        }
        let before_inspect = f.invoke(&["inspect", id, "--json"]);
        assert_eq!(before_inspect["Id"], id);
        assert_eq!(before_inspect["Status"], before["lastStatus"]);
        f.stop();
        let settled = f.record(id);
        f.start();
        let inspected = f.invoke(&["inspect", id, "--json"]);
        assert_eq!(inspected["Id"], id);
        assert_eq!(inspected["Status"], settled["lastStatus"]);
        assert_eq!(inspected["CreatedAt"], before["createdAt"]);
        assert_eq!(inspected["UpdatedAt"], settled["updatedAt"]);
        assert_eq!(f.record(id), settled);
        // History remains readable by the very same UUID after startup.
        let history = f.invoke(&["logs", id, "--tail", "18", "--json"]);
        assert_eq!(history["agentId"], id);
        assert!(history["items"].is_array());
    }
}

#[test]
fn legacy_flat_and_nested_terminal_agents_load_by_id_and_deleted_ids_stay_missing() {
    let f = Fixture::new();
    let mut ids = Vec::new();
    for (i, status) in ["idle", "error", "closed", "archived"].iter().enumerate() {
        let id = format!("00000000-0000-4000-8000-{i:012x}");
        let mut record = json!({"id":id,"provider":"pi","cwd":f.home.path(),
            "createdAt":"2026-12-08T00:00:00.000Z","updatedAt":"2026-12-08T01:00:00.000Z",
            "lastStatus":if *status == "archived" {"idle"} else {status},"customFutureField":true});
        if *status == "archived" {
            record["archivedAt"] = json!("2026-12-08T02:00:00.000Z");
        }
        let path = if i % 2 == 0 {
            f.home.path().join("agents").join(format!("{id}.json"))
        } else {
            f.record_path(&id)
        };
        write_json_atomic(&path, &record).unwrap();
        ids.push((id, path, record, *status));
    }
    for _ in 0..2 {
        f.start();
        for (id, path, record, status) in &ids {
            let inspected = f.invoke(&["inspect", id, "--json"]);
            assert_eq!(inspected["Id"], *id);
            assert_eq!(
                inspected["Status"],
                if *status == "archived" {
                    "closed"
                } else {
                    status
                }
            );
            assert_eq!(inspected["Archived"], *status == "archived");
            assert_eq!(
                serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap(),
                *record
            );
        }
        f.stop();
    }
    let (deleted, path, _, _) = ids.remove(0);
    std::fs::remove_file(path).unwrap();
    f.start();
    f.assert_missing(&deleted);
    f.assert_missing("ffffffff-ffff-4fff-8fff-ffffffffffff");
    for (id, _, _, _) in ids {
        assert_eq!(f.invoke(&["inspect", &id, "--json"])["Id"], id);
    }
}
