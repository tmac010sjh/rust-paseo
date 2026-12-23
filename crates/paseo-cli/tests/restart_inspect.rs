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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_refreshes_a_silent_stale_endpoint_while_daemon_is_running() {
    let f = Fixture::new();
    let id = "00000000-0000-4000-8000-000000000072";
    write_json_atomic(
        &f.record_path(id),
        &json!({
            "id": id, "provider": "pi", "cwd": f.home.path(),
            "createdAt": "2026-12-08T00:00:00.000Z",
            "updatedAt": "2026-12-08T01:00:00.000Z", "lastStatus": "idle"
        }),
    )
    .unwrap();
    f.start();
    let path = f.home.path().join("paseo.pid");
    let ready: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let stale = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut old = ready.clone();
    // Publish a TCP-only old generation, not the live daemon's preferred UDS.
    old.as_object_mut().unwrap().remove("unixSocket");
    old["listen"] = json!(stale.local_addr().unwrap().to_string());
    write_json_atomic(&path, &old).unwrap();
    let child = f
        .command(&["inspect", id, "--json"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    // Synchronize the refresh with an actual connection to the obsolete port,
    // rather than hoping a sleep races discovery. Keep it open but silent.
    let (stream, _) = tokio::time::timeout(std::time::Duration::from_secs(5), stale.accept())
        .await
        .unwrap()
        .unwrap();
    write_json_atomic(&path, &ready).unwrap();
    let output = child.wait_with_output().unwrap();
    drop(stream);
    assert!(
        output.status.success(),
        "inspect must rediscover the still-running daemon: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let inspected: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(inspected["Id"], id);
    assert_eq!(inspected["Status"], "idle");
    for _ in 0..5 {
        assert_eq!(f.invoke(&["inspect", id, "--json"])["Id"], id);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspect_replays_read_only_request_after_a_restart_closes_the_connection() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let f = Fixture::new();
    let id = "00000000-0000-4000-8000-000000000073";
    write_json_atomic(
        &f.record_path(id),
        &json!({
            "id": id, "provider": "pi", "cwd": f.home.path(),
            "createdAt": "2026-12-08T00:00:00.000Z",
            "updatedAt": "2026-12-08T01:00:00.000Z", "lastStatus": "idle"
        }),
    )
    .unwrap();
    f.start();
    let path = f.home.path().join("paseo.pid");
    let ready: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let old = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut before = ready.clone();
    before.as_object_mut().unwrap().remove("unixSocket");
    before["listen"] = json!(old.local_addr().unwrap().to_string());
    write_json_atomic(&path, &before).unwrap();
    let previous_daemon = tokio::spawn(async move {
        let (stream, _) = old.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let _hello = socket.next().await.unwrap().unwrap();
        socket
            .send(Message::text(
                json!({
                    "type": "session", "message": {"type": "status", "payload": {
                        "status": "server_info", "serverId": ready["serverId"]
                    }}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        let request = socket.next().await.unwrap().unwrap();
        let request: Value = serde_json::from_str(request.to_text().unwrap()).unwrap();
        assert_eq!(request["message"]["type"], "fetch_agent_request");
        write_json_atomic(&path, &ready).unwrap();
        // Simulate the old process disappearing without a WebSocket close frame.
        // The incident binary reports DAEMON_CONNECTION_LOST for this case.
        drop(socket);
    });
    let output = f.command(&["inspect", id, "--json"]).output().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), previous_daemon)
        .await
        .expect("inspect did not reach the published TCP-only peer")
        .unwrap();
    assert!(
        output.status.success(),
        "read-only inspect should reconnect and replay once: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let inspected: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(inspected["Id"], id);
    assert_eq!(inspected["Status"], "idle");
}

#[test]
fn inspect_recovers_when_endpoint_resets_between_hello_and_rpc_write() {
    let binary = std::env::var_os("RUST_PASEO_RESTART_TEST_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_rust-paseo")));
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/tests/test_inspect_endpoint_refresh.py");
    let output = Command::new("/usr/bin/python3")
        .arg(script)
        .arg("--binary")
        .arg(binary)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "endpoint refresh regression failed: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn repeated_inspect_survives_daemon_restarts_with_dynamic_ports() {
    let f = Fixture::new();
    let id = "00000000-0000-4000-8000-000000000071";
    let record = json!({
        "id": id,
        "provider": "pi",
        "cwd": f.home.path(),
        "createdAt": "2026-12-08T00:00:00.000Z",
        "updatedAt": "2026-12-08T01:00:00.000Z",
        "lastStatus": "idle"
    });
    write_json_atomic(&f.record_path(id), &record).unwrap();
    f.start();

    for _ in 0..3 {
        let mut restart = f.command(&["daemon", "restart", "--timeout", "10", "--json"]);
        let restart = std::thread::spawn(move || restart.output().unwrap());
        for _ in 0..12 {
            let inspected = f.invoke(&["inspect", id, "--json"]);
            assert_eq!(inspected["Id"], id);
            assert_eq!(inspected["Status"], "idle");
        }
        let output = restart.join().unwrap();
        assert!(
            output.status.success(),
            "daemon restart failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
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
    let mut observed_ports = std::collections::BTreeSet::new();
    for _ in 0..4 {
        f.start();
        let instance: Value =
            serde_json::from_slice(&std::fs::read(f.home.path().join("paseo.pid")).unwrap())
                .unwrap();
        let listen: std::net::SocketAddr = instance["listen"].as_str().unwrap().parse().unwrap();
        assert!(listen.ip().is_loopback());
        assert_ne!(listen.port(), 0);
        observed_ports.insert(listen.port());
        for (id, path, record, status) in &ids {
            for _ in 0..3 {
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
            }
            assert_eq!(
                serde_json::from_slice::<Value>(&std::fs::read(path).unwrap()).unwrap(),
                *record
            );
        }
        f.stop();
    }
    assert!(
        !observed_ports.is_empty(),
        "daemon must publish a dynamic loopback port"
    );
    let (deleted, path, _, _) = ids.remove(0);
    std::fs::remove_file(path).unwrap();
    f.start();
    f.assert_missing(&deleted);
    f.assert_missing("ffffffff-ffff-4fff-8fff-ffffffffffff");
    for (id, _, _, _) in ids {
        assert_eq!(f.invoke(&["inspect", &id, "--json"])["Id"], id);
    }
}
