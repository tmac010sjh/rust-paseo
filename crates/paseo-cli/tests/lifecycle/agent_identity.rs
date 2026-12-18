//! bug-20261216-047d08: identity is durable independently of provider run state.
use super::{Fixture, agent_path, failed, success, wait_dead};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};

fn create(f: &Fixture, binary: &Path, prompt: &str) -> String {
    success(
        f.command_with_binary(
            binary,
            &[
                "run",
                prompt,
                "--provider",
                "pi",
                "--title",
                "durable identity",
                "--label",
                "suite=agent-recovery",
                "--cwd",
                f.home().to_str().unwrap(),
                "--no-wait",
                "--json",
            ],
        )
        .output()
        .unwrap(),
    )["agentId"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn visible(f: &Fixture, binary: &Path, id: &str) -> Value {
    // Deliberately no retry: the first requests after ready must see the ID.
    let inspected = success(
        f.command_with_binary(binary, &["inspect", id, "--json"])
            .output()
            .unwrap(),
    );
    assert_eq!(inspected["Id"], id);
    let listed = success(
        f.command_with_binary(binary, &["ls", "--global", "--json"])
            .output()
            .unwrap(),
    );
    assert!(
        listed.as_array().unwrap().iter().any(|row| row["id"] == id),
        "successfully created agent is missing from ls: {listed}"
    );
    inspected
}

fn same_identity(before: &Value, after: &Value) {
    for field in ["Id", "Name", "Provider", "Cwd", "CreatedAt"] {
        assert_eq!(after[field], before[field], "identity changed: {field}");
    }
}

fn recovery_completed(f: &Fixture, pid: u64) {
    let events = std::fs::read_to_string(f.home().join("daemon.log")).unwrap();
    assert!(events.lines().any(|line| {
        let event: Value = serde_json::from_str(line).unwrap();
        event["pid"] == pid && event["event"] == "recovery_complete"
    }));
}

#[test]
fn agent_identity_is_queryable_immediately_after_graceful_and_crash_recovery() {
    let f = Fixture::new();
    let binary = Path::new(env!("CARGO_BIN_EXE_rust-paseo"));
    let started = f.start();
    assert_ne!(
        started["listen"]
            .as_str()
            .unwrap()
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .port(),
        6767
    );
    let id = create(&f, binary, "hold");
    let before = visible(&f, binary, &id);
    assert_eq!(before["Status"], "running");

    let restarted = f.invoke(&["daemon", "restart", "--timeout", "10", "--json"]);
    same_identity(&before, &visible(&f, binary, &id));
    recovery_completed(&f, restarted["pid"].as_u64().unwrap());

    // Resume an actual offline turn, then lose the daemon while it is running.
    f.invoke(&["send", &id, "hold", "--no-wait", "--json"]);
    assert_eq!(visible(&f, binary, &id)["Status"], "running");
    let pid = restarted["pid"].as_u64().unwrap() as u32;
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    wait_dead(pid);
    let recovered = f.start();
    let immediate = visible(&f, binary, &id);
    same_identity(&before, &immediate);
    assert_eq!(immediate["Status"], "error");
    recovery_completed(&f, recovered["pid"].as_u64().unwrap());
    std::thread::sleep(Duration::from_secs(2));
    same_identity(&before, &visible(&f, binary, &id));
}

#[test]
fn agent_identity_survives_storage_layouts_and_binary_switch() {
    let f = Fixture::new();
    // CI defaults to the just-built binary. Rehearsals set this to a real older
    // release; no production service/home or installed binary is ever modified.
    let source = std::env::var_os("PASEO_RECOVERY_SOURCE_BIN")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_rust-paseo").into());
    let target = std::env::var_os("PASEO_RECOVERY_TARGET_BIN")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| env!("CARGO_BIN_EXE_rust-paseo").into());
    success(
        f.command_with_binary(&source, &["daemon", "start", "--timeout", "10", "--json"])
            .output()
            .unwrap(),
    );
    let nested = create(&f, &source, "hold");
    let legacy = create(&f, &source, "hold");
    let before = [visible(&f, &source, &nested), visible(&f, &source, &legacy)];
    success(
        f.command_with_binary(&source, &["daemon", "stop", "--json"])
            .output()
            .unwrap(),
    );

    // Both layouts have been supported by Node and Rust. Move just one record
    // to the legacy path and add an opaque future field to each durable record.
    let old_path = agent_path(f.home(), &legacy);
    std::fs::rename(
        old_path,
        f.home().join("agents").join(format!("{legacy}.json")),
    )
    .unwrap();
    for id in [&nested, &legacy] {
        let path = agent_path(f.home(), id);
        let mut record: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        record["recoveryRegressionField"] = json!({"preserved": true});
        std::fs::write(path, serde_json::to_vec(&record).unwrap()).unwrap();
    }

    let replacement = success(
        f.command_with_binary(&target, &["daemon", "start", "--timeout", "10", "--json"])
            .output()
            .unwrap(),
    );
    for (id, before) in [&nested, &legacy].into_iter().zip(&before) {
        same_identity(before, &visible(&f, &target, id));
    }
    recovery_completed(&f, replacement["pid"].as_u64().unwrap());

    // Exercise the target writer too: a legacy record moves on its next
    // durable update, and opaque fields must survive that rewrite and reopen.
    for id in [&nested, &legacy] {
        let sent = success(
            f.command_with_binary(&target, &["send", id, "resume", "--json"])
                .output()
                .unwrap(),
        );
        assert_eq!(sent["status"], "completed");
        let record: Value =
            serde_json::from_slice(&std::fs::read(agent_path(f.home(), id)).unwrap()).unwrap();
        assert_eq!(record["labels"]["suite"], "agent-recovery");
        assert_eq!(
            record["recoveryRegressionField"],
            json!({"preserved": true})
        );
    }
    assert!(
        !f.home()
            .join("agents")
            .join(format!("{legacy}.json"))
            .exists()
    );
    let reopened = success(
        f.command_with_binary(&target, &["daemon", "restart", "--timeout", "10", "--json"])
            .output()
            .unwrap(),
    );
    for (id, before) in [&nested, &legacy].into_iter().zip(&before) {
        same_identity(before, &visible(&f, &target, id));
    }
    recovery_completed(&f, reopened["pid"].as_u64().unwrap());
}

#[test]
fn unknown_deleted_and_other_home_ids_remain_not_found_after_recovery() {
    let f = Fixture::new();
    let other = Fixture::new();
    let binary = Path::new(env!("CARGO_BIN_EXE_rust-paseo"));
    f.start();
    let deleted = create(&f, binary, "hold");
    let retained = create(&f, binary, "hold");
    visible(&f, binary, &deleted);
    visible(&f, binary, &retained);
    f.invoke(&["daemon", "stop", "--json"]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let storage = paseo_storage::Storage::open(f.home()).await.unwrap();
        storage.agents.remove(&deleted).await.unwrap();
    });
    f.start();
    visible(&f, binary, &retained);
    for id in [&deleted, "00000000-0000-4000-8000-000000000000"] {
        failed(
            f.command(&["inspect", id, "--json"]).output().unwrap(),
            "AGENT_NOT_FOUND",
        );
    }
    other.start();
    failed(
        other
            .command(&["inspect", &retained, "--json"])
            .output()
            .unwrap(),
        "AGENT_NOT_FOUND",
    );
    assert_eq!(other.invoke(&["ls", "--global", "--json"]), json!([]));
    let listed = f.invoke(&["ls", "--global", "--json"]);
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["id"], retained);
}
