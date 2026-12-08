use std::{fs, path::PathBuf, process::Command};

use paseo_storage::{AgentRecord, Storage, creation_identity, request_fingerprint};
use serde_json::{Value, json};
use tempfile::tempdir;

#[test]
fn frozen_node_fingerprints_cover_js_numbers_collation_and_integer_key_order() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/node-v0.18.2.json")).unwrap();
    for vector in fixture["fingerprint_vectors"].as_array().unwrap() {
        assert_eq!(
            request_fingerprint(&vector["input"]),
            vector["expected"].as_str().unwrap(),
            "input: {}",
            vector["input"]
        );
    }
}

#[test]
fn cwd_directory_names_match_node_win32_path_rules_on_linux() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/node-v0.18.2.json")).unwrap();
    for vector in fixture["cwd_vectors"].as_array().unwrap() {
        if vector["unsafe"] == true {
            let record: AgentRecord = serde_json::from_value(json!({"id":"safe-id", "provider":"pi", "cwd":vector["cwd"], "createdAt":"test", "updatedAt":"test"})).unwrap();
            assert!(
                record.validate().is_err(),
                "cwd must not escape the agent directory"
            );
        } else {
            assert_eq!(
                AgentRecord::project_directory(vector["cwd"].as_str().unwrap()),
                vector["expected"].as_str().unwrap(),
                "cwd: {}",
                vector["cwd"]
            );
        }
    }
}

fn oracle(mode: &str, home: &std::path::Path) {
    let result = Command::new("node")
        .arg(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/node_oracle.mjs"))
        .arg(mode)
        .arg(home)
        .output()
        .expect("Node oracle execution");
    assert!(
        result.status.success(),
        "Node oracle {mode} failed: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    // Oracle never emits credentials, record contents, or production paths.
    assert!(result.stdout.is_empty());
}

#[tokio::test]
async fn node_to_rust_to_node_files_and_creation_replays() {
    let root = std::env::var_os("PASEO_NODE_SERVER_ROOT").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/server"));
    if !root
        .join("dist/server/server/agent/agent-storage.js")
        .exists()
    {
        eprintln!(
            "Node baseline not installed; frozen oracle vectors still run. Set PASEO_NODE_SERVER_ROOT for live differential testing."
        );
        return;
    }
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join(".storage-oracle-home"),
        b"isolated-storage-test\n",
    )
    .unwrap();
    oracle("generate", dir.path());
    let store = Storage::open(dir.path()).await.unwrap();
    assert!(store.agents.load_issues().is_empty());
    assert_eq!(store.agents.list_all().len(), 1);
    let fixtures: Value =
        serde_json::from_slice(&fs::read(dir.path().join("oracle.json")).unwrap()).unwrap();
    let keypair_before = fs::read(dir.path().join("daemon-keypair.json")).unwrap();
    let keys = store.home.read_daemon_keypair().await.unwrap().unwrap();
    store.home.write_daemon_keypair(keys).await.unwrap();
    let keypair_after: Value =
        serde_json::from_slice(&fs::read(dir.path().join("daemon-keypair.json")).unwrap()).unwrap();
    assert!(serde_json::from_slice::<Value>(&keypair_before).unwrap() == keypair_after);
    assert_eq!(
        store.home.read_server_id().await.unwrap().as_deref(),
        Some("srv_oracle_temp")
    );
    assert!(store.home.read_local_credential().await.unwrap().is_some());
    let mut config = store.home.read_config().await.unwrap().unwrap();
    config["daemon"]["git"] = json!({"maxProcessConcurrency":3});
    store.home.write_config(config).await.unwrap();
    store
        .agents
        .update("node-agent", |record| {
            record
                .extra
                .insert("title".into(), json!("updated by Rust"));
            Ok(())
        })
        .await
        .unwrap();
    let mut rust_agent = (*store.agents.get("node-agent").unwrap()).clone();
    rust_agent.id = "rust-agent".into();
    store.agents.upsert(rust_agent).await.unwrap();
    store
        .projects
        .update("project_oracle", |record| {
            record["customName"] = json!("Rust project name");
            Ok(())
        })
        .await
        .unwrap();
    store
        .workspaces
        .update("ws_oracle", |record| {
            record["title"] = json!("Rust workspace title");
            Ok(())
        })
        .await
        .unwrap();
    let fingerprint = request_fingerprint(&fixtures["request"]);
    let node_replay = store
        .creations
        .begin(
            "workspace",
            "node-request",
            fingerprint.clone(),
            json!({"workspaceId":"must-not-allocate"}),
        )
        .await
        .unwrap();
    let receipt = node_replay.read().await.unwrap();
    assert_eq!(receipt.snapshot["phase"], "completed");
    assert_eq!(receipt.snapshot["workspaceId"], "ws_node");
    assert!(
        !node_replay
            .claim("workspace", "ws_node", true)
            .await
            .unwrap()
    );
    drop(node_replay);
    let rust = store
        .creations
        .begin(
            "workspace",
            "rust-request",
            fingerprint,
            json!({"workspaceId":"ws_rust"}),
        )
        .await
        .unwrap();
    assert!(rust.claim("workspace", "ws_rust", false).await.unwrap());
    let mut receipt = rust.read().await.unwrap();
    receipt.snapshot["phase"] = json!("completed");
    receipt.snapshot["revision"] = json!(1);
    rust.save(receipt).await.unwrap();
    assert!(
        dir.path()
            .join("creations")
            .join(format!(
                "{}.json",
                creation_identity("workspace", "rust-request")
            ))
            .exists()
    );
    drop(rust);
    oracle("verify", dir.path());
}
