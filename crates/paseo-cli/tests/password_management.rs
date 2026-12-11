//! Real CLI password input, persistence and RPC tests; every home is temporary.
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    auth_admission::AdmissionPolicy,
    daemon_password::DaemonPasswordStore,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_storage::HomeStorage;
use serde_json::{Value, json};
use std::{
    path::Path,
    process::{Command, Output},
    sync::Arc,
};

fn command(home: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    command
        .env_clear()
        .env("HOME", home)
        .env("PATH", "/usr/bin:/bin")
        .arg("--home")
        .arg(home)
        .args(args);
    command
}
fn success(output: Output) -> Value {
    assert!(
        output.status.success(),
        "isolated CLI failed; diagnostics redacted"
    );
    serde_json::from_slice(&output.stdout).expect("invalid structured CLI output")
}
fn failure(output: Output, code: &str) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let result: Value =
        serde_json::from_slice(&output.stderr).expect("invalid structured CLI error");
    assert_eq!(result["error"]["code"], code);
}

#[test]
fn setting_requires_tty_and_explicit_endpoint_is_a_local_operation_error() {
    let home = tempfile::tempdir().unwrap();
    failure(
        command(home.path(), &["daemon", "set-password", "--json"])
            .output()
            .unwrap(),
        "PASSWORD_TTY_REQUIRED",
    );
    assert!(!home.path().join("config.json").exists());
    let mut explicit = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    explicit.env_clear().env("HOME", home.path()).args([
        "daemon",
        "set-password",
        "--remove",
        "--host",
        "127.0.0.1:1",
        "--json",
    ]);
    failure(explicit.output().unwrap(), "LOCAL_OPERATION");
    assert!(!home.path().join("config.json").exists());
}

#[tokio::test]
async fn real_tty_confirmation_cancellation_utf8_and_echo_restoration() {
    let home = tempfile::tempdir().unwrap();
    let result = Command::new("python3")
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/password_tty.py"
        ))
        .arg(env!("CARGO_BIN_EXE_rust-paseo"))
        .arg(home.path())
        .output()
        .unwrap();
    let evidence = success(result);
    assert_eq!(evidence["passed"], true);
    assert_eq!(evidence["cases"].as_array().unwrap().len(), 7);
    let case = home.path().join("utf8-backspace");
    let storage = HomeStorage::new(&case);
    let config = storage.read_config().await.unwrap().unwrap();
    let hash = config["daemon"]["auth"]["password"]
        .as_str()
        .unwrap()
        .to_owned();
    let store = DaemonPasswordStore::new(Some(hash), false, None);
    assert!(store.verify("synthetic-密").await.ok);
    let result = success(
        command(&case, &["daemon", "set-password", "--remove", "--json"])
            .output()
            .unwrap(),
    );
    assert_eq!(result["appliedLive"], false);
    assert_eq!(result["passwordConfigured"], false);
    let config = storage.read_config().await.unwrap().unwrap();
    assert_eq!(config["future"], "preserved");
    assert_eq!(config["daemon"]["auth"]["mode"], "nodeCompatible");
    assert!(config["daemon"]["auth"].get("password").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_remove_uses_rpc_and_managed_rejection_never_edits_config() {
    for managed in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let storage = HomeStorage::new(home.path());
        storage
            .write_config(json!({"future":"preserved","daemon":{"auth":{"mode":"nodeCompatible"}}}))
            .await
            .unwrap();
        let token = storage.rotate_local_credential().await.unwrap();
        let store = DaemonPasswordStore::new(None, false, Some(storage.clone()));
        store
            .set_password(Some("synthetic-cli-live".into()), None, true)
            .await
            .unwrap();
        let config = storage.read_config().await.unwrap().unwrap();
        let store = DaemonPasswordStore::new(
            config["daemon"]["auth"]["password"]
                .as_str()
                .map(str::to_owned),
            managed,
            Some(storage.clone()),
        );
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let admission = Arc::new(SessionAdmission::NodeCompatible(
            AdmissionPolicy::with_password_store(
                store.clone(),
                Some(LocalCredential::from_token(&token).unwrap()),
            ),
        ));
        let server = SessionServer::bind_with_admission(
            SessionServerConfig::default(),
            dispatcher,
            admission,
            None,
        )
        .await
        .unwrap();
        assert_ne!(server.local_addr().port(), 6767);
        std::fs::write(
            home.path().join("paseo.pid"),
            json!({"pid":std::process::id(),"listen":server.local_addr().to_string()}).to_string(),
        )
        .unwrap();
        let before = std::fs::read(home.path().join("config.json")).unwrap();
        let mut cli = command(
            home.path(),
            &["daemon", "set-password", "--remove", "--json"],
        );
        // Incorrect environment credentials must not shadow this home's trusted
        // credential during administrative operations.
        cli.env("PASEO_PASSWORD", "synthetic-not-the-current-password");
        let output = cli.output().unwrap();
        if managed {
            failure(output, "PASSWORD_MANAGED_BY_ENV");
            assert!(before == std::fs::read(home.path().join("config.json")).unwrap());
            assert!(store.status().configured);
        } else {
            let result = success(output);
            assert_eq!(result["appliedLive"], true);
            assert_eq!(result["passwordConfigured"], false);
            assert_eq!(result["disconnectedSessionCount"], 0);
            assert!(!store.status().configured);
            let config = storage.read_config().await.unwrap().unwrap();
            assert_eq!(config["future"], "preserved");
            assert!(config["daemon"]["auth"].get("password").is_none());
        }
        server.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn offline_remove_preserves_strict_mode_and_unknown_fields() {
    let home = tempfile::tempdir().unwrap();
    let storage = HomeStorage::new(home.path());
    storage.write_config(json!({"future":true,"daemon":{"auth":{"mode":"localCredential","password":"synthetic-unused-configuration"}}})).await.unwrap();
    let result = success(
        command(
            home.path(),
            &["daemon", "set-password", "--remove", "--json"],
        )
        .output()
        .unwrap(),
    );
    assert_eq!(result["appliedLive"], false);
    let config = storage.read_config().await.unwrap().unwrap();
    assert_eq!(config["daemon"]["auth"]["mode"], "localCredential");
    assert_eq!(config["future"], true);
    assert!(config["daemon"]["auth"].get("password").is_none());
    storage
        .write_config(json!({"future":true,"daemon":{"auth":{"password":""}}}))
        .await
        .unwrap();
    let result = success(
        command(
            home.path(),
            &["daemon", "set-password", "--remove", "--json"],
        )
        .output()
        .unwrap(),
    );
    assert_eq!(result["passwordConfigured"], false);
    let config = storage.read_config().await.unwrap().unwrap();
    assert!(config["daemon"].get("auth").is_none());
    assert_eq!(config["future"], true);
}
