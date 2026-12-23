//! PRD §5.4: a real CLI inspect/logs against an isolated daemon and offline Pi.
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    provider_runs::ProviderLaunchConfig,
    server::{SessionServer, SessionServerConfig},
};
use serde_json::{Value, json};
use std::{os::unix::fs::PermissionsExt, process::Command, time::Duration};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inspect_and_logs_expose_durable_safe_failure_diagnostics() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let peer = home.path().join("pi-peer");
    std::fs::write(
        &peer,
        include_bytes!("../../paseo-daemon/tests/fixtures/provider_peer.py"),
    )
    .unwrap();
    std::fs::set_permissions(&peer, std::fs::Permissions::from_mode(0o700)).unwrap();
    let config = ProviderLaunchConfig {
        pi: peer,
        env: [(
            "DAEMON_PEER_LOG".into(),
            home.path()
                .join("peer.jsonl")
                .to_string_lossy()
                .into_owned(),
        )]
        .into(),
        ..ProviderLaunchConfig::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    let token = dispatcher
        .storage()
        .home
        .rotate_local_credential()
        .await
        .unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher.clone(),
        LocalCredential::from_token(&token).unwrap(),
    )
    .await
    .unwrap();
    assert_ne!(server.local_addr().port(), 6767);
    let endpoint = format!("ws://{}/ws", server.local_addr());
    let credential_home = home.path().join(".paseo");
    std::fs::create_dir_all(&credential_home).unwrap();
    std::fs::write(credential_home.join("local-credential"), &token).unwrap();
    std::fs::write(
        credential_home.join("paseo.pid"),
        json!({"listen": endpoint}).to_string(),
    )
    .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":id,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(created["type"], "agent.create.response");
    let sent = dispatcher.dispatch(json!({"type":"send_agent_message_request","requestId":"send","agentId":id,"messageId":"fault","text":"diagnostic:rate-limit"})).await;
    assert_eq!(sent["payload"]["accepted"], true);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let fetched = dispatcher
                .dispatch(json!({"type":"fetch_agent_request","requestId":"wait","agentId":id}))
                .await;
            if fetched["payload"]["agent"]["status"] == "error" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let invoke = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home.path())
            .env("PATH", "/usr/bin:/bin")
            .arg("--host")
            .arg(&endpoint)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let value: Value = serde_json::from_slice(&output.stdout).unwrap();
        let text = value.to_string();
        assert!(!text.contains("fixture-credential-do-not-store"));
        assert!(!text.contains("fixture-cookie-do-not-store"));
        value
    };
    let inspected = invoke(&["inspect", &id, "--json"]);
    assert_eq!(inspected["Status"], "error");
    assert!(
        inspected["LastError"]
            .as_str()
            .unwrap()
            .contains("PROVIDER_RATE_LIMITED")
    );
    assert_eq!(inspected["LastFailure"]["agentId"], id);
    assert_eq!(inspected["LastFailure"]["code"], "PROVIDER_RATE_LIMITED");
    assert!(inspected["LastFailure"]["timestamp"].is_string());
    let logs = invoke(&["logs", &id, "--json", "--tail", "10"]);
    assert!(logs.to_string().contains("PROVIDER_RATE_LIMITED"));
    server.shutdown().await.unwrap();
}
