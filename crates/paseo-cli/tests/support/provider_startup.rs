//! Exercise the incident's actual CLI run/create/error rendering path offline.
//!
//! The daemon-side contract is covered by `paseo-daemon`'s startup matrix
//! (core PRD §6, bug-20261216-f17465). This file adds the missing outer layer:
//! a real `rust-paseo` subprocess must surface the same safe, correlated
//! startup diagnostic and must still create a working agent afterwards.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_provider_startup_error_keeps_correlation_and_retry_can_create_session() {
    let fixture = Fixture::new().await;
    for provider in ["pi", "claude", "codex"] {
        let binary = fixture.home.path().join(format!("{provider}-peer"));
        let original = std::fs::read(&binary).unwrap();
        // Leave the launch path configured but make the real exec fail.
        std::fs::remove_file(&binary).unwrap();
        let args = [
            "run",
            "offline startup reproduction",
            "--provider",
            provider,
            "--model",
            "offline/fixture",
            "--no-wait",
            "--json",
        ];
        let output = fixture.command(&args).output().unwrap();
        assert_eq!(output.status.code(), Some(1), "provider={provider}");
        let error = failure(output, "INTERNAL_ERROR");
        let message = error["error"]["message"].as_str().unwrap();
        // Same bounded shape the daemon already emits; no raw provider text.
        assert!(
            message.starts_with("Provider startup failed [spawn_failed; correlation_id="),
            "{provider}: {error}"
        );
        let correlation = message
            .split("correlation_id=")
            .nth(1)
            .unwrap()
            .trim_end_matches(']');
        uuid::Uuid::parse_str(correlation).unwrap();
        assert!(!message.contains("offline/fixture"), "{error}");
        assert!(!message.contains(fixture.home.path().to_str().unwrap()));
        assert!(!message.contains(fixture.cwd.path().to_str().unwrap()));
        // Restore the peer and prove the same CLI arguments now succeed.
        std::fs::write(&binary, original).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700)).unwrap();
        let created = fixture.invoke(&args);
        assert_eq!(created["provider"], provider);
        fixture.idle(created["agentId"].as_str().unwrap()).await;
    }
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_send_timeout_then_delayed_admission_recovers_on_same_agent() {
    let peer = include_str!("../../../paseo-daemon/tests/fixtures/provider_peer.py").replacen(
        "            text = message[\"message\"]",
        r#"            text = message["message"]
            if text == 'CANARY_STALL':
                os.write(2, b'Authorization: Bearer CANARY_PRIVATE\n')
                time.sleep(60)
            if text == 'retry':
                time.sleep(0.15)"#,
        1,
    );
    let fixture = Fixture::with_pi_peer(peer.as_bytes()).await;
    let created = fixture.invoke(&["run", "seed", "--provider", "pi", "--no-wait", "--json"]);
    let agent = created["agentId"].as_str().unwrap();
    fixture.idle(agent).await;
    let path = fixture.cwd.path().join("prompt.txt");
    let args = [
        "send",
        agent,
        "--prompt-file",
        path.to_str().unwrap(),
        "--no-wait",
        "--json",
    ];
    std::fs::write(&path, "CANARY_STALL").unwrap();
    let started = Instant::now();
    let error = failure(
        fixture.command(&args).output().unwrap(),
        "DAEMON_REQUEST_FAILED",
    );
    assert!(started.elapsed() < Duration::from_secs(12));
    let id = error["error"]["message"]
        .as_str()
        .unwrap()
        .strip_prefix("Provider startup failed [timeout; correlation_id=")
        .unwrap()
        .strip_suffix(']')
        .unwrap();
    uuid::Uuid::parse_str(id).unwrap();
    assert!(!error.to_string().contains("CANARY"));
    std::fs::write(&path, "retry").unwrap();
    assert_eq!(fixture.invoke(&args)["status"], "sent");
    fixture.idle(agent).await;
    fixture.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cli_pi_first_turn_failure_keeps_correlation_and_retry_can_create_session() {
    let base = include_str!("../../../paseo-daemon/tests/fixtures/provider_peer.py");
    let marker = "        elif kind == \"prompt\":";
    assert!(base.contains(marker), "fake Pi prompt branch must exist");
    let fault = r#"        elif kind == "prompt":
            os.write(2, b"HTTP 429 Too Many Requests Authorization: Bearer CANARY_PRIVATE\n")
            sys.exit(23)"#;
    let peer = base.replacen(marker, fault, 1);
    let fixture = Fixture::with_pi_peer(peer.as_bytes()).await;
    let args = [
        "run",
        "private-startup-prompt",
        "--provider",
        "pi",
        "--model",
        "offline/fixture",
        "--no-wait",
        "--json",
    ];
    let output = fixture.command(&args).output().unwrap();
    assert_eq!(output.status.code(), Some(1));
    let error = failure(output, "INTERNAL_ERROR");
    let message = error["error"]["message"].as_str().unwrap();
    assert!(
        message.starts_with("Provider startup failed [exited; correlation_id="),
        "{error}"
    );
    let correlation = message
        .split("correlation_id=")
        .nth(1)
        .unwrap()
        .trim_end_matches(']');
    uuid::Uuid::parse_str(correlation).unwrap();
    for private in [
        "CANARY_PRIVATE",
        "private-startup-prompt",
        "offline/fixture",
        fixture.home.path().to_str().unwrap(),
        fixture.cwd.path().to_str().unwrap(),
    ] {
        assert!(
            !error.to_string().contains(private),
            "leaked {private}: {error}"
        );
    }

    let peer_path = fixture.home.path().join("pi-peer");
    std::fs::write(&peer_path, base).unwrap();
    std::fs::set_permissions(&peer_path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let created = fixture.invoke(&args);
    let agent = created["agentId"].as_str().unwrap();
    uuid::Uuid::parse_str(agent).unwrap();
    fixture.idle(agent).await;
    fixture.server.shutdown().await.unwrap();
}
