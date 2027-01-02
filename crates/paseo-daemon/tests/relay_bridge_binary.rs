//! Formal executable relay startup validation with private temp homes only.
use std::{process::Stdio, time::Duration};

use paseo_relay::KeyPair;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::{Child, Command},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(15);

fn command(home: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"));
    command
        .arg("--home")
        .arg(home)
        .args(["--listen", "127.0.0.1:0", "--worker-threads", "2"])
        .env("HOME", home)
        .env("PASEO_HOME", home)
        .kill_on_drop(true);
    command
}

async fn stop(child: &mut Child) {
    assert!(
        Command::new("/bin/kill")
            .arg("-TERM")
            .arg(child.id().unwrap().to_string())
            .status()
            .await
            .unwrap()
            .success()
    );
    assert!(
        timeout(WAIT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
}

#[tokio::test]
async fn disabled_relay_does_not_read_or_replace_invalid_e2ee_key_material() {
    let home = tempfile::tempdir().unwrap();
    tokio::fs::write(
        home.path().join("config.json"),
        br#"{"daemon":{"relay":{"enabled":false}}}"#,
    )
    .await
    .unwrap();
    // If disabled relay tried to load its key this must fail. Public server-id
    // creation remains the dispatcher responsibility, independent of relay.
    let sentinel = "invalid-disabled-key-sentinel";
    tokio::fs::write(home.path().join("daemon-keypair.json"), sentinel)
        .await
        .unwrap();
    let mut child = command(home.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let ready: Value = serde_json::from_str(
        &timeout(WAIT, lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(ready["event"], "listening");
    assert_eq!(ready.as_object().unwrap().len(), 2);
    stop(&mut child).await;
    assert_eq!(
        tokio::fs::read_to_string(home.path().join("daemon-keypair.json"))
            .await
            .unwrap(),
        sentinel
    );
}

#[tokio::test]
async fn invalid_admission_configuration_fails_before_ready_and_is_redacted() {
    for auth in [
        json!(null),
        json!("invalid-auth-secret"),
        json!({"mode":null}),
        json!({"mode":"unknown-mode-secret"}),
        json!({"mode":"nodeCompatible","password":null}),
        json!({"mode":"nodeCompatible","password":""}),
        json!({"mode":"nodeCompatible","password":"invalid-hash-secret"}),
        json!({"mode":"nodeCompatible","password":42}),
    ] {
        let home = tempfile::tempdir().unwrap();
        let config =
            serde_json::to_vec(&json!({"daemon":{"auth":auth,"relay":{"enabled":false}}})).unwrap();
        tokio::fs::write(home.path().join("config.json"), &config)
            .await
            .unwrap();
        let result = timeout(WAIT, command(home.path()).output())
            .await
            .unwrap()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        assert_eq!(
            String::from_utf8(result.stderr).unwrap(),
            "paseo-daemon: session admission initialization failed\n"
        );
        assert_eq!(
            tokio::fs::read(home.path().join("config.json"))
                .await
                .unwrap(),
            config
        );
    }
}

#[tokio::test]
async fn formal_executable_requires_explicit_node_mode_for_credential_free_hello() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};
    for (auth, admitted) in [
        (None, false),
        (Some(json!({"mode":"localCredential"})), false),
        (Some(json!({"mode":"nodeCompatible"})), true),
    ] {
        let home = tempfile::tempdir().unwrap();
        let mut config = json!({"daemon":{"relay":{"enabled":false}}});
        if let Some(auth) = auth {
            config["daemon"]["auth"] = auth;
        }
        tokio::fs::write(
            home.path().join("config.json"),
            serde_json::to_vec(&config).unwrap(),
        )
        .await
        .unwrap();
        let mut child = command(home.path())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let ready: Value = serde_json::from_str(
            &timeout(WAIT, lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let address = ready["address"].as_str().unwrap();
        assert!(address.starts_with("127.0.0.1:") && !address.ends_with(":6767"));
        let (mut peer, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
        peer.send(Message::text(json!({"type":"hello","clientId":"credential-free-test","clientType":"browser","protocolVersion":1}).to_string())).await.unwrap();
        let reply = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
        let reply: Value = serde_json::from_str(reply.to_text().unwrap()).unwrap();
        if admitted {
            assert_eq!(reply["message"]["payload"]["status"], "server_info");
        } else {
            assert_eq!(reply["type"], "hello.rejected");
            assert_eq!(reply["reason"], "password_required");
            assert_eq!(reply["accepts"], json!([]));
        }
        stop(&mut child).await;
    }
}

#[tokio::test]
async fn enabled_relay_rejects_invalid_configuration_or_identity_without_echoing_secrets() {
    // Deliberately unroutable public advertisement is not used as a dial target;
    // invalid private endpoint / keypair must fail before reporting readiness.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();
    let pair = KeyPair::generate();
    let mut wrong_pair: Value = serde_json::from_str(&pair.to_daemon_json().unwrap()).unwrap();
    wrong_pair["publicKeyB64"] = json!(paseo_relay::crypto::export_public_key(
        &KeyPair::generate().public_key
    ));
    for (relay, material, expected_diagnostic) in [
        (
            json!({"enabled":true,"endpoint":"invalid-endpoint-secret"}),
            json!({"secretKeyB64":"key-document-secret"}),
            // The public daemon-config snapshot validates pairing endpoints
            // during dispatcher construction, before relay identity loading.
            "paseo-daemon: dispatcher initialization failed\n",
        ),
        (
            json!({"enabled":true,"endpoint":endpoint,"useTls":false}),
            json!({"v":2,"publicKeyB64":"invalid","secretKeyB64":"key-document-secret"}),
            "paseo-daemon: relay initialization failed\n",
        ),
        (
            json!({"endpoint":endpoint,"useTls":false}),
            wrong_pair,
            "paseo-daemon: relay initialization failed\n",
        ),
    ] {
        let home = tempfile::tempdir().unwrap();
        let secret = material["secretKeyB64"].as_str().unwrap().to_owned();
        let document = serde_json::to_vec(&material).unwrap();
        let config = serde_json::to_vec(&json!({"daemon":{"relay":relay}})).unwrap();
        tokio::fs::write(home.path().join("config.json"), &config)
            .await
            .unwrap();
        tokio::fs::write(home.path().join("daemon-keypair.json"), &document)
            .await
            .unwrap();
        let result = timeout(WAIT, command(home.path()).output())
            .await
            .unwrap()
            .unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
        let diagnostic = String::from_utf8(result.stderr).unwrap();
        assert_eq!(diagnostic, expected_diagnostic);
        assert!(!diagnostic.contains(&secret));
        assert!(!diagnostic.contains("invalid-endpoint-secret"));
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err(),
            "invalid relay must fail before dialing"
        );
        assert!(
            tokio::fs::read(home.path().join("config.json"))
                .await
                .unwrap()
                == config,
            "invalid configuration must not be silently replaced"
        );
        assert!(
            tokio::fs::read(home.path().join("daemon-keypair.json"))
                .await
                .unwrap()
                == document,
            "invalid identity must not be silently replaced"
        );
    }
}
