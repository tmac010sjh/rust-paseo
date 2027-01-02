#![cfg(target_os = "linux")]
//! First-run and repeated onboarding through the real CLI in disposable homes.
use serde_json::Value;
use std::{
    path::Path,
    process::{Command, Output},
};

struct Home(tempfile::TempDir);
impl Home {
    fn new() -> Self {
        Self(tempfile::tempdir().expect("temporary home"))
    }
    fn path(&self) -> &Path {
        self.0.path()
    }
    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", self.path())
            .env("PATH", "/usr/bin:/bin")
            .current_dir(self.path())
            .arg("--home")
            .arg(self.path())
            .args(args)
            .output()
            .expect("run isolated CLI")
    }
    fn stop(&self) {
        let _ = self.run(&["daemon", "stop", "--force", "--timeout", "1", "--json"]);
    }
}
impl Drop for Home {
    fn drop(&mut self) {
        self.stop();
    }
}

fn unused_loopback_port() -> u16 {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("reserve loopback port");
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    port
}

fn onboard(home: &Home) -> (Output, Value) {
    let output = home.run(&["--json", "onboard", "--no-relay", "--timeout", "15"]);
    assert!(
        output.status.success(),
        "onboard failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: Value = serde_json::from_slice(&output.stdout).expect("one JSON output document");
    (output, value)
}

#[test]
fn onboard_help_matches_the_official_cli_0182_oracle() {
    let home = Home::new();
    let run = |args: &[&str], raw: bool| {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        command
            .env_clear()
            .env("HOME", home.path())
            .env("XDG_CONFIG_HOME", home.path().join(".config"))
            .current_dir(home.path());
        if raw {
            command.env("RUST_PASEO_HELP_STYLE", "clap");
        }
        command
            .args(args)
            .output()
            .expect("run isolated help command")
    };
    let expected = paseo_cli::onboard::HELP.as_bytes();
    for args in [
        &["onboard", "--help"][..],
        &["--home", "./new", "onboard", "-h"],
        &["--host=unreachable.invalid", "onboard", "--help"],
        &["--host", "onboard", "--json", "onboard", "-h"],
    ] {
        let output = run(args, false);
        assert!(output.status.success(), "{args:?}");
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, expected, "{args:?}");
    }
    for args in [
        &["onboard", "--", "--help"][..],
        &["onboard", "--unknown", "-h"],
        &["--unknown", "onboard", "--help"],
    ] {
        let output = run(args, false);
        assert!(!output.status.success(), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
    for output in [
        run(&["--home", "onboard", "-h"], false),
        run(&["onboard", "--help"], true),
    ] {
        assert!(output.status.success());
        assert!(output.stderr.is_empty());
        assert_ne!(output.stdout, expected);
        assert!(
            String::from_utf8(output.stdout)
                .unwrap()
                .contains("Usage: rust-paseo")
        );
    }
    assert_eq!(std::fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn empty_home_starts_real_daemon_and_repeated_onboard_reuses_it() {
    let home = Home::new();
    let (first_output, first) = onboard(&home);
    assert_eq!(first["relayEnabled"], false);
    assert_eq!(first["url"], Value::Null);
    assert_eq!(first["qr"], Value::Null);
    assert_eq!(first["alreadyRunning"], false);
    assert!(first["pid"].as_u64().is_some());
    assert_eq!(first_output.stderr, b"");
    let listen = first["listen"]
        .as_str()
        .expect("published loopback endpoint");
    assert!(listen.starts_with("127.0.0.1:") || listen.starts_with("[::1]:"));

    let config: Value = serde_json::from_slice(
        &std::fs::read(home.path().join("config.json")).expect("persisted first-run config"),
    )
    .unwrap();
    assert_eq!(config["daemon"]["listen"], "127.0.0.1:0");
    assert_eq!(config["daemon"]["relay"]["enabled"], false);
    assert_eq!(config["features"]["dictation"]["enabled"], false);

    let (_second_output, second) = onboard(&home);
    assert_eq!(second["relayEnabled"], false);
    assert_eq!(second["alreadyRunning"], true);
    assert_eq!(second["pid"], first["pid"]);
    assert_eq!(second["listen"], first["listen"]);
    home.stop();
}

#[test]
fn enabled_relay_returns_a_real_pairing_offer_over_the_daemon_rpc() {
    use base64::Engine;

    let home = Home::new();
    let relay_port = unused_loopback_port();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "daemon": {
                "relay": {
                    "enabled": true,
                    "endpoint": format!("127.0.0.1:{relay_port}"),
                    "useTls": false,
                    "publicEndpoint": "relay.test.invalid:443",
                    "publicUseTls": true
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let output = home.run(&["--json", "onboard", "--relay", "--timeout", "15"]);
    assert!(
        output.status.success(),
        "isolated onboard failed with code-only diagnostic: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).expect("single JSON document");
    assert_eq!(result["relayEnabled"], true);
    assert!(
        result["url"]
            .as_str()
            .is_some_and(|url| { url.starts_with("https://app.paseo.sh/#offer=") })
    );
    assert!(result["qr"].as_str().is_some_and(|qr| !qr.is_empty()));
    // Verify that the link carries the daemon's real public identity and the
    // configured public relay endpoint without printing the bearer link.
    let encoded = result["url"]
        .as_str()
        .unwrap()
        .strip_prefix("https://app.paseo.sh/#offer=")
        .unwrap();
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(encoded)
        .expect("daemon offer is base64url");
    let offer: Value = serde_json::from_slice(&decoded).expect("daemon offer JSON");
    assert_eq!(offer["v"], 2);
    assert!(
        offer["serverId"]
            .as_str()
            .is_some_and(|id| id.starts_with("srv_"))
    );
    assert!(
        offer["daemonPublicKeyB64"]
            .as_str()
            .is_some_and(|key| !key.is_empty())
    );
    assert_eq!(offer["relay"]["endpoint"], "relay.test.invalid:443");
    // Captured stdout is non-TTY, so the CLI explains that it did not render QR.
    assert!(
        result["note"]
            .as_str()
            .is_some_and(|note| note.contains("terminal width"))
    );
}

#[test]
fn pairing_rpc_failure_is_redacted_to_a_stable_onboard_error() {
    for (base_url, code, message) in [
        (
            "   ",
            "ONBOARD_START_FAILED",
            "Daemon did not become ready for onboarding",
        ),
        (
            "///",
            "ONBOARD_RPC_FAILED",
            "Daemon pairing offer request failed",
        ),
    ] {
        let home = Home::new();
        let relay = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let relay_port = relay.local_addr().unwrap().port();
        std::fs::write(
            home.path().join("config.json"),
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "app": {"baseUrl": base_url},
                "daemon": {
                    "relay": {
                        "enabled": true,
                        "endpoint": format!("127.0.0.1:{relay_port}"),
                        "useTls": false
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let output = home.run(&["--json", "onboard", "--relay", "--timeout", "15"]);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        let error: Value = serde_json::from_slice(&output.stderr).expect("JSON error document");
        assert_eq!(error["error"]["code"], code);
        assert_eq!(error["error"]["message"], message);
        // Only the RPC case may reach a ready daemon. Inspect through the real
        // instance reader without printing its per-home credentials.
        let instance = paseo_cli::client::read_instance(home.path()).unwrap();
        assert_eq!(instance.is_some(), code == "ONBOARD_RPC_FAILED");
    }
}

#[test]
fn invalid_hostnames_and_listen_values_fail_before_daemon_start() {
    let home = Home::new();
    for (arguments, expected_code) in [
        (
            vec!["--json", "onboard", "--no-relay", "--hostnames", "bad host"],
            "ONBOARD_INVALID_HOSTNAME",
        ),
        (
            vec!["--json", "onboard", "--no-relay", "--listen", "0.0.0.0:0"],
            "ONBOARD_INVALID_LISTEN",
        ),
    ] {
        let output = home.run(&arguments);
        assert!(!output.status.success());
        let error: Value = serde_json::from_slice(&output.stderr).unwrap();
        assert_eq!(error["error"]["code"], expected_code);
        assert!(output.stdout.is_empty());
        assert!(!home.path().join("paseo.pid").exists());
    }
}

#[test]
fn existing_configuration_is_preserved_and_hostnames_are_normalized() {
    let home = Home::new();
    std::fs::write(
        home.path().join("config.json"),
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "daemon": {"relay": {"enabled": false}, "mcp": {"enabled": true}},
            "app": {"baseUrl": "https://custom.invalid"},
            "features": {"dictation": {"enabled": true}, "voiceMode": {"enabled": true}},
            "custom": {"kept": true}
        }))
        .unwrap(),
    )
    .unwrap();
    let output = home.run(&[
        "--json",
        "onboard",
        "--no-relay",
        "--hostnames",
        " one.example,.two.example ",
        "--timeout",
        "15",
    ]);
    assert!(
        output.status.success(),
        "onboard failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let config: Value =
        serde_json::from_slice(&std::fs::read(home.path().join("config.json")).unwrap()).unwrap();
    assert_eq!(config["custom"]["kept"], true);
    assert_eq!(config["daemon"]["mcp"]["enabled"], true);
    assert_eq!(config["app"]["baseUrl"], "https://custom.invalid");
    assert_eq!(config["features"]["dictation"]["enabled"], true);
    assert_eq!(
        config["daemon"]["hostnames"],
        serde_json::json!(["one.example", ".two.example"])
    );
}

#[test]
fn missing_pairing_offer_returns_a_stable_error() {
    let no_offer = Home::new();
    let output = no_offer.run(&["--json", "onboard", "--timeout", "15"]);
    assert_eq!(output.status.code(), Some(1));
    let error: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(error["error"]["code"], "ONBOARD_OFFER_UNAVAILABLE");
    assert!(output.stdout.is_empty());
}

#[test]
fn damaged_home_and_remote_host_fail_without_pairing_output() {
    let home = Home::new();
    std::fs::write(home.path().join("config.json"), "{damaged").unwrap();
    let damaged = home.run(&["--json", "onboard", "--no-relay", "--timeout", "1"]);
    assert!(!damaged.status.success());
    let error: Value = serde_json::from_slice(&damaged.stderr).unwrap();
    assert_eq!(error["error"]["code"], "ONBOARD_CONFIG_INVALID");
    assert!(damaged.stdout.is_empty());

    let remote = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .env("HOME", home.path())
        .env("PATH", "/usr/bin:/bin")
        .current_dir(home.path())
        .args(["--host", "ws://127.0.0.1:1", "--json", "onboard"])
        .output()
        .unwrap();
    assert!(!remote.status.success());
    let error: Value = serde_json::from_slice(&remote.stderr).unwrap();
    assert_eq!(error["error"]["code"], "ONBOARD_LOCAL_ONLY");
    assert!(remote.stdout.is_empty());
}
#[path = "onboard/restart.rs"]
mod restart;
