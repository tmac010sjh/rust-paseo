use serde_json::Value;
use std::{path::Path, process::Command};
use tempfile::{TempDir, tempdir};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

fn secure_tempdir() -> TempDir {
    let dir = tempdir().unwrap();
    #[cfg(unix)]
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

fn run(home: &Path, args: &[&str]) -> std::process::Output {
    let user_home = tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    command
        .env_clear()
        .env("HOME", user_home.path())
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args(["--home"])
        .arg(home)
        .args(args);
    command.output().expect("run isolated paseo doctor")
}

#[test]
fn offline_doctor_emits_one_json_report_and_skips_network_checks() {
    let home = secure_tempdir();
    let output = run(home.path(), &["doctor", "--offline", "--json"]);
    assert!(
        output.status.success(),
        "doctor failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let report: Value = serde_json::from_slice(&output.stdout).expect("one JSON doctor report");
    assert_eq!(report["ok"], true);
    let checks = report["checks"].as_array().unwrap();
    assert_eq!(checks.iter().filter(|c| c["name"] == "daemon").count(), 1);
    assert_eq!(
        checks.iter().find(|c| c["name"] == "daemon").unwrap()["status"],
        "skipped"
    );
    assert_eq!(
        checks.iter().find(|c| c["name"] == "relay").unwrap()["status"],
        "skipped"
    );
    assert_eq!(
        checks.iter().find(|c| c["name"] == "home").unwrap()["status"],
        "ok"
    );
    assert_eq!(
        std::fs::read_dir(home.path()).unwrap().count(),
        0,
        "offline doctor must not create home files"
    );
}

#[test]
fn malformed_home_configuration_fails_without_echoing_secret_contents() {
    let home = secure_tempdir();
    std::fs::write(
        home.path().join("config.json"),
        r#"{"apiToken":"doctor-secret-marker","broken""#,
    )
    .unwrap();
    let output = run(home.path(), &["doctor", "--offline", "--json"]);
    assert!(!output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("doctor-secret-marker"));
    let report: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(report["ok"], false);
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|check| check["name"] == "home")
            .unwrap()["status"],
        "error"
    );
}

#[test]
fn offline_doctor_human_output_lists_checks_without_json_wrapping() {
    let home = secure_tempdir();
    let output = run(home.path(), &["doctor", "--offline"]);
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.starts_with("Paseo doctor: healthy\n"));
    assert!(stdout.contains("[SKIP ] daemon"));
    assert!(!stdout.trim_start().starts_with('{'));
}

#[test]
fn missing_home_is_reported_and_sets_nonzero_exit_status() {
    let parent = tempdir().unwrap();
    let missing = parent.path().join("missing");
    let output = run(&missing, &["doctor", "--offline", "--json"]);
    assert!(!output.status.success());
    let report: Value =
        serde_json::from_slice(&output.stdout).expect("JSON doctor report even on failed checks");
    assert_eq!(report["ok"], false);
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "home")
            .unwrap()["status"],
        "error"
    );
    assert!(!missing.exists(), "doctor must not create a missing home");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn online_doctor_checks_protocol_and_relay_using_an_isolated_loopback_peer() {
    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::{net::TcpListener, time::Duration};
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let _hello = socket.next().await.unwrap().unwrap();
        socket
            .send(Message::text(
                json!({
                    "type":"session",
                    "message":{"type":"status","payload":{
                        "status":"server_info","protocolVersion":1,"version":"0.1.0",
                        "features":{"daemonStatusRpc":true}
                    }}
                })
                .to_string(),
            ))
            .await
            .unwrap();
        let request: Value = serde_json::from_str(
            socket
                .next()
                .await
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap()
                .as_str(),
        )
        .unwrap();
        let request_id = request["message"]["requestId"].clone();
        socket
            .send(Message::text(
                json!({
                    "type":"session",
                    "message":{"type":"daemon.get_status.response","payload":{
                        "requestId":request_id,"relay":{
                            "enabled":true,"connected":true,
                            "endpoint":"doctor-secret-marker-do-not-print"
                        }
                    }}
                })
                .to_string(),
            ))
            .await
            .unwrap();
    });

    let user_home = tempdir().unwrap();
    let host = format!("ws://{address}/ws");
    let output = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", user_home.path())
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .args(["--host", &host, "doctor", "--json"])
            .output()
            .expect("run doctor against isolated loopback peer")
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!String::from_utf8_lossy(&output.stdout).contains("doctor-secret-marker-do-not-print"));
    assert_eq!(report["ok"], true);
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "daemon")
            .unwrap()["status"],
        "ok"
    );
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "relay")
            .unwrap()["status"],
        "ok"
    );
    tokio::time::timeout(Duration::from_secs(2), peer)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn online_probe_of_unstarted_temporary_home_is_a_warning_not_a_cli_error() {
    let home = secure_tempdir();
    let output = run(home.path(), &["doctor", "--json"]);
    assert!(
        output.status.success(),
        "daemon absence is diagnostic, not execution failure"
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ok"], true);
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "daemon")
            .unwrap()["status"],
        "warning"
    );
    assert_eq!(
        report["checks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "relay")
            .unwrap()["status"],
        "skipped"
    );
}
