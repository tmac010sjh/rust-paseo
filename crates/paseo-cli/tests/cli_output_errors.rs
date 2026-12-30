#![cfg(target_os = "linux")]
#[path = "support/terminal.rs"]
mod terminal;
use serde_json::{Value, json};
use std::{fs, io, process::Command};

#[test]
fn doctor_closed_pipe_returns_one_formatted_error_without_panicking() {
    let home = tempfile::tempdir().unwrap();
    for format in ["json", "table", "yaml"] {
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        let result = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home.path())
            .current_dir(home.path())
            .arg("--home")
            .arg(home.path())
            .args(["doctor", "--offline", "--format", format])
            .stdout(writer)
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(1),
            "{format}, panic={}",
            String::from_utf8_lossy(&result.stderr).contains("panicked")
        );
        match format {
            "json" => assert_eq!(
                serde_json::from_slice::<Value>(&result.stderr).unwrap(),
                json!({"error":{"code":"OUTPUT_FAILED","message":"Cannot write output"}})
            ),
            "table" => assert_eq!(result.stderr, b"Error: Cannot write output\n"),
            "yaml" => assert_eq!(
                result.stderr,
                b"\"error\":\n  \"code\": \"OUTPUT_FAILED\"\n  \"message\": \"Cannot write output\"\n"
            ),
            _ => unreachable!(),
        }
        assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    }
}

#[test]
fn failed_exclusive_create_preserves_the_preexisting_onboard_tempfile() {
    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("config.json");
    fs::write(&config, b"{}").unwrap();
    // exec preserves the shell PID, making the collision independent of scheduling.
    let script = r#"
        printf keep > ".onboard-config-$$.tmp"
        exec "$1" --home "$HOME" onboard --json --no-relay --port 0
    "#;
    let result = Command::new("/bin/sh")
        .env_clear()
        .env("HOME", home.path())
        .current_dir(home.path())
        .args(["-ec", script, "sh", env!("CARGO_BIN_EXE_rust-paseo")])
        .output()
        .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    let error: Value = serde_json::from_slice(&result.stderr).unwrap();
    assert_eq!(error["error"]["code"], "ONBOARD_CONFIG_WRITE_FAILED");
    assert_eq!(fs::read(config).unwrap(), b"{}");
    let files: Vec<_> = fs::read_dir(home.path())
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "tmp"))
        .collect();
    assert_eq!(
        files.len(),
        1,
        "preexisting file must survive failed create_new"
    );
    assert_eq!(fs::read(&files[0]).unwrap(), b"keep");
    assert!(!home.path().join("paseo.pid").try_exists().unwrap());
}

#[test]
fn loss_of_the_error_stream_preserves_the_failure_exit_code() {
    let home = tempfile::tempdir().unwrap();
    for (args, close_stdout) in [
        (&["onboard", "--timeout", "0", "--no-relay"][..], false),
        (&["onboard", "--help"][..], true),
        (&["doctor", "--offline", "--json"][..], true),
    ] {
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        let mut cli = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        if close_stdout {
            cli.stdout(writer.try_clone().unwrap());
        }
        let result = cli
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path())
            .args(args)
            .stderr(writer)
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(1), "{args:?}");
        assert!(result.stdout.is_empty());
        assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn losing_the_prompt_pipe_restores_the_tty_and_leaves_config_untouched() {
    use std::process::Stdio;

    let home = tempfile::tempdir().unwrap();
    let config = home.path().join("config.json");
    let original = br#"{"version":1,"daemon":{"listen":"127.0.0.1:0"}}"#;
    fs::write(&config, original).unwrap();
    let (_master, slave) = terminal::open();
    let terminal = || terminal::mode(&slave);
    let before = terminal();
    assert_ne!(before.c_lflag & libc::ECHO, 0);
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    // No input is ever supplied. Losing stderr must abort the prompt
    // instead of leaving the terminal waiting with echo disabled.
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::process::Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home.path())
            .current_dir(home.path())
            .arg("--home")
            .arg(home.path())
            .args(["daemon", "set-password", "--json"])
            .stdin(slave.try_clone().unwrap())
            .stderr(writer)
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
            .wait_with_output(),
    )
    .await
    .expect("prompt did not stop on broken pipe")
    .unwrap();
    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    let after = terminal();
    assert_eq!(after.c_lflag, before.c_lflag);
    assert_eq!(after.c_cc, before.c_cc);
    assert_eq!(fs::read(config).unwrap(), original);
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 1);
}
