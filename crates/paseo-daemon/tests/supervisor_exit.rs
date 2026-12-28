#![cfg(target_os = "linux")]
//! Run the real guardian in a separate process group. Only the test owns its journal.
use paseo_daemon::lifecycle::pid::process_identity;
use serde_json::json;
use std::{fs, path::Path, process::Output, time::Duration};
use tokio::{process::Command, time::timeout};

const MODE: &str = "--internal-provider-supervisor";

fn journal(home: &Path) -> String {
    let execution = uuid::Uuid::new_v4().to_string();
    let owner = json!({"schemaVersion":1,"serverId":"fixture","executionId":execution,
        "process":process_identity(std::process::id()).unwrap()});
    fs::write(
        home.join("daemon-execution.json"),
        serde_json::to_vec(&owner).unwrap(),
    )
    .unwrap();
    execution
}

async fn invoke(
    home: &Path,
    execution: &str,
    separator: &str,
    args: &[&str],
    separate_group: bool,
) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_paseo-daemon"));
    cmd.env("HOME", home)
        .env("PASEO_HOME", home)
        .kill_on_drop(true)
        .arg(MODE)
        .arg(home)
        .arg(execution)
        .arg(separator)
        .args(args);
    if separate_group {
        cmd.process_group(0);
    }
    timeout(Duration::from_secs(10), cmd.output())
        .await
        .expect("supervisor failed to exit")
        .unwrap()
}

#[tokio::test]
async fn supervisor_boundary_tests_refuse_unowned_launch_without_creating_a_registration() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let launch = ["/bin/echo", "must not run"];
    let missing = invoke(home, "missing", "--", &launch, true).await;
    assert_eq!(missing.status.code(), Some(1));
    assert!(missing.stdout.is_empty() && missing.stderr.is_empty());
    let execution = journal(home);
    let saved = fs::read(home.join("daemon-execution.json")).unwrap();
    for (id, separator, group) in [
        (&execution[..], "unexpected", true),
        ("old", "--", true),
        (&execution[..], "--", false),
    ] {
        let output = invoke(home, id, separator, &launch, group).await;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
        assert!(!home.join("daemon-processes").exists());
        assert_eq!(fs::read(home.join("daemon-execution.json")).unwrap(), saved);
    }
}

#[tokio::test]
async fn supervisor_boundary_tests_remove_the_registration_on_exec_failure_exit_and_signal() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let execution = journal(home);
    let registrations = home.join("daemon-processes");
    let missing = home.join("missing-program");
    let output = invoke(
        home,
        &execution,
        "--",
        &[missing.to_str().unwrap(), "offline"],
        true,
    )
    .await;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert_eq!(
        output.stderr,
        format!(
            "{}{}\n",
            paseo_providers::startup::SUPERVISED_EXEC_ERROR_PREFIX,
            libc::ENOENT
        )
        .as_bytes()
    );
    assert_eq!(fs::read_dir(&registrations).unwrap().count(), 0);
    for (action, status) in [
        ("printf done; exit 23", 23),
        ("printf done; kill -TERM $$", 128 + libc::SIGTERM),
    ] {
        let output = invoke(home, &execution, "--", &["/bin/sh", "-c", action], true).await;
        assert_eq!(output.status.code(), Some(status));
        assert_eq!(output.stdout, b"done");
        assert!(output.stderr.is_empty());
        assert_eq!(fs::read_dir(&registrations).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn supervisor_failure_tests_refuse_relative_home_or_stale_parent_identity_before_exec() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let id = journal(home);
    let launch = ["/bin/echo", "must not run"];
    let path = home.join("daemon-execution.json");
    let original: serde_json::Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    for case in 0..3 {
        let mut owner = original.clone();
        let input = match case {
            0 => Path::new("."),
            1 => {
                owner["process"]["pid"] = json!(1);
                home
            }
            _ => {
                owner["process"]["startTicks"] = json!("0");
                home
            }
        };
        let bytes = serde_json::to_vec(&owner).unwrap();
        fs::write(&path, &bytes).unwrap();
        let output = invoke(input, &id, "--", &launch, true).await;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty() && output.stderr.is_empty());
        assert!(!home.join("daemon-processes").exists());
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}
