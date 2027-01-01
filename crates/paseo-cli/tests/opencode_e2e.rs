//! Isolated CLI failures plus a real OpenCode and official SDK acceptance run.
use serde_json::Value;
use std::{path::PathBuf, process::Command};

#[path = "support/cli_binary.rs"]
mod cli_binary;

#[test]
fn missing_executable_and_invalid_options_are_reported_without_fallback() {
    let home = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        cli_binary::command()
            .env_clear()
            .env("HOME", home.path())
            // Even a system-wide OpenCode installation must be invisible here.
            .env("PATH", home.path())
            .current_dir(home.path())
            .arg("--home")
            .arg(home.path())
            .args(args)
            .arg("--json")
            .output()
            .unwrap()
    };
    let doctor = run(&["doctor", "--offline"]);
    let report: Value = serde_json::from_slice(&doctor.stdout).unwrap();
    let providers = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "providers")
        .unwrap();
    assert!(
        providers["details"]["missing"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p == "opencode")
    );

    assert!(
        run(&["daemon", "start", "--listen", "127.0.0.1:0"])
            .status
            .success()
    );
    let cases = [
        ("--mode", "bypassPermissions", "build or plan"),
        ("--model", "unqualified", "provider/model"),
        ("--thinking", "high", "thinking options are unsupported"),
    ];
    let errors = cases.map(|(option, value, expected)| {
        (
            run(&[
                "run",
                "hello",
                "--provider",
                "opencode",
                option,
                value,
                "--no-wait",
            ]),
            expected,
        )
    });
    let list = run(&["ls", "--all"]);
    let missing = run(&[
        "run",
        "hello",
        "--provider",
        "opencode/local/probe",
        "--no-wait",
    ]);
    let stopped = run(&["daemon", "stop"]);
    assert!(stopped.status.success());
    for (error, expected) in errors {
        assert!(!error.status.success());
        assert!(
            String::from_utf8_lossy(&error.stderr).contains(expected),
            "expected {expected}"
        );
    }
    assert!(list.status.success());
    assert!(!String::from_utf8_lossy(&list.stdout).contains("opencode"));
    assert!(!missing.status.success());
    let message = String::from_utf8_lossy(&missing.stderr);
    assert!(message.contains("spawn_failed") && message.contains("opencode is installed"));
}

#[test]
fn real_opencode_resume_permissions_and_cleanup() {
    // The shared development target lives beside the read-only upstream tree.
    // On other installations use explicit absolute paths for both dependencies.
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .and_then(|dir| dir.parent().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../target"));
    let opencode = std::env::var_os("OPENCODE_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| target.join("opencode-dev/bin/opencode"));
    let modules = std::env::var_os("PASEO_SDK_MODULES")
        .map(PathBuf::from)
        .unwrap_or_else(|| target.join("upstream-ref/latest/node_modules"));
    assert!(
        opencode.is_file(),
        "set OPENCODE_BIN to a real OpenCode executable"
    );
    assert!(
        modules.join("@getpaseo/client/package.json").is_file(),
        "set PASEO_SDK_MODULES to the official client node_modules"
    );
    let status = Command::new("python3")
        .arg("-I")
        .arg("-B")
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scripts/opencode/verify.py"
        ))
        .arg("--binary")
        .arg(cli_binary::command().get_program())
        .arg("--opencode")
        .arg(opencode)
        .arg("--modules")
        .arg(modules)
        .status()
        .unwrap();
    assert!(status.success());
}
