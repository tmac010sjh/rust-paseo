#![cfg(target_os = "linux")]
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Output},
};

fn command(root: &Path, home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
    cmd.env_clear()
        .env("HOME", root)
        .env("PATH", root)
        .current_dir(root)
        .arg("--home")
        .arg(home);
    cmd
}
fn error(out: Output, code: &str) {
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    let doc: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(doc["error"]["code"], code);
}
fn check<'a>(doc: &'a Value, name: &str) -> &'a Value {
    doc["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["name"] == name)
        .unwrap()
}

#[test]
fn onboard_refuses_invalid_documents_without_replacing_or_backing_them_up() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let home = root.join("home");
    fs::create_dir(&home).unwrap();
    let config = home.join("config.json");
    let run = || {
        command(root, &home)
            .args(["onboard", "--json", "--no-relay", "--port", "0"])
            .output()
            .unwrap()
    };
    for doc in [
        json!([]),
        json!({"features":null}),
        json!({"daemon":{"mcp":false}}),
        json!({"daemon":{"listen":false}}),
        json!({"app":{"baseUrl":[]}}),
        json!({"features":{"voiceMode":1}}),
        json!({"features":{"dictation":{"enabled":"yes"}}}),
        json!({"extra":"x".repeat(1024*1024)}),
    ] {
        let original = serde_json::to_vec(&doc).unwrap();
        fs::write(&config, &original).unwrap();
        error(run(), "ONBOARD_CONFIG_INVALID");
        assert!(fs::read(&config).unwrap() == original);
        assert_eq!(fs::read_dir(&home).unwrap().count(), 1);
    }
    fs::remove_file(&config).unwrap();
    fs::create_dir(&config).unwrap();
    error(run(), "ONBOARD_CONFIG_INVALID");
    fs::remove_dir(&config).unwrap();
    let sentinel = root.join("sentinel");
    fs::write(&sentinel, b"{}").unwrap();
    symlink(&sentinel, &config).unwrap();
    error(run(), "ONBOARD_CONFIG_INVALID");
    assert!(config.is_symlink());
    assert_eq!(fs::read(&sentinel).unwrap(), b"{}");
    assert_eq!(fs::read_dir(&home).unwrap().count(), 1);
}

#[test]
fn validation_errors_precede_daemon_io_and_distinguish_usage_errors() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let home = root.join("new");
    let run = |args: &[&str]| command(root, &home).args(args).output().unwrap();
    for value in ["NaN", "0"] {
        error(
            run(&["onboard", "--json", "--timeout", value, "--no-relay"]),
            "INVALID_TIMEOUT",
        );
    }
    error(
        run(&["onboard", "--json", "--hostnames", " ", "--no-relay"]),
        "ONBOARD_INVALID_HOSTNAME",
    );
    assert!(!home.try_exists().unwrap());
    let bad = run(&["daemon", "status", "--invalid-option"]);
    assert_eq!(bad.status.code(), Some(2));
    assert!(bad.stdout.is_empty());
    assert!(
        String::from_utf8(bad.stderr)
            .unwrap()
            .contains("--invalid-option")
    );
    error(
        command(root, &home)
            .env_remove("HOME")
            .args(["status", "--json"])
            .output()
            .unwrap(),
        "TARGET_INVALID",
    );
    let help = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
        .env_clear()
        .current_dir(root)
        .env("HOME", root)
        .args(["onboard", "-h"])
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    assert_eq!(help.stdout, paseo_cli::onboard::HELP.as_bytes());
    for value in ["node-".to_owned(), "x".repeat(64), "x".repeat(254)] {
        error(
            run(&["onboard", "--json", "--no-relay", "--hostnames", &value]),
            "ONBOARD_INVALID_HOSTNAME",
        );
        assert_eq!(fs::read_dir(&home).unwrap().count(), 0);
    }
    fs::remove_dir(&home).unwrap();
    fs::write(&home, b"keep").unwrap();
    for path in [home.clone(), home.join("child")] {
        error(
            command(root, &path)
                .args(["onboard", "--no-relay", "--json"])
                .output()
                .unwrap(),
            "ONBOARD_HOME_INVALID",
        );
    }
    assert_eq!(fs::read(&home).unwrap(), b"keep");
}

#[test]
fn doctor_reports_permissions_metadata_and_provider_presence_without_running_anything() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let home = root.join("state");
    fs::create_dir(&home).unwrap();
    for name in ["pi", "claude", "codex"] {
        let executable = root.join(name);
        fs::write(&executable, b"#!/bin/sh\n: > touched\nexit 1\n").unwrap();
        fs::set_permissions(executable, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let report = |expected| {
        let output = command(root, &home)
            .args(["doctor", "--offline", "--json"])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected));
        assert!(output.stderr.is_empty());
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    let lock = home.join("paseo.pid");
    fs::set_permissions(&home, fs::Permissions::from_mode(0o770)).unwrap();
    for instance in [
        json!({}),
        json!({"pid":0}),
        json!({"pid":u32::MAX}),
        json!({"pid":2,"uid":0}),
        json!({"pid":std::process::id(),"uid":0,"bootId":"different","startTicks":"1"}),
    ] {
        fs::write(&lock, instance.to_string()).unwrap();
        let doc = report(0);
        assert_eq!(check(&doc, "home")["status"], "warning");
        assert_eq!(check(&doc, "processes")["status"], "warning");
        assert_eq!(
            check(&doc, "providers")["details"]["found"],
            json!(["pi", "claude", "codex"])
        );
        assert!(!root.join("touched").exists());
    }
    fs::write(&lock, vec![0; 16385]).unwrap();
    assert!(
        check(&report(0), "processes")["message"]
            .as_str()
            .unwrap()
            .contains("unreadable")
    );
    error(
        command(root, &home)
            .args(["status", "--json"])
            .output()
            .unwrap(),
        "DAEMON_INVALID_INSTANCE",
    );
    fs::remove_file(&lock).unwrap();
    let config = home.join("config.json");
    fs::write(&config, vec![0; 1024 * 1024 + 1]).unwrap();
    assert_eq!(check(&report(1), "home")["details"]["file"], "config.json");
    fs::remove_file(&config).unwrap();
    fs::create_dir(&config).unwrap();
    assert_eq!(check(&report(1), "home")["details"]["file"], "config.json");
    let table = command(root, &home)
        .args(["doctor", "--offline"])
        .output()
        .unwrap();
    assert_eq!(table.status.code(), Some(1));
    assert!(table.stdout.starts_with(b"Paseo doctor: issues found\n"));
    let yaml = command(root, &home)
        .args(["doctor", "--offline", "--format", "yaml"])
        .output()
        .unwrap();
    assert_eq!(yaml.status.code(), Some(1));
    assert!(
        String::from_utf8(yaml.stdout)
            .unwrap()
            .contains("\"ok\": false")
    );
    fs::remove_dir(&config).unwrap();
    if unsafe { libc::geteuid() } != 0 {
        for (mode, read, write) in [(0o500, true, false), (0o300, false, true)] {
            fs::set_permissions(&home, fs::Permissions::from_mode(mode)).unwrap();
            let doc = report(1);
            let details = &check(&doc, "home")["details"];
            assert_eq!(details["readable"], read);
            assert_eq!(details["writable"], write);
        }
        fs::set_permissions(&home, fs::Permissions::from_mode(0o700)).unwrap();
    }
    assert_eq!(fs::read_dir(&home).unwrap().count(), 0);
}

#[test]
fn incompatible_checkout_flags_fail_before_connect_or_creation() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let home = root.join("new");
    for (mode, extra, value) in [
        ("branch-off", "--pr-number", "5"),
        ("branch-off", "--forge", "github"),
        ("checkout-branch", "--pr-number", "5"),
        ("checkout-branch", "--forge", "github"),
        ("checkout-branch", "--base", "base"),
        ("checkout-branch", "--new-branch", "name"),
        ("checkout-pr", "--base", "base"),
        ("checkout-pr", "--branch", "main"),
        ("checkout-pr", "--new-branch", "name"),
    ] {
        let mut cmd = command(root, &home);
        cmd.args([
            "run",
            "offline",
            "--provider",
            "pi",
            "--worktree",
            "example",
            "--worktree-mode",
            mode,
            "--json",
        ]);
        match mode {
            "checkout-branch" => {
                cmd.args(["--branch", "main"]);
            }
            "checkout-pr" => {
                cmd.args(["--pr-number", "7"]);
            }
            _ => {}
        }
        error(
            cmd.args([extra, value]).output().unwrap(),
            "INVALID_OPTIONS",
        );
        assert_eq!(fs::read_dir(root).unwrap().count(), 0);
    }
}

#[test]
fn uninspectable_parent_is_distinct_from_a_missing_home() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::write(root.join("file"), b"unchanged").unwrap();
    let out = command(root, &root.join("file/child"))
        .args(["doctor", "--offline", "--json"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stderr.is_empty());
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        check(&doc, "home")["message"],
        "Paseo home directory cannot be inspected."
    );
    assert_eq!(fs::read(root.join("file")).unwrap(), b"unchanged");
}

#[test]
fn losing_the_working_directory_before_exec_reports_a_structured_error() {
    use std::{ffi::CString, os::unix::process::CommandExt};

    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().join("vanished");
    fs::create_dir(&cwd).unwrap();
    let path = CString::new(cwd.as_os_str().as_encoded_bytes()).unwrap();
    let mut cmd = command(root.path(), &root.path().join("unused"));
    cmd.current_dir(&cwd).args(["status", "--json"]);
    // SAFETY: Command has already changed directory in the forked child.
    // Only the async-signal-safe rmdir runs here, on a private empty path.
    unsafe {
        cmd.pre_exec(move || {
            if libc::rmdir(path.as_ptr()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let out = cmd.output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({"error":{"code":"INVALID_CWD","message":"Cannot resolve current directory"}})
    );
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn missing_selector_argument_is_a_usage_error_before_discovery() {
    let root = tempfile::tempdir().unwrap();
    for (option, name) in [("--home", "HOME"), ("--host", "HOST")] {
        let out = Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", root.path())
            .env("PASEO_HOME", root.path())
            .current_dir(root.path())
            .args(["daemon", "status", "--json", option])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(out.stdout.is_empty());
        let diagnostic = String::from_utf8(out.stderr).unwrap();
        assert!(diagnostic.starts_with(&format!(
            "error: a value is required for '{option} <{name}>' but none was supplied"
        )));
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
    }
}

#[test]
fn onboard_preserves_invalid_listen_and_broken_instance_without_starting() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let home = root.join("home");
    fs::create_dir(&home).unwrap();
    let config = home.join("config.json");
    let journal = home.join("paseo.pid");
    let run = || {
        command(root, &home)
            .args(["onboard", "--no-relay", "--json"])
            .output()
            .unwrap()
    };

    let invalid = br#"{"daemon":{"listen":"not-an-address"}}"#;
    fs::write(&config, invalid).unwrap();
    error(run(), "ONBOARD_INVALID_LISTEN");
    assert_eq!(fs::read(&config).unwrap(), invalid);
    assert_eq!(fs::read_dir(&home).unwrap().count(), 1);

    let valid = br#"{"daemon":{"listen":"127.0.0.1:0"}}"#;
    fs::write(&config, valid).unwrap();
    fs::write(&journal, b"{").unwrap();
    error(run(), "ONBOARD_START_FAILED");
    assert_eq!(fs::read(config).unwrap(), valid);
    assert_eq!(fs::read(journal).unwrap(), b"{");
    assert_eq!(fs::read_dir(&home).unwrap().count(), 2);
}
