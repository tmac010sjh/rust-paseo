#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::{
    ffi::CString,
    fs,
    os::unix::{
        ffi::OsStrExt,
        fs::{FileTypeExt, MetadataExt, PermissionsExt},
    },
    path::Path,
    process::Stdio,
    time::Duration,
};
use tokio::{process::Command, time::timeout};

async fn diagnostic(home: &Path, message: &str) {
    let out = timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_rust-paseo"))
            .env_clear()
            .env("HOME", home)
            .current_dir(home)
            .arg("--home")
            .arg(home)
            .args(["onboard", "--no-relay", "--port", "0", "--json"])
            .stdin(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("onboard blocked on configuration preflight")
    .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&out.stderr).unwrap(),
        json!({
            "error": {"code": "ONBOARD_CONFIG_INVALID", "message": message}
        })
    );
    let mut entries: Vec<_> = fs::read_dir(home)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    entries.sort();
    assert_eq!(entries, ["config.json", "unrelated"]);
    assert_eq!(fs::read(home.join("unrelated")).unwrap(), b"keep");
}

#[tokio::test]
async fn unread_fifo_is_rejected_without_blocking_or_replacing_it() {
    let temp = tempfile::tempdir().unwrap();
    let home = temp.path();
    let config = home.join("config.json");
    fs::write(home.join("unrelated"), b"keep").unwrap();
    let name = CString::new(config.as_os_str().as_bytes()).unwrap();
    assert_eq!(
        unsafe { libc::mkfifo(name.as_ptr(), 0o600) },
        0,
        "{}",
        std::io::Error::last_os_error()
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
    let initial = fs::symlink_metadata(&config).unwrap();
    diagnostic(home, "Selected home's configuration must be a regular file").await;
    let after = fs::symlink_metadata(&config).unwrap();
    assert!(after.file_type().is_fifo());
    assert_eq!(
        (after.dev(), after.ino(), after.mode()),
        (initial.dev(), initial.ino(), initial.mode())
    );
    assert_eq!(after.modified().unwrap(), initial.modified().unwrap());

    fs::remove_file(&config).unwrap();
    fs::write(&config, b"[").unwrap();
    diagnostic(home, "Selected home's configuration is invalid JSON").await;
    assert_eq!(fs::read(&config).unwrap(), b"[");
}
