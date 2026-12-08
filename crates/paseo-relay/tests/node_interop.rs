use std::{path::PathBuf, process::Command};

/// Uses installed read-only JS modules as the oracle. No network sockets are
/// used: the real Node secure-channel callbacks talk to the Rust peer over pipes.
#[test]
fn real_node_relay_interoperability() {
    let isolated_home = tempfile::tempdir().unwrap();
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/node_interop.mjs");
    let output = Command::new("node")
        .arg(script)
        .arg(env!("CARGO_BIN_EXE_paseo-relay-interop"))
        .current_dir(isolated_home.path())
        .env("HOME", isolated_home.path())
        .output()
        .expect("Node is needed for the real @getpaseo/relay compatibility test");
    assert!(
        output.status.success(),
        "cross-language oracle failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("oracle JSON summary");
    assert_eq!(summary["ok"], true);
    assert_eq!(summary["cases"], 7);
    assert_eq!(summary["application_frames"], 110);
    assert_eq!(summary["byte_vectors"], 15);
    println!("{}", String::from_utf8_lossy(&output.stdout).trim());
}
