use std::{path::PathBuf, process::Command};

/// Uses installed read-only JS modules as the oracle. No network sockets are
/// used: the real Node secure-channel callbacks talk to the Rust peer over pipes.
fn check_node_relay(version: &str, dist: &str) {
    let isolated_home = tempfile::tempdir().unwrap();
    let script = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/node_interop.mjs");
    let output = Command::new("node")
        .arg(script)
        .arg(env!("CARGO_BIN_EXE_paseo-relay-interop"))
        .current_dir(isolated_home.path())
        .env("PASEO_RELAY_VERSION", version)
        .env("PASEO_RELAY_DIST", dist)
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
    assert_eq!(summary["reference"], format!("@getpaseo/relay v{version}"));
    assert_eq!(summary["byte_vectors"], 15);
    assert_eq!(summary["binary_ciphertext_disabled_frames"], 4);
    // Three text and eight binary application samples per live case. Both Rust
    // roles emit v0.21 protected ciphertext; the old Node still emits Base64 text.
    let node_text = if version == "0.18.2" { 15 } else { 9 };
    assert_eq!(summary["wire_opcodes"]["node_text"], node_text);
    assert_eq!(summary["wire_opcodes"]["node_binary"], 55 - node_text);
    assert_eq!(summary["wire_opcodes"]["rust_text"], 9);
    assert_eq!(summary["wire_opcodes"]["rust_binary"], 46);
    println!("{}", String::from_utf8_lossy(&output.stdout).trim());
}

#[test]
fn real_node_relay_interoperability() {
    let dist = std::env::var("PASEO_RELAY_DIST").unwrap_or_else(|_| {
        "/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo/relay/dist".into()
    });
    check_node_relay("0.18.2", &dist);
}

#[test]
fn real_node_v021_relay_interoperability() {
    let dist = std::env::var("PASEO_RELAY_V021_DIST").unwrap_or_else(|_| {
        "/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/relay/dist".into()
    });
    check_node_relay("0.21.0", &dist);
}
