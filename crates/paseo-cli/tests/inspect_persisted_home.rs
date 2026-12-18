#![cfg(target_os = "linux")]
//! Real CLI causal control for retained IDs after the selected home loses metadata.

#[test]
fn inspect_retains_persisted_agents_and_reports_missing_metadata() {
    let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../scripts/tests/test_inspect_persisted_home.py");
    let output = std::process::Command::new("/usr/bin/python3")
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .arg("-B")
        .arg(script)
        .args(["--binary", env!("CARGO_BIN_EXE_rust-paseo")])
        .output()
        .expect("run isolated inspect regression");
    assert!(
        output.status.success(),
        "inspect regression exited {}:\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}
