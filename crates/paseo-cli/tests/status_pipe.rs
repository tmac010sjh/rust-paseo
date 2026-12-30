use serde_json::{Value, json};
use std::{
    fs, io,
    process::{Command, Stdio},
};

#[cfg(target_os = "linux")]
fn descriptors() -> std::collections::BTreeMap<i32, std::path::PathBuf> {
    let dir = fs::canonicalize("/proc/self/fd").unwrap();
    fs::read_dir(&dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let fd = entry.file_name().to_str().unwrap().parse().unwrap();
            (fd, fs::read_link(entry.path()).unwrap())
        })
        .filter(|(_, target)| target != &dir)
        .collect()
}

#[test]
fn stopped_status_reports_a_closed_stdout_pipe_without_panicking() {
    let home = tempfile::tempdir().unwrap();
    #[cfg(target_os = "linux")]
    let initial = descriptors();
    let status = |stdout: Stdio| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rust-paseo"));
        cmd.env_clear()
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path())
            .current_dir(home.path())
            .arg("--home")
            .arg(home.path())
            .args(["daemon", "status", "--json"])
            .stdin(Stdio::null())
            .stdout(stdout)
            .stderr(Stdio::piped());
        let child = cmd.spawn().unwrap();
        drop(cmd);
        #[cfg(target_os = "linux")]
        let pid = child.id();
        let out = child.wait_with_output().unwrap();
        #[cfg(target_os = "linux")]
        {
            assert!(
                !std::path::Path::new(&format!("/proc/{pid}"))
                    .try_exists()
                    .unwrap()
            );
            assert_eq!(descriptors(), initial);
        }
        out
    };

    let normal = status(Stdio::piped());
    assert_eq!(normal.status.code(), Some(0));
    assert!(normal.stderr.is_empty());
    let report: Value = serde_json::from_slice(&normal.stdout).unwrap();
    assert_eq!(report["home"], json!(home.path()));
    assert_eq!(report["localDaemon"], "stopped");
    assert_eq!(report["connectedDaemon"], "not_probed");

    // Close before spawning: even a single short write must encounter EPIPE.
    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let failed = status(writer.into());
    assert_eq!(failed.status.code(), Some(1));
    assert_eq!(
        serde_json::from_slice::<Value>(&failed.stderr).unwrap(),
        json!({"error": {"code": "OUTPUT_FAILED", "message": "Cannot write output"}})
    );
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
}
