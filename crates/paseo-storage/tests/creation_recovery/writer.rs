//! The parent owns the temp home and the only writer process. The ready file
//! lives beside (not in) creations/, so it never affects the cleanup cursor.
use std::{
    env, fs, io,
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use paseo_storage::CreationStore;
use serde_json::json;

use super::{AGENT, FP, KEY, WAIT};

pub const STOP_AT: &str = "PASEO_TEST_CREATION_STOP_AT";

pub struct Writer(Child);

impl Writer {
    pub fn start(home: &Path, checkpoint: &str) -> Self {
        let ready = home.join("ready");
        assert!(!ready.try_exists().unwrap());
        let mut writer = Self(
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "reopen_at_persisted_checkpoints",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .current_dir(home)
                .env("HOME", home)
                .env(STOP_AT, checkpoint)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + WAIT;
        while !ready.try_exists().unwrap() {
            if let Some(status) = writer.0.try_wait().unwrap() {
                panic!("writer exited before {checkpoint}: {status}");
            }
            assert!(Instant::now() < deadline, "writer stalled at {checkpoint}");
            std::thread::sleep(Duration::from_millis(5));
        }
        writer
    }

    pub fn interrupt(mut self) {
        self.0.kill().unwrap();
        let status = self.0.wait().unwrap();
        assert!(!status.success());
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(libc::SIGKILL));
        }
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Also reap on a failed assertion or readiness timeout.
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

pub async fn hold_at(checkpoint: &str) {
    // An accidentally inherited STOP_AT must never direct writes into a checkout.
    assert_eq!(
        env::current_dir().unwrap(),
        fs::canonicalize(env::var_os("HOME").unwrap()).unwrap()
    );
    fs::create_dir("creations").unwrap();
    let store = CreationStore::new("creations");
    let lease = store
        .begin(
            "agent",
            KEY,
            FP.into(),
            json!({"agentId": AGENT, "ext": [1, 2]}),
        )
        .await
        .unwrap();
    if checkpoint != "begin" {
        assert!(lease.claim("agent", AGENT, false).await.unwrap());
    }
    if !matches!(checkpoint, "begin" | "claim") {
        let mut record = lease.read().await.unwrap();
        record.in_flight = Some("agent".into());
        record.snapshot["revision"] = json!(1);
        record.extra.insert("trace".into(), json!({"attempt": 1}));
        lease.save(record.clone()).await.unwrap();

        if checkpoint != "in-flight" {
            record.in_flight = None;
            record.snapshot["revision"] = json!(2);
            match checkpoint {
                "completed" => record.snapshot["phase"] = json!("completed"),
                "unknown" => {
                    record.snapshot["phase"] = json!("failed");
                    record.snapshot["error"] = json!("lost reply");
                    record.snapshot["outcomeUnknown"] = json!(true);
                }
                _ => panic!("unknown checkpoint: {checkpoint}"),
            }
            lease.save(record).await.unwrap();
        }
    }
    fs::File::create_new("ready").unwrap();
    // Normally interrupted here. EOF also releases us if the parent vanishes.
    io::stdin().read_line(&mut String::new()).unwrap();
    drop(lease);
}
