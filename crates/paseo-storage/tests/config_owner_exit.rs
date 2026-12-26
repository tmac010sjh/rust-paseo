//! Kill the writer at a known update_config boundary, then reopen in a fresh process.
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

use paseo_storage::HomeStorage;
use serde_json::{Value, json};

const PHASE: &str = "PASEO_TEST_CONFIG_EXIT_PHASE";
const RECOVER: &str = "PASEO_TEST_CONFIG_RECOVER";
const BEFORE: &str = "before-commit";
const AFTER: &str = "after-return";
const WAIT: Duration = Duration::from_secs(10);

fn document(enabled: bool, revision: u8) -> Value {
    json!({
        "daemon": {"relay": {"enabled": enabled, "future": [null, {"keep": 17}]}},
        "extensions": {"unknown": {"labels": ["one", "two"]}},
        "revision": revision
    })
}

fn hold_writer(phase: &str) -> ! {
    // Start a fresh line even when libtest has printed a test name without a newline.
    println!("\nconfig:{phase}");
    io::stdout().flush().unwrap();
    // The parent holds the pipe open through kill(). EOF must never commit the edit.
    let _ = io::stdin().read_exact(&mut [0]);
    panic!("writer released unexpectedly at {phase}");
}

#[tokio::test]
#[ignore = "subprocess entry point for the two owner-exit tests"]
async fn config_child() {
    let Ok(phase) = env::var(PHASE) else { return };
    assert_eq!(
        env::current_dir().unwrap(),
        fs::canonicalize(env::var_os("HOME").unwrap()).unwrap()
    );
    let home = HomeStorage::new(".");
    let committed = phase == AFTER;
    if env::var(RECOVER).unwrap() == "yes" {
        assert_eq!(
            home.read_config().await.unwrap().unwrap(),
            document(committed, 0)
        );
        // Config locks belong to a HomeStorage and its clones. Take the same
        // lease again after the first recovery transaction has returned.
        for revision in 0..2 {
            home.clone()
                .update_config(move |config| {
                    assert_eq!(*config, document(committed, revision));
                    config["revision"] = json!(revision + 1);
                    Ok(())
                })
                .await
                .unwrap();
        }
        return;
    }

    home.update_config(move |config| {
        assert_eq!(*config, document(false, 0));
        config["daemon"]["relay"]["enabled"] = json!(true);
        if !committed {
            hold_writer(BEFORE);
        }
        Ok(())
    })
    .await
    .unwrap();
    hold_writer(AFTER);
}

struct Worker(Child);

impl Drop for Worker {
    fn drop(&mut self) {
        // Reap even if a pipe or lock deadline expires.
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn spawn(home: &Path, phase: &str, recover: bool) -> Worker {
    Worker(
        Command::new(env::current_exe().unwrap())
            .args(["--exact", "config_child", "--ignored", "--nocapture"])
            .current_dir(home)
            .env("HOME", home)
            .env(PHASE, phase)
            .env(RECOVER, if recover { "yes" } else { "no" })
            .stdin(Stdio::piped())
            .stdout(if recover {
                Stdio::null()
            } else {
                Stdio::piped()
            })
            .spawn()
            .unwrap(),
    )
}

fn interrupt(home: &Path, phase: &str) {
    let mut writer = spawn(home, phase, false);
    let stdout = writer.0.stdout.take().unwrap();
    let (send, ready) = mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.starts_with("config:") {
                let _ = send.send(line);
                break;
            }
        }
    });
    let marker = ready
        .recv_timeout(WAIT)
        .unwrap_or_else(|e| panic!("waiting for {phase}: {e}"));
    reader.join().unwrap();
    assert_eq!(marker, format!("config:{phase}"));
    writer.0.kill().unwrap();
    let status = writer.0.wait().unwrap();
    assert!(!status.success());
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(status.signal(), Some(libc::SIGKILL));
    }
}

async fn check_exit(phase: &str) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config.json");
    HomeStorage::new(dir.path())
        .write_config(document(false, 0))
        .await
        .unwrap();
    let original = fs::read(&path).unwrap();
    interrupt(dir.path(), phase);
    let persisted = fs::read(&path).unwrap();
    if phase == BEFORE {
        assert_eq!(persisted, original);
    }
    assert_eq!(
        serde_json::from_slice::<Value>(&persisted).unwrap(),
        document(phase == AFTER, 0)
    );

    // Bound the whole process, including any stuck blocking worker at runtime shutdown.
    let mut next = spawn(dir.path(), phase, true);
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(status) = next.0.try_wait().unwrap() {
            assert!(status.success(), "recovery after {phase}: {status}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "config lock or recovery stalled after {phase}"
        );
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap(),
        document(phase == AFTER, 2)
    );
}

#[tokio::test]
async fn interrupted_before_commit_preserves_original_config() {
    check_exit(BEFORE).await;
}

#[tokio::test]
async fn interrupted_after_success_preserves_committed_config() {
    check_exit(AFTER).await;
}
