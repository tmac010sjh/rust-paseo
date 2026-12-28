use super::*;
use crate::lifecycle::execution;
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn timed_out_guardian_keeps_the_execution_journal_until_a_later_recovery() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path();
    let storage = Storage::open(home).await.unwrap();
    let (owner, _) = execution::begin(&storage).await.unwrap();
    let mut guardian = tokio::process::Command::new("/usr/bin/python3")
        .env_clear()
        .env("HOME", home)
        .current_dir(home)
        .args(["-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); print('ready', flush=True); time.sleep(30)"])
        .process_group(0)
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = guardian.id().unwrap();
    let mut lines = BufReader::new(guardian.stdout.take().unwrap()).lines();
    assert_eq!(
        timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .as_deref(),
        Some("ready"),
    );
    let record = registration(&owner, pid);
    let path = publish(home, &record).unwrap();
    let before = fs::read(&path).unwrap();
    let error = recover(home, &owner).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert_eq!(error.to_string(), "process cleanup incomplete");
    let Err(error) = execution::begin(&storage).await else {
        panic!("guardian timeout allowed the execution journal to advance")
    };
    assert!(matches!(
        error,
        paseo_storage::StorageError::Invalid(
            "execution ownership could not be verified or persisted"
        )
    ));
    assert_eq!(fs::read(&path).unwrap(), before);
    let persisted = execution::read(home).unwrap().unwrap();
    assert_eq!(persisted.execution_id, owner.execution_id);
    assert_eq!(persisted.process, owner.process);
    assert_eq!(process_identity(pid).unwrap(), record.supervisor);
    assert!(guardian.try_wait().unwrap().is_none());

    guardian.kill().await.unwrap();
    assert!(!guardian.wait().await.unwrap().success());
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    let (current, _) = execution::begin(&storage).await.unwrap();
    assert_ne!(current.execution_id, owner.execution_id);
    assert!(!path.exists());
    recover(home, &current).unwrap();
}
