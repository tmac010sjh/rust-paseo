//! Exercise takeover through the actual execution journal under its PID lock.
use super::*;
use crate::lifecycle::{execution, pid::PidLock};

#[tokio::test]
async fn corrupt_registration_blocks_takeover_and_repair_only_reaps_the_matching_child() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let mut lock = PidLock::acquire(home, None).unwrap();
    let storage = Storage::open(home).await.unwrap();
    let (old, _) = execution::begin(&storage).await.unwrap();
    let mut guardian = child();
    let id = guardian.0.id();
    let mut foreign_daemon = old.process.clone();
    foreign_daemon.boot_id.push_str("-other");
    for (key, value) in [
        ("schemaVersion", serde_json::json!(2)),
        ("serverId", serde_json::json!("unrelated")),
        (
            "executionId",
            serde_json::json!(uuid::Uuid::new_v4().to_string()),
        ),
        ("daemon", serde_json::json!(foreign_daemon)),
    ] {
        let mut invalid = serde_json::to_value(registration(&old, id)).unwrap();
        invalid[key] = value;
        let record: Registration = serde_json::from_value(invalid).unwrap();
        let path = publish(home, &record).unwrap();
        let before = fs::read(&path).unwrap();
        assert!(matches!(
            execution::begin(&storage).await,
            Err(paseo_storage::StorageError::Invalid(
                "execution ownership could not be verified or persisted"
            ))
        ));
        assert_eq!(execution::read(home).unwrap().as_ref(), Some(&old));
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(guardian.0.try_wait().unwrap().is_none());
        remove(&path).unwrap();
    }
    let path = publish(home, &registration(&old, id)).unwrap();
    let (next, recovered) = execution::begin(&storage).await.unwrap();
    assert_eq!(recovered, 0);
    assert_ne!(old.execution_id, next.execution_id);
    assert_eq!(execution::read(home).unwrap().as_ref(), Some(&next));
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(guardian.0.wait().unwrap().signal(), Some(libc::SIGTERM));
    assert!(!path.exists());
    assert_eq!(fs::read_dir(home.join(DIRECTORY)).unwrap().count(), 0);
    recover(home, &next).unwrap();
    lock.release().unwrap();
}

#[tokio::test]
async fn invalid_names_and_excess_pending_files_preserve_the_journal_until_repaired() {
    let home = tempfile::tempdir().unwrap();
    let home = home.path();
    let mut lock = PidLock::acquire(home, None).unwrap();
    let storage = Storage::open(home).await.unwrap();
    let (owner, _) = execution::begin(&storage).await.unwrap();
    let dir = directory(home).unwrap();
    for name in [
        "bad.json".to_string(),
        format!("{}.txt", uuid::Uuid::new_v4()),
    ] {
        let path = dir.join(name);
        fs::write(&path, b"incomplete").unwrap();
        let error = recover(home, &owner).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(error.to_string(), "invalid process ownership");
        assert_eq!(fs::read(&path).unwrap(), b"incomplete");
        remove(&path).unwrap();
        remove(&path).unwrap();
    }
    for i in 0..1024 {
        File::create(dir.join(format!(".pending-{i}"))).unwrap();
    }
    recover(home, &owner).unwrap();
    let extra = dir.join(".pending-extra");
    File::create(&extra).unwrap();
    let error = recover(home, &owner).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    assert_eq!(error.to_string(), "invalid process ownership");
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1025);
    assert_eq!(execution::read(home).unwrap().as_ref(), Some(&owner));
    remove(&extra).unwrap();
    recover(home, &owner).unwrap();
    lock.release().unwrap();
}
