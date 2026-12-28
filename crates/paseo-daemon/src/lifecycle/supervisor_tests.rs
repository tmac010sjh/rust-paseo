use super::*;
use paseo_storage::Storage;
use std::{os::unix::process::CommandExt, process::Child};

struct OwnedChild(Child);
impl Drop for OwnedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn child() -> OwnedChild {
    OwnedChild(
        Command::new("/bin/sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap(),
    )
}
fn registration(owner: &ExecutionOwner, pid: u32) -> Registration {
    Registration {
        schema_version: 1,
        server_id: owner.server_id.clone(),
        execution_id: owner.execution_id.clone(),
        daemon: owner.process.clone(),
        supervisor: process_identity(pid).unwrap(),
    }
}

#[tokio::test]
async fn stale_boot_reused_pid_foreign_uid_and_foreign_group_never_receive_signals() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (owner, _) = super::super::execution::begin(&storage).await.unwrap();
    let mut child = child();
    for mismatch in 0..4 {
        let mut record = registration(&owner, child.0.id());
        match mismatch {
            0 => record.supervisor.boot_id = "previous-boot".into(),
            1 => record.supervisor.start_ticks.push('0'),
            2 => record.supervisor.uid = record.supervisor.uid.wrapping_add(1),
            _ => record.supervisor.process_group = owner.process.process_group,
        }
        let path = publish(home.path(), &record).unwrap();
        recover(home.path(), &owner).unwrap();
        assert!(!path.exists());
        assert!(child.0.try_wait().unwrap().is_none());
    }
}

#[tokio::test]
async fn matching_identity_uses_pidfd_and_cleanup_is_idempotent() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (owner, _) = super::super::execution::begin(&storage).await.unwrap();
    let mut child = child();
    let path = publish(home.path(), &registration(&owner, child.0.id())).unwrap();
    recover(home.path(), &owner).unwrap();
    assert!(!child.0.wait().unwrap().success());
    assert!(!path.exists());
    recover(home.path(), &owner).unwrap();
}

#[tokio::test]
async fn replayed_unlink_is_retired_before_execution_owner_changes() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (old, _) = super::super::execution::begin(&storage).await.unwrap();
    let mut guardian = child();
    let record = registration(&old, guardian.0.id());
    let path = publish(home.path(), &record).unwrap();
    guardian.0.kill().unwrap();
    guardian.0.wait().unwrap();
    remove(&path).unwrap();
    assert!(!path.exists());

    // Model a power loss after unlink but before the directory sync: a
    // previously published registration is visible with the old journal.
    let replayed = publish(home.path(), &record).unwrap();
    let (next, _) = super::super::execution::begin(&storage).await.unwrap();
    assert_ne!(old.execution_id, next.execution_id);
    assert!(!replayed.exists());
    recover(home.path(), &next).unwrap();
}

#[tokio::test]
async fn foreign_execution_corrupt_and_symlink_registration_fail_closed() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (owner, _) = super::super::execution::begin(&storage).await.unwrap();
    let mut child = child();
    let mut record = registration(&owner, child.0.id());
    record.execution_id = uuid::Uuid::new_v4().to_string();
    let path = publish(home.path(), &record).unwrap();
    let before = fs::read(&path).unwrap();
    assert!(recover(home.path(), &owner).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    for bytes in [b"{".as_slice(), &[b'x'; MAX_BYTES as usize + 1]] {
        fs::write(&path, bytes).unwrap();
        assert!(recover(home.path(), &owner).is_err());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert!(child.0.try_wait().unwrap().is_none());
    }
    remove(&path).unwrap();
    let target = home.path().join("protected");
    fs::write(&target, b"protected").unwrap();
    std::os::unix::fs::symlink(&target, &path).unwrap();
    assert!(recover(home.path(), &owner).is_err());
    assert_eq!(fs::read(&target).unwrap(), b"protected");
}

#[tokio::test]
async fn incomplete_publication_is_safe_and_directory_symlinks_are_refused() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (owner, _) = super::super::execution::begin(&storage).await.unwrap();
    let dir = directory(home.path()).unwrap();
    let pending = dir.join(".pending-incomplete");
    fs::write(&pending, b"{").unwrap();
    recover(home.path(), &owner).unwrap();
    assert_eq!(fs::read(&pending).unwrap(), b"{");
    fs::remove_file(pending).unwrap();
    fs::remove_dir(&dir).unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), &dir).unwrap();
    assert!(directory(home.path()).is_err());
    assert!(recover(home.path(), &owner).is_err());
    assert_eq!(fs::read_dir(outside.path()).unwrap().count(), 0);
}

#[path = "registration_boundary_tests.rs"]
mod registration_boundary_tests;

#[path = "supervisor_failure_tests.rs"]
mod supervisor_failure_tests;

#[path = "recovery_timeout_tests.rs"]
mod recovery_timeout_tests;

#[path = "poll_failure_tests.rs"]
mod poll_failure_tests;
