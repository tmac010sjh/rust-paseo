use super::*;
use crate::lifecycle::{
    pid::{PidLock, process_identity},
    recovery::may_reap,
};

#[tokio::test]
async fn mismatched_live_and_reaped_owners_recover_once_without_signalling_the_group() {
    let home = tempfile::tempdir().unwrap();
    let mut guard = PidLock::acquire(home.path(), None).unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (mut old, _) = begin(&storage).await.unwrap();
    let mut child = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let identity = process_identity(child.id()).unwrap();
    let mut info = guard.info().clone();
    info.pid = identity.pid;
    info.process_start_ticks = Some(identity.start_ticks.clone());
    assert!(info.owner_running().unwrap());
    let mut group = identity.clone();
    group.pid = identity.process_group;
    assert!(!may_reap(&group, &group, identity.uid));

    old.process = identity.clone();
    old.process.boot_id = "previous".into();
    write(home.path(), &old).unwrap();
    let (mut live, n) = begin(&storage).await.unwrap();
    assert_eq!(n, 0);
    assert!(child.try_wait().unwrap().is_none());
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!info.owner_running().unwrap());

    live.process = identity;
    write(home.path(), &live).unwrap();
    storage
        .agents
        .upsert(record("orphan", Some(&live), "running"))
        .await
        .unwrap();
    let (current, n) = begin(&storage).await.unwrap();
    assert_eq!(n, 1);
    assert_ne!(live.execution_id, current.execution_id);
    assert_eq!(read(home.path()).unwrap(), Some(current));
    let interrupted = storage.agents.get("orphan").unwrap();
    assert_eq!(interrupted.last_status, "error");
    assert_eq!(interrupted.extra["lastError"], INTERRUPTED);
    assert_eq!(begin(&storage).await.unwrap().1, 0);
    assert_eq!(storage.agents.get("orphan").unwrap(), interrupted);
    guard.release().unwrap();
}
