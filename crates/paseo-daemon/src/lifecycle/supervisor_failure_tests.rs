use super::*;
use crate::lifecycle::{
    execution,
    pid::{PidLock, read_pid_lock},
};

#[tokio::test]
async fn invalid_journal_paths_propagate_errors_without_signaling_owned_child() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path();
    let storage = Storage::open(home).await.unwrap();
    let (owner, _) = execution::begin(&storage).await.unwrap();
    let mut child = child();
    let mut record = registration(&owner, child.0.id());
    let file = home.join("regular");
    fs::write(&file, b"keep").unwrap();
    assert_eq!(
        directory(&file).unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );
    assert_eq!(
        recover(&file, &owner).unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );
    assert_eq!(
        remove(&file.join("missing")).unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );
    assert_eq!(
        read_pid_lock(&file).unwrap_err().kind(),
        io::ErrorKind::NotADirectory
    );
    assert_eq!(fs::read(&file).unwrap(), b"keep");
    for pid in [0, u32::MAX] {
        record.supervisor.pid = pid;
        let path = publish(home, &record).unwrap();
        let before = fs::read(&path).unwrap();
        assert_eq!(
            recover(home, &owner).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(fs::read(&path).unwrap(), before);
        remove(&path).unwrap();
    }
    assert!(child.0.try_wait().unwrap().is_none());
    let path = publish(home, &registration(&owner, child.0.id())).unwrap();
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    assert_eq!(
        pidfd(child.0.id()).unwrap_err().raw_os_error(),
        Some(libc::ESRCH)
    );
    recover(home, &owner).unwrap();
    assert!(!path.exists());
}

#[test]
fn replacing_the_pid_file_with_a_directory_never_removes_the_replacement() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("paseo.pid");
    let mut guard = PidLock::acquire(home.path(), None).unwrap();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    guard.release().unwrap();
    assert!(path.is_dir());
    fs::remove_dir(&path).unwrap();
    let mut next = PidLock::acquire(home.path(), None).unwrap();
    next.release().unwrap();
    assert!(!path.exists());
}
