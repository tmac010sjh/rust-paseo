//! Only operate on a test-owned home and the identity of the current test.
use super::*;
use crate::lifecycle::pid::{PidLock, read_pid_lock};
use std::fs;

#[tokio::test]
async fn invalid_prior_journal_blocks_takeover_without_rewriting_the_evidence() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(JOURNAL);
    let mut lock = PidLock::acquire(home.path(), None).unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (original, recovered) = begin(&storage).await.unwrap();
    assert_eq!(recovered, 0);
    let bytes = fs::read(&path).unwrap();
    for (field, value) in [
        ("schemaVersion", json!(2)),
        ("executionId", json!("invalid")),
        ("serverId", json!("")),
        ("serverId", json!("a".repeat(4097))),
        ("pid", json!(0)),
        ("pid", json!(u32::MAX)),
        ("startTicks", json!("bad")),
        ("bootId", json!("")),
    ] {
        let mut invalid = json!(original);
        if invalid.get(field).is_some() {
            invalid[field] = value;
        } else {
            invalid["process"][field] = value;
        }
        let invalid = serde_json::to_vec(&invalid).unwrap();
        fs::write(&path, &invalid).unwrap();
        let e = read(home.path()).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        assert_eq!(e.to_string(), "invalid execution journal");
        assert!(matches!(
            begin(&storage).await,
            Err(StorageError::Invalid(
                "execution ownership could not be verified or persisted"
            ))
        ));
        assert_eq!(fs::read(&path).unwrap(), invalid);
    }
    fs::write(&path, vec![0; MAX_BYTES as usize + 1]).unwrap();
    assert_eq!(
        read(home.path()).unwrap_err().to_string(),
        "execution journal too large"
    );
    let mut foreign = original.clone();
    foreign.server_id = "unrelated".into();
    write(home.path(), &foreign).unwrap();
    assert!(matches!(
        begin(&storage).await,
        Err(StorageError::Invalid(
            "execution journal belongs to another server"
        ))
    ));
    assert_eq!(read(home.path()).unwrap(), Some(foreign));
    fs::write(&path, bytes).unwrap();
    let (current, n) = begin(&storage).await.unwrap();
    assert_eq!(n, 0);
    assert_ne!(current.execution_id, original.execution_id);
    assert_eq!(current.server_id, original.server_id);
    assert_eq!(read(home.path()).unwrap(), Some(current));
    lock.release().unwrap();
    assert_eq!(read_pid_lock(home.path()).unwrap(), None);
}
