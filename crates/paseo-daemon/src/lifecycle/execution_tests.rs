use super::*;
use paseo_storage::AgentRecord;
use std::collections::BTreeMap;

fn record(id: &str, owner: Option<&ExecutionOwner>, status: &str) -> AgentRecord {
    let mut extra = BTreeMap::new();
    if let Some(owner) = owner {
        extra.insert("ownerExecutionId".into(), json!(owner.execution_id));
        extra.insert("ownerServerId".into(), json!(owner.server_id));
    }
    AgentRecord {
        id: id.into(),
        provider: "pi".into(),
        cwd: "/isolated-fixture".into(),
        created_at: "2025-01-01T00:00:00.000Z".into(),
        updated_at: "2025-01-01T00:00:00.000Z".into(),
        workspace_id: None,
        archived_at: None,
        last_status: status.into(),
        labels: BTreeMap::new(),
        metadata: BTreeMap::new(),
        extra,
    }
}
#[tokio::test]
async fn recovery_is_durable_idempotent_and_scoped_to_previous_execution_and_server() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (old, recovered) = begin(&storage).await.unwrap();
    assert_eq!(recovered, 0);
    let mut foreign = old.clone();
    foreign.execution_id = uuid::Uuid::new_v4().to_string();
    let mut other_server = old.clone();
    other_server.server_id = "foreign-server".into();
    let mut archived = record("archived", Some(&old), "running");
    archived.archived_at = Some("2025-01-02T00:00:00.000Z".into());
    let inputs = vec![
        record("interrupted", Some(&old), "running"),
        record("legacy", None, "running"),
        record("foreign", Some(&foreign), "running"),
        record("other-server", Some(&other_server), "running"),
        record("idle", Some(&old), "idle"),
        archived,
    ];
    for input in &inputs {
        storage.agents.upsert(input.clone()).await.unwrap();
    }
    let (new, recovered) = begin(&storage).await.unwrap();
    assert_eq!(recovered, 1);
    assert_ne!(new.execution_id, old.execution_id);
    let interrupted = storage.agents.get("interrupted").unwrap();
    assert_eq!(interrupted.last_status, "error");
    assert_eq!(interrupted.extra["lastError"], INTERRUPTED);
    for input in &inputs[1..] {
        assert_eq!(&*storage.agents.get(&input.id).unwrap(), input);
    }
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(&*reopened.agents.get("interrupted").unwrap(), &*interrupted);
    assert_eq!(begin(&reopened).await.unwrap().1, 0);
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        std::fs::metadata(home.path().join(JOURNAL))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[tokio::test]
async fn invalid_journal_is_never_overwritten_and_other_server_is_refused() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    for bytes in [
        b"{".as_slice(),
        br#"{"schemaVersion":2}"#,
        &[b'x'; MAX_BYTES as usize + 1],
    ] {
        std::fs::write(home.path().join(JOURNAL), bytes).unwrap();
        assert!(begin(&storage).await.is_err());
        assert_eq!(std::fs::read(home.path().join(JOURNAL)).unwrap(), bytes);
    }
    std::fs::remove_file(home.path().join(JOURNAL)).unwrap();
    let (mut old, _) = begin(&storage).await.unwrap();
    old.server_id = "another-server".into();
    write(home.path(), &old).unwrap();
    let bytes = std::fs::read(home.path().join(JOURNAL)).unwrap();
    assert!(begin(&storage).await.is_err());
    assert_eq!(std::fs::read(home.path().join(JOURNAL)).unwrap(), bytes);
}

#[tokio::test]
async fn live_prior_owner_and_symlink_journal_are_refused() {
    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let (mut old, _) = begin(&storage).await.unwrap();
    let mut child = std::process::Command::new("/bin/sleep")
        .arg("10")
        .spawn()
        .unwrap();
    old.process = super::super::pid::process_identity(child.id()).unwrap();
    write(home.path(), &old).unwrap();
    let before = std::fs::read(home.path().join(JOURNAL)).unwrap();
    let refused = begin(&storage).await.is_err();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(refused);
    assert_eq!(std::fs::read(home.path().join(JOURNAL)).unwrap(), before);
    // A different boot must never be mistaken for the reused PID's new owner.
    old.process.boot_id = "previous-boot".into();
    write(home.path(), &old).unwrap();
    assert!(begin(&storage).await.is_ok());
    let target = home.path().join("protected");
    std::fs::write(&target, b"protected").unwrap();
    std::fs::remove_file(home.path().join(JOURNAL)).unwrap();
    std::os::unix::fs::symlink(&target, home.path().join(JOURNAL)).unwrap();
    assert!(begin(&storage).await.is_err());
    assert_eq!(std::fs::read(target).unwrap(), b"protected");
}

#[path = "takeover_tests.rs"]
mod takeover_tests;
