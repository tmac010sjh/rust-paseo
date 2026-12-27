use super::*;
use paseo_storage::StorageError;

#[tokio::test]
async fn archived_lifetime_closes_after_commit_and_missing_operations_do_not_notify() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("agents");
    let store = AgentStorage::open(&root).await.unwrap();
    let mut changes = store.subscribe_changes();
    assert!(store.subscribe_active("a").is_none());
    assert!(
        store
            .update("a", |_| panic!("absent agent"))
            .await
            .unwrap()
            .is_none()
    );
    store.remove("a").await.unwrap();
    for field in ["cwd", "provider"] {
        let mut invalid = record("a");
        if field == "cwd" {
            invalid.cwd.clear()
        } else {
            invalid.provider.clear()
        }
        assert!(matches!(
            store.upsert(invalid).await,
            Err(StorageError::Invalid("agent cwd and provider are required"))
        ));
    }
    assert!(!root.exists());
    assert!(!changes.has_changed().unwrap());
    let mut live = record("a");
    store.upsert(live.clone()).await.unwrap();
    assert!(changes.has_changed().unwrap());
    changes.borrow_and_update();
    let (before, lifetime) = store.subscribe_active("a").unwrap();
    let lifetime = lifetime.unwrap();
    live.last_status = "running".into();
    store.upsert(live.clone()).await.unwrap();
    assert!(!lifetime.has_changed().unwrap());
    assert_eq!(before.last_status, "closed");
    let mut archived = live.clone();
    archived.archived_at = Some("2026-12-10T00:00:00Z".into());
    store.upsert(archived.clone()).await.unwrap();
    assert!(lifetime.has_changed().is_err());
    assert!(store.subscribe_active("a").unwrap().1.is_none());
    let reopened = AgentStorage::open(&root).await.unwrap();
    assert!(reopened.list_by_workspaces(&["ws_1"], false).is_empty());
    assert_eq!(
        reopened.list_by_workspaces(&["ws_1"], true),
        [Arc::new(archived)]
    );
    reopened.upsert(live).await.unwrap();
    let active = reopened.subscribe_active("a").unwrap().1.unwrap();
    assert!(!active.has_changed().unwrap());
    reopened.remove("a").await.unwrap();
    assert!(active.has_changed().is_err());
    assert!(AgentStorage::open(&root).await.unwrap().get("a").is_none());
}

#[tokio::test]
async fn moving_an_agent_keeps_the_old_path_for_retry_if_cleanup_fails() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let store = AgentStorage::open(root).await.unwrap();
    let mut agent = record("a");
    let path = |r: &AgentRecord| {
        root.join(AgentRecord::project_directory(&r.cwd))
            .join("a.json")
    };
    store.upsert(agent.clone()).await.unwrap();
    let old = path(&agent);
    let saved = root.join("backup.tmp");
    fs::rename(&old, &saved).unwrap();
    fs::create_dir(&old).unwrap();
    fs::write(old.join("keep"), b"unrelated").unwrap();
    agent.cwd = "/offline/moved".into();
    store.upsert(agent.clone()).await.unwrap();
    let published = path(&agent);
    let reopened = AgentStorage::open(root).await.unwrap();
    assert!(reopened.load_issues().is_empty());
    assert_eq!(reopened.list_all(), [Arc::new(agent.clone())]);
    assert_eq!(fs::read(old.join("keep")).unwrap(), b"unrelated");
    fs::rename(&old, root.join("kept")).unwrap();
    fs::rename(&saved, &old).unwrap();
    store.remove("a").await.unwrap();
    assert!(!old.exists() && !published.exists());
    assert_eq!(fs::read(root.join("kept/keep")).unwrap(), b"unrelated");
    assert!(
        AgentStorage::open(root)
            .await
            .unwrap()
            .list_all()
            .is_empty()
    );
    assert!(
        matches!(AgentStorage::open(root.join("kept/keep")).await, Err(StorageError::Io(e)) if e.kind()==std::io::ErrorKind::NotADirectory)
    );
}
