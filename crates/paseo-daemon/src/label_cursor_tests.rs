use super::*;

fn label(name: &str, color: &str) -> WorkspaceLabelDefinition {
    serde_json::from_value(json!({"name":name,"color":color})).unwrap()
}

#[tokio::test]
async fn coalesced_changes_and_journal_rollover_reconnect_at_exact_head() {
    let home = tempfile::tempdir().unwrap();
    let labels = Labels::open(home.path()).await.unwrap();
    let (initial, mut events) = labels.subscribe(&json!({"requestId":"init"}));
    let epoch = &initial["payload"]["sync"]["generation"];
    let request = |seq: u64| json!({"requestId":"poll","sync":{"generation":epoch,"afterSeq":seq}});
    let mut journal = labels.sequence.lock().unwrap();
    journal.publish(vec![label("one", "sky")]);
    journal.publish(vec![label("one", "pink")]);
    journal.publish(vec![label("one", "pink"), label("two", "sky")]);
    journal.publish(vec![label("one", "pink")]);
    assert_eq!(
        journal.page(&request(0))["payload"],
        json!({"requestId":"poll","labels":[{"name":"one","color":"pink"}],
        "sync":{"generation":epoch,"headSeq":4,"mode":"changes","removals":[]}})
    );
    assert_eq!(
        journal.page(&request(3))["payload"]["sync"]["removals"],
        json!([{"name":"two","seq":4}])
    );
    for seq in 1..=4 {
        assert_eq!(events.try_recv().unwrap()["seq"], seq);
    }
    for i in 0..=JOURNAL {
        journal.publish(vec![label("one", if i % 2 == 0 { "sky" } else { "pink" })]);
    }
    let head = 5 + JOURNAL as u64;
    let snapshot = journal.page(&request(4));
    assert_eq!(
        snapshot["payload"]["sync"],
        json!({"generation":epoch,"mode":"snapshot","headSeq":head,"removals":[]})
    );
    assert_eq!(
        snapshot["payload"]["labels"],
        json!([{"name":"one","color":"sky"}])
    );
    let replay = journal.page(&request(5));
    assert_eq!(replay["payload"]["sync"]["mode"], "changes");
    assert_eq!(replay["payload"]["labels"], snapshot["payload"]["labels"]);
    assert_eq!(journal.page(&request(head))["payload"]["labels"], json!([]));
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Lagged(1))
    ));
}

#[tokio::test]
async fn uncertain_label_commit_rejects_inspection_and_writes_without_advancing_the_cursor() {
    let root = tempfile::tempdir().unwrap();
    let d = crate::dispatch::SessionDispatcher::open(root.path())
        .await
        .unwrap();
    let (before, mut events) = d.labels.subscribe(&json!({"requestId":"list"}));
    *d.storage().workspaces.lock().await = true;
    for kind in [
        "workspace.label.delete.request",
        "workspace.label.delete.inspect.request",
    ] {
        let request = json!({"type":kind,"name":"one","requestId":"blocked"});
        let response = d.dispatch(request).await;
        assert_eq!(response["type"], "rpc_error");
        assert_eq!(
            response["payload"]["code"],
            "workspace_label_storage_uncertain"
        );
        assert_eq!(response["payload"]["requestId"], "blocked");
        assert_eq!(
            response["payload"]["error"],
            WorkspaceLabelError::StorageUncertain.to_string()
        );
    }
    assert_eq!(d.labels.list(&json!({"requestId":"list"})), before);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    d.shutdown().await;
}

#[tokio::test]
async fn workspace_recovery_rejects_unreconciled_writes_and_only_emits_real_commits() {
    use paseo_storage::{Storage, StorageError};
    use tokio::sync::broadcast::error::TryRecvError;

    let home = tempfile::tempdir().unwrap();
    let storage = Storage::open(home.path()).await.unwrap();
    let registry = crate::dispatch::WorkspaceRegistry::from(storage);
    let mut events = registry.subscribe_commits();
    let record =
        json!({"workspaceId":"a","cwd":home.path(),"kind":"local_checkout","archivedAt":null});
    registry.upsert(record.clone()).await.unwrap();
    let head = events.try_recv().unwrap().sequence;
    assert_eq!(head, registry.commit_sequence());
    *registry.lock().await = true;
    assert!(matches!(
        registry.remove("a").await,
        Err(StorageError::Invalid("workspace index needs recovery"))
    ));
    assert_eq!(*registry.get("a").unwrap(), record);
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(*reopened.workspaces.get("a").unwrap(), record);
    {
        let mut guard = registry.lock().await;
        registry.prepare_install(reopened.workspaces)();
        *guard = false;
    }
    assert!(!registry.remove("absent").await.unwrap());
    assert_eq!(registry.commit_sequence(), head);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    assert!(registry.remove("a").await.unwrap());
    let commit = events.try_recv().unwrap();
    assert_eq!(commit.sequence, head + 1);
    assert_eq!(commit.changes.len(), 1);
    assert!(matches!(events.try_recv(), Err(TryRecvError::Empty)));
    assert!(
        Storage::open(home.path())
            .await
            .unwrap()
            .workspaces
            .get("a")
            .is_none()
    );
}
