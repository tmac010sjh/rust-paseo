use super::*;

fn row(id: &str) -> Value {
    json!({"workspaceId":id,"updatedAt":"original","labels":["Old"],"extension":42})
}

fn original() -> WorkspaceLabelDefinition {
    WorkspaceLabelDefinition {
        name: "Old".into(),
        color: WorkspaceLabelColor::Sky,
    }
}

#[tokio::test]
async fn an_uncertain_rollback_fences_all_clones_until_independent_recovery() {
    let home = tempfile::tempdir().unwrap();
    let projects = home.path().join("projects");
    let catalog = projects.join("workspace-labels.json");
    let rows = projects.join("workspaces.json");
    let journal = projects.join("workspace-labels.transaction.json");
    write_json_atomic(&catalog, &[original()]).unwrap();
    write_json_atomic(&rows, &[row("a"), row("b")]).unwrap();
    let before = || [&catalog, &rows].map(|path| fs::read(path).unwrap());
    let initial = before();
    let store = WorkspaceLabelStore::open(home.path()).await.unwrap();
    let other = store.clone();

    let fault = journal.with_extension("atomic-fault");
    fs::write(&fault, "before-rename").unwrap();
    let err = store.update("Old", Some("New"), None).await.unwrap_err();
    assert_eq!(err.code(), "workspace_label_failed");
    assert!(matches!(
        err,
        WorkspaceLabelError::Storage(StorageError::Io(_))
    ));
    assert!(!journal.exists());
    assert_eq!(before(), initial);
    fs::remove_file(fault).unwrap();
    assert_eq!(other.list().await.unwrap(), [original()]);

    // The catalog rename succeeds twice, but both the initial write and the
    // rollback report failure before their directory sync can be acknowledged.
    let fault = catalog.with_extension("atomic-fault");
    fs::write(&fault, "after-rename").unwrap();
    let err = other.update("Old", Some("New"), None).await.unwrap_err();
    assert_eq!(err.code(), "workspace_label_storage_uncertain");
    assert!(matches!(err, WorkspaceLabelError::StorageUncertain));
    let pending = fs::read(&journal).unwrap();
    let record: Value = serde_json::from_slice(&pending).unwrap();
    assert_eq!(record["phase"], "prepared");
    assert_eq!(record["beforeLabels"], json!([original()]));
    assert_eq!(record["afterLabels"][0]["name"], "New");
    assert_eq!(record["afterWorkspaces"].as_array().unwrap().len(), 2);
    assert_eq!(before(), initial);
    fs::remove_file(fault).unwrap();
    assert!(matches!(
        store.list().await,
        Err(WorkspaceLabelError::StorageUncertain)
    ));
    assert!(matches!(
        other.delete("Old").await,
        Err(WorkspaceLabelError::StorageUncertain)
    ));
    assert_eq!(fs::read(&journal).unwrap(), pending);

    let reopened = WorkspaceLabelStore::open(home.path()).await.unwrap();
    assert_eq!(reopened.list().await.unwrap(), [original()]);
    assert_eq!(before(), initial);
    assert!(!journal.exists());
    assert_eq!(
        reopened
            .update("Old", Some("New"), None)
            .await
            .unwrap()
            .affected_workspace_count,
        2
    );
    let settled = before();
    let rows: Vec<Value> = serde_json::from_slice(&settled[1]).unwrap();
    assert_eq!(rows.len(), 2);
    for (row, id) in rows.iter().zip(["a", "b"]) {
        assert_eq!(row["workspaceId"], id);
        assert_eq!(row["labels"], json!(["New"]));
        assert_eq!(row["extension"], 42);
    }
    assert!(matches!(
        store.delete("New").await,
        Err(WorkspaceLabelError::StorageUncertain)
    ));
    assert_eq!(before(), settled);
    assert!(!journal.exists());
}

#[tokio::test]
async fn invalid_workspace_records_reject_a_label_edit_before_preparation() {
    let home = tempfile::tempdir().unwrap();
    let projects = home.path().join("projects");
    let rows = projects.join("workspaces.json");
    let catalog = projects.join("workspace-labels.json");
    write_json_atomic(&catalog, &[original()]).unwrap();
    let expected = fs::read(&catalog).unwrap();
    let store = WorkspaceLabelStore::open(home.path()).await.unwrap();
    let mut bad_archive = row("b");
    bad_archive["archivedAt"] = json!(true);
    for bad in [row(""), row("a"), bad_archive] {
        write_json_atomic(&rows, &[row("a"), bad]).unwrap();
        let bytes = fs::read(&rows).unwrap();
        assert!(matches!(
            store.delete("Old").await,
            Err(WorkspaceLabelError::Storage(StorageError::Invalid(
                "invalid workspace registry record"
            )))
        ));
        assert_eq!(fs::read(&rows).unwrap(), bytes);
        assert_eq!(fs::read(&catalog).unwrap(), expected);
        assert!(!projects.join("workspace-labels.transaction.json").exists());
    }
    write_json_atomic(&rows, &[row("a")]).unwrap();
    assert_eq!(store.delete("Old").await.unwrap(), 1);
    assert!(
        WorkspaceLabelStore::open(home.path())
            .await
            .unwrap()
            .list()
            .await
            .unwrap()
            .is_empty()
    );
}
