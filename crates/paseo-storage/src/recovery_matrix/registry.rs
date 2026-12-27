use super::*;

#[tokio::test]
async fn one_branch_commit_excludes_stale_archived_and_duplicate_changes() {
    use BranchPatchResult::*;
    let dir = tempfile::tempdir().unwrap();
    let store = Storage::open(dir.path()).await.unwrap();
    let registry = &store.workspaces;
    let path = dir.path().join("projects/workspaces.json");
    for (id, kind, archived) in [
        ("live", "worktree", Value::Null),
        ("done", "worktree", json!("t")),
        ("remote", "remote", Value::Null),
    ] {
        registry.upsert(json!({"workspaceId":id,"kind":kind,"branch":"base","cwd":"/dir","archivedAt":archived})).await.unwrap();
    }
    let mut events = registry.subscribe_commits();
    let before = fs::read(&path).unwrap();
    let sequence = registry.commit_sequence();
    let patch = |id: &str, cwd: &str, branch: &str| BranchPatch {
        expected_record: registry.get(id).unwrap(),
        cwd: cwd.into(),
        branch: json!(branch),
        fence: None,
    };
    let change = || patch("live", "/dir", "next");
    invalid(
        registry
            .patch_branches((0..257).map(|_| change()).collect())
            .await,
        "too many branch patches",
    );
    invalid(
        registry
            .update("live", |v| {
                v["workspaceId"] = json!("new");
                Ok(())
            })
            .await,
        "registry update cannot change ID",
    );
    assert!(!registry.remove("missing").await.unwrap());
    assert_eq!(
        registry
            .patch_branches(vec![patch("live", "/dir", "base"), change()])
            .await
            .unwrap(),
        [Unchanged, Conflict]
    );
    assert_eq!(registry.commit_sequence(), sequence);
    assert_eq!(fs::read(&path).unwrap(), before);
    assert!(events.try_recv().is_err());
    let stale = change();
    assert_eq!(
        registry
            .patch_branches(vec![
                patch("done", "/dir", "other"),
                patch("remote", "/dir", "other"),
                patch("live", "/wrong", "other"),
                change(),
                change()
            ])
            .await
            .unwrap(),
        [Conflict, Conflict, Conflict, Updated, Conflict]
    );
    assert_eq!(
        registry.patch_branches(vec![stale]).await.unwrap(),
        [Conflict]
    );
    let event = events.try_recv().unwrap();
    assert_eq!(event.sequence, sequence + 1);
    assert!(
        matches!(&event.changes[..],[RegistryChange::Upsert(v)] if v["workspaceId"]=="live" && v["branch"]=="next")
    );
    assert!(events.try_recv().is_err());
    let reopened = Storage::open(dir.path()).await.unwrap();
    for id in ["live", "done", "remote"] {
        assert_eq!(
            reopened.workspaces.get(id).unwrap()["branch"],
            if id == "live" { "next" } else { "base" }
        );
    }
    let bad = br#"[{"workspaceId":"a"},{"workspaceId":"a"}]"#;
    fs::write(&path, bad).unwrap();
    invalid(Storage::open(dir.path()).await, "duplicate registry ID");
    assert_eq!(fs::read(path).unwrap(), bad);
}

#[tokio::test]
async fn renamed_project_survives_reopen_with_ecmascript_whitespace_rules() {
    let dir = tempfile::tempdir().unwrap();
    let store = Storage::open(dir.path()).await.unwrap();
    store
        .projects
        .upsert(json!({"projectId":"p","extension":42}))
        .await
        .unwrap();
    assert!(
        store
            .rename_project("other", None, "ignored")
            .await
            .unwrap()
            .is_none()
    );
    for (input, expected) in [
        (Some("\u{feff} a  b\u{85}\t"), json!("a  b\u{85}")),
        (Some(" \t"), Value::Null),
        (None, Value::Null),
    ] {
        let stamp = "2026-12-26T00:00:00Z";
        let row = store
            .rename_project("p", input, stamp)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            *row,
            json!({"projectId":"p","extension":42,"customName":expected,"updatedAt":stamp})
        );
        assert_eq!(
            Storage::open(dir.path()).await.unwrap().projects.get("p"),
            Some(row)
        );
    }
}
