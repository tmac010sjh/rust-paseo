use super::*;

fn rejected(request: Value, message: &str) {
    let error = PersistentDirectory::validate_worktree_request(&request).unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("INVALID_REQUEST", message)
    );
}

#[test]
fn checkout_validates_byte_limits_before_allocating_a_project_or_a_receipt() {
    let source = json!({"projectId":"p".repeat(128), "worktreeSlug":"a".repeat(64)});
    PersistentDirectory::validate_worktree_request(
        &json!({"source":source,"workspaceId":"w".repeat(128)}),
    )
    .unwrap();
    for id in ["w".repeat(129), "with/slash".into(), "".into()] {
        rejected(
            json!({"source":source,"workspaceId":id}),
            "Invalid workspace or project ID",
        );
    }
    for slug in [".", "..", "-option", "task#1", &"a".repeat(65)] {
        rejected(
            json!({"source":{"cwd":".","worktreeSlug":slug}}),
            "Invalid worktree slug",
        );
    }
    for path in ["é".repeat(2049), "prefix\0suffix".into()] {
        rejected(
            json!({"source":{"cwd":path}}),
            "Invalid worktree text field",
        );
    }
    rejected(
        json!({"source":{"cwd":"","projectId":""}}),
        "Worktree creation requires source.cwd or source.projectId",
    );
    rejected(
        json!({"source":{"cwd":".","action":"checkout_branch","refName":"  "}}),
        "checkout requires refName or branchName",
    );
    assert_eq!(sanitize_slug("//.topic//one-:/two../"), "topic-one-two");
    assert_eq!(sanitize_slug(&"a".repeat(41)), "a".repeat(40));
}

#[test]
fn checkout_aliases_preserve_the_requested_branch_and_change_request_identity() {
    let (checkout, change, base) =
        worktree_checkout(&json!({"action":"branch_off","refName":" main "}), "topic").unwrap();
    assert_eq!(
        checkout,
        WorktreeCheckout::NewBranch {
            name: "paseo/topic".into(),
            start_point: Some("main".into())
        }
    );
    assert!(change.is_none() && base.is_none());
    let (checkout, change, _) = worktree_checkout(
        &json!({"action":"checkout_branch","refName":" ","branchName":"stable"}),
        "topic",
    )
    .unwrap();
    assert_eq!(
        checkout,
        WorktreeCheckout::ExistingBranch {
            name: "stable".into()
        }
    );
    assert!(change.is_none());
    let (_, change, _) = worktree_checkout(
        &json!({"githubPrNumber":9_007_199_254_740_991_u64}),
        "topic",
    )
    .unwrap();
    let change = change.unwrap();
    assert_eq!(change.number, 9_007_199_254_740_991);
    assert_eq!(change.branch_name, "pr-9007199254740991");
    assert!(change.unique_branch && change.forge.is_none());
    let (_, change, base) = worktree_checkout(&json!({"checkoutSource":{"kind":"change_request","number":42,"forge":"gitlab","projectPath":""},"action":"branch_off","branchName":"fix","baseBranch":"main"}),"topic").unwrap();
    let change = change.unwrap();
    assert_eq!(change.number, 42);
    assert_eq!(change.forge, Some(ChangeRequestForge::Gitlab));
    assert!(!change.unique_branch);
    assert_eq!(change.branch_name, "fix");
    assert_eq!(base.as_deref(), Some("main"));
}

#[tokio::test]
async fn unusable_parent_leaves_no_partial_checkout_and_repair_reuses_the_directory() {
    let root = tempfile::tempdir().unwrap();
    let home = root.path().join("home");
    let missing = owned_worktree_parent(&home, "local").await.unwrap_err();
    assert_eq!(
        (missing.code, missing.message.as_ref()),
        ("INTERNAL_ERROR", "Workspace home lookup failed")
    );
    std::fs::create_dir(&home).unwrap();
    let parent = home.join("worktrees");
    std::fs::write(&parent, b"previous").unwrap();
    let error = owned_worktree_parent(&home, "local").await.unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        (
            "INVALID_REQUEST",
            "Worktree parent must be an owned directory"
        )
    );
    assert_eq!(std::fs::read(&parent).unwrap(), b"previous");
    std::fs::remove_file(&parent).unwrap();
    for _ in 0..2 {
        let path = owned_worktree_parent(&home, "local").await.unwrap();
        assert_eq!(path, home.canonicalize().unwrap().join("worktrees/local"));
        assert_eq!(std::fs::read_dir(path).unwrap().count(), 0);
    }
}

#[test]
fn worktree_errors_do_not_leak_subprocess_details_and_distinguish_rollback_failures() {
    for reason in [
        "already exists",
        "already used by worktree",
        "already checked out",
        "unavailable",
    ] {
        let error = worktree_error(GitError::CommandFailed {
            operation: "add",
            code: Some(1),
            stderr: format!("branch {reason} in local-fixture"),
        });
        let expected = if reason == "unavailable" {
            ("INTERNAL_ERROR", "Git worktree creation failed")
        } else {
            ("CONFLICT", "Worktree path or branch already exists")
        };
        assert_eq!((error.code, error.message.as_ref()), expected);
    }
    for (input, expected) in [
        (
            GitError::Timeout { operation: "add" },
            "Git worktree operation timed out",
        ),
        (
            GitError::OutputLimit { operation: "add" },
            "Git worktree operation exceeded output limit",
        ),
        (
            GitError::RollbackFailed,
            "Worktree rollback failed; reconciliation required",
        ),
        (
            GitError::FetchFailed,
            "Change-request fetch or checkout failed",
        ),
    ] {
        let error = worktree_error(input);
        assert_eq!(
            (error.code, error.message.as_ref()),
            ("INTERNAL_ERROR", expected)
        );
    }
}

#[test]
fn invalid_change_request_numbers_and_shapes_are_rejected_before_git() {
    for number in [
        json!(0),
        json!(-1),
        json!(0.5),
        json!(9_007_199_254_740_992_u64),
        Value::Null,
    ] {
        rejected(
            json!({"source":{"cwd":".","githubPrNumber":number}}),
            "Invalid change-request number",
        );
    }
    for source in [json!(false), json!({"kind":"branch","number":1})] {
        rejected(
            json!({"source":{"cwd":".","checkoutSource":source}}),
            "Invalid checkout source",
        );
    }
    assert_eq!(
        validate_worktree_slug("").unwrap_err().message.as_ref(),
        "Invalid worktree slug"
    );
}

#[tokio::test]
async fn directory_storage_refuses_compound_creation_and_duplicate_workspace_ids() {
    let home = tempfile::tempdir().unwrap();
    let first = tempfile::tempdir().unwrap();
    let second = tempfile::tempdir().unwrap();
    let dir = PersistentDirectory::new(
        Storage::open(home.path()).await.unwrap(),
        GitService::default(),
    );
    let mut input = json!({"workspaceId":"chosen","source":{"kind":"directory","path":first.path()},"agent":{}});
    let error = dir.create_workspace(&input).await.unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        (
            "UNSUPPORTED_REQUEST",
            "Workspace initial Agent is not integrated yet"
        )
    );
    assert!(dir.storage.projects.list_active().is_empty());
    input.as_object_mut().unwrap().remove("agent");
    let ws = dir.create_workspace(&input).await.unwrap();
    input["source"]["path"] = json!(second.path());
    let error = dir.create_workspace(&input).await.unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("CONFLICT", "Workspace ID already exists")
    );
    assert_eq!(dir.storage.workspaces.list_active().len(), 1);
    assert_eq!(dir.storage.projects.list_active().len(), 1);
    let project = ws["projectId"].as_str().unwrap();
    dir.storage
        .projects
        .update(project, |row| {
            row["customName"] = json!("Retained");
            Ok(())
        })
        .await
        .unwrap();
    dir.storage
        .workspaces
        .update("chosen", |row| {
            row["labels"] = json!(["important"]);
            Ok(())
        })
        .await
        .unwrap();
    let reopened = dir
        .open_project(first.path().to_str().unwrap())
        .await
        .unwrap();
    assert_eq!(reopened["projectDisplayName"], "Retained");
    assert_eq!(reopened["labels"], json!(["important"]));
    assert_eq!(reopened["id"], "chosen");
    assert_eq!(reopened["workspaceDirectory"], json!(first.path()));
}
