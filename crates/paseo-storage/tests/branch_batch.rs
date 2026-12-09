use paseo_storage::{BranchPatch, BranchPatchResult, JsonRegistry};
use serde_json::{Value, json};
use std::sync::Arc;
fn workspace(id: &str, cwd: &str, branch: &str) -> Value {
    json!({"workspaceId":id,"cwd":cwd,"branch":branch,"kind":"local_checkout","archivedAt":null,"preserved":{"custom":true}})
}
fn patch(record: Arc<Value>, branch: &str) -> BranchPatch {
    BranchPatch {
        cwd: record["cwd"].as_str().unwrap().into(),
        expected_record: record,
        branch: json!(branch),
        fence: None,
    }
}
#[tokio::test]
async fn batch_identity_order_noop_failure_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("workspaces.json");
    let registry = JsonRegistry::open(&file, "workspaceId").await.unwrap();
    registry
        .upsert(workspace("a", "/repo-a", "old"))
        .await
        .unwrap();
    registry
        .upsert(workspace("b", "/repo-b", "old"))
        .await
        .unwrap();
    let stale = registry.get("a").unwrap();
    registry
        .update("a", |v| {
            v["cwd"] = json!("/new-root");
            Ok(())
        })
        .await
        .unwrap();
    let mut events = registry.subscribe_commits();
    let seq = registry.commit_sequence();
    let result = registry
        .patch_branches(vec![
            patch(stale, "stale"),
            patch(registry.get("b").unwrap(), "new"),
        ])
        .await
        .unwrap();
    assert_eq!(
        result,
        [BranchPatchResult::Conflict, BranchPatchResult::Updated]
    );
    assert_eq!(events.recv().await.unwrap().sequence, seq + 1);
    registry.remove("a").await.unwrap();
    assert_eq!(events.recv().await.unwrap().sequence, seq + 2);
    let no_op = registry
        .patch_branches(vec![patch(registry.get("b").unwrap(), "new")])
        .await
        .unwrap();
    assert_eq!(no_op, [BranchPatchResult::Unchanged]);
    assert_eq!(registry.commit_sequence(), seq + 2);
    // The file is an invalid atomic-rename destination: complete batch failure.
    std::fs::remove_file(&file).unwrap();
    std::fs::create_dir(&file).unwrap();
    assert!(
        registry
            .patch_branches(vec![patch(registry.get("b").unwrap(), "failed")])
            .await
            .is_err()
    );
    assert_eq!(registry.get("b").unwrap()["branch"], "new");
    assert!(events.try_recv().is_err());
    std::fs::remove_dir(&file).unwrap();
    registry
        .patch_branches(vec![patch(registry.get("b").unwrap(), "recovered")])
        .await
        .unwrap();
    let reopened = JsonRegistry::open(&file, "workspaceId").await.unwrap();
    assert_eq!(reopened.get("b").unwrap()["branch"], "recovered");
    assert_eq!(reopened.get("b").unwrap()["preserved"]["custom"], true);
}

#[tokio::test]
async fn two_healthy_patches_one_commit_and_same_value_zero_commits() {
    let dir = tempfile::tempdir().unwrap();
    let registry = JsonRegistry::open(dir.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    for id in ["a", "b"] {
        registry.upsert(workspace(id, id, "old")).await.unwrap();
    }
    let before = registry.commit_sequence();
    let patches = ["a", "b"]
        .map(|id| patch(registry.get(id).unwrap(), "new"))
        .into();
    assert_eq!(
        registry.patch_branches(patches).await.unwrap(),
        [BranchPatchResult::Updated, BranchPatchResult::Updated]
    );
    assert_eq!(registry.commit_sequence(), before + 1);
    let patches = ["a", "b"]
        .map(|id| patch(registry.get(id).unwrap(), "new"))
        .into();
    registry.patch_branches(patches).await.unwrap();
    assert_eq!(registry.commit_sequence(), before + 1);
}
