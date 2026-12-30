use super::*;
use serde_json::json;

#[tokio::test]
async fn each_optional_marker_field_must_be_well_formed_when_present() {
    let tree = tempfile::tempdir().unwrap();
    let admin = tree.path().join(".git/paseo");
    fs::create_dir_all(&admin).await.unwrap();
    let path = admin.join("worktree.json");
    let valid = json!({
        "version":2,"baseRefName":"main","baseRef":"refs/heads/main","worktreeManagerPluginId":"local",
        "changeRequestLookupTarget":{"headRef":"feature","headRepositoryOwner":"owner","changeRequestNumber":1,"localBranchName":"topic"},
        "untrustedSource":{"kind":"change_request","forge":"github","number":2,"headRepository":"example/repo"},
        "firstAgentBranchAutoName":{"status":"attempted","placeholderBranchName":"topic","attemptedAt":"2026-12-12T00:00:00Z"},
        "runtime":{"worktreePort":4321}
    });
    fs::write(&path, valid.to_string()).await.unwrap();
    assert!(has_metadata(tree.path()).await);
    for (field, invalid) in [
        ("/baseRefName", json!("")),
        ("/baseRef", json!("")),
        ("/runtime/worktreePort", json!(0)),
        ("/runtime/worktreePort", json!(-1)),
        ("/runtime/worktreePort", json!("4321")),
        ("/untrustedSource/kind", json!("other")),
        ("/worktreeManagerPluginId", Value::Null),
        ("/changeRequestLookupTarget/headRef", json!("")),
        (
            "/changeRequestLookupTarget/headRepositoryOwner",
            json!(false),
        ),
        ("/changeRequestLookupTarget/localBranchName", json!("")),
        ("/changeRequestLookupTarget/changeRequestNumber", json!(1.5)),
        ("/untrustedSource/forge", json!("")),
        ("/untrustedSource/number", json!(9007199254740992u64)),
        ("/untrustedSource/headRepository", json!(null)),
        ("/firstAgentBranchAutoName/status", json!("finished")),
        ("/firstAgentBranchAutoName/placeholderBranchName", json!("")),
        ("/firstAgentBranchAutoName/attemptedAt", json!("")),
    ] {
        let mut doc = valid.clone();
        *doc.pointer_mut(field).unwrap() = invalid;
        let body = doc.to_string();
        fs::write(&path, &body).await.unwrap();
        assert!(!has_metadata(tree.path()).await, "accepted invalid {field}");
        assert_eq!(fs::read_to_string(&path).await.unwrap(), body);
    }
}
