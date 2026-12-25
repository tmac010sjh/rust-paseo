use super::*;

#[tokio::test]
async fn project_picker_returns_typed_results_and_persists_only_real_creations() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let home = root.join("private");
    let parent = root.join("ws/project");
    fs::create_dir_all(parent.join("中文-demo")).unwrap();
    fs::create_dir(parent.join("中文")).unwrap();
    fs::write(parent.join("中文.txt"), "test").unwrap();
    let mut client = Client::start(&home, true).await;
    let found=client.call(json!({"type":"directory_suggestions_request","requestId":"search","query":parent.join("中文"),"limit":1,"includeDirectories":true,"includeFiles":false}),"directory_suggestions_response").await;
    assert_eq!(found["error"], Value::Null);
    assert_eq!(found["directories"], json!([parent.join("中文")]));
    assert_eq!(
        found["entries"],
        json!([{"path":parent.join("中文"),"kind":"directory"}])
    );
    let scoped=client.call(json!({"type":"directory_suggestions_request","requestId":"relative","query":"中文","cwd":root,"includeFiles":true,"includeDirectories":false}),"directory_suggestions_response").await;
    assert_eq!(
        scoped["entries"],
        json!([{"path":"ws/project/中文.txt","kind":"file"}])
    );
    let make = |name: &str| json!({"type":"project.create_directory.request","requestId":"new","parentPath":parent,"name":name});
    let created = client
        .call(make("new 中文"), "project.create_directory.response")
        .await;
    assert_eq!(created["error"], Value::Null);
    assert_eq!(created["directoryPath"], json!(parent.join("new 中文")));
    assert_eq!(
        created["project"]["projectRootPath"],
        created["directoryPath"]
    );
    let exists = client
        .call(make("new 中文"), "project.create_directory.response")
        .await;
    assert_eq!(exists["errorCode"], "directory_exists");
    assert!(parent.join("new 中文").is_dir());
    let opened = client
        .call(
            json!({"type":"project.add.request","requestId":"open","cwd":created["directoryPath"]}),
            "project.add.response",
        )
        .await;
    assert_eq!(
        opened["project"]["projectId"],
        created["project"]["projectId"]
    );
    client.stop().await;
    let mut client = Client::start(&home, true).await;
    let listed = client
        .call(
            json!({"type":"project.list.request","requestId":"list"}),
            "project.list.response",
        )
        .await;
    assert_eq!(listed["projects"], json!([created["project"]]));
    client.stop().await;
}

#[tokio::test]
async fn project_picker_rejects_bad_names_and_protected_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let state = root.join("state");
    let mut client = Client::start(&state, true).await;
    std::os::unix::fs::symlink(&state, root.join("alias")).unwrap();
    let make = |parent: &Path, name: &str| json!({"type":"project.create_directory.request","requestId":"create","parentPath":parent,"name":name});
    for name in [
        "",
        " ",
        " leading",
        "trailing ",
        ".",
        "..",
        "a/b",
        "a\\b",
        "C:test",
        "../no",
    ] {
        let err = client
            .call(make(root, name), "project.create_directory.response")
            .await;
        assert_eq!(err["errorCode"], "invalid_name", "{err}");
    }
    for (name, code) in [
        ("alias", "permission_denied"),
        ("state", "permission_denied"),
        ("missing", "parent_directory_not_found"),
    ] {
        let err = client
            .call(
                make(&root.join(name), "new"),
                "project.create_directory.response",
            )
            .await;
        assert_eq!(err["errorCode"], code);
    }
    assert!(!state.join("new").exists());
    for query in ["", "alias/", "../", "state/", "missing"] {
        let result=client.call(json!({"type":"directory_suggestions_request","requestId":"q","cwd":root,"query":query}),"directory_suggestions_response").await;
        assert_eq!(result["entries"], json!([]), "{query}");
    }
    client.stop().await;
    let mut client = Client::start(&state, false).await;
    for request in [
        make(root, "denied"),
        json!({"type":"directory_suggestions_request","requestId":"unprotected","query":"~/"}),
    ] {
        assert_eq!(
            client.call(request, "rpc_error").await["code"],
            "access_denied"
        );
    }
    assert!(!root.join("denied").exists());
    client.stop().await;
}
