use super::*;
use crate::transport::SessionOutput;
use std::os::unix::ffi::OsStrExt;

#[test]
fn fuzzy_search_ranks_matches_and_skips_hidden_excluded_and_unreadable_entries() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    for path in [
        "state/cat",
        "Cat",
        "catfish",
        "bobcat",
        "coat",
        ".cat/cat",
        "target/cat",
        "other/cat",
    ] {
        fs::create_dir_all(root.path().join(path)).unwrap();
    }
    fs::write(root.path().join("cat.txt"), "sample").unwrap();
    let bad_name = std::ffi::OsStr::from_bytes(b"cat\xff");
    fs::create_dir(root.path().join(bad_name)).unwrap();
    std::os::unix::fs::symlink("Cat", root.path().join("cat-link")).unwrap();
    let mut nested = root.path().to_owned();
    for _ in 0..12 {
        nested.push("folder");
    }
    fs::create_dir_all(nested.join("cat")).unwrap();
    let paths = |query: &str, mode: &str, limit: usize| {
        let found = search(
            &state,
            &json!({"query":query,"cwd":root.path(),"matchMode":mode,"limit":limit}),
        )
        .unwrap();
        found
            .iter()
            .map(|entry| {
                assert_eq!(entry["kind"], "directory");
                entry["path"].as_str().unwrap().to_owned()
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        paths("cat", "fuzzy", 10),
        ["Cat", "other/cat", "catfish", "bobcat", "coat"]
    );
    assert_eq!(paths("cat", "fuzzy", 2), ["Cat", "other/cat"]);
    assert_eq!(paths("cat", "suffix", 10), ["Cat", "other/cat"]);
    assert_eq!(paths(".cat", "fuzzy", 10), [".cat"]);
    assert_eq!(paths("other/", "fuzzy", 10), ["other/cat"]);
    assert!(paths("missing/sub", "fuzzy", 10).is_empty());
    assert!(paths("cat.txt/", "fuzzy", 10).is_empty());
}

#[tokio::test]
async fn invalid_queries_return_empty_results_and_do_not_poison_later_searches() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (tx, _rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(tx, false);
    ctx.project_folders.set(true).unwrap();
    for id in ["", &"x".repeat(513)] {
        let request = json!({"type":"directory_suggestions_request","requestId":id,"query":"x","cwd":root.path()});
        let response = d.dispatch_session(request, &ctx).await.unwrap();
        assert_eq!(
            response,
            json!({"type":"rpc_error","payload":{"requestType":"directory_suggestions_request",
            "requestId":"invalid-request","code":"INVALID_REQUEST","error":"Invalid request ID"}})
        );
    }
    for (mut request, error) in [
        (json!({"query":""}), Value::Null),
        (
            json!({"cwd":root.path(),"query":"x","includeFiles":false,"includeDirectories":false}),
            Value::Null,
        ),
        (
            json!({"cwd":root.path(),"query":"x".repeat(4097)}),
            json!("Invalid search path"),
        ),
        (
            json!({"cwd":root.path(),"query":"a\0b"}),
            json!("Invalid search path"),
        ),
        (
            json!({"cwd":root.path(),"query":"~/"}),
            json!("Directory not accessible"),
        ),
    ] {
        request["type"] = json!("directory_suggestions_request");
        request["requestId"] = json!("try");
        let response = d.dispatch_session(request, &ctx).await.unwrap();
        assert_eq!(
            response,
            json!({"type":"directory_suggestions_response","payload":{
            "requestId":"try","entries":[],"directories":[],"error":error}})
        );
    }
    fs::create_dir(root.path().join("ok")).unwrap();
    let good = json!({"type":"directory_suggestions_request","requestId":"retry","query":"ok","cwd":root.path()});
    let result = d.dispatch_session(good.clone(), &ctx).await.unwrap();
    assert_eq!(
        result["payload"],
        json!({"requestId":"retry","directories":["ok"],"entries":[{"kind":"directory","path":"ok"}],"error":null})
    );
    ctx.shutdown();
    let rejected = d.dispatch_session(good, &ctx).await.unwrap();
    assert_eq!(rejected["payload"]["code"], "access_denied");
    assert_eq!(rejected["payload"]["requestId"], "retry");
    d.shutdown().await;
}

#[tokio::test]
async fn failed_project_registration_rolls_back_only_the_new_directory_and_allows_retry() {
    let home = tempfile::tempdir().unwrap();
    let root = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (tx, _rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(tx, false);
    ctx.project_folders.set(true).unwrap();
    let create = |parent: &Path| {
        json!({"type":"project.create_directory.request","name":"1:project",
        "parentPath":parent,"requestId":"make"})
    };
    let registry = home.path().join("projects/projects.json");
    fs::create_dir_all(&registry).unwrap();
    let folder = root.path().join("1:project");
    for (parent, code, message) in [
        (
            Path::new("relative"),
            "parent_directory_not_found",
            "Select an existing parent directory",
        ),
        (
            root.path(),
            "registration_failed",
            "Failed to register project",
        ),
    ] {
        let response = d.dispatch_session(create(parent), &ctx).await.unwrap();
        assert_eq!(
            response,
            json!({"type":"project.create_directory.response","payload":{"requestId":"make",
            "directoryPath":null,"project":null,"error":message,"errorCode":code}})
        );
        assert!(!folder.exists());
        assert!(d.storage().projects.list_active().is_empty());
    }
    let failed = d
        .dispatch(json!({"type":"project.add.request","cwd":root.path(),"requestId":"direct"}))
        .await;
    assert_eq!(failed["type"], "project.add.response");
    assert_eq!(failed["payload"]["requestId"], "direct");
    assert!(failed["payload"]["project"].is_null());
    assert!(failed["payload"]["errorCode"].is_null());
    assert!(
        !failed["payload"]["error"]
            .as_str()
            .unwrap()
            .contains(&home.path().display().to_string())
    );
    fs::remove_dir(&registry).unwrap();
    let result = d.dispatch_session(create(root.path()), &ctx).await.unwrap();
    assert_eq!(result["payload"]["directoryPath"], json!(folder));
    assert_eq!(
        result["payload"]["project"]["projectRootPath"],
        json!(folder)
    );
    assert!(result["payload"]["error"].is_null());
    fs::write(folder.join("marker"), "keep").unwrap();
    let duplicate = d.dispatch_session(create(root.path()), &ctx).await.unwrap();
    assert_eq!(duplicate["payload"]["errorCode"], "directory_exists");
    assert_eq!(fs::read_to_string(folder.join("marker")).unwrap(), "keep");
    ctx.shutdown();
    d.shutdown().await;
    drop(ctx);
    drop(d);
    let reopened = SessionDispatcher::open(home.path()).await.unwrap();
    let projects = reopened.storage().projects.list_active();
    assert_eq!(projects.len(), 1);
    assert_eq!(
        projects[0]["projectId"],
        result["payload"]["project"]["projectId"]
    );
    reopened.shutdown().await;
}
