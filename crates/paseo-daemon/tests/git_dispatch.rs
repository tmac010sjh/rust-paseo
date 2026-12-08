use paseo_daemon::dispatch::SessionDispatcher;
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{process::Command, time::timeout};

async fn call(dispatcher: &SessionDispatcher, request: Value) -> Value {
    let value = timeout(Duration::from_secs(10), dispatcher.dispatch(request))
        .await
        .unwrap();
    assert_ne!(value["type"], "rpc_error", "{value}");
    serde_json::from_value::<DaemonSessionMessage>(value.clone()).unwrap();
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_git_routes_resolve_subdirectories_and_concurrent_requests() {
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    assert!(
        Command::new("/usr/bin/git")
            .args(["init", "--initial-branch=main"])
            .arg(repo.path())
            .output()
            .await
            .unwrap()
            .status
            .success()
    );
    tokio::fs::create_dir(repo.path().join("sub"))
        .await
        .unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for n in 0..32 {
        let dispatcher = Arc::clone(&dispatcher);
        let cwd = repo.path().join("sub");
        tasks.spawn(async move {
            let response=call(&dispatcher,json!({"type":"checkout_status_request","requestId":format!("status-{n}"),"cwd":cwd})).await;
            assert_eq!(response["payload"]["isGit"],true);
            assert_eq!(response["payload"]["currentBranch"],"main");
            assert_eq!(response["payload"]["isDirty"],false);
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    tokio::fs::write(repo.path().join("file"), "untracked\n")
        .await
        .unwrap();
    // Fresh dispatcher has no pre-edit Git cache.
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let status = call(
        &dispatcher,
        json!({"type":"checkout_status_request","requestId":"dirty","cwd":repo.path()}),
    )
    .await;
    assert_eq!(status["payload"]["isDirty"], true);
    let trees=call(&dispatcher,json!({"type":"checkout.worktrees.list.request","requestId":"trees","cwd":repo.path().join("sub")})).await;
    assert_eq!(trees["payload"]["worktrees"][0]["containsCwd"], true);
    assert_eq!(trees["payload"]["worktrees"][0]["branchName"], "main");
    call(
        &dispatcher,
        json!({"type":"branch_suggestions_request","requestId":"branches","cwd":repo.path()}),
    )
    .await;
    let non_git = call(
        &dispatcher,
        json!({"type":"checkout_status_request","requestId":"plain","cwd":home.path()}),
    )
    .await;
    assert_eq!(non_git["payload"]["isGit"], false);
}
