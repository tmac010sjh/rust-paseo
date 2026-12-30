//! Observe directories before they become repositories, using the system Git.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_directories_back_off_and_detect_external_init() {
    let home = tempfile::tempdir().unwrap();
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    let dirs = ["external", "broken", "archived"].map(|name| home.path().join(name));
    for (id, cwd) in dirs.iter().enumerate() {
        tokio::fs::create_dir(cwd).await.unwrap();
        registry
            .upsert(json!({"workspaceId":id.to_string(),"cwd":cwd,
                "kind":"local_checkout","archivedAt":null}))
            .await
            .unwrap();
    }
    // Missing .git only costs path resolution. Malformed metadata additionally
    // reaches a real rev-parse and must not create a subprocess retry loop.
    tokio::fs::write(dirs[1].join(".git"), "invalid")
        .await
        .unwrap();
    let git_service = service(None).await;
    let pipeline = CheckoutPipeline::new(GitExecution::new(git_service.clone()), registry.clone());
    let demand = pipeline.observe();
    until(|| git_service.metrics().path_resolutions >= 3).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let metrics = git_service.metrics();
    eprintln!("3 unrecognized directories after 2s: {metrics:?}");
    assert_eq!(metrics.path_resolutions, 3, "do not retry every reconcile");
    assert_eq!(metrics.git_commands, 1);

    registry.remove("2").await.unwrap();
    pipeline.reconcile();
    tokio::fs::remove_file(dirs[1].join(".git")).await.unwrap();
    for dir in &dirs {
        git(dir, &["init", "-q", "-b", "ready"]).await;
    }
    let ready = |dir: &Path| {
        pipeline
            .latest(dir.to_str().unwrap())
            .is_some_and(|fact| fact["currentBranch"] == "ready")
    };
    // The first scheduled retry must find a repository without a notification.
    until(|| ready(&dirs[0]) && ready(&dirs[1])).await;
    assert!(!ready(&dirs[2]));
    drop(demand);
    until(|| pipeline.0.jobs.available_permits() == TARGET_LIMIT).await;
    pipeline.shutdown();
}

#[tokio::test]
async fn invalidation_and_new_demand_bypass_discovery_backoff() {
    let home = tempfile::tempdir().unwrap();
    let cwd = home.path().join("empty");
    tokio::fs::create_dir(&cwd).await.unwrap();
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    registry
        .upsert(json!({"workspaceId":"empty","cwd":cwd,"kind":"local_checkout","archivedAt":null}))
        .await
        .unwrap();
    let pipeline = CheckoutPipeline::new(GitExecution::new(service(None).await), registry);
    let first = pipeline.observe();
    let pending = || !pipeline.0.state.lock().unwrap().retries.is_empty();
    until(pending).await;
    drop(first);
    assert!(!pending());
    let _second = pipeline.observe();
    timeout(Duration::from_secs(2), until(pending))
        .await
        .unwrap();
    git(&cwd, &["init", "-q", "-b", "ready"]).await;
    // Let the service's short negative cache expire without waiting for the
    // pipeline retry deadline.
    tokio::time::sleep(Duration::from_millis(250)).await;
    pipeline.invalidate();
    timeout(
        Duration::from_secs(2),
        until(|| pipeline.latest(cwd.to_str().unwrap()).is_some()),
    )
    .await
    .unwrap();
    pipeline.shutdown();
    assert!(!pending());
}
