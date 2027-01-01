//! Manual refresh is scoped and deduplicated across models/modes/snapshot readers.
use super::*;

async fn snapshot(f: &Fixture, cwd: Option<&Path>) -> Value {
    let mut request = json!({"type":"get_providers_snapshot_request","requestId":"snapshot"});
    if let Some(cwd) = cwd {
        request["cwd"] = json!(cwd);
    }
    call(&f.dispatcher, request).await
}
async fn refresh(f: &Fixture, cwd: Option<&Path>, providers: Value) -> Value {
    let mut request = json!({"type":"refresh_providers_snapshot_request","providers":providers,"requestId":"refresh"});
    if let Some(cwd) = cwd {
        request["cwd"] = json!(cwd);
    }
    call(&f.dispatcher, request).await
}
fn entry<'a>(snapshot: &'a Value, provider: &str) -> &'a Value {
    snapshot["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["provider"] == provider)
        .unwrap()
}

#[tokio::test]
async fn refresh_retries_cached_failures_only_for_selected_provider_and_cwd() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    let cwd2 = f.root.path().join("project-b");
    tokio::fs::create_dir(&cwd2).await.unwrap();
    tokio::fs::write(f.cwd.join(".catalog-case-codex"), "missing-models")
        .await
        .unwrap();
    let first = snapshot(&f, Some(&f.cwd)).await;
    assert_eq!(entry(&first, "codex")["status"], "error");
    snapshot(&f, Some(&cwd2)).await;
    let spawns = f
        .logs()
        .await
        .iter()
        .filter(|r| r["kind"] == "spawn")
        .count();
    tokio::fs::write(f.cwd.join(".catalog-case-codex"), "ok")
        .await
        .unwrap();
    assert_eq!(
        refresh(&f, Some(&f.cwd), json!(["codex"])).await["acknowledged"],
        true
    );
    let after = snapshot(&f, Some(&f.cwd)).await;
    assert_eq!(entry(&after, "codex")["status"], "ready");
    assert_eq!(
        entry(&after, "codex")["models"][0]["id"],
        "fixture-project-a"
    );
    assert_eq!(
        entry(&snapshot(&f, Some(&cwd2)).await, "codex")["models"][0]["id"],
        "fixture-project-b"
    );
    // The selected key retries immediately; other providers and cwd remain cached.
    let rows = f.logs().await;
    assert_eq!(
        rows.iter()
            .filter(|r| r["kind"] == "spawn" && r["role"] == "codex")
            .count(),
        3
    );
    assert_eq!(
        rows.iter().filter(|r| r["kind"] == "spawn").count(),
        spawns + 1
    );
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert!(f.dispatcher.storage().workspaces.list_active().is_empty());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn concurrent_manual_refreshes_join_one_flight_and_preserve_other_ready_catalogs() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    snapshot(&f, Some(&f.cwd)).await;
    let before = f.logs().await.len();
    let barrier = Arc::new(tokio::sync::Barrier::new(25));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..24 {
        let (d, cwd, barrier) = (f.dispatcher.clone(), f.cwd.clone(), barrier.clone());
        tasks.spawn(async move {
            barrier.wait().await;
            call(&d, json!({"type":"refresh_providers_snapshot_request","cwd":cwd,"providers":["codex"],"requestId":format!("refresh-{i}")})).await
        });
    }
    barrier.wait().await;
    while let Some(result) = tasks.join_next().await {
        assert_eq!(result.unwrap()["acknowledged"], true);
    }
    let rows = f.logs().await;
    let started: Vec<_> = rows[before..]
        .iter()
        .filter(|r| r["kind"] == "spawn")
        .collect();
    assert_eq!(started.len(), 1);
    assert_eq!(started[0]["role"], "codex");
    for row in started {
        assert!(no_process(row["pid"].as_i64().unwrap() as i32));
    }
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn global_refresh_covers_known_live_scopes_and_skips_deleted_cwd() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    let gone = f.root.path().join("removed-cwd");
    tokio::fs::create_dir(&gone).await.unwrap();
    snapshot(&f, Some(&f.cwd)).await;
    snapshot(&f, Some(&gone)).await;
    let home = snapshot(&f, None).await;
    assert!(home.get("cwd").is_none());
    tokio::fs::remove_dir(&gone).await.unwrap();
    let before = f.logs().await.len();
    assert_eq!(
        refresh(&f, None, json!(["claude"])).await["acknowledged"],
        true
    );
    let rows = f.logs().await;
    let started: Vec<_> = rows[before..]
        .iter()
        .filter(|r| r["kind"] == "spawn")
        .collect();
    assert_eq!(started.len(), 2);
    assert!(
        started
            .iter()
            .all(|r| r["role"] == "claude" && r["cwd"] != json!(gone))
    );
    let final_snapshot = snapshot(&f, Some(&f.cwd)).await;
    assert!(
        final_snapshot["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["status"] == "ready")
    );
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn invalid_refresh_inputs_never_launch_or_mutate_catalog_data() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    for providers in [
        json!(["codex", "unknown"]),
        json!([17]),
        json!(null),
        json!(["pi", "pi", "pi", "pi", "pi", "pi"]),
    ] {
        let response = f.dispatcher.dispatch(json!({"type":"refresh_providers_snapshot_request","cwd":f.cwd,"providers":providers,"requestId":"bad"})).await;
        assert_eq!(response["type"], "rpc_error");
        assert_eq!(response["payload"]["code"], "INVALID_REQUEST");
    }
    let invalid_cwd = f.dispatcher.dispatch(json!({"type":"refresh_providers_snapshot_request","cwd":"relative","providers":["pi"],"requestId":"bad-cwd"})).await;
    assert_eq!(invalid_cwd["payload"]["code"], "INVALID_REQUEST");
    assert!(f.logs().await.is_empty());
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert!(f.dispatcher.storage().workspaces.list_active().is_empty());
    f.dispatcher.shutdown().await;
}
