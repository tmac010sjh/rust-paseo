//! Native protocols share the same public catalog admission and resource contracts.
use super::*;

#[tokio::test]
async fn native_models_modes_and_snapshot_use_distinct_no_prompt_protocols() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    for provider in ["claude", "codex"] {
        let mut requests = tokio::task::JoinSet::new();
        for i in 0..24 {
            let (d, cwd) = (f.dispatcher.clone(), f.cwd.clone());
            requests.spawn(async move { call(&d, json!({"type":if i%2==0 {"list_provider_models_request"} else {"list_provider_modes_request"},"provider":provider,"cwd":cwd,"requestId":format!("r{i}")})).await });
        }
        while let Some(row) = requests.join_next().await {
            let row = row.unwrap();
            assert!(row["error"].is_null(), "{row}");
        }
        let catalog = f
            .query("list_provider_models_request", provider, &f.cwd)
            .await;
        let model = &catalog["models"][0];
        assert_eq!(model["provider"], provider);
        assert_eq!(model["id"], "fixture-project-a");
        assert!(model.get("thinkingOptions").is_none());
        assert!(!catalog.to_string().contains("sensitive"));
        let modes = f
            .query("list_provider_modes_request", provider, &f.cwd)
            .await;
        let expected = if provider == "claude" {
            vec![
                "default",
                "plan",
                "acceptEdits",
                "auto",
                "bypassPermissions",
            ]
        } else {
            vec!["auto", "auto-review", "full-access"]
        };
        assert_eq!(
            modes["modes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
    }
    let rows = f.logs().await;
    for provider in ["claude", "codex"] {
        assert_eq!(
            rows.iter()
                .filter(|r| r["kind"] == "spawn" && r["role"] == provider)
                .count(),
            1
        );
    }
    assert_eq!(
        rows.iter()
            .filter(|r| r["role"] == "codex" && r["kind"] == "request")
            .map(|r| r["command"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            "initialize",
            "initialized",
            "model/list",
            "getUserSavedConfig",
            "config/read"
        ]
    );
    let snapshot = call(
        &f.dispatcher,
        json!({"type":"get_providers_snapshot_request","cwd":f.cwd,"requestId":"snapshot"}),
    )
    .await;
    assert!(
        snapshot["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|e| e["status"] == "ready")
    );
    let oc = snapshot["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["provider"] == "opencode")
        .unwrap();
    assert_eq!(oc["models"].as_array().unwrap().len(), 1);
    assert_eq!(oc["models"][0]["id"], "local/probe");
    assert_eq!(oc["defaultModeId"], "build");
    for row in f.logs().await {
        if row["kind"] == "spawn" {
            assert!(no_process(row["pid"].as_i64().unwrap() as i32));
        }
    }
    assert!(f.dispatcher.storage().agents.list_all().is_empty());
    assert!(f.dispatcher.storage().workspaces.list_active().is_empty());
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn native_discovery_cache_keeps_provider_cwd_and_config_separate() {
    let f = Fixture::native(Duration::from_secs(3)).await;
    let other = f.root.path().join("project-b");
    tokio::fs::create_dir(&other).await.unwrap();
    for provider in ["claude", "codex"] {
        let a = f
            .query("list_provider_models_request", provider, &f.cwd)
            .await;
        let b = f
            .query("list_provider_models_request", provider, &other)
            .await;
        assert_eq!(a["models"][0]["id"], "fixture-project-a");
        assert_eq!(b["models"][0]["id"], "fixture-project-b");
    }
    let mut config = f.config.clone();
    config.codex = f.root.path().join("missing-codex");
    let d = SessionDispatcher::open_with_providers(f.root.path().join("other-daemon"), config)
        .await
        .unwrap();
    let bad = call(&d, json!({"type":"list_provider_models_request","provider":"codex","cwd":f.cwd,"requestId":"config"})).await;
    assert!(bad["error"].is_string());
    assert!(bad.get("models").is_none());
    assert_eq!(
        f.logs()
            .await
            .iter()
            .filter(|r| r["kind"] == "spawn")
            .count(),
        4
    );
    tokio::join!(d.shutdown(), f.dispatcher.shutdown());
}

#[tokio::test]
async fn codex_pagination_and_config_precedence_do_not_publish_private_settings() {
    for case in [
        "pagination",
        "saved-config",
        "config-fallback",
        "config-unsupported",
        "config-denied",
        "bad-config",
        "cursor-loop",
    ] {
        let f = Fixture::native(Duration::from_secs(3)).await;
        f.case(case).await;
        let result = f
            .query("list_provider_models_request", "codex", &f.cwd)
            .await;
        if matches!(case, "cursor-loop" | "bad-config") {
            assert!(result["error"].is_string());
            assert!(result.get("models").is_none());
        } else {
            assert!(result["error"].is_null(), "{result}");
            assert_eq!(
                result["models"].as_array().unwrap().len(),
                if case == "pagination" { 2 } else { 1 }
            );
            if case == "pagination" {
                assert_eq!(result["models"][0]["isDefault"], false);
                assert_eq!(result["models"][1]["isDefault"], true);
            }
            assert!(!result.to_string().contains("sensitive"));
            let rows = f.logs().await;
            assert_eq!(
                rows.iter().any(|r| r["command"] == "config/read"),
                case != "saved-config"
            );
        }
        f.dispatcher.shutdown().await;
    }
}

#[tokio::test]
async fn native_missing_models_fail_and_retry_without_poisoning_cache() {
    for provider in ["claude", "codex"] {
        let f = Fixture::native(Duration::from_secs(3)).await;
        f.case("missing-models").await;
        let failed = f
            .query("list_provider_models_request", provider, &f.cwd)
            .await;
        assert!(failed["error"].is_string());
        assert!(failed.get("models").is_none());
        f.case("ok").await;
        assert!(
            f.query("list_provider_models_request", provider, &f.cwd)
                .await["error"]
                .is_string()
        );
        sleep(Duration::from_millis(280)).await;
        let success = f
            .query("list_provider_models_request", provider, &f.cwd)
            .await;
        assert!(success["error"].is_null(), "{success}");
        assert_eq!(
            f.logs()
                .await
                .iter()
                .filter(|r| r["kind"] == "spawn")
                .count(),
            2
        );
        f.dispatcher.shutdown().await;
    }
}

#[tokio::test]
async fn native_shutdown_cancellation_reaps_descendants_and_blocks_queued_work() {
    for provider in ["claude", "codex"] {
        let f = Fixture::native(Duration::from_secs(3)).await;
        f.case("hang").await;
        let (d, cwd) = (f.dispatcher.clone(), f.cwd.clone());
        let caller = tokio::spawn(async move {
            call(&d, json!({"type":"list_provider_models_request","provider":provider,"cwd":cwd,"requestId":"cancel"})).await
        });
        f.wait_for("child").await;
        caller.abort();
        let _ = caller.await;
        let (d, cwd) = (f.dispatcher.clone(), f.cwd.clone());
        let queued = tokio::spawn(async move {
            d.dispatch(json!({"type":"list_provider_models_request","provider":"pi","cwd":cwd,"requestId":"queued"})).await
        });
        timeout(Duration::from_secs(2), f.dispatcher.shutdown())
            .await
            .unwrap();
        let denied = queued.await.unwrap();
        assert!(denied["payload"]["error"].is_string());
        let rows = f.logs().await;
        assert_eq!(rows.iter().filter(|r| r["kind"] == "spawn").count(), 1);
        for row in rows {
            for key in ["pid", "child_pid"] {
                if let Some(pid) = row[key].as_i64() {
                    assert!(no_process(pid as i32), "unreaped pid {pid}");
                }
            }
        }
    }
}

#[tokio::test]
async fn native_bad_frames_oversized_output_and_failures_are_bounded_and_redacted() {
    for provider in ["claude", "codex"] {
        for case in ["bad-json", "oversized", "fail", "hang"] {
            let f = Fixture::native(Duration::from_millis(250)).await;
            f.case(case).await;
            let result = timeout(
                Duration::from_secs(2),
                f.query("list_provider_models_request", provider, &f.cwd),
            )
            .await
            .unwrap();
            assert!(result["error"].is_string());
            assert!(result.get("models").is_none());
            assert!(!result.to_string().contains("sensitive"));
            for row in f.logs().await {
                for key in ["pid", "child_pid"] {
                    if let Some(pid) = row[key].as_i64() {
                        assert!(no_process(pid as i32), "unreaped pid {pid}");
                    }
                }
            }
            f.dispatcher.shutdown().await;
        }
    }
}
