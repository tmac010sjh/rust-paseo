use super::*;

#[tokio::test]
async fn unavailable_paths_and_invalid_requests_do_not_claim_catalog_slots() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    std::fs::write(&file, "not executable").unwrap();
    let config = ProviderLaunchConfig {
        env: [("PATH".into(), root.path().display().to_string())].into(),
        pi: "missing".into(),
        codex: "./nested/peer".into(),
        claude: root.path().into(),
        antigravity: file.clone(),
        ..Default::default()
    };
    let catalog = ProviderCatalog::new(
        root.path(),
        config,
        Arc::new(Semaphore::new(1)),
        Arc::new(Semaphore::new(1)),
        None,
    )
    .await
    .unwrap();
    for provider in PROVIDERS {
        assert_eq!(
            catalog.available(provider).await,
            json!({"provider":provider,"available":false})
        );
    }
    let request = |id: &str, cwd: Value| {
        json!({"type":"list_provider_models_request","provider":"pi",
        "requestId":id,"cwd":cwd})
    };
    for (req, message) in [
        (
            request("", json!(root.path())),
            "Invalid catalog request ID",
        ),
        (
            request(&"x".repeat(513), json!(root.path())),
            "Invalid catalog request ID",
        ),
        (
            request("long", json!(format!("/{}", "x".repeat(4096)))),
            "Catalog cwd must be an absolute directory",
        ),
        (
            request("nul", json!("/a\0b")),
            "Catalog cwd must be an absolute directory",
        ),
        (
            request("file", json!(file)),
            "Catalog cwd must be a directory",
        ),
    ] {
        let err = catalog.route(&req).await.unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INVALID_REQUEST", message)
        );
    }
    assert!(catalog.slots.collect(|_| ()).await.is_empty());
    assert_eq!(catalog.activity.count.load(Ordering::SeqCst), 0);
    catalog.shutdown().await;
    assert_eq!(
        catalog
            .route(&request("late", json!(root.path())))
            .await
            .unwrap_err()
            .code,
        "SHUTTING_DOWN"
    );
}

#[tokio::test]
async fn startup_queue_timeout_returns_one_error_and_releases_the_outer_process_permit() {
    let home = tempfile::tempdir().unwrap();
    let processes = Arc::new(Semaphore::new(1));
    let startup = Arc::new(Semaphore::new(1));
    let held = startup.clone().acquire_owned().await.unwrap();
    let missing = home.path().join("missing");
    let config = ProviderLaunchConfig {
        startup_timeout: Duration::from_millis(40),
        pi: missing.clone(),
        codex: missing.clone(),
        antigravity: missing.clone(),
        opencode: missing.clone(),
        claude: missing,
        ..Default::default()
    };
    let catalog = ProviderCatalog::new(
        home.path(),
        config,
        processes.clone(),
        startup.clone(),
        None,
    )
    .await
    .unwrap();
    let query =
        json!({"type":"list_provider_models_request","requestId":"full","provider":"codex"});
    let result = tokio::time::timeout(Duration::from_secs(4), catalog.route(&query))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["type"], "list_provider_models_response");
    let payload = &result["payload"];
    assert_eq!(payload["requestId"], "full");
    assert_eq!(payload["provider"], "codex");
    assert_eq!(payload["error"], "Provider catalog startup queue timed out");
    assert!(payload.get("models").is_none());
    assert_eq!(processes.available_permits(), 1);
    assert_eq!(startup.available_permits(), 0);
    drop(held);
    for (selection, count) in [(json!(["codex", "codex"]), 1), (json!([]), PROVIDERS.len())] {
        let refresh = json!({"type":"refresh_providers_snapshot_request","providers":selection,"requestId":"retry"});
        let ack = catalog.route(&refresh).await.unwrap();
        assert_eq!(
            ack,
            json!({"type":"refresh_providers_snapshot_response","payload":{"requestId":"retry","acknowledged":true}})
        );
        assert_eq!(catalog.slots.collect(|_| ()).await.len(), count);
    }
    catalog.shutdown().await;
    assert_eq!(catalog.activity.count.load(Ordering::SeqCst), 0);
    assert_eq!(processes.available_permits(), 1);
    assert_eq!(startup.available_permits(), 1);
}

#[test]
fn malformed_local_descriptors_and_config_errors_do_not_leak_into_model_menus() {
    for (provider, id) in [
        ("", "item"),
        ("fixture", ""),
        (&"p".repeat(257), "item"),
        ("fixture", &"i".repeat(1025)),
    ] {
        let descriptor = PiModel {
            provider: provider.into(),
            id: id.into(),
            metadata: Default::default(),
        };
        assert!(matches!(
            map_model(&descriptor, "pi", None),
            Err(ProviderError::InvalidFrame)
        ));
    }
    let mut descriptor = PiModel {
        provider: "fixture".into(),
        id: "item".into(),
        metadata: Default::default(),
    };
    let plain = serde_json::to_value(map_model(&descriptor, "pi", None).unwrap()).unwrap();
    assert_eq!(plain["id"], "fixture/item");
    assert!(plain.get("isDefault").is_none());
    assert!(plain.get("thinkingOptions").is_none());
    descriptor.metadata.insert("reasoning".into(), json!(true));
    descriptor.metadata.insert(
        "thinkingLevelMap".into(),
        json!({"off":null,"minimal":null,"low":null,"medium":null,"high":null}),
    );
    let empty =
        serde_json::to_value(map_model(&descriptor, "pi", Some("fixture/item")).unwrap()).unwrap();
    assert_eq!(empty["thinkingOptions"], json!([]));
    assert_eq!(empty["isDefault"], true);
    assert!(empty.get("defaultThinkingOptionId").is_none());
    let unsupported = "Provider catalog discovery is not supported";
    assert_eq!(
        public_error(&ProviderError::Config(unsupported.into())),
        unsupported
    );
    assert_eq!(
        public_error(&ProviderError::Config("private detail".into())),
        "Provider catalog discovery failed"
    );
}
