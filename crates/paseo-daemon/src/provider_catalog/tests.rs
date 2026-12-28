//! Deterministic shard/lease pressure and shutdown races, with no executable peers.
use super::*;

#[tokio::test]
async fn cache_capacity_evicts_only_idle_keys_and_never_active_leases() {
    let root = tempfile::tempdir().unwrap();
    let config = ProviderLaunchConfig {
        codex: root.path().join("absent-codex"),
        ..ProviderLaunchConfig::default()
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
    let first = Key {
        provider: "codex".into(),
        cwd: root.path().join("first"),
    };
    assert!(catalog.discover("codex", first.cwd.clone()).await.is_err());
    let mut keys = vec![first.clone()];
    // Select real collisions rather than depending on randomized hash seeds.
    for i in 0..10000 {
        let candidate = Key {
            provider: "codex".into(),
            cwd: root.path().join(format!("key-{i}")),
        };
        if catalog
            .slots
            .write(&candidate, |entries| entries.contains_key(&first))
            .await
        {
            keys.push(candidate);
            if keys.len() == KEYS_PER_SHARD + 1 {
                break;
            }
        }
    }
    assert_eq!(keys.len(), KEYS_PER_SHARD + 1);
    let mut leases = vec![];
    for key in &keys[..KEYS_PER_SHARD] {
        assert!(catalog.discover("codex", key.cwd.clone()).await.is_err());
        leases.push(catalog.slots.read(key, |v| v.unwrap().clone()).await);
    }
    let excess = keys.last().unwrap();
    let busy = catalog.discover("codex", excess.cwd.clone()).await;
    assert!(
        matches!(busy, Err(ProviderError::Config(message)) if message == "Provider catalog cache is busy")
    );
    assert_eq!(catalog.slots.collect(|_| ()).await.len(), KEYS_PER_SHARD);
    // Dropping a single caller/loader lease frees exactly one evictable slot.
    leases.pop();
    let admitted = catalog.discover("codex", excess.cwd.clone()).await;
    assert!(matches!(admitted, Err(ProviderError::Protocol(_))));
    assert_eq!(catalog.slots.collect(|_| ()).await.len(), KEYS_PER_SHARD);
    for key in &keys[..KEYS_PER_SHARD - 1] {
        assert!(catalog.slots.read(key, |slot| slot.is_some()).await);
    }
    catalog.shutdown().await;
    assert_eq!(catalog.activity.count.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_racing_admission_and_budget_waits_never_starts_late_work() {
    let root = tempfile::tempdir().unwrap();
    let budget = Arc::new(Semaphore::new(1));
    let permit = budget.clone().acquire_owned().await.unwrap();
    // A task that escaped admission would fail on this path; no binary is run.
    let catalog = Arc::new(
        ProviderCatalog::new(
            root.path(),
            ProviderLaunchConfig {
                codex: root.path().join("absent-codex"),
                startup_timeout: Duration::from_secs(5),
                ..ProviderLaunchConfig::default()
            },
            budget.clone(),
            Arc::new(Semaphore::new(1)),
            None,
        )
        .await
        .unwrap(),
    );
    let barrier = Arc::new(tokio::sync::Barrier::new(65));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..64 {
        let (catalog, barrier) = (catalog.clone(), barrier.clone());
        let cwd = root.path().join(format!("race-{}", i % 4));
        tasks.spawn(async move {
            barrier.wait().await;
            assert!(matches!(
                catalog.discover("codex", cwd).await,
                Err(ProviderError::TaskStopped)
            ));
        });
    }
    barrier.wait().await;
    tokio::time::timeout(Duration::from_secs(2), catalog.shutdown())
        .await
        .unwrap();
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    assert_eq!(catalog.activity.count.load(Ordering::SeqCst), 0);
    drop(permit);
    assert_eq!(budget.available_permits(), 1);
    assert!(matches!(
        catalog.discover("codex", root.path().into()).await,
        Err(ProviderError::TaskStopped)
    ));
}

#[path = "catalog_error_tests.rs"]
mod catalog_error_tests;
