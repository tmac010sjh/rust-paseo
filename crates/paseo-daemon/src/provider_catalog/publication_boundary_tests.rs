use super::*;
use crate::provider_runs::ProviderLaunchConfig;
use serde_json::json;
use std::{sync::Arc, time::Instant};
use tokio::sync::Semaphore;

#[tokio::test]
async fn bounded_publication_cache_evicts_old_entries_and_fences_stopped_observers() {
    let root = tempfile::tempdir().unwrap();
    let catalog = ProviderCatalog::new(
        root.path(),
        ProviderLaunchConfig::default(),
        Arc::new(Semaphore::new(1)),
        Arc::new(Semaphore::new(1)),
        None,
    )
    .await
    .unwrap();
    let (out, mut output) = SessionOutput::channel(1);
    let (stop, _) = watch::channel(true);
    let stopped = tokio::spawn(forward(catalog.subscribe(), out, stop));
    let mut events = catalog.subscribe();
    let mut keys = Vec::new();
    let now = Instant::now();
    let payload = json!({"entries":[]});
    for i in 0..=super::super::SHARDS * super::super::KEYS_PER_SHARD {
        let key = (root.path().join(i.to_string()), true);
        catalog.publish(key.clone(), now, &payload).await;
        assert_eq!(events.try_recv().unwrap()["payload"], payload);
        keys.push(key);
    }
    stopped.await.unwrap();
    assert!(output.recv().await.is_none());
    let mut retired = None;
    for key in &keys {
        if catalog.published.read(key, |v| v.is_none()).await {
            retired = Some(key.clone());
            break;
        }
    }
    let retired = retired.expect("one more key than all shards can retain");
    catalog.publish(retired.clone(), now, &payload).await;
    catalog.publish(retired, now, &payload).await;
    assert_eq!(events.try_recv().unwrap()["payload"], payload);
    assert!(matches!(
        events.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    catalog.shutdown().await;
}
