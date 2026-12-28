//! Full catalog pushes on the existing authenticated connection output.
//! Legacy connections receive broadcasts. Owned sources register through session events.
use super::ProviderCatalog;
use crate::transport::SessionOutput;
use tokio::sync::{broadcast, watch};

impl ProviderCatalog {
    pub(super) async fn publish(
        &self,
        key: (std::path::PathBuf, bool),
        started: std::time::Instant,
        payload: &serde_json::Value,
    ) {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        payload["entries"].to_string().hash(&mut hasher);
        let hash = hasher.finish();
        self.published
            .write(&key, |entries| {
                if let Some((previous_start, previous_hash)) = entries.get_mut(&key) {
                    if started < *previous_start {
                        return;
                    }
                    *previous_start = started;
                    if *previous_hash == hash {
                        return;
                    }
                } else if entries.len() >= super::KEYS_PER_SHARD
                    && let Some(old) = entries.keys().next().cloned()
                {
                    entries.remove(&old);
                }
                entries.insert(key.clone(), (started, hash));
                // The scope guard fences nonblocking publication only, never I/O.
                let _ = self.events.send(std::sync::Arc::new(crate::dispatch::reply(
                    "providers_snapshot_update",
                    payload.clone(),
                )));
            })
            .await;
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<std::sync::Arc<serde_json::Value>> {
        self.events.subscribe()
    }

    pub(crate) fn attach(&self, output: SessionOutput, stopping: watch::Sender<bool>) {
        let events = self.events.subscribe();
        tokio::spawn(forward(events, output, stopping));
    }
}

async fn forward(
    mut events: broadcast::Receiver<std::sync::Arc<serde_json::Value>>,
    output: SessionOutput,
    stopping: watch::Sender<bool>,
) {
    let mut stop = stopping.subscribe();
    loop {
        if *stop.borrow() {
            break;
        }
        let event = tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = output.closed() => break,
            event = events.recv() => event,
        };
        match event {
            Ok(event) => {
                if output.try_send((*event).clone()).is_err() {
                    stopping.send_replace(true);
                    break;
                }
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                // A reconnect fetches complete entries; never silently miss a change.
                stopping.send_replace(true);
                break;
            }
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{dispatch::reply, transport::SessionFrame};
    use serde_json::json;
    use std::{sync::Arc, time::Duration};

    #[tokio::test]
    async fn older_snapshot_completion_cannot_reverse_a_newer_publication() {
        use crate::provider_runs::ProviderLaunchConfig;
        use std::time::Instant;
        use tokio::sync::Semaphore;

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
        let key = (root.path().to_path_buf(), true);
        let base = Instant::now();
        let old = json!({"entries":[{"provider":"pi","status":"error"}]});
        let new = json!({"entries":[{"provider":"pi","status":"ready"}]});
        let mut rx = catalog.events.subscribe();
        catalog.publish(key.clone(), base, &old).await;
        catalog
            .publish(key.clone(), base + Duration::from_millis(2), &new)
            .await;
        // An unchanged read must advance the fence too; otherwise this delayed
        // failure could overwrite the already-published ready catalogue.
        catalog
            .publish(key.clone(), base + Duration::from_millis(4), &new)
            .await;
        catalog
            .publish(key, base + Duration::from_millis(3), &old)
            .await;
        assert_eq!(rx.try_recv().unwrap()["payload"], old);
        assert_eq!(rx.try_recv().unwrap()["payload"], new);
        assert!(rx.try_recv().is_err());
        catalog.shutdown().await;
    }

    #[tokio::test]
    async fn slow_and_stopped_connections_do_not_hold_other_catalog_readers() {
        let (events, _) = broadcast::channel(16);
        let (slow, _slow_rx) = SessionOutput::channel(1);
        let (healthy, mut healthy_rx) = SessionOutput::channel(8);
        let slow_stop = watch::channel(false).0;
        let healthy_stop = watch::channel(false).0;
        let slow_task = tokio::spawn(forward(events.subscribe(), slow, slow_stop.clone()));
        let healthy_task = tokio::spawn(forward(events.subscribe(), healthy, healthy_stop.clone()));
        let message = Arc::new(reply(
            "providers_snapshot_update",
            json!({"entries":[],"generatedAt":"offline"}),
        ));
        for _ in 0..2 {
            events.send(message.clone()).unwrap();
            let SessionFrame::Json(row) =
                tokio::time::timeout(Duration::from_secs(1), healthy_rx.recv())
                    .await
                    .unwrap()
                    .unwrap()
            else {
                panic!("JSON catalog update expected")
            };
            assert_eq!(row["type"], "providers_snapshot_update");
        }
        tokio::time::timeout(Duration::from_secs(1), slow_task)
            .await
            .unwrap()
            .unwrap();
        assert!(*slow_stop.borrow());
        assert!(!*healthy_stop.borrow());
        healthy_stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(1), healthy_task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(events.receiver_count(), 0);
        assert!(healthy_rx.try_recv().is_err());
    }
}

#[cfg(test)]
#[path = "publication_boundary_tests.rs"]
mod publication_boundary_tests;
