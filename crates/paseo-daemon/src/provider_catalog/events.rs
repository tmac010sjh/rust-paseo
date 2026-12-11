//! Full catalog pushes on the existing authenticated connection output.
//! Broadcast-era profile only: owned/explicit subscriptions remain unadvertised.
use super::ProviderCatalog;
use crate::transport::SessionOutput;
use tokio::sync::{broadcast, watch};

impl ProviderCatalog {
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
