use super::*;
use paseo_providers::startup::{StartupCategory, StartupStage};

#[tokio::test]
async fn closed_prepared_peer_keeps_the_admitted_row_and_cancels_once_without_launch() {
    timeout(Duration::from_secs(15), async {
        let f = Fixture::with_limit(1, "").await;
        let id = &f.agent;
        let timeline = &f.runs.inner.timeline;
        let record = f.dispatcher.storage().agents.get(id).unwrap();
        let mut live = timeline.subscribe(id, None).await.unwrap();
        let permit = f.runs.acquire_process().await.unwrap();
        let mut prepared = f.prepare("claude").await.unwrap();
        prepared.handle.close().await.unwrap();
        f.reaped().await;
        assert_eq!(f.logs("spawn").await.len(), 1);
        // A legacy queued row need not have a client-assigned message ID.
        let mut queued = turn("claude", "legacy", "offline");
        queued.provider_switch = None;
        queued.message_id = None;
        let (token, launch, text) = f.runs.admit_batch(&record, &[queued]).await.unwrap();
        let running = f.dispatcher.manager().get(id).await.unwrap();
        let row = live.recv().await.unwrap();
        assert_eq!(row["payload"]["seq"], 1);
        let event = &row["payload"]["event"];
        assert_eq!(event["type"], "timeline");
        assert_eq!(
            event["item"],
            json!({"type":"user_message","text":"offline"})
        );
        let turn_id = launch.turn_id.clone();
        assert_eq!(event["turnId"], turn_id);
        let started = live.recv().await.unwrap();
        assert_eq!(started["payload"]["event"]["type"], "turn_started");
        assert_eq!(started["payload"]["event"]["turnId"], turn_id);

        let Err(err) = f
            .runs
            .send_prepared(
                &record,
                PreparedTarget::Codec(prepared),
                &text,
                &turn_id,
                token,
                None,
            )
            .await
        else {
            panic!("closed provider accepted a prompt");
        };
        assert_startup_error(
            &err,
            "claude",
            StartupCategory::Exited,
            StartupStage::FirstTurn,
        );
        drop(permit);
        drop(launch);
        let canceled = live.recv().await.unwrap();
        assert_eq!(canceled["payload"]["event"]["type"], "turn_canceled");
        assert_eq!(canceled["payload"]["event"]["turnId"], turn_id);
        timeline.cancel_run(id).await.unwrap();
        let settled = f.dispatcher.manager().get(id).await.unwrap();
        assert_eq!(settled.phase, AgentPhase::Idle);
        assert_eq!(settled.revision, running.revision + 1);
        let stored = rows(&f).await;
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].entry.item, event["item"]);
        assert!(f.logs("prompt").await.is_empty());
        assert!(
            f.runs
                .inner
                .active
                .read(id, |active| active.is_none())
                .await
        );
        assert_eq!(f.runs.inner.processes.available_permits(), 1);
        assert_eq!(f.runs.admission_snapshot()["inflight"], 0);
        assert_eq!(f.runs.admission_snapshot()["queued"], 0);
        timeline.retire(id).await;
        assert!(matches!(
            live.recv().await,
            Err(tokio::sync::broadcast::error::RecvError::Closed)
        ));
        f.runs.shutdown().await;
        f.dispatcher.shutdown().await;
    })
    .await
    .unwrap();
}
