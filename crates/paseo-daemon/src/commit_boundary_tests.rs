use super::super::{
    tests::{AGENT, event, fixture},
    *,
};

#[tokio::test]
async fn two_rejected_rows_restore_the_pinned_prefix_and_preserve_commit_order() {
    let (_home, timeline) = fixture().await;
    let storage = &timeline.storage;
    let metrics = Arc::new(crate::lifecycle::metrics::RuntimeMetrics::default());
    let mut state = State::new(None, Some(metrics.timeline_gauge()));
    state.load(storage, AGENT).await.unwrap();
    state
        .publish(storage, AGENT, event("prefix"), None)
        .await
        .unwrap();
    let pinned = state.view.clone();
    let manifest = state.manifest.clone().unwrap();
    let before = metrics.timeline_snapshot();
    let mut live = LiveTimeline {
        epoch: state.epoch.clone(),
        current: true,
        receiver: state.sender.subscribe(),
    };
    let invalid = json!({"type":"timeline","provider":"pi","item":{"type":"invalid"}});
    let mut bad_turn = event("wrong turn");
    bad_turn["turnId"] = json!(23);
    let events = [event("A"), invalid, event("B"), bad_turn, event("C")];
    let replies = state
        .publish_batch(
            storage,
            AGENT,
            events.into_iter().map(|v| (v, None)).collect(),
        )
        .await;
    assert_eq!(replies.len(), 5);
    for (index, result) in replies.into_iter().enumerate() {
        if index % 2 == 1 {
            let err = result.unwrap_err();
            assert_eq!(
                (err.code, err.message.as_ref()),
                ("INTERNAL_ERROR", "Invalid persisted timeline event")
            );
        } else {
            let wire = result.unwrap();
            assert_eq!(wire["payload"]["seq"], index / 2 + 2);
            assert_eq!(wire["payload"]["event"], event(["A", "B", "C"][index / 2]));
            assert_eq!(
                *tokio::time::timeout(Duration::from_secs(2), live.recv())
                    .await
                    .unwrap()
                    .unwrap(),
                wire
            );
        }
    }
    assert!(matches!(
        live.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(
        (
            pinned.head(),
            manifest.head,
            manifest.replay("pi".into()).unwrap().head()
        ),
        (1, 1, 1)
    );
    assert_eq!(
        (state.head, state.view.head(), state.committed_batches),
        (4, 4, 2)
    );
    let after = metrics.timeline_snapshot();
    assert_eq!(
        after.timeline_durable_append_committed,
        before.timeline_durable_append_committed + 1
    );
    assert_eq!(after.timeline_durable_append_failures, 0);
    assert_eq!(after.timeline_durable_append_inflight, 0);
    drop(state);
    assert!(matches!(
        live.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(metrics.timeline_snapshot().timeline_agents, 0);
    let rows = storage.timelines.tail(AGENT, 10).await.unwrap().rows;
    assert_eq!(
        rows.iter()
            .map(|r| (r.seq, r.entry.item["text"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        [(1, "prefix"), (2, "A"), (3, "B"), (4, "C")]
    );
    let mut reopened = State::new(None, None);
    reopened.load(storage, AGENT).await.unwrap();
    assert_eq!(
        reopened
            .publish(storage, AGENT, event("next"), None)
            .await
            .unwrap()["payload"]["seq"],
        5
    );
}

#[tokio::test]
async fn failed_batch_does_not_mask_a_preflight_error_and_retry_starts_at_the_old_head() {
    let (home, timeline) = fixture().await;
    let metrics = Arc::new(crate::lifecycle::metrics::RuntimeMetrics::default());
    let mut state = State::new(None, Some(metrics.timeline_gauge()));
    let storage = &timeline.storage;
    state.load(storage, AGENT).await.unwrap();
    let view = state.view.clone();
    let head = state.head;
    let mut live = state.sender.subscribe();
    // The projection is already loaded. Force a real append error at the
    // file boundary, after both valid neighbours have passed preflight.
    let path = home.path().join("timelines");
    // An empty snapshot does not create the timeline directory.
    std::fs::create_dir_all(&path).unwrap();
    let saved = home.path().join("saved-timelines");
    std::fs::rename(&path, &saved).unwrap();
    std::fs::write(&path, b"not a directory").unwrap();
    let bad = json!({"type":"timeline","provider":"pi","item":{"type":"invalid"}});
    let results = state
        .publish_batch(
            storage,
            AGENT,
            vec![(event("left"), None), (bad, None), (event("right"), None)],
        )
        .await;
    assert_eq!(results.len(), 3);
    for (response, reason) in results.into_iter().zip([
        "Timeline persistence failed",
        "Invalid persisted timeline event",
        "Timeline persistence failed",
    ]) {
        let err = response.unwrap_err();
        assert_eq!((err.code, err.message.as_ref()), ("INTERNAL_ERROR", reason));
    }
    assert!(!state.loaded);
    assert_eq!(
        (view.head(), state.head, state.committed_batches),
        (head, head, 0)
    );
    assert!(matches!(
        live.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    let failed = metrics.timeline_snapshot();
    assert_eq!(failed.timeline_durable_append_inflight, 0);
    assert_eq!(failed.timeline_durable_append_committed, 0);
    assert_eq!(failed.timeline_durable_append_failures, 1);
    std::fs::remove_file(path.clone()).unwrap();
    std::fs::rename(saved, &path).unwrap();
    state.load(storage, AGENT).await.unwrap();
    assert_eq!(state.view.head(), head);
    assert_eq!(storage.timelines.snapshot(AGENT).await.unwrap().head, head);
    let replies = state
        .publish_batch(
            storage,
            AGENT,
            vec![(event("left"), None), (event("right"), None)],
        )
        .await;
    assert_eq!(replies.len(), 2);
    for (index, response) in replies.into_iter().enumerate() {
        let wire = response.unwrap();
        assert_eq!(wire["payload"]["seq"], head + index as u64 + 1);
        assert_eq!(wire["payload"]["event"], event(["left", "right"][index]));
        assert_eq!(*live.try_recv().unwrap().legacy(), wire);
    }
    assert!(matches!(
        live.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    drop(state);
    assert!(matches!(
        live.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    let done = metrics.timeline_snapshot();
    assert_eq!(done.timeline_agents, 0);
    assert_eq!(done.timeline_durable_append_inflight, 0);
    assert_eq!(done.timeline_durable_append_committed, 1);
    assert_eq!(done.timeline_durable_append_failures, 1);
    let reopened = paseo_storage::Storage::open(home.path()).await.unwrap();
    let rows = reopened.timelines.tail(AGENT, 8).await.unwrap().rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].entry.item["text"], "left");
    assert_eq!(rows[1].entry.item["text"], "right");
}

#[path = "writer_expiry_tests.rs"]
mod writer_expiry_tests;

#[tokio::test]
async fn same_run_rejects_the_entire_prefix_on_projection_error() {
    let (_home, timeline) = fixture().await;
    let storage = &timeline.storage;
    let mut state = State::new(None, None);
    state.load(storage, AGENT).await.unwrap();
    state
        .publish(storage, AGENT, event("prefix"), None)
        .await
        .unwrap();
    let before = state.view.clone();
    let mut live = state.sender.subscribe();
    let mut invalid = event("invalid");
    invalid["turnId"] = json!(23);
    let events = [event("before"), invalid, event("after")]
        .into_iter()
        .map(|e| (e, None))
        .collect();
    let results = state.commit_events(storage, AGENT, events, true).await;
    assert_eq!(results.len(), 3);
    assert!(results.into_iter().all(|r| r.is_err()));
    assert!(matches!(
        live.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(storage.timelines.snapshot(AGENT).await.unwrap().head, 1);
    state.load(storage, AGENT).await.unwrap();
    assert_eq!(before.rows().unwrap(), state.view.rows().unwrap());
    let next = state
        .publish(storage, AGENT, event("retry"), None)
        .await
        .unwrap();
    assert_eq!(next["payload"]["seq"], 2);
    assert_eq!(*live.try_recv().unwrap().legacy(), next);
}
