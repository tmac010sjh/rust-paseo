use super::super::{
    tests::{AGENT, event, fixture},
    *,
};

#[test]
fn readers_scale_with_cpu_and_remain_bounded() {
    assert_eq!(reader_capacity(1), 8);
    assert_eq!(reader_capacity(4), 16);
    assert_eq!(reader_capacity(usize::MAX), 64);
}

#[tokio::test]
async fn queued_publishes_group_sync_and_snapshot_is_an_ordering_barrier() {
    let (_home, timeline) = fixture().await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let sender = timeline.cell(AGENT).await.unwrap();
    let mut responses = Vec::new();
    for seq in 1..=40 {
        let (tx, rx) = oneshot::channel();
        sender
            .try_send(Command::Publish(None, event(&format!("row-{seq}")), tx))
            .ok()
            .unwrap();
        responses.push(rx);
    }
    let (tx, snapshot) = oneshot::channel();
    sender.try_send(Command::Snapshot(tx)).ok().unwrap();
    for seq in 41..=60 {
        let (tx, rx) = oneshot::channel();
        sender
            .try_send(Command::Publish(None, event(&format!("row-{seq}")), tx))
            .ok()
            .unwrap();
        responses.push(rx);
    }
    // Current-thread runtime cannot run the writer until the queue is populated.
    let snapshot = snapshot.await.unwrap().unwrap();
    assert_eq!(snapshot.head, 40);
    assert_eq!(snapshot.manifest.head, 40);
    assert_eq!(snapshot.committed_batches, 40_usize.div_ceil(COMMIT_ROWS));
    let mut pinned = Vec::new();
    snapshot
        .manifest
        .scan(|row| {
            pinned.push(row.seq);
            Ok(())
        })
        .unwrap();
    assert_eq!(pinned, (1..=40).collect::<Vec<_>>());
    for (offset, response) in responses.into_iter().enumerate() {
        let seq = offset as u64 + 1;
        assert_eq!(response.await.unwrap().unwrap()["payload"]["seq"], seq);
        assert_eq!(live.recv().await.unwrap()["payload"]["seq"], seq);
    }
    let final_snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(final_snapshot.head, 60);
    assert_eq!(
        final_snapshot.committed_batches,
        40_usize.div_ceil(COMMIT_ROWS) + 20_usize.div_ceil(COMMIT_ROWS)
    );
    let restored = timeline.storage.timelines.snapshot(AGENT).await.unwrap();
    assert_eq!(restored.head, 60);
    assert_eq!(restored.replay("pi".into()).unwrap().head(), 60);
}

#[tokio::test]
async fn queued_cancel_fences_batches_without_losing_accepted_or_misrouting_valid_output() {
    let (_home, timeline) = fixture().await;
    let user = json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"start","clientMessageId":"start"}});
    let token = timeline
        .begin_run(AGENT, user, "start".into())
        .await
        .unwrap();
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let sender = timeline.cell(AGENT).await.unwrap();
    let (tx, abandoned) = oneshot::channel();
    sender
        .try_send(Command::Publish(Some(token), event("before-1"), tx))
        .ok()
        .unwrap();
    drop(abandoned);
    let (tx, before) = oneshot::channel();
    sender
        .try_send(Command::Publish(Some(token), event("before-2"), tx))
        .ok()
        .unwrap();
    let (tx, canceled) = oneshot::channel();
    sender.try_send(Command::Cancel(None, tx)).ok().unwrap();
    let mut after = Vec::new();
    for (run, text) in [
        (Some(token), "stale-1"),
        (None, "accepted"),
        (Some(token), "stale-2"),
    ] {
        let (tx, rx) = oneshot::channel();
        sender
            .try_send(Command::Publish(run, event(text), tx))
            .ok()
            .unwrap();
        after.push(rx);
    }
    let (tx, snapshot) = oneshot::channel();
    sender.try_send(Command::Snapshot(tx)).ok().unwrap();
    // Populate the entire current-thread queue before allowing the writer to
    // run. This tests the group-drain path, rather than sequential API calls.
    let snapshot = snapshot.await.unwrap().unwrap();
    assert_eq!(snapshot.head, 4);
    assert_eq!(snapshot.committed_batches, 3); // begin + before + after Cancel
    assert_eq!(before.await.unwrap().unwrap()["payload"]["seq"], 3);
    canceled.await.unwrap().unwrap();
    for (index, response) in after.into_iter().enumerate() {
        let response = response.await.unwrap();
        if index == 1 {
            assert_eq!(response.unwrap()["payload"]["seq"], 4);
        } else {
            assert_eq!(response.unwrap_err().code, "STALE_RUN");
        }
    }
    let persisted = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
    assert_eq!(
        persisted
            .rows
            .iter()
            .map(|row| (row.seq, row.entry.item["text"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        vec![
            (1, "start"),
            (2, "before-1"),
            (3, "before-2"),
            (4, "accepted")
        ]
    );
    for (seq, text) in [(2, "before-1"), (3, "before-2")] {
        let wire = live.recv().await.unwrap();
        assert_eq!(wire["payload"]["seq"], seq);
        assert_eq!(wire["payload"]["event"]["item"]["text"], text);
    }
    assert_eq!(
        live.recv().await.unwrap()["payload"]["event"]["type"],
        "turn_canceled"
    );
    let wire = live.recv().await.unwrap();
    assert_eq!(wire["payload"]["seq"], 4);
    assert_eq!(wire["payload"]["event"]["item"]["text"], "accepted");
    assert!(matches!(
        live.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(
        timeline.manager.get(AGENT).await.unwrap().phase,
        AgentPhase::Idle
    );
    assert_eq!(snapshot.manifest.replay("pi".into()).unwrap().head(), 4);
}

#[tokio::test]
async fn rejected_preflight_does_not_poison_valid_neighbours_in_a_batch() {
    let (_home, timeline) = fixture().await;
    let metrics = Arc::new(crate::lifecycle::metrics::RuntimeMetrics::default());
    timeline.set_metrics(metrics.clone());
    let sender = timeline.cell(AGENT).await.unwrap();
    let mut responses = Vec::new();
    for event in [
        event("first"),
        json!({"type":"timeline","provider":"pi","item":{"type":"invalid"}}),
        event("last"),
    ] {
        let (tx, rx) = oneshot::channel();
        sender
            .try_send(Command::Publish(None, event, tx))
            .ok()
            .unwrap();
        responses.push(rx);
    }
    let mut responses = responses.into_iter();
    assert_eq!(
        responses.next().unwrap().await.unwrap().unwrap()["payload"]["seq"],
        1
    );
    assert!(responses.next().unwrap().await.unwrap().is_err());
    assert_eq!(
        responses.next().unwrap().await.unwrap().unwrap()["payload"]["seq"],
        2
    );
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.committed_batches, 1);
    // Two valid rows, but only one storage operation; a rejected preflight
    // is neither a failed append nor an extra commit.
    let measured = metrics.timeline_snapshot();
    assert_eq!(measured.timeline_agents, 1);
    assert_eq!(measured.timeline_durable_append_committed, 1);
    assert_eq!(measured.timeline_durable_append_failures, 0);
    assert_eq!(measured.timeline_durable_append_inflight, 0);
    assert_eq!(measured.projection_rows, snapshot.view.size() as u64);
    assert_eq!(
        measured.timeline_retained_bytes,
        snapshot.retained_bytes as u64
    );
    assert_eq!(
        timeline
            .storage
            .timelines
            .tail(AGENT, 10)
            .await
            .unwrap()
            .rows
            .len(),
        2
    );
}

#[tokio::test]
async fn idle_agent_releases_transaction_descriptor_and_reopens_on_next_write() {
    let (home, timeline) = fixture().await;
    timeline.publish(AGENT, event("first")).await.unwrap();
    let lock_path = home
        .path()
        .join("timelines")
        .join(format!("{AGENT}.txn.lock"));
    let count = || {
        std::fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok())
            .filter(|path| path == &lock_path)
            .count()
    };
    assert_eq!(count(), 1);
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_secs(30)).await;
    assert_eq!(
        timeline
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap()
            .head,
        1
    );
    assert_eq!(count(), 1);
    // Read polling must not extend the lifetime of an idle write descriptor.
    tokio::time::advance(std::time::Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert_eq!(count(), 0);
    tokio::time::resume();
    assert_eq!(
        timeline.publish(AGENT, event("after idle")).await.unwrap()["payload"]["seq"],
        2
    );
    assert_eq!(count(), 1);
}

#[tokio::test]
async fn external_control_change_without_new_head_requires_recovery_before_publish() {
    let (_home, timeline) = fixture().await;
    timeline.publish(AGENT, event("first")).await.unwrap();
    let independent =
        paseo_storage::TimelineStore::new(timeline.storage.home.path().join("timelines"));
    let input = serde_json::from_value(json!({
        "messageId":"switch", "fromProvider":"pi", "fromPersistence":null,
        "fromModel":null,"toProvider":"codex","toConfig":{"provider":"codex","cwd":"/offline"},
        "targetPersistence":null,"context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}
    })).unwrap();
    independent
        .begin_provider_switch(AGENT, "external", input)
        .await
        .unwrap();
    assert!(
        timeline
            .publish(AGENT, event("stale projection"))
            .await
            .is_err()
    );
    assert_eq!(independent.tail(AGENT, 10).await.unwrap().rows.len(), 1);
    let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(snapshot.manifest.control.generation, 1);
    assert!(snapshot.manifest.control.provider_switch.is_some());
    assert_eq!(
        timeline.publish(AGENT, event("recovered")).await.unwrap()["payload"]["seq"],
        2
    );
}
