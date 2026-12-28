use super::*;
use tokio::sync::broadcast::error::TryRecvError;

#[tokio::test]
async fn retired_output_keeps_batch_receipts_aligned_across_a_permission_resolution() {
    let (home, timeline) = fixture().await;
    let metrics = Arc::new(crate::lifecycle::metrics::RuntimeMetrics::default());
    timeline.set_metrics(metrics.clone());
    timeline.publish(AGENT, user("old")).await.unwrap();
    assert_eq!(rewind(&timeline, "cut", "old").await["seq"], 2);

    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let mut permissions = timeline.permission_events();
    let before = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    let assistant = |turn: &str| {
        json!({"type":"timeline","provider":"pi","turnId":turn,
            "item":{"type":"assistant_message","text":format!("answer-{turn}")}})
    };
    let invalid = json!({"type":"timeline","provider":"pi","item":{"type":"invalid"}});
    let denied = json!({"type":"permission_resolved","provider":"pi","requestId":"approval",
        "resolution":{"behavior":"deny","interrupt":true}});

    // Enqueue without yielding on the current-thread runtime. The permission
    // event must end the first batch and run before the next timeline row.
    let sender = timeline.cell(AGENT).await.unwrap();
    let [mut late, mut prompt, mut bad, mut decision, mut answer] = [
        assistant("old"),
        user("new"),
        invalid,
        denied.clone(),
        assistant("new"),
    ]
    .map(|event| {
        let (tx, rx) = oneshot::channel();
        sender.try_send(Command::Publish(None, event, tx)).unwrap();
        rx
    });
    drop(sender);
    let after = timeline.request(AGENT, Command::Snapshot).await.unwrap();
    assert_eq!(after.committed_batches, before.committed_batches + 2);
    assert_eq!(after.head, 4);
    assert_eq!(late.try_recv().unwrap().unwrap(), Value::Null);
    let error = bad.try_recv().unwrap().unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        ("INTERNAL_ERROR", "Invalid persisted timeline event")
    );
    for (response, event, seq) in [
        (prompt.try_recv(), user("new"), Some(3)),
        (decision.try_recv(), denied.clone(), None),
        (answer.try_recv(), assistant("new"), Some(4)),
    ] {
        let wire = response.unwrap().unwrap();
        assert_eq!(wire["type"], "agent_stream");
        assert_eq!(wire["payload"]["agentId"], AGENT);
        assert_eq!(wire["payload"]["event"], event);
        assert_eq!(wire["payload"].get("seq"), seq.map(|n| json!(n)).as_ref());
        assert_eq!(*live.receiver.try_recv().unwrap().legacy(), wire);
    }
    assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
    let notice = permissions.try_recv().unwrap();
    assert_eq!(notice["type"], "agent_permission_resolved");
    assert_eq!(notice["payload"]["agentId"], AGENT);
    assert_eq!(notice["payload"]["requestId"], "approval");
    assert_eq!(notice["payload"]["resolution"], denied["resolution"]);
    assert!(matches!(permissions.try_recv(), Err(TryRecvError::Empty)));

    tokio::time::timeout(Duration::from_secs(2), timeline.retire(AGENT))
        .await
        .unwrap();
    assert!(matches!(
        live.receiver.try_recv(),
        Err(TryRecvError::Closed)
    ));
    let done = metrics.timeline_snapshot();
    assert_eq!(done.timeline_agents, 0);
    assert_eq!(done.timeline_durable_append_inflight, 0);
    assert_eq!(done.timeline_durable_append_failures, 0);

    let reopened = Storage::open(home.path()).await.unwrap();
    let manifest = reopened.timelines.snapshot(AGENT).await.unwrap();
    assert_eq!(manifest.head, 4);
    assert_eq!(manifest.control.retirements.len(), 1);
    let rows = manifest.replay("pi".into()).unwrap().rows().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["seq"], 3);
    assert_eq!(rows[0]["item"]["text"], "new");
    assert_eq!(rows[1]["seq"], 4);
    assert_eq!(rows[1]["item"]["text"], "answer-new");
}
