use super::*;
use std::os::unix::fs::PermissionsExt;
fn turn(id: &str) -> QueuedTurn {
    QueuedTurn {
        id: id.into(),
        seq: 0,
        enqueued_at: "2026-01-01T00:00:00.000Z".into(),
        text: id.into(),
        message_id: Some(id.into()),
        images: vec![],
        fingerprint: format!("fp-{id}"),
        sender: json!({"kind":"user"}),
        held: false,
        dispatching: false,
        urgent: false,
    }
}
#[tokio::test]
async fn real_node_transition_and_sync_oracle() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/queue-oracle.json"
    ))
    .unwrap();
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().to_owned());
    let mut cursor = Value::Null;
    for case in fixture["cases"].as_array().unwrap() {
        let op = &case["operation"];
        let key = op["id"].as_str().unwrap_or("");
        let result = match op["op"].as_str().unwrap() {
            "sync" | "future" | "epoch" => {
                let request = match op["op"].as_str().unwrap() {
                    "future" => json!({"epoch":cursor["epoch"],"afterSeq":9999}),
                    "epoch" => json!({"epoch":"old-epoch","afterSeq":0}),
                    _ => cursor.clone(),
                };
                let mut result = queue.sync("fixture-agent", &request).await.unwrap();
                cursor =
                    json!({"epoch":result["sync"]["epoch"],"afterSeq":result["sync"]["headSeq"]});
                result["sync"]["epoch"] = json!("EPOCH");
                result
            }
            "enqueue" => {
                queue.enqueue("fixture-agent", turn(key)).await.unwrap();
                Value::Null
            }
            "hold" => {
                queue.hold("fixture-agent", true).await.unwrap();
                Value::Null
            }
            "resume" => {
                queue.hold("fixture-agent", false).await.unwrap();
                Value::Null
            }
            "promote" => match queue.promote("fixture-agent", key).await.unwrap() {
                Ok(ids) => json!({"ids":ids}),
                Err(reason) => json!({"reason":reason}),
            },
            "withdraw" => queue.withdraw("fixture-agent", key).await.unwrap(),
            "claim" => {
                json!({"ids":queue.claim_batch("fixture-agent",None).await.unwrap().iter().map(|i|i.id.clone()).collect::<Vec<_>>()})
            }
            "complete" => {
                queue.complete("fixture-agent", key).await.unwrap();
                Value::Null
            }
            "retry" => {
                queue.retry("fixture-agent", key).await.unwrap();
                Value::Null
            }
            other => panic!("unknown operation {other}"),
        };
        assert_eq!(result, case["result"], "operation {op}");
        let items = json!(
            queue
                .list("fixture-agent")
                .await
                .unwrap()
                .iter()
                .map(QueuedTurn::payload)
                .collect::<Vec<_>>()
        );
        assert_eq!(items, case["items"], "operation {op}");
    }
}

#[tokio::test]
async fn persistence_failure_never_publishes_and_restart_retains_dispatching_and_sequence() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path().join("queues");
    let queue = DurableQueue::new(root.clone());
    queue.enqueue("agent", turn("first")).await.unwrap();
    let snapshot = queue.sync("agent", &Value::Null).await.unwrap();
    let mut changes = queue.subscribe("agent").await.unwrap();
    let _ = queue.claim("agent").await.unwrap().unwrap();
    assert!(
        changes.recv().await.unwrap()["event"]["upserts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|i| i["value"]["state"] == "dispatching")
    );
    let path = queue.path("agent");
    assert_eq!(
        std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // Reopen while dispatching: do not silently resend or discard; ProviderRuns
    // will reconcile this state against durable admission receipts.
    let reopened = DurableQueue::new(root);
    assert!(reopened.claim("agent").await.unwrap().is_none());
    assert_eq!(
        reopened.withdraw("agent", "first").await.unwrap()["reason"],
        "already_dispatching"
    );
    assert_eq!(
        reopened.promote("agent", "first").await.unwrap(),
        Err("already_dispatching")
    );
    reopened.retry("agent", "first").await.unwrap();
    assert!(reopened.list("agent").await.unwrap()[0].held);
    assert_eq!(
        reopened
            .sync(
                "agent",
                &json!({"epoch":snapshot["sync"]["epoch"],"afterSeq":0})
            )
            .await
            .unwrap()["sync"]["reason"],
        "epoch_changed"
    );
    reopened.clear("agent").await.unwrap();
    reopened.enqueue("agent", turn("second")).await.unwrap();
    assert_eq!(reopened.list("agent").await.unwrap()[0].seq, 2);
    // A directory at the atomic rename destination makes persistence fail.
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    let before = queue.list("agent").await.unwrap()[0].payload();
    assert!(queue.withdraw("agent", "first").await.unwrap()["withdrawn"] == false); // dispatching miss is pure
    assert!(queue.enqueue("agent", turn("failed")).await.is_err());
    assert_eq!(queue.list("agent").await.unwrap()[0].payload(), before);
    assert!(changes.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_concurrent_admission_and_withdraw_claim_race() {
    let home = tempfile::tempdir().unwrap();
    let queue = Arc::new(DurableQueue::new(home.path().to_owned()));
    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..32 {
        let queue = queue.clone();
        tasks.spawn(async move { queue.enqueue("agent", turn(&format!("m{i}"))).await.is_ok() });
    }
    let mut accepted = 0;
    while let Some(result) = tasks.join_next().await {
        accepted += usize::from(result.unwrap());
    }
    assert_eq!(accepted, MAX_DEPTH);
    assert_eq!(queue.list("agent").await.unwrap().len(), MAX_DEPTH);
    queue.clear("agent").await.unwrap();
    queue.enqueue("agent", turn("race")).await.unwrap();
    let (claimed, withdrawn) = tokio::join!(queue.claim("agent"), queue.withdraw("agent", "race"));
    let claimed = claimed.unwrap();
    let withdrawn = withdrawn.unwrap();
    assert_ne!(claimed.is_some(), withdrawn["withdrawn"] == true);
    if claimed.is_some() {
        assert_eq!(withdrawn["reason"], "already_dispatching");
    }
}

#[tokio::test]
async fn unrelated_agent_traffic_cannot_lag_a_queue_observer() {
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().to_owned());
    queue.sync("observed", &Value::Null).await.unwrap();
    let mut events = queue.subscribe("observed").await.unwrap();
    // More than a channel's capacity of unrelated committed changes.
    for _ in 0..40 {
        queue.enqueue("other", turn("other-message")).await.unwrap();
        queue.withdraw("other", "other-message").await.unwrap();
    }
    queue.enqueue("observed", turn("visible")).await.unwrap();
    let change = events.recv().await.unwrap();
    assert_eq!(change["event"]["upserts"][0]["value"]["id"], "visible");
    assert!(events.try_recv().is_err());
}

#[test]
fn tombstone_expiry_and_commands_preserve_upstream_boundaries() {
    let mut saved = Saved::default();
    let mut versions = Versions::new(&saved);
    for i in 0..=MAX_TOMBSTONES {
        let mut t = turn(&format!("m{i}"));
        t.seq = i as u64 + 1;
        saved.items.push_back(t);
        versions.apply(&saved);
        saved.items.clear();
        versions.apply(&saved);
    }
    assert_eq!(versions.tombstones.len(), MAX_TOMBSTONES);
    assert_eq!(
        versions.read(&json!({"epoch":versions.epoch,"afterSeq":0}))["sync"]["reason"],
        "cursor_expired"
    );
    for (text, command) in [
        ("/help", true),
        (" /compact more", true),
        ("/tmp/file", false),
        ("/", false),
        ("plain", false),
    ] {
        assert_eq!(is_command(text), command);
    }
}
