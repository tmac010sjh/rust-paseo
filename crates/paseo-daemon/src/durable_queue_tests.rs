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
        provider_switch: None,
        session_mode: None,
    }
}
#[test]
fn async_lifetime_abandoned_queue_commit() {
    use std::time::Duration;
    eprintln!("seed=13 order=claim>drop-writer-reply>unblock-disk>observe");
    let home = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(8), async {
            let queue = DurableQueue::new(home.path().into());
            queue.enqueue("a", turn("queued")).await.unwrap();
            queue.sync("a", &Value::Null).await.unwrap();
            let mut changes = queue.subscribe("a").await.unwrap();
            let cell = queue.cell("a").await.unwrap();
            let other = queue.cell("b").await.unwrap();
            // Occupy only this runtime's sole blocking worker. A cached read
            // of b remains possible while a owns its cell through disk I/O.
            let (ready, wait) = tokio::sync::oneshot::channel();
            let (release, blocked) = std::sync::mpsc::channel();
            let disk = tokio::task::spawn_blocking(move || {
                ready.send(()).unwrap();
                blocked.recv_timeout(Duration::from_secs(6)).unwrap();
            });
            wait.await.unwrap();
            tokio::select! {
                biased;
                _ = queue.claim_batch("a", None) => panic!("disk barrier bypassed"),
                _ = std::future::ready(()) => {}
            }
            assert!(cell.try_lock().is_err(), "detached writer lost the cell");
            assert!(other.try_lock().is_ok());
            assert!(queue.list("b").await.unwrap().is_empty());
            assert!(matches!(
                changes.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            release.send(()).unwrap();
            disk.await.unwrap();
            let event = changes.recv().await.unwrap();
            let state = &event["event"]["upserts"][0]["value"]["state"];
            assert_eq!(state, "dispatching");
            let reopened = DurableQueue::new(home.path().into());
            for q in [&queue, &reopened] {
                let saved = q.list("a").await.unwrap();
                assert_eq!(saved.len(), 1);
                assert!(saved[0].dispatching);
                assert_eq!(saved[0].id, "queued");
            }
            assert!(matches!(
                changes.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
            eprintln!(
                "queue state={} seq={}",
                state.as_str().unwrap(),
                event["seq"]
            );
        })
        .await
        .expect("queue commit deadlocked");
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_lifetime_queue_sequence_exhaustion() {
    eprintln!("seed=9 order=reopen>enqueue>reject");
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().into());
    let path = queue.path("agent");
    let bytes = serde_json::to_vec(&json!({"next_seq":u64::MAX,"items":[]})).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let mut changes = queue.subscribe("agent").await.unwrap();
    let error = queue.enqueue("agent", turn("overflow")).await.unwrap_err();
    assert_eq!(error.code, "INTERNAL_ERROR");
    eprintln!("reject code={}", error.code);
    assert!(queue.list("agent").await.unwrap().is_empty());
    assert_eq!(std::fs::read(path).unwrap(), bytes);
    assert!(matches!(
        changes.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn released_node_delivery_switch_mode_and_command_groups_survive_restart() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/switch-queue-oracle.json"
    ))
    .unwrap();
    for case in fixture["cases"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("queues");
        let mut queue = DurableQueue::new(root.clone());
        for message in case["messages"].as_array().unwrap() {
            let mut item = turn(message["id"].as_str().unwrap());
            item.text = message["text"].as_str().unwrap().to_owned();
            item.provider_switch = message
                .get("providerSwitch")
                .map(|value| serde_json::from_value(value.clone()).unwrap());
            item.session_mode = message["sessionMode"].as_str().map(str::to_owned);
            if let Some(source) = message.get("source") {
                item.sender = json!({"kind":"agent_message","agentId":source["agentId"]});
            }
            queue.enqueue("fixture-agent", item).await.unwrap();
        }
        let held = case["initial"][0]["held"] == true;
        if held {
            queue.hold("fixture-agent", true).await.unwrap();
        }
        // Reopen before every batch to verify these are durable boundaries,
        // including null versus omitted provider settings and implicit modes.
        queue = DurableQueue::new(root.clone());
        let payloads = |items: Vec<QueuedTurn>| {
            json!(items.iter().map(QueuedTurn::payload).collect::<Vec<_>>())
        };
        assert_eq!(
            payloads(queue.list("fixture-agent").await.unwrap()),
            case["initial"],
            "{}",
            case["name"]
        );
        let snapshot = queue.sync("fixture-agent", &Value::Null).await.unwrap();
        for (actual, expected) in snapshot["snapshot"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["initial"].as_array().unwrap())
        {
            assert_eq!(&actual["value"], expected);
        }
        if held {
            assert!(
                queue
                    .claim_batch("fixture-agent", None)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let last = case["messages"].as_array().unwrap().last().unwrap()["id"]
                .as_str()
                .unwrap();
            queue.promote("fixture-agent", last).await.unwrap().unwrap();
        }
        for (index, expected) in case["groups"].as_array().unwrap().iter().enumerate() {
            queue = DurableQueue::new(root.clone());
            let mut batch = queue.claim_batch("fixture-agent", None).await.unwrap();
            if index == 0 && case.get("rejectionState").is_some() {
                for item in &batch {
                    queue.retry("fixture-agent", &item.id).await.unwrap();
                }
                queue.hold("fixture-agent", true).await.unwrap();
                assert_eq!(
                    payloads(queue.list("fixture-agent").await.unwrap()),
                    case["rejectionState"]
                );
                queue = DurableQueue::new(root.clone());
                assert!(
                    queue
                        .claim_batch("fixture-agent", None)
                        .await
                        .unwrap()
                        .is_empty()
                );
                queue
                    .promote("fixture-agent", &batch[0].id)
                    .await
                    .unwrap()
                    .unwrap();
                // A following prompt/turn may release the held suffix later.
                batch = queue.claim_batch("fixture-agent", None).await.unwrap();
            }
            let mut actual = json!({"ids":batch.iter().map(|item| &item.id).collect::<Vec<_>>()});
            if let Some(switch) = batch.first().and_then(|item| item.provider_switch.as_ref()) {
                actual["providerSwitch"] = serde_json::to_value(switch).unwrap();
            }
            if let Some(mode) = batch
                .iter()
                .rev()
                .find_map(|item| item.session_mode.as_ref())
            {
                actual["sessionMode"] = json!(mode);
            }
            assert_eq!(actual, *expected, "{} group {index}", case["name"]);
            for item in batch {
                queue.complete("fixture-agent", &item.id).await.unwrap();
            }
            queue.hold("fixture-agent", false).await.unwrap();
        }
        assert!(queue.list("fixture-agent").await.unwrap().is_empty());
    }
}

#[tokio::test]
async fn switch_data_and_legacy_queue_shapes_are_preserved_on_failed_commit() {
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().join("queues"));
    let mut legacy = serde_json::to_value(turn("legacy")).unwrap();
    legacy.as_object_mut().unwrap().remove("urgent");
    assert!(legacy.get("provider_switch").is_none());
    assert!(legacy.get("session_mode").is_none());
    let restored: QueuedTurn = serde_json::from_value(legacy).unwrap();
    assert!(restored.provider_switch.is_none());
    assert!(restored.session_mode.is_none());
    queue.enqueue("agent", restored).await.unwrap();
    let mut switched = turn("switch");
    switched.provider_switch = Some(
        serde_json::from_value(json!({
            "provider":"pi","model":null,"thinkingOptionId":null,"providerOptions":{"offline":true}
        }))
        .unwrap(),
    );
    queue.enqueue("agent", switched).await.unwrap();
    let before = queue.sync("agent", &Value::Null).await.unwrap();
    let mut changes = queue.subscribe("agent").await.unwrap();
    let destination = queue.path("agent");
    std::fs::remove_file(&destination).unwrap();
    std::fs::create_dir(&destination).unwrap();
    assert!(queue.claim_batch("agent", None).await.is_err());
    assert_eq!(queue.sync("agent", &Value::Null).await.unwrap(), before);
    assert!(changes.try_recv().is_err());
    let items = queue.list("agent").await.unwrap();
    assert!(!items[0].dispatching && !items[1].dispatching);
    assert!(items[1].payload()["providerSwitch"].get("modeId").is_none());
    assert!(items[1].payload()["providerSwitch"]["model"].is_null());
    assert!(
        serde_json::from_value::<paseo_protocol::QueuedProviderSwitch>(json!({"provider":4}))
            .is_err()
    );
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

#[cfg(test)]
#[path = "queue_recovery_tests.rs"]
mod queue_recovery_tests;

#[cfg(test)]
#[path = "queue_session_tests.rs"]
mod queue_session_tests;

#[cfg(test)]
#[path = "receipt_boundary_tests.rs"]
mod receipt_boundary_tests;

#[path = "queue_size_boundary_tests.rs"]
mod queue_size_boundary_tests;

#[tokio::test]
async fn unobserved_queue_keeps_versions_without_a_notification_ring() {
    let home = tempfile::tempdir().unwrap();
    let queue = DurableQueue::new(home.path().into());
    let cell = queue.cell("agent").await.unwrap();
    let empty = queue.sync("agent", &Value::Null).await.unwrap();
    queue.enqueue("agent", turn("first")).await.unwrap();
    let saved = queue.sync("agent", &Value::Null).await.unwrap();
    assert_eq!(saved["sync"]["epoch"], empty["sync"]["epoch"]);
    assert!(
        saved["sync"]["headSeq"].as_u64().unwrap() > empty["sync"]["headSeq"].as_u64().unwrap()
    );
    assert!(cell.lock().await.changes.is_none());
    let mut a = queue.subscribe("agent").await.unwrap();
    let mut b = queue.subscribe("agent").await.unwrap();
    assert!(matches!(
        a.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    queue.enqueue("agent", turn("second")).await.unwrap();
    let change = a.try_recv().unwrap();
    assert_eq!(change, b.try_recv().unwrap());
    assert_eq!(change["prevSeq"], saved["sync"]["headSeq"]);
    assert_eq!(change["epoch"], saved["sync"]["epoch"]);
    drop((a, b));
    queue.enqueue("agent", turn("third")).await.unwrap();
    let after = queue.sync("agent", &Value::Null).await.unwrap();
    assert_eq!(after["snapshot"]["items"].as_array().unwrap().len(), 3);
    let mut c = queue.subscribe("agent").await.unwrap();
    queue.enqueue("agent", turn("fourth")).await.unwrap();
    assert_eq!(c.try_recv().unwrap()["prevSeq"], after["sync"]["headSeq"]);
}
