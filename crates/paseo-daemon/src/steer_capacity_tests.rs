//! Keep the Codex receiver live while every slot is reserved by another sender.
use super::*;

#[tokio::test]
async fn full_steer_channel_replaces_once_and_preserves_the_queued_prefix() {
    timeout(Duration::from_secs(30), exercise())
        .await
        .expect("steer replacement did not settle");
}

async fn exercise() {
    let mut case = Replay::open().await;
    let id = warm_codex::codex(&case.f).await.id;
    case.f.agent = id.clone();
    let runs = case.f.runs.clone();
    case.live = runs.inner.timeline.subscribe(&id, None).await.unwrap();
    assert_eq!(
        case.send("first", "await-human-steer", "interrupt")
            .await
            .unwrap()["payload"]["accepted"],
        true
    );
    let first = case.event("turn_started").await;
    let tx = runs
        .inner
        .active
        .read(&id, |run| run.unwrap().steer_tx.clone())
        .await;

    // An abandoned question must not steer the native session. Reserving all
    // slots also fences dequeue of this command without a timing assumption.
    let (ack, answer) = oneshot::channel();
    drop(answer);
    tx.try_send(SteerCmd::Question {
        text: "abandoned".into(),
        ack,
    })
    .unwrap_or_else(|_| panic!("steer receiver unavailable"));
    let slots = tx.reserve_many(tx.max_capacity()).await.unwrap();
    assert!(!tx.is_closed());
    assert_eq!(tx.capacity(), 0);
    assert_eq!(
        case.send("before", "pending", "queue").await.unwrap()["payload"]["deliveryStatus"],
        "queued"
    );
    let send = |text: &str| case.send("now", text, "steer");
    assert_eq!(
        send("urgent").await.unwrap(),
        json!({"type":"send_agent_message_response","payload":{
        "requestId":"now","agentId":id,"accepted":true,"error":null}})
    );
    assert!(tx.is_closed());
    drop(slots);
    assert_eq!(case.event("turn_canceled").await, first);
    let second = case.event("turn_started").await;
    assert_ne!(first, second);
    assert_eq!(case.event("turn_completed").await, second);
    runs.evict_warm_codex(&id).await;
    case.settled(2).await;
    assert!(case.f.logs("steer").await.is_empty());
    let prompts = case.f.logs("prompt").await;
    assert_eq!(prompts.len(), 2);
    assert_eq!(
        prompts[1]["text"],
        concat!(
            "pending\n\n<paseo-message kind=\"user-message\" message-id=\"before\" length=\"7\"/>",
            "\n\nurgent\n\n<paseo-message kind=\"user-message\" message-id=\"now\" length=\"6\"/>"
        )
    );
    for (key, text, mode) in [("before", "pending", "queue"), ("now", "urgent", "steer")] {
        let replay = case.send(key, text, mode).await.unwrap();
        assert_eq!(replay["payload"]["accepted"], true);
        assert!(
            replay["payload"]["guidance"]
                .as_str()
                .unwrap()
                .contains("already admitted")
        );
    }
    assert_eq!(
        case.send("now", "conflict", "steer").await.unwrap(),
        json!({"type":"send_agent_message_response","payload":{
        "requestId":"now","agentId":id,"accepted":false,"error":"Message ID was used with different input"}})
    );
    assert!(
        DurableQueue::new(case.f.home.path().join("agent-queues"))
            .list(&id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(runs.admission_snapshot()["total_cancelled"], 1);
    case.settled(2).await;
    case.f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn archive_between_visibility_check_and_queue_read_rejects_without_a_receipt() {
    let case = Replay::open().await;
    let id = &case.f.agent;
    let runs = &case.f.runs;
    let queue = runs.queue();
    let lock = queue.stall_for_test(id).await.unwrap();
    let request = json!({"agentId":id,"text":"late","messageId":"late"});
    let mut send = std::pin::pin!(runs.send(&request));
    assert!(send.as_mut().now_or_never().is_none());
    runs.inner
        .storage
        .agents
        .update(id, |r| {
            r.archived_at = Some(crate::dispatch::now());
            Ok(())
        })
        .await
        .unwrap();
    drop(lock);
    let error = send.await.err().expect("archived agent admitted");
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(error.message, "Agent is archived");
    assert!(queue.list(id).await.unwrap().is_empty());
    assert!(
        runs.inner
            .storage
            .timelines
            .tail(id, 1)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(runs.admission_snapshot()["total_admitted"], 0);
    assert_eq!(runs.inner.processes.available_permits(), 1);
    assert!(case.f.logs("spawn").await.is_empty());
    case.f.dispatcher.shutdown().await;
}
