//! An agent steer queues behind a live Claude turn. A later human steer may
//! replace that turn, but still has to deliver and receipt the queued prefix.
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn human_steer_replaces_one_turn_and_receipts_the_entire_queued_prefix_once() {
    timeout(Duration::from_secs(30), exercise())
        .await
        .expect("steer, cancellation or queue drain stalled");
}

async fn exercise() {
    let mut case = Replay::open().await;
    let id = case.f.agent.clone();
    let d = case.f.dispatcher.clone();
    let queue = case.f.runs.queue();
    let start = case
        .send("initial", "audit:tree", "interrupt")
        .await
        .unwrap();
    assert_eq!(start["payload"]["accepted"], true);
    let _gate = case.gate("audit:tree").await;
    let first = case.event("turn_started").await;
    let running = d.manager().get(&id).await.unwrap();
    let delegated = json!({"type":"send_agent_message_request","agentId":id,"requestId":"delegate",
        "messageId":"from&peer","sourceAgentId":"a<b","text":"  /x🦀"});
    let user = json!({"type":"send_agent_message_request","agentId":id,"requestId":"human",
        "activeTurnBehavior":"steer","messageId":"now","text":"ok"});
    assert_eq!(
        d.dispatch(delegated.clone()).await,
        json!({"type":"send_agent_message_response","payload":{
        "requestId":"delegate","agentId":id,"messageId":"from&peer","accepted":true,"deliveryStatus":"queued","activeTurnBehavior":"queue","error":null}})
    );
    let before = queue.sync(&id, &Value::Null).await.unwrap();
    let mut updates = queue.subscribe(&id).await.unwrap();
    let mut collision = delegated.clone();
    collision["requestId"] = json!("conflict");
    collision["text"] = json!("different");
    let rejected = json!({"type":"send_agent_message_response","payload":{"requestId":"conflict","agentId":id,
        "accepted":false,"error":"Message ID was used with different input"}});
    assert_eq!(d.dispatch(collision.clone()).await, rejected);
    assert_eq!(d.manager().get(&id).await.unwrap(), running);
    assert_eq!(queue.sync(&id, &Value::Null).await.unwrap(), before);
    assert!(matches!(
        updates.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert_eq!(
        d.dispatch(user.clone()).await,
        json!({"type":"send_agent_message_response","payload":{
        "requestId":"human","agentId":id,"accepted":true,"error":null}})
    );
    assert_eq!(case.event("turn_canceled").await, first);
    let second = case.event("turn_started").await;
    assert_ne!(first, second);
    assert_eq!(case.event("turn_completed").await, second);
    case.settled(2).await;
    assert_eq!(case.f.runs.admission_snapshot()["total_cancelled"], 1);
    let prompts = case.f.logs("prompt").await;
    assert_eq!(prompts.len(), 2);
    assert_eq!(
        prompts[1]["text"],
        concat!(
            "/x🦀\n\n<paseo-message kind=\"agent-message\" message-id=\"from&amp;peer\" source-agent-id=\"a&lt;b\" length=\"4\"/>",
            "\n\nok\n\n<paseo-message kind=\"user-message\" message-id=\"now\" length=\"2\"/>"
        )
    );
    let rows = d.storage().timelines.tail(&id, 16).await.unwrap().rows;
    let deliveries = rows
        .iter()
        .filter_map(|row| {
            let item = &row.entry.item;
            let key = paseo_protocol::host_operator::delivery::delivery_id(item)?;
            Some((key, item))
        })
        .collect::<Vec<_>>();
    assert_eq!(
        deliveries
            .iter()
            .map(|(key, item)| (*key, item["type"].as_str().unwrap()))
            .collect::<Vec<_>>(),
        [
            ("initial", "user_message"),
            ("from&peer", "tool_call"),
            ("now", "user_message")
        ]
    );
    assert_eq!(
        deliveries[1].1["agentMessage"],
        json!({"event":"message","sender":{"id":"a<b"},"text":"/x🦀"})
    );
    let mut seq = before["sync"]["headSeq"].clone();
    let mut removals = vec![];
    loop {
        match updates.try_recv() {
            Ok(change) => {
                assert_eq!(change["prevSeq"], seq);
                seq = change["seq"].clone();
                for row in change["event"]["removals"].as_array().unwrap() {
                    removals.push(row["id"].clone());
                }
            }
            Err(tokio::sync::broadcast::error::TryRecvError::Empty) => break,
            Err(e) => panic!("lost queue update: {e}"),
        }
    }
    assert_eq!(removals, ["from&peer", "now"]);
    assert_eq!(
        queue.sync(&id, &Value::Null).await.unwrap()["sync"]["headSeq"],
        seq
    );
    let disk = DurableQueue::new(case.f.home.path().join("agent-queues"));
    assert!(disk.list(&id).await.unwrap().is_empty());
    let settled = d.manager().get(&id).await.unwrap();
    for mut request in [delegated, user] {
        request["requestId"] = json!("replay");
        let answer = d.dispatch(request.clone()).await;
        assert_eq!(answer["payload"]["messageId"], request["messageId"]);
        assert_eq!(answer["payload"]["requestId"], "replay");
        assert_eq!(answer["payload"]["accepted"], true);
        assert!(
            answer["payload"]["guidance"]
                .as_str()
                .unwrap()
                .contains("already admitted")
        );
    }
    assert_eq!(d.dispatch(collision).await, rejected);
    assert_eq!(d.manager().get(&id).await.unwrap(), settled);
    assert!(matches!(
        updates.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    case.settled(2).await;
    d.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_steer_and_withdrawn_message_id_each_admit_exactly_one_turn() {
    timeout(Duration::from_secs(30),async {
        let mut case=Replay::open().await;
        let id=case.f.agent.clone();
        let queue=case.f.runs.queue();
        let d=case.f.dispatcher.clone();
        assert_eq!(case.send("first","audit:tree","steer").await.unwrap(),
            json!({"type":"send_agent_message_response","payload":{
                "requestId":"first","agentId":id,"accepted":true,"error":null}}));
        let _gate=case.gate("audit:tree").await;
        let first=case.event("turn_started").await;
        let queued=case.send("reusable","pending","queue").await.unwrap();
        assert_eq!(queued["payload"]["deliveryStatus"],"queued");
        let withdraw=|rid:&str| json!({"type":"agent.queue.withdraw.request","requestId":rid,"agentId":id,"messageId":"reusable"});
        let item=d.dispatch(withdraw("once")).await;
        assert_eq!(item["payload"]["withdrawn"],true);
        assert_eq!(item["payload"]["messageId"],"reusable");
        let empty=queue.sync(&id,&Value::Null).await.unwrap();
        assert!(queue.list(&id).await.unwrap().is_empty());
        let again=d.dispatch(withdraw("again")).await;
        assert_eq!(again["payload"]["withdrawn"],false);
        assert_eq!(again["payload"]["reason"],"not_found");
        assert_eq!(queue.sync(&id,&Value::Null).await.unwrap(),empty);
        case.cancel().await;
        assert_eq!(case.event("turn_canceled").await,first);
        case.settled(1).await;
        let accepted=case.send("reusable","replacement","steer").await.unwrap();
        assert_eq!(accepted["payload"]["accepted"],true);
        let second=case.event("turn_started").await;
        assert_ne!(first,second);
        assert_eq!(case.event("turn_completed").await,second);
        case.settled(2).await;
        let replay=case.send("reusable","replacement","steer").await.unwrap();
        assert!(replay["payload"]["guidance"].as_str().unwrap().contains("already admitted"));
        assert_eq!(case.f.logs("prompt").await.iter().map(|p|p["text"].clone()).collect::<Vec<_>>(),["audit:tree","replacement"]);
        assert_eq!(case.f.runs.admission_snapshot()["total_cancelled"],1);
        assert!(DurableQueue::new(case.f.home.path().join("agent-queues")).list(&id).await.unwrap().is_empty());
        d.shutdown().await;
    }).await.expect("withdrawal, cancellation or retry stalled");
}

#[tokio::test]
async fn concurrent_shutdown_during_queue_hold_drains_one_owner_and_preserves_the_next_message() {
    use futures_util::FutureExt;
    timeout(Duration::from_secs(30), async {
        let mut case = Replay::open().await;
        let id = case.f.agent.clone();
        let runs = case.f.runs.clone();
        let queue = runs.queue();
        assert_eq!(
            case.send("current", "audit:tree", "interrupt")
                .await
                .unwrap()["payload"]["accepted"],
            true
        );
        let _gate = case.gate("audit:tree").await;
        let turn = case.event("turn_started").await;
        assert_eq!(
            case.send("next", "later", "queue").await.unwrap()["payload"]["deliveryStatus"],
            "queued"
        );
        let locked = queue.stall_for_test(&id).await.unwrap();
        let mut first = std::pin::pin!(runs.shutdown());
        let mut second = std::pin::pin!(runs.shutdown());
        // Both owners have captured the same active ID before either can
        // persist the hold. Only one can remove and join this generation.
        assert!(first.as_mut().now_or_never().is_none());
        assert!(runs.inner.shutting_down.load(Ordering::Acquire));
        assert!(second.as_mut().now_or_never().is_none());
        assert_eq!(runs.admission_snapshot()["inflight"], 1);
        drop(locked);
        tokio::join!(first, second);
        assert_eq!(case.event("turn_canceled").await, turn);
        case.settled(1).await;
        let saved = DurableQueue::new(case.f.home.path().join("agent-queues"));
        let items = saved.list(&id).await.unwrap();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, "next");
        assert!(items[0].held && !items[0].dispatching);
        assert!(saved.claim_batch(&id, None).await.unwrap().is_empty());
        assert_eq!(case.f.logs("prompt").await.len(), 1);
        case.f.dispatcher.shutdown().await;
    })
    .await
    .expect("overlapping drains stalled");
}
