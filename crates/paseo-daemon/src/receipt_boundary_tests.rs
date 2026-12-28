use super::queue_recovery_tests::dispatcher_agent;
use super::*;
use crate::dispatch::SessionDispatcher;
use tokio::sync::broadcast::error::TryRecvError;

fn sync(id: &str) -> Value {
    json!({"type":"agent.queue.sync.request","requestId":"sync","args":{"agentId":id}})
}

#[tokio::test]
async fn restart_reconciles_only_claimed_items_and_never_replays_an_admitted_prompt() {
    let (home, d, id) = dispatcher_agent().await;
    let queue = d.provider_runs().queue();
    for key in ["admitted", "unconfirmed", "untouched"] {
        queue.enqueue(&id, turn(key)).await.unwrap();
    }
    assert_eq!(
        queue
            .claim_batch(&id, Some("unconfirmed"))
            .await
            .unwrap()
            .len(),
        2
    );
    let timeline = d.timeline_for_test();
    let user = json!({"type":"timeline","provider":"pi","turnId":"turn","item":{"type":"user_message","text":"admitted","clientMessageId":"admitted"}});
    let token = timeline
        .begin_run(&id, user, "fp-admitted".into())
        .await
        .unwrap();
    timeline
        .finish_run(
            &id,
            token,
            json!({"type":"turn_completed","provider":"pi","turnId":"turn"}),
        )
        .await
        .unwrap();
    drop(timeline);
    drop(queue);
    d.shutdown().await;
    drop(d);

    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let queue = d.provider_runs().queue();
    let before = d.manager().get(&id).await.unwrap();
    let snapshot = queue.sync(&id, &Value::Null).await.unwrap();
    let mut changes = queue.subscribe(&id).await.unwrap();
    let after = d.dispatch(sync(&id)).await;
    assert_eq!(after["type"], "agent.queue.sync.response");
    assert_eq!(after["payload"]["requestId"], "sync");
    assert_eq!(after["payload"]["error"], Value::Null);
    let head = snapshot["sync"]["headSeq"].as_u64().unwrap();
    let epoch = &snapshot["sync"]["epoch"];
    let removed = changes.try_recv().unwrap();
    assert_eq!(
        removed,
        json!({"epoch":epoch,"prevSeq":head,"seq":head+1,"event":{"upserts":[],"removals":[{"id":"admitted","seq":head+1}]}})
    );
    let mut retry = turn("unconfirmed");
    retry.held = true;
    retry.seq = 2;
    assert_eq!(
        changes.try_recv().unwrap(),
        json!({"epoch":epoch,"prevSeq":head+1,"seq":head+2,"event":{"upserts":[{"seq":head+2,"value":retry.payload()}],"removals":[]}})
    );
    assert_eq!(after["payload"]["sync"]["headSeq"], head + 2);
    assert_eq!(d.dispatch(sync(&id)).await, after);
    assert_eq!(changes.try_recv(), Err(TryRecvError::Empty));
    let disk = DurableQueue::new(home.path().join("agent-queues"))
        .list(&id)
        .await
        .unwrap();
    let mut untouched = turn("untouched");
    untouched.seq = 3;
    assert_eq!(
        disk.iter().map(QueuedTurn::payload).collect::<Vec<_>>(),
        [retry.payload(), untouched.payload()]
    );
    let rows = d.storage().timelines.tail(&id, 10).await.unwrap().rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].entry.item["clientMessageId"], "admitted");
    assert_eq!(d.manager().get(&id).await.unwrap(), before);
    d.shutdown().await;
}

#[tokio::test]
async fn rejected_promotion_pauses_the_inbox_and_releases_the_claim_for_withdrawal() {
    let (home, d, id) = dispatcher_agent().await;
    let queue = d.provider_runs().queue();
    let before = d.manager().get(&id).await.unwrap();
    let mut target = turn("first");
    target.session_mode = Some("plan".into());
    queue.enqueue(&id, target).await.unwrap();
    queue.enqueue(&id, turn("later")).await.unwrap();
    let promote = json!({"type":"agent.queue.promote.request","agentId":id,"messageId":"first","requestId":"promote","activeTurnBehavior":"interrupt"});
    assert_eq!(
        d.dispatch(promote).await,
        json!({"type":"agent.queue.promote.response","payload":{"requestId":"promote","agentId":id,"messageId":"first","promoted":false,"reason":null,"error":"Queued session modes are not integrated yet"}})
    );
    assert!(queue.claim_batch(&id, None).await.unwrap().is_empty());
    let disk = DurableQueue::new(home.path().join("agent-queues"))
        .list(&id)
        .await
        .unwrap();
    assert_eq!(disk.len(), 2);
    assert!(disk.iter().all(|i| i.held && !i.dispatching && !i.urgent));
    let withdraw = json!({"type":"agent.queue.withdraw.request","agentId":id,"messageId":"first","requestId":"withdraw"});
    assert_eq!(
        d.dispatch(withdraw).await,
        json!({"type":"agent.queue.withdraw.response","payload":{"requestId":"withdraw","agentId":id,"messageId":"first","withdrawn":true,"item":disk[0].payload(),"reason":null,"error":null}})
    );
    let left = queue.list(&id).await.unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].id, "later");
    assert!(left[0].held);
    assert!(
        d.storage()
            .timelines
            .tail(&id, 1)
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(d.manager().get(&id).await.unwrap(), before);
    d.shutdown().await;
}
