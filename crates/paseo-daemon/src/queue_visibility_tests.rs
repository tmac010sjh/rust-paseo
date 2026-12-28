use super::*;
use std::fs;
use tokio::sync::mpsc::error::TryRecvError;

fn rejected(message: &str) -> Value {
    json!({"type":"agent.queue.sync.response","payload":{"requestId":"observe","error":message}})
}

#[tokio::test]
async fn invisible_queue_sync_does_not_allocate_a_cache_entry() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::with_ownership(out, false, true);
    let baseline = ctx.stopping.receiver_count();
    let queue = d.provider_runs().queue();
    let missing = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        d.dispatch_session(observe(&missing), &ctx).await,
        Some(rejected("Agent not found"))
    );
    assert_eq!(ctx.stopping.receiver_count(), baseline);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    assert!(
        queue.cells.read(&missing, |cell| cell.is_none()).await,
        "missing agent retained a queue cell"
    );
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn invisible_agents_report_the_same_queue_error_with_or_without_a_connection() {
    let (_home, d, visible) = dispatcher_agent().await;
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::with_ownership(out, false, true);
    let baseline = ctx.stopping.receiver_count();
    let queue = d.provider_runs().queue();
    fs::create_dir_all(&queue.root).unwrap();
    for (kind, message) in [
        ("missing", "Agent not found"),
        ("archived", "Agent is archived or internal"),
        ("internal", "Agent is archived or internal"),
    ] {
        let id = uuid::Uuid::new_v4().to_string();
        if kind != "missing" {
            let mut record = (*d.storage().agents.get(&visible).unwrap()).clone();
            record.id = id.clone();
            if kind == "archived" {
                record.archived_at = Some(record.created_at.clone());
            } else {
                record.extra.insert("internal".into(), json!(true));
            }
            d.storage().agents.upsert(record).await.unwrap();
        }
        let path = queue.path(&id);
        fs::write(&path, b"{").unwrap();
        let expected = rejected(message);
        assert_eq!(d.dispatch(observe(&id)).await, expected);
        assert_eq!(
            d.dispatch_session(observe(&id), &ctx).await,
            Some(expected),
            "{kind}"
        );
        assert!(queue.cells.read(&id, |cell| cell.is_none()).await);
        assert_eq!(fs::read(path).unwrap(), b"{");
    }
    let path = queue.path(&visible);
    fs::write(&path, b"{").unwrap();
    assert_eq!(
        d.dispatch_session(observe(&visible), &ctx).await,
        Some(rejected("Invalid queue data"))
    );
    assert_eq!(ctx.stopping.receiver_count(), baseline);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    assert!(!*ctx.stopping.borrow());
    fs::remove_file(path).unwrap();
    let sub = subscribe(&d, &ctx, &mut rx, &visible).await;
    queue.enqueue(&visible, turn("retry")).await.unwrap();
    let update = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(update["subscriptionId"], sub);
    assert_eq!(update["event"]["upserts"][0]["value"]["id"], "retry");
    ctx.shutdown();
    drained(&ctx, baseline).await;
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    d.shutdown().await;
}

#[tokio::test]
async fn legacy_replacement_at_capacity_keeps_one_owner_per_agent() {
    let (_home, d, id) = dispatcher_agent().await;
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(out, false);
    let baseline = ctx.stopping.receiver_count();
    let first = subscribe(&d, &ctx, &mut rx, &id).await;
    let mut record = (*d.storage().agents.get(&id).unwrap()).clone();
    for i in 1..=32 {
        record.id = uuid::Uuid::new_v4().to_string();
        d.storage().agents.upsert(record.clone()).await.unwrap();
        if i < 32 {
            subscribe(&d, &ctx, &mut rx, &record.id).await;
        }
    }
    let extra = &record.id;
    assert_eq!(
        d.dispatch_session(observe(extra), &ctx).await,
        Some(rejected("Too many queue subscriptions"))
    );
    assert_eq!(ctx.stopping.receiver_count(), baseline + 32);
    let new = subscribe(&d, &ctx, &mut rx, &id).await;
    assert_ne!(first, new);
    drained(&ctx, baseline + 32).await;
    let queue = d.provider_runs().queue();
    queue.enqueue(&id, turn("first")).await.unwrap();
    let update = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(update["subscriptionId"], new);
    assert_eq!(update["event"]["upserts"][0]["value"]["id"], "first");
    assert_eq!(d.dispatch_session(release(&new), &ctx).await, None);
    assert_eq!(
        frame(&mut rx, "subscription.release.response").await,
        json!({"requestId":"release","subscriptionId":new})
    );
    drained(&ctx, baseline + 31).await;
    let replacement = subscribe(&d, &ctx, &mut rx, extra).await;
    assert_ne!(replacement, new);
    assert!(!*ctx.stopping.borrow());
    ctx.shutdown();
    drained(&ctx, baseline).await;
    assert_eq!(
        d.dispatch_session(observe(&id), &ctx).await,
        Some(rejected("Session is closing"))
    );
    queue.enqueue(&id, turn("after")).await.unwrap();
    assert_eq!(ctx.stopping.receiver_count(), baseline);
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    d.shutdown().await;
}
