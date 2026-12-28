use super::queue_recovery_tests::dispatcher_agent;
use super::*;
use crate::dispatch::SessionDispatcher;
use crate::{
    session_context::SessionContext,
    transport::{SessionFrame, SessionOutput, SessionOutputReceiver},
};
use std::time::Duration;
use tokio::time::timeout;

fn observe(id: &str) -> Value {
    json!({"type":"agent.queue.sync.request","requestId":"observe","args":{"agentId":id},"subscribe":{}})
}
fn release(sub: &Value) -> Value {
    json!({"type":"subscription.release.request","requestId":"release","subscriptionId":sub})
}
async fn frame(rx: &mut SessionOutputReceiver, kind: &str) -> Value {
    let Some(SessionFrame::Json(msg)) = timeout(Duration::from_secs(5), rx.recv()).await.unwrap()
    else {
        panic!("expected JSON response")
    };
    assert_eq!(msg["type"], kind);
    msg["payload"].clone()
}
async fn subscribe(
    d: &Arc<SessionDispatcher>,
    ctx: &Arc<SessionContext>,
    rx: &mut SessionOutputReceiver,
    id: &str,
) -> Value {
    assert_eq!(d.dispatch_session(observe(id), ctx).await, None);
    let payload = frame(rx, "agent.queue.sync.response").await;
    assert_eq!(payload["requestId"], "observe");
    assert_eq!(payload["sync"]["mode"], "snapshot");
    assert!(
        payload["subscriptionId"]
            .as_str()
            .unwrap()
            .starts_with("queue_")
    );
    payload["subscriptionId"].clone()
}
async fn drained(ctx: &SessionContext, baseline: usize) {
    timeout(Duration::from_secs(5), async {
        while ctx.stopping.receiver_count() != baseline {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("queue observation retained its stop receiver");
}

#[tokio::test]
async fn release_fences_updates_and_reconnect_resumes_at_the_last_acknowledged_cursor() {
    let (_home, d, id) = dispatcher_agent().await;
    let queue = d.provider_runs().queue();
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    let baseline = ctx.stopping.receiver_count();
    let a = subscribe(&d, &ctx, &mut rx, &id).await;
    let b = subscribe(&d, &ctx, &mut rx, &id).await;
    assert_ne!(a, b);
    assert_eq!(ctx.stopping.receiver_count(), baseline + 2);
    let (other, _) = SessionOutput::channel(1);
    let other = SessionContext::with_ownership(other, false, true);
    assert!(
        !other
            .queues
            .release(&other.outbound, &other.stopping, &release(&a))
            .unwrap()
    );
    assert_eq!(d.dispatch_session(release(&a), &ctx).await, None);
    assert_eq!(
        frame(&mut rx, "subscription.release.response").await,
        json!({"requestId":"release","subscriptionId":a})
    );
    drained(&ctx, baseline + 1).await;
    queue.enqueue(&id, turn("first")).await.unwrap();
    let update = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(update["subscriptionId"], b);
    assert_eq!(update["prevSeq"], 1);
    assert_eq!(update["seq"], 2);
    assert_eq!(update["event"]["upserts"][0]["value"]["id"], "first");
    ctx.shutdown();
    drained(&ctx, baseline).await;
    assert_eq!(
        d.dispatch_session(observe(&id), &ctx).await,
        Some(
            json!({"type":"agent.queue.sync.response","payload":{"requestId":"observe","error":"Session is closing"}})
        )
    );
    queue.withdraw(&id, "first").await.unwrap();
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));

    let (out, mut rx) = SessionOutput::channel(8);
    let next = SessionContext::with_ownership(out, false, true);
    let mut request = observe(&id);
    request["sync"] = json!({"epoch":update["epoch"],"afterSeq":update["seq"]});
    assert_eq!(d.dispatch_session(request, &next).await, None);
    let resumed = frame(&mut rx, "agent.queue.sync.response").await;
    assert_eq!(
        resumed["sync"],
        json!({"epoch":update["epoch"],"headSeq":3,"mode":"changes"})
    );
    assert_eq!(
        resumed["delta"],
        json!({"upserts":[],"removals":[{"id":"first","seq":3}]})
    );
    assert_ne!(resumed["subscriptionId"], b);
    queue.enqueue(&id, turn("second")).await.unwrap();
    let live = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(live["subscriptionId"], resumed["subscriptionId"]);
    assert_eq!(live["prevSeq"], resumed["sync"]["headSeq"]);
    assert_eq!(live["seq"], 4);
    assert_eq!(live["event"]["upserts"][0]["value"]["id"], "second");
    next.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn legacy_replacement_and_owned_capacity_reject_only_the_excess_observer() {
    let (_home, d, id) = dispatcher_agent().await;
    for owned in [false, true] {
        let (out, mut rx) = SessionOutput::channel(4);
        let ctx = SessionContext::with_ownership(out, false, owned);
        let baseline = ctx.stopping.receiver_count();
        let a = subscribe(&d, &ctx, &mut rx, &id).await;
        if owned {
            for _ in 1..32 {
                subscribe(&d, &ctx, &mut rx, &id).await;
            }
            assert_eq!(
                d.dispatch_session(observe(&id), &ctx).await,
                Some(
                    json!({"type":"agent.queue.sync.response","payload":{"requestId":"observe","error":"Too many queue subscriptions"}})
                )
            );
            assert_eq!(ctx.stopping.receiver_count(), baseline + 32);
            assert_eq!(d.dispatch_session(release(&a), &ctx).await, None);
            assert_eq!(
                frame(&mut rx, "subscription.release.response").await["subscriptionId"],
                a
            );
            drained(&ctx, baseline + 31).await;
            assert_ne!(subscribe(&d, &ctx, &mut rx, &id).await, a);
        } else {
            let b = subscribe(&d, &ctx, &mut rx, &id).await;
            assert_ne!(a, b);
            assert!(
                !ctx.queues
                    .release(&ctx.outbound, &ctx.stopping, &release(&a))
                    .unwrap()
            );
            drained(&ctx, baseline + 1).await;
            d.provider_runs()
                .queue()
                .enqueue(&id, turn("legacy"))
                .await
                .unwrap();
            assert_eq!(
                frame(&mut rx, "agent.queue.update").await["subscriptionId"],
                b
            );
        }
        let mut once = observe(&id);
        once.as_object_mut().unwrap().remove("subscribe");
        assert_eq!(d.dispatch_session(once, &ctx).await, None);
        assert!(
            frame(&mut rx, "agent.queue.sync.response")
                .await
                .get("subscriptionId")
                .is_none()
        );
        assert!(!*ctx.stopping.borrow());
        ctx.shutdown();
        drained(&ctx, baseline).await;
    }
    d.shutdown().await;
}

#[tokio::test]
async fn full_output_on_snapshot_update_or_release_signals_shutdown_and_reaps_the_observer() {
    let (_home, d, id) = dispatcher_agent().await;
    for stage in ["snapshot", "update", "release"] {
        let (out, mut rx) = SessionOutput::channel(1);
        let ctx = SessionContext::with_ownership(out, false, true);
        let mut stop = ctx.stopping.subscribe();
        let baseline = ctx.stopping.receiver_count();
        let sub = subscribe(&d, &ctx, &mut rx, &id).await;
        ctx.outbound
            .try_send(json!({"type":"occupied","payload":stage}))
            .unwrap();
        match stage {
            "snapshot" => assert_eq!(
                d.dispatch_session(observe(&id), &ctx).await,
                Some(
                    json!({"type":"agent.queue.sync.response","payload":{"requestId":"observe","error":"Session output queue is full"}})
                )
            ),
            "update" => d
                .provider_runs()
                .queue()
                .enqueue(&id, turn("pending"))
                .await
                .unwrap(),
            _ => assert_eq!(
                d.dispatch_session(release(&sub), &ctx).await,
                Some(
                    json!({"type":"rpc_error","payload":{"requestId":"release","requestType":"subscription.release.request","code":"CONFLICT","error":"Session output queue is full"}})
                )
            ),
        }
        timeout(Duration::from_secs(5), stop.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*stop.borrow());
        drained(&ctx, baseline).await;
        assert_eq!(frame(&mut rx, "occupied").await, stage);
        ctx.shutdown();
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
    }
    d.shutdown().await;
}

#[test]
fn lagged_connection_stops_without_sending_a_partial_delta_and_reconnects_at_the_saved_head() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let reader = runtime();
    let writer = runtime();
    let (home, d, id) = reader.block_on(dispatcher_agent());
    let queue = d.provider_runs().queue();
    let (out, mut rx) = SessionOutput::channel(128);
    let ctx = SessionContext::with_ownership(out, false, true);
    let mut stop = ctx.stopping.subscribe();
    let baseline = ctx.stopping.receiver_count();
    let snapshot = reader.block_on(async {
        assert_eq!(d.dispatch_session(observe(&id), &ctx).await, None);
        frame(&mut rx, "agent.queue.sync.response").await
    });
    assert_eq!(snapshot["sync"]["headSeq"], 1);
    let cursor = json!({"epoch":snapshot["sync"]["epoch"],"afterSeq":1});
    // The observer runs only on the parked reader runtime. A separate writer
    // commits 65 changes to the 64-slot ring, without starving the disk worker.
    let current = writer.block_on(async {
        let mut witness = queue.subscribe(&id).await.unwrap();
        for index in 0..32 {
            let key = format!("m-{index}");
            queue.enqueue(&id, turn(&key)).await.unwrap();
            assert_eq!(queue.withdraw(&id, &key).await.unwrap()["withdrawn"], true);
        }
        queue.enqueue(&id, turn("last")).await.unwrap();
        assert!(matches!(
            witness.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(1))
        ));
        let disk = DurableQueue::new(home.path().join("agent-queues"))
            .list(&id)
            .await
            .unwrap();
        assert_eq!(disk.len(), 1);
        assert_eq!(disk[0].seq, 33);
        disk[0].payload()
    });
    reader.block_on(async {
        timeout(Duration::from_secs(5), stop.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*stop.borrow());
        drained(&ctx, baseline).await;
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        ctx.shutdown();
        let (out, mut next_rx) = SessionOutput::channel(2);
        let next = SessionContext::with_ownership(out, false, true);
        let baseline = next.stopping.receiver_count();
        let mut reconnect = observe(&id);
        reconnect["sync"] = cursor.clone();
        assert_eq!(d.dispatch_session(reconnect, &next).await, None);
        let response = frame(&mut next_rx, "agent.queue.sync.response").await;
        assert_eq!(
            response["sync"],
            json!({"mode":"changes","epoch":cursor["epoch"],"headSeq":66})
        );
        assert_eq!(
            response["delta"]["upserts"],
            json!([{"seq":66,"value":current}])
        );
        let removals: Vec<_> = (0..32)
            .map(|i| json!({"id":format!("m-{i}"),"seq":3+2*i}))
            .collect();
        assert_eq!(response["delta"]["removals"], json!(removals));
        assert_eq!(
            queue.withdraw(&id, "last").await.unwrap()["withdrawn"],
            true
        );
        let change = frame(&mut next_rx, "agent.queue.update").await;
        assert_eq!(change["subscriptionId"], response["subscriptionId"]);
        assert_ne!(change["subscriptionId"], snapshot["subscriptionId"]);
        assert_eq!(change["prevSeq"], 66);
        assert_eq!(change["seq"], 67);
        assert_eq!(
            change["event"],
            json!({"upserts":[],"removals":[{"id":"last","seq":67}]})
        );
        next.shutdown();
        drained(&next, baseline).await;
        d.shutdown().await;
    });
}

#[tokio::test]
async fn reconciliation_during_subscribe_is_in_the_snapshot_and_never_echoed_as_an_update() {
    let (_home, d, id) = dispatcher_agent().await;
    let queue = d.provider_runs().queue();
    queue.enqueue(&id, turn("interrupted")).await.unwrap();
    assert_eq!(queue.claim_batch(&id, None).await.unwrap().len(), 1);
    let before = queue.sync(&id, &Value::Null).await.unwrap();
    assert_eq!(
        before["snapshot"]["items"][0]["value"]["state"],
        "dispatching"
    );
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, true);
    let baseline = ctx.stopping.receiver_count();
    assert_eq!(d.dispatch_session(observe(&id), &ctx).await, None);
    let after = frame(&mut rx, "agent.queue.sync.response").await;
    assert_eq!(
        after["sync"]["headSeq"],
        before["sync"]["headSeq"].as_u64().unwrap() + 2
    );
    assert_eq!(after["snapshot"]["items"][0]["value"]["state"], "queued");
    assert_eq!(after["snapshot"]["meta"]["held"], true);
    let withdrawn = queue.withdraw(&id, "interrupted").await.unwrap();
    assert_eq!(withdrawn["item"], after["snapshot"]["items"][0]["value"]);
    let live = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(live["prevSeq"], after["sync"]["headSeq"]);
    assert_eq!(live["subscriptionId"], after["subscriptionId"]);
    assert_eq!(
        live["event"]["removals"],
        json!([{"id":"interrupted","seq":live["seq"]}])
    );
    assert_eq!(live["event"]["upserts"], json!([]));
    ctx.shutdown();
    drained(&ctx, baseline).await;
    d.shutdown().await;
}

#[path = "queue_visibility_tests.rs"]
mod queue_visibility_tests;

#[tokio::test]
async fn full_legacy_queue_replaces_an_existing_subscription_but_cannot_add_a_new_agent() {
    let (home, dispatcher, first) = dispatcher_agent().await;
    let queue = dispatcher.provider_runs().queue();
    let source = dispatcher.storage().agents.get(&first).unwrap();
    let mut agents = vec![first.clone()];
    for _ in 0..32 {
        let id = uuid::Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(json!({
                "type":"agent.create.request","requestId":&id,"agentId":&id,
                "config":{"provider":&source.provider,"cwd":&source.cwd}
            }))
            .await;
        assert_eq!(created["type"], "agent.create.response");
        assert_eq!(created["payload"]["requestId"], id);
        assert_eq!(created["payload"]["agent"]["id"], id);
        agents.push(id);
    }

    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, false);
    let baseline = ctx.stopping.receiver_count();
    let old = subscribe(&dispatcher, &ctx, &mut rx, &first).await;
    for id in &agents[1..32] {
        subscribe(&dispatcher, &ctx, &mut rx, id).await;
    }
    let overflow = &agents[32];
    let mut request = observe(overflow);
    request["requestId"] = json!("overflow");
    assert_eq!(
        dispatcher.dispatch_session(request.clone(), &ctx).await,
        Some(json!({"type":"agent.queue.sync.response","payload":{
            "requestId":"overflow","error":"Too many queue subscriptions"
        }}))
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(ctx.stopping.receiver_count(), baseline + 32);
    assert!(!*ctx.stopping.borrow());

    request.as_object_mut().unwrap().remove("subscribe");
    request["requestId"] = json!("one-shot");
    assert_eq!(dispatcher.dispatch_session(request, &ctx).await, None);
    let once = frame(&mut rx, "agent.queue.sync.response").await;
    assert_eq!(once["requestId"], "one-shot");
    assert!(once.get("subscriptionId").is_none());
    assert_eq!(once["sync"]["headSeq"], 1);
    assert_eq!(once["snapshot"]["items"], json!([]));

    queue
        .enqueue(&first, turn("before-replacement"))
        .await
        .unwrap();
    let event = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(event["subscriptionId"], old);
    assert_eq!(event["seq"], 2);
    let mut resume = observe(&first);
    resume["sync"] = json!({"epoch":event["epoch"],"afterSeq":event["seq"]});
    assert_eq!(dispatcher.dispatch_session(resume, &ctx).await, None);
    let response = frame(&mut rx, "agent.queue.sync.response").await;
    assert_eq!(
        response["sync"],
        json!({"epoch":event["epoch"],"headSeq":2,"mode":"changes"})
    );
    assert_eq!(response["delta"], json!({"upserts":[],"removals":[]}));
    let active = &response["subscriptionId"];
    assert_ne!(active, &old);
    drained(&ctx, baseline + 32).await;
    assert!(
        !ctx.queues
            .release(&ctx.outbound, &ctx.stopping, &release(&old))
            .unwrap()
    );

    queue
        .enqueue(&first, turn("after-replacement"))
        .await
        .unwrap();
    let update = frame(&mut rx, "agent.queue.update").await;
    assert_eq!(update["subscriptionId"], *active);
    assert_eq!(update["prevSeq"], 2);
    assert_eq!(update["seq"], 3);
    assert_eq!(
        update["event"]["upserts"][0]["value"]["id"],
        "after-replacement"
    );
    assert_eq!(
        dispatcher.dispatch_session(release(active), &ctx).await,
        None
    );
    assert_eq!(
        frame(&mut rx, "subscription.release.response").await,
        json!({
            "requestId":"release","subscriptionId":active
        })
    );
    drained(&ctx, baseline + 31).await;
    subscribe(&dispatcher, &ctx, &mut rx, overflow).await;
    assert_eq!(
        queue.withdraw(&first, "after-replacement").await.unwrap()["withdrawn"],
        true
    );
    assert!(rx.try_recv().is_err());

    ctx.shutdown();
    drained(&ctx, baseline).await;
    dispatcher.shutdown().await;
    let disk = DurableQueue::new(home.path().join("agent-queues"));
    let reopened = disk
        .sync(&first, &json!({"epoch":update["epoch"],"afterSeq":3}))
        .await
        .unwrap();
    assert_eq!(reopened["sync"]["reason"], "epoch_changed");
    assert_eq!(reopened["snapshot"]["items"].as_array().unwrap().len(), 1);
    assert_eq!(
        reopened["snapshot"]["items"][0]["value"]["id"],
        "before-replacement"
    );
}
