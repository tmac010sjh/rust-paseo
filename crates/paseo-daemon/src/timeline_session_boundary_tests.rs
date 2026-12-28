use super::*;
use tokio::sync::mpsc::error::TryRecvError;

#[tokio::test]
async fn closed_writer_replaces_the_subscription_then_new_epoch_resumes_after_a_single_ack() {
    let (_home, timeline) = fixture().await;
    let row = timeline.publish(AGENT, event()).await.unwrap();
    let epoch = row["payload"]["epoch"].clone();
    assert!(epoch.is_string());
    let mut subscribe = subscribe(json!([AGENT, AGENT]));
    subscribe["cursors"] = json!({(AGENT):{"epoch":epoch,"seq":1}});
    let (out, mut rx) = SessionOutput::channel(4);
    let old = SessionContext::with_ownership(out, false, true);
    let mut stop = old.stopping.subscribe();
    old.subscribe(&timeline, &subscribe).await.unwrap();
    let ack = json(rx.try_recv().unwrap());
    let id = &ack["payload"]["subscriptionId"];
    assert_eq!(ack["payload"]["agentIds"], json!([AGENT]));
    assert_eq!(ack["payload"]["timelines"][AGENT], "current");
    assert_eq!(old.stopping.receiver_count(), 2);
    timeout(Duration::from_secs(5), timeline.retire(AGENT))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), stop.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stop.borrow());
    assert_eq!(
        json(rx.try_recv().unwrap()),
        json!({"type":"agent.timeline.replacement","payload":{"agentId":AGENT,"epoch":epoch,"subscriptionId":id}})
    );
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    old.shutdown();
    assert!(old.tasks.lock().unwrap().is_empty());
    assert_eq!(old.stopping.receiver_count(), 1);

    let (out, mut rx) = SessionOutput::channel(4);
    let next = SessionContext::with_ownership(out, false, true);
    next.subscribe(&timeline, &subscribe).await.unwrap();
    let ack = json(rx.try_recv().unwrap());
    let new_id = &ack["payload"]["subscriptionId"];
    assert_ne!(new_id, id);
    assert_eq!(ack["payload"]["timelines"][AGENT], "behind");
    let committed = timeline.publish(AGENT, event()).await.unwrap();
    let live = json(
        timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(live["payload"]["subscriptionId"], *new_id);
    assert_eq!(live["payload"]["seq"], 2);
    assert_eq!(live["payload"]["epoch"], committed["payload"]["epoch"]);
    assert_ne!(live["payload"]["epoch"], epoch);
    assert_eq!(live["payload"]["event"], event());
    assert!(!*next.stopping.borrow());
    next.shutdown();
    assert!(next.tasks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn invalid_lists_quota_and_full_ack_leave_no_unacknowledged_timeline_tasks() {
    let (_home, timeline) = fixture().await;
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::with_ownership(out, false, true);
    for (ids, reason) in [
        (Value::Null, "Invalid Agent IDs"),
        (json!([AGENT, 3]), "Invalid Agent ID"),
        (json!(vec![AGENT; 129]), "Too many timeline subscriptions"),
    ] {
        let err = ctx.subscribe(&timeline, &subscribe(ids)).await.unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INVALID_REQUEST", reason)
        );
        assert!(ctx.tasks.lock().unwrap().is_empty());
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    }
    let request = subscribe(json!([AGENT]));
    let mut ids = std::collections::BTreeSet::new();
    for _ in 0..32 {
        ctx.subscribe(&timeline, &request).await.unwrap();
        let ack = json(rx.try_recv().unwrap());
        assert!(
            ids.insert(
                ack["payload"]["subscriptionId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            )
        );
    }
    let err = ctx.subscribe(&timeline, &request).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Too many timeline subscriptions")
    );
    assert!(!*ctx.stopping.borrow());
    let release = json!({"requestId":"release","subscriptionId":ids.first().unwrap()});
    assert!(ctx.release(&release).unwrap());
    let err = ctx.subscribe(&timeline, &request).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Session output queue is full")
    );
    assert!(*ctx.stopping.borrow());
    assert_eq!(
        json(rx.try_recv().unwrap()),
        json!({"type":"subscription.release.response","payload":release})
    );
    assert_eq!(ctx.tasks.lock().unwrap().len(), 31);
    ctx.shutdown();
    timeout(Duration::from_secs(5), async {
        while ctx.stopping.receiver_count() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(ctx.tasks.lock().unwrap().is_empty());
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
}
