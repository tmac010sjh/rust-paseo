use super::*;
use futures_util::FutureExt;

#[tokio::test]
async fn reconnect_waits_for_a_retiring_or_reactivated_writer_before_resubscribing() {
    for reactivate in [false, true] {
        let (_home, timeline) = fixture().await;
        let row = timeline.publish(AGENT, event("first")).await.unwrap();
        let cursor = json!({"epoch":row["payload"]["epoch"],"seq":1});
        let mut old = timeline.subscribe(AGENT, Some(&cursor)).await.unwrap();
        assert!(old.current);
        // Hold the accepted writer until the next subscription has tried to
        // enter. Both manual retirement and reactivation must fence the old epoch.
        let held = timeline.cell(AGENT).await.unwrap();
        let retire = timeline.retire(AGENT);
        tokio::pin!(retire);
        if reactivate {
            for archived in [true, false] {
                timeline
                    .storage
                    .agents
                    .update(AGENT, move |record| {
                        record.archived_at = archived.then(now);
                        Ok(())
                    })
                    .await
                    .unwrap()
                    .unwrap();
            }
        } else {
            assert!(retire.as_mut().now_or_never().is_none());
        }
        let next = timeline.subscribe(AGENT, Some(&cursor));
        tokio::pin!(next);
        assert!(next.as_mut().now_or_never().is_none());
        drop(held);
        if !reactivate {
            timeout(Duration::from_secs(5), retire).await.unwrap();
        }
        let mut next = timeout(Duration::from_secs(5), next)
            .await
            .unwrap()
            .unwrap();
        assert!(!next.current);
        assert_ne!(next.epoch, old.epoch);
        assert!(matches!(
            old.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
        let wire = timeline.publish(AGENT, event("after")).await.unwrap();
        assert_eq!(wire["payload"]["seq"], 2);
        assert_eq!(wire["payload"]["epoch"], next.epoch);
        assert_eq!(*next.receiver.try_recv().unwrap().legacy(), wire);
        timeline.retire(AGENT).await;
        assert!(matches!(
            next.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
        assert_eq!(
            timeline
                .storage
                .timelines
                .snapshot(AGENT)
                .await
                .unwrap()
                .head,
            2
        );
    }
}

#[tokio::test]
async fn full_mailbox_rejects_a_publish_before_receipt_and_allows_one_retry() {
    let (_home, timeline) = fixture().await;
    let mut live = timeline.subscribe(AGENT, None).await.unwrap();
    let sender = timeline.cell(AGENT).await.unwrap();
    let mut last = None;
    for _ in 0..COMMANDS {
        let (tx, rx) = oneshot::channel();
        sender.try_send(Command::Snapshot(tx)).unwrap();
        last = Some(rx);
    }
    let err = timeline.publish(AGENT, event("retry")).await.unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Agent event queue is full or closed")
    );
    let snapshot = last.unwrap().await.unwrap().unwrap();
    assert_eq!((snapshot.head, snapshot.committed_batches), (0, 0));
    assert!(matches!(
        live.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    let ack = timeline.publish(AGENT, event("retry")).await.unwrap();
    assert_eq!(ack["payload"]["seq"], 1);
    assert_eq!(*live.receiver.try_recv().unwrap().legacy(), ack);
    drop(sender);
    timeline.retire(AGENT).await;
    assert!(matches!(
        live.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
}
