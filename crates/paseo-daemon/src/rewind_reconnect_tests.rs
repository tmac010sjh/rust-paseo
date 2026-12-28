//! Saturate the legacy connection only. The writer and modern peer must continue.
use super::*;
use crate::{
    session_context::SessionContext,
    transport::{SessionFrame, SessionOutput, SessionOutputReceiver},
};
use tokio::{sync::mpsc::error::TryRecvError, time::timeout};

async fn recv(rx: &mut SessionOutputReceiver) -> Value {
    match rx.recv().await.expect("lost connection") {
        SessionFrame::Json(v) => v,
        SessionFrame::Stream(v) => {
            serde_json::from_str::<Value>(&v.render(usize::MAX).unwrap()).unwrap()["message"].take()
        }
        SessionFrame::Binary(_) => panic!("unexpected binary frame"),
    }
}

async fn subscribe(
    timeline: &DurableTimeline,
    modern: bool,
    cursor: Value,
    freshness: &str,
) -> (Arc<SessionContext>, SessionOutputReceiver, Value) {
    let (out, mut rx) = SessionOutput::channel(1);
    let context = SessionContext::with_ownership(out, false, true);
    context.timeline_rewind_operations.set(modern).unwrap();
    context
        .subscribe(
            timeline,
            &json!({"agentIds":[AGENT],"requestId":"watch","cursors":{(AGENT):cursor}}),
        )
        .await
        .unwrap();
    let ack = recv(&mut rx).await;
    assert_eq!(ack["type"], "agent.timeline.set_subscription.response");
    assert_eq!(ack["payload"]["requestId"], "watch");
    assert_eq!(ack["payload"]["timelines"][AGENT], freshness);
    let id = ack["payload"]["subscriptionId"].clone();
    assert!(id.as_str().unwrap().starts_with("sub_"));
    (context, rx, id)
}

#[tokio::test]
async fn missed_legacy_replacement_stops_only_that_reader_and_cannot_resume_as_current() {
    timeout(Duration::from_secs(15), exercise())
        .await
        .expect("reader or rewind failed to drain");
}

async fn exercise() {
    let (_home, timeline) = fixture().await;
    let first = timeline.publish(AGENT, user("discard")).await.unwrap();
    let epoch = &first["payload"]["epoch"];
    assert!(epoch.is_string());
    let start = json!({"epoch":epoch,"seq":1});
    let (current, mut healthy, current_id) =
        subscribe(&timeline, true, start.clone(), "current").await;
    let (old, mut blocked, old_id) = subscribe(&timeline, false, start, "current").await;
    let mut stopped = old.stopping.subscribe();
    old.outbound.try_send(json!({"type":"occupied"})).unwrap();
    assert_eq!(
        rewind(&timeline, "r1", "discard").await,
        json!({"seq":2,"retireFromSeq":1})
    );
    assert_eq!(
        recv(&mut healthy).await,
        json!({"type":"agent.timeline.rewind","payload":{"agentId":AGENT,"subscriptionId":current_id,"epoch":epoch,"seq":2,"retireFromSeq":1}})
    );
    stopped.wait_for(|v| *v).await.unwrap();
    assert_eq!(recv(&mut blocked).await, json!({"type":"occupied"}));
    old.shutdown();
    while old.stopping.receiver_count() != 1 {
        tokio::task::yield_now().await;
    }
    assert!(!*current.stopping.borrow());
    // Give the canonical page a row on either side of the retirement fact.
    let mut kept = timeline.publish(AGENT, user("kept")).await.unwrap();
    assert_eq!(kept["payload"]["seq"], 3);
    kept["payload"]["subscriptionId"] = current_id.clone();
    assert_eq!(recv(&mut healthy).await, kept);
    // Same sequence but the wrong retirement count still requires a refresh.
    let (stale, stale_rx, _) =
        subscribe(&timeline, false, json!({"epoch":epoch,"seq":3}), "behind").await;
    let mut page = timeline
        .fetch(
            &json!({"agentId":AGENT,"projection":"canonical","limit":20}),
            json!({"provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(
        page["payload"]["retirements"],
        json!([{"seq":2,"retireFromSeq":1}])
    );
    stale.filter_timeline_page(&mut page);
    let p = &page["payload"];
    let legacy_epoch = format!("{}.r1", epoch.as_str().unwrap());
    assert_eq!(p["epoch"], legacy_epoch);
    assert_eq!(p["startCursor"], json!({"epoch":legacy_epoch,"seq":1}));
    assert_eq!(p["endCursor"], json!({"epoch":legacy_epoch,"seq":3}));
    assert!(p.get("retirements").is_none());
    stale.shutdown();
    let (resumed, mut live, new_id) =
        subscribe(&timeline, false, p["endCursor"].clone(), "current").await;
    assert_ne!(new_id, old_id);
    let committed = timeline.publish(AGENT, user("resume")).await.unwrap();
    for (rx, id, wire_epoch) in [
        (&mut healthy, current_id, epoch.clone()),
        (&mut live, new_id, json!(legacy_epoch)),
    ] {
        let mut expected = committed.clone();
        expected["payload"]["subscriptionId"] = id;
        expected["payload"]["epoch"] = wire_epoch;
        assert_eq!(expected["payload"]["seq"], 4);
        assert_eq!(recv(rx).await, expected);
    }
    for ctx in [&resumed, &current] {
        assert!(!*ctx.stopping.borrow());
        ctx.shutdown();
    }
    for ctx in [&current, &stale, &resumed] {
        while ctx.stopping.receiver_count() != 0 {
            tokio::task::yield_now().await;
        }
    }
    for mut rx in [healthy, blocked, stale_rx, live] {
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    }
    timeline.retire(AGENT).await;
}
