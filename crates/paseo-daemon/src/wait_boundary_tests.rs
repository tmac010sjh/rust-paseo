use super::*;
use futures_util::poll;

#[tokio::test]
async fn lagged_waiter_rechecks_the_live_phase_and_recovers_the_durable_failure() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let created = d
        .dispatch(
            json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,
        "config":{"provider":"pi","cwd":cwd.path()}}),
        )
        .await;
    assert_eq!(created["payload"]["agent"]["id"], AGENT);
    let timeline = d.timeline_for_test();
    let empty = timeline.begin_batch(AGENT, vec![]).await.unwrap_err();
    assert_eq!(
        (empty.code, empty.message.as_ref()),
        ("INVALID_REQUEST", "Empty prompt batch")
    );
    let run = begin_active_turn(&timeline).await;
    let running = d.manager().get(AGENT).await.unwrap();
    let wait =
        |rid: &str| json!({"type":"wait_for_finish_request","requestId":rid,"agentId":AGENT});
    // The second subscription is a FIFO writer barrier. Polling the waiter by
    // hand keeps it off the CPU while the real broadcast ring overflows.
    let mut waiter = Box::pin(tokio::task::unconstrained(d.dispatch(wait("slow"))));
    assert!(poll!(&mut waiter).is_pending());
    let mut witness = timeline.subscribe(AGENT, None).await.unwrap();
    assert!(poll!(&mut waiter).is_pending());
    for round in 0..2 {
        for i in 0..=LIVE_EVENTS {
            let event = json!({"type":"permission_resolved","provider":"pi",
                "requestId":format!("local-{round}-{i}"),"resolution":{"behavior":"deny"}});
            timeline.publish_run(AGENT, run, event).await.unwrap();
        }
        assert!(matches!(
            witness.recv().await,
            Err(broadcast::error::RecvError::Lagged(_))
        ));
        if round == 0 {
            assert!(poll!(&mut waiter).is_pending());
            assert_eq!(d.manager().get(AGENT).await.unwrap(), running);
        }
    }
    let failure = json!({"type":"turn_failed","provider":"pi","turnId":"active","error":"om API error (403): insufficient balance"});
    timeline
        .finish_run(AGENT, run, failure.clone())
        .await
        .unwrap();
    let slow = timeout(Duration::from_secs(5), waiter).await.unwrap();
    let fast = d.dispatch(wait("fresh")).await;
    let summary = "[PROVIDER_QUOTA_EXHAUSTED] om API error (403): insufficient balance";
    for (answer, rid) in [(&slow, "slow"), (&fast, "fresh")] {
        assert_eq!(answer["type"], "wait_for_finish_response");
        let p = &answer["payload"];
        assert_eq!(p["requestId"], rid);
        assert_eq!(p["status"], "error");
        assert_eq!(p["error"], summary);
        assert_eq!(p["final"]["status"], "error");
        assert_eq!(p["final"]["lastError"], summary);
        assert_eq!(p["lastMessage"], Value::Null);
    }
    assert_eq!(slow["payload"]["final"], fast["payload"]["final"]);
    let settled = d.manager().get(AGENT).await.unwrap();
    assert_eq!(settled.revision, running.revision + 1);
    assert_eq!(
        timeline
            .finish_run(AGENT, run, failure)
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
    timeline.cancel_run(AGENT).await.unwrap();
    assert_eq!(d.manager().get(AGENT).await.unwrap(), settled);
    assert_eq!(d.storage().agents.get(AGENT).unwrap().last_status, "error");
    let rows = d.storage().timelines.tail(AGENT, 10).await.unwrap().rows;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].entry.item["type"], "error");
    assert_eq!(rows[1].entry.item["message"], summary);
    drop(witness);
    d.shutdown().await;
}
