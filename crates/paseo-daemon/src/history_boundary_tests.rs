use super::*;
use futures_util::poll;

#[tokio::test]
async fn abandoned_waiter_releases_pending_frames_and_a_new_waiter_observes_one_cancel() {
    timeout(Duration::from_secs(10), async {
        let home = tempfile::tempdir().unwrap();
        let d = SessionDispatcher::open(home.path()).await.unwrap();
        let created = d
            .dispatch(json!({"type":"agent.create.request", "requestId":"create",
            "agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}}))
            .await;
        assert_eq!(created["payload"]["agent"]["id"], AGENT);
        let timeline = d.timeline_for_test();
        let run = begin_active_turn(&timeline).await;
        let running = d.manager().get(AGENT).await.unwrap();
        let wait =
            |id: &str| json!({"type":"wait_for_finish_request","requestId":id,"agentId":AGENT});
        let mut abandoned = Box::pin(tokio::task::unconstrained(d.dispatch(wait("gone"))));
        assert!(poll!(&mut abandoned).is_pending());
        // The writer handles both subscriptions in FIFO order. Keep the waiter
        // parked so it cannot consume the broadcast before it is dropped.
        let mut witness = timeline.subscribe(AGENT, None).await.unwrap();
        assert!(poll!(&mut abandoned).is_pending());
        let sent = timeline
            .publish_run(AGENT, run, event("partial"))
            .await
            .unwrap();
        let frame = witness.recv_prepared().await.unwrap();
        assert_eq!(*frame.legacy(), sent);
        let pending = Arc::downgrade(&frame);
        drop(frame);
        assert!(pending.upgrade().is_some());
        drop(abandoned);
        assert!(pending.upgrade().is_none());
        assert_eq!(d.manager().get(AGENT).await.unwrap(), running);

        let mut second = Box::pin(tokio::task::unconstrained(d.dispatch(wait("again"))));
        assert!(poll!(&mut second).is_pending());
        timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert!(poll!(&mut second).is_pending());
        timeline.cancel_run(AGENT).await.unwrap();
        timeline.cancel_run(AGENT).await.unwrap();
        let response = second.await;
        assert_eq!(response["type"], "wait_for_finish_response");
        let p = &response["payload"];
        assert_eq!(p["requestId"], "again");
        assert_eq!(p["status"], "idle");
        assert_eq!(p["final"]["status"], "idle");
        assert_eq!(p["lastMessage"], "partial");
        assert_eq!(p["error"], Value::Null);
        let terminal = witness.recv_prepared().await.unwrap();
        assert_eq!(
            terminal.legacy()["payload"]["event"],
            json!({"type":"turn_canceled",
            "provider":"pi","turnId":"active","reason":"aborted"})
        );
        assert_eq!(Arc::strong_count(&terminal), 1);
        let stale = timeline
            .publish_run(AGENT, run, event("late"))
            .await
            .unwrap_err();
        assert_eq!(stale.code, "STALE_RUN");
        assert!(matches!(
            witness.receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        let settled = d.manager().get(AGENT).await.unwrap();
        assert_eq!(settled.revision, running.revision + 1);
        assert_eq!(settled.phase, AgentPhase::Idle);
        assert_eq!(d.storage().agents.get(AGENT).unwrap().last_status, "idle");
        assert_eq!(d.storage().timelines.snapshot(AGENT).await.unwrap().head, 2);
        drop(witness);
        d.shutdown().await;
    })
    .await
    .expect("wait or cancel failed to drain");
}

#[tokio::test]
async fn wrong_epoch_or_retirement_count_cannot_claim_current_even_at_the_same_head() {
    let (_home, timeline) = fixture().await;
    let first = timeline.publish(AGENT, event("first")).await.unwrap();
    let epoch = &first["payload"]["epoch"];
    assert!(epoch.is_string());
    for cursor in [
        json!({"epoch":"other","seq":1}),
        json!({"epoch":epoch,"seq":1,"retirementCount":1}),
        json!({"epoch":epoch,"seq":2}),
    ] {
        let stale = timeline.subscribe(AGENT, Some(&cursor)).await.unwrap();
        assert!(!stale.current);
        assert_eq!(stale.epoch, epoch.as_str().unwrap());
    }
    let cursor = json!({"epoch":epoch,"seq":1,"retirementCount":0});
    let mut resumed = timeline.subscribe(AGENT, Some(&cursor)).await.unwrap();
    assert!(resumed.current);
    let next = timeline.publish(AGENT, event("second")).await.unwrap();
    assert_eq!(next["payload"]["seq"], 2);
    assert_eq!(*resumed.receiver.try_recv().unwrap().legacy(), next);
    assert!(matches!(
        resumed.receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

#[tokio::test]
async fn history_scan_respects_pinned_head_and_stops_at_the_first_consumer_error() {
    let (home, timeline) = fixture().await;
    let path = home.path().join("timelines").join(format!("{AGENT}.jsonl"));
    scan_history(&path, 0, |_| panic!("empty history")).unwrap();
    for text in ["one", "two", "three"] {
        timeline.publish(AGENT, event(text)).await.unwrap();
    }
    let mut seen = Vec::new();
    scan_history(&path, 2, |row| {
        seen.push(row.seq);
        Ok(true)
    })
    .unwrap();
    assert_eq!(seen, [1, 2]);
    seen.clear();
    let failure = scan_history(&path, 3, |row| {
        seen.push(row.seq);
        if row.seq == 2 {
            return Err(crate::dispatch::DispatchError::conflict("page rejected"));
        }
        Ok(true)
    })
    .unwrap_err();
    assert_eq!(
        (failure.code, failure.message.as_ref()),
        ("CONFLICT", "page rejected")
    );
    assert_eq!(seen, [1, 2]);
    let mut page = Page::new("after", Some(1), 1, PAGE_BYTES);
    scan_history(&path, 3, |row| page.push(row)).unwrap();
    let entries = page.entries();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["seqStart"], 2);
    assert_eq!(entries[0]["item"]["text"], "two");
}

#[tokio::test]
async fn invalid_sequences_and_oversized_rows_leave_previous_page_and_retained_bytes_intact() {
    let (_home, timeline) = fixture().await;
    timeline.publish(AGENT, event("one")).await.unwrap();
    let row = timeline
        .storage
        .timelines
        .tail(AGENT, 1)
        .await
        .unwrap()
        .rows
        .pop()
        .unwrap();
    let mut state = State::new(None, None);
    state.retain(row.clone()).unwrap();
    let retained = state.rows[0].row.clone();
    let bytes = state.bytes;
    for (seq, message) in [
        (0, "Invalid timeline sequence"),
        (
            crate::timeline::MAX_SAFE_SEQUENCE + 1,
            "Invalid timeline sequence",
        ),
        (1, "Non-contiguous timeline history"),
        (3, "Non-contiguous timeline history"),
    ] {
        let failure = state
            .retain(TimelineRow { seq, ..row.clone() })
            .unwrap_err();
        assert_eq!(
            (failure.code, failure.message.as_ref()),
            ("INTERNAL_ERROR", message)
        );
        assert_eq!((state.head, state.rows.len(), state.bytes), (1, 1, bytes));
        assert!(Arc::ptr_eq(&retained, &state.rows[0].row));
    }
    let mut page = Page::new("after", None, 3, PAGE_BYTES);
    assert!(page.push(&row).unwrap());
    let mut next = TimelineRow { seq: 2, ..row };
    for empty in [Value::Null, json!("")] {
        next.entry.extra.insert("turnId".into(), empty);
        assert!(canonical(&next).unwrap().get("turnId").is_none());
    }
    next.entry.item["text"] = json!("x".repeat(paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES));
    let failure = page.push(&next).unwrap_err();
    assert_eq!(
        (failure.code, failure.message.as_ref()),
        ("INTERNAL_ERROR", "Timeline row exceeds response budget")
    );
    next.entry.item["text"] = json!("two");
    assert!(page.push(&next).unwrap());
    assert_eq!(
        page.entries()
            .iter()
            .map(|v| v["seqStart"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
}
