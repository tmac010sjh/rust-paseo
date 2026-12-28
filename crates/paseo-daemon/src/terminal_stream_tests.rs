use super::*;
use crate::resource_locks::ResourceLocks;
use std::time::Duration;
use tokio::time::timeout;

async fn fixture() -> (tempfile::TempDir, Arc<TerminalService>, Arc<TerminalRecord>) {
    let home = tempfile::tempdir().unwrap();
    let service = TerminalService::new(home.path());
    let locks = ResourceLocks::default();
    let guard = locks.lock("test-workspace".into()).await;
    let info = service
        .create(
            &json!({"command":"/bin/cat"}),
            home.path().to_owned(),
            "workspace".into(),
            guard,
        )
        .await
        .unwrap();
    let record = service.get(info["id"].as_str().unwrap()).await.unwrap();
    (home, service, record)
}
fn request(id: &str) -> Value {
    json!({"type":"subscribe_terminal_request","terminalId":id,"requestId":"subscribe","restore":{"mode":"live"}})
}
fn json(frame: SessionFrame) -> Value {
    match frame {
        SessionFrame::Json(value) => value,
        _ => panic!("expected JSON ack"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_terminal_attachments_have_distinct_slots_and_independent_release() {
    let (_home, service, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(16);
    let streams = TerminalStreams::with_ownership(output, watch::channel(false).0, false, true);
    streams
        .subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    let a = json(rx.recv().await.unwrap())["payload"].clone();
    streams
        .subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    let b = json(rx.recv().await.unwrap())["payload"].clone();
    assert_ne!(a["slot"], b["slot"]);
    assert_ne!(a["subscriptionId"], b["subscriptionId"]);
    let a_id = a["subscriptionId"].as_str().unwrap();
    let b_id = b["subscriptionId"].as_str().unwrap();
    assert!(streams.release(a_id));
    assert!(!streams.release(a_id));
    assert!(!streams.deliver(
        a["slot"].as_u64().unwrap() as u8,
        a_id,
        SessionFrame::Binary(vec![1, 0, 42]),
        false
    ));
    assert!(streams.deliver(
        b["slot"].as_u64().unwrap() as u8,
        b_id,
        SessionFrame::Binary(vec![1, 1, 43]),
        false
    ));
    assert!(matches!(rx.recv().await.unwrap(), SessionFrame::Binary(_)));
    assert!(!terminal.session.is_closing());
    streams.shutdown();
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn size_claim_survives_slot_release_but_is_not_shared_between_stream_sets() {
    fn resize(slot: u8, size: Value) -> Vec<u8> {
        let mut frame = vec![RESIZE, slot];
        frame.extend(serde_json::to_vec(&size).unwrap());
        frame
    }
    let (_home, service, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(8);
    let owner = TerminalStreams::with_ownership(output, watch::channel(false).0, true, true);
    let (output, mut other_rx) = SessionOutput::channel(8);
    let other = TerminalStreams::with_ownership(output, watch::channel(false).0, true, true);
    // Even if driven from the same task, binary input belongs to its socket.
    let (owner, other) = tokio::spawn({
        let service = service.clone();
        let request = request(&terminal.id);
        async move {
            for streams in [&owner, &owner, &other] {
                streams.subscribe(&service, &request).await.unwrap();
            }
            (owner, other)
        }
    })
    .await
    .unwrap();
    let first = json(rx.recv().await.unwrap())["payload"].clone();
    let second = json(rx.recv().await.unwrap())["payload"]["slot"]
        .as_u64()
        .unwrap() as u8;
    let foreign = json(other_rx.recv().await.unwrap())["payload"]["slot"]
        .as_u64()
        .unwrap() as u8;
    let slot = first["slot"].as_u64().unwrap() as u8;
    owner
        .binary_input(&resize(slot, json!({"rows":30,"cols":100})))
        .await
        .unwrap();
    assert!(owner.release(first["subscriptionId"].as_str().unwrap()));
    for bad in [
        json!({"rows":129,"cols":100,"intent":"claim"}),
        json!({"rows":31,"cols":101,"intent":"invalid"}),
    ] {
        assert!(other.binary_input(&resize(foreign, bad)).await.is_err());
    }
    owner
        .binary_input(&resize(
            second,
            json!({"rows":32,"cols":102,"intent":"update"}),
        ))
        .await
        .unwrap();
    other
        .binary_input(&resize(
            foreign,
            json!({"rows":33,"cols":103,"intent":"update"}),
        ))
        .await
        .unwrap();
    let snapshot = terminal
        .screen
        .attach(Restore::Snapshot { scrollback: 0 })
        .await
        .unwrap()
        .replay
        .unwrap();
    assert_eq!(snapshot.metadata["rows"], 32);
    assert_eq!(snapshot.metadata["cols"], 102);
    let token = Arc::downgrade(&owner.size_connection);
    owner.shutdown();
    drop(owner);
    assert!(token.upgrade().is_none());
    other.shutdown();
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unread_terminal_ack_closes_only_slow_owner_without_blocking_another_subscriber() {
    let (_home, service, terminal) = fixture().await;
    let (slow_output, _slow_rx) = SessionOutput::channel(1);
    let slow_stop = watch::channel(false).0;
    let mut stopping = slow_stop.subscribe();
    let slow = TerminalStreams::new(slow_output, slow_stop, false);
    slow.subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    let (fast_output, mut fast_rx) = SessionOutput::channel(8);
    let fast_stop = watch::channel(false).0;
    let fast = TerminalStreams::new(fast_output, fast_stop.clone(), false);
    fast.subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    assert_eq!(
        json(fast_rx.recv().await.unwrap())["type"],
        "subscribe_terminal_response"
    );
    terminal.write(b"healthy\n").await.unwrap();
    timeout(Duration::from_secs(5), stopping.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stopping.borrow());
    let SessionFrame::Binary(frame) = timeout(Duration::from_secs(5), fast_rx.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("expected terminal output");
    };
    assert_eq!(frame[0], OUTPUT);
    assert!(frame[2..].windows(7).any(|bytes| bytes == b"healthy"));
    assert!(!*fast_stop.borrow());
    assert!(!terminal.session.is_closing());
    slow.shutdown();
    fast.shutdown();
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_restore_keeps_old_stream_and_slot_wrap_unsubscribe_shutdown_fence_stale_output() {
    let (_home, service, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(4);
    let streams = TerminalStreams::new(output, watch::channel(false).0, false);
    streams
        .subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    let original = json(rx.recv().await.unwrap());
    let old_slot = original["payload"]["slot"].as_u64().unwrap() as u8;
    let old_owner = original["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut invalid = request(&terminal.id);
    invalid["restore"]["mode"] = json!("unknown-restore");
    assert_eq!(
        streams
            .subscribe(&service, &invalid)
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
    assert!(streams.deliver(
        old_slot,
        &old_owner,
        SessionFrame::Binary(vec![1, old_slot, 42]),
        false
    ));
    assert!(matches!(rx.recv().await.unwrap(), SessionFrame::Binary(_)));
    for _ in 0..260 {
        streams
            .subscribe(&service, &request(&terminal.id))
            .await
            .unwrap();
        let ack = json(rx.recv().await.unwrap());
        assert_eq!(ack["type"], "subscribe_terminal_response");
        assert_eq!(streams.state.lock().unwrap().streams.len(), 1);
    }
    // Even after numeric slot reuse, an earlier producer cannot emit into the
    // new subscription. This check does not depend on task scheduling or sleeps.
    assert!(!streams.deliver(
        old_slot,
        &old_owner,
        SessionFrame::Binary(vec![1, old_slot, 99]),
        false
    ));
    streams.unsubscribe(&terminal.id).await;
    assert!(streams.state.lock().unwrap().streams.is_empty());
    assert!(!terminal.session.is_closing());
    streams
        .binary_input(&[INPUT, old_slot, b'x'])
        .await
        .unwrap();
    assert!(rx.try_recv().is_err());
    streams.shutdown();
    assert_eq!(
        streams
            .subscribe(&service, &request(&terminal.id))
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paced_replay_unsubscribe_releases_blocked_reservation_and_fences_old_owner() {
    let (_home, service, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(8);
    let stop = watch::channel(false).0;
    let streams = TerminalStreams::new(output.clone(), stop.clone(), true);
    streams
        .subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    let ack = json(rx.recv().await.unwrap());
    let slot = ack["payload"]["slot"].as_u64().unwrap() as u8;
    let owner = ack["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    // Keep four control frames queued (the ACK was already read) so the replay
    // fills exactly its four realtime lane slots and then waits for the lane.
    // This checks cancellation while backpressured without letting streaming
    // consume the control lane or tripping the overload close.
    for _ in 0..4 {
        output.try_send(json!({"type":"control"})).unwrap();
    }
    // Deliberately leave the synthetic replay out of the registration's task:
    // unsubscribe cannot abort it, so the ownership check must release its
    // pending permit and prevent a late frame after the new acknowledgement.
    let replay = ScreenReplay {
        metadata: json!({"rows":24,"cols":80,"retainedHistoryLines":0}),
        data: vec![b'x'; 512 * 1024],
    };
    let task_streams = streams.clone();
    let task_owner = owner.clone();
    let replay_task =
        tokio::spawn(async move { task_streams.replay(slot, &task_owner, replay).await });
    timeout(Duration::from_secs(5), async {
        while rx.len() < 8 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        !replay_task.is_finished(),
        "replay must pace instead of overflowing output"
    );
    assert!(!*stop.borrow());
    // Another authenticated owner and the PTY remain independent of this queue.
    let (fast_output, mut fast_rx) = SessionOutput::channel(8);
    let fast = TerminalStreams::new(fast_output, watch::channel(false).0, false);
    fast.subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    json(fast_rx.recv().await.unwrap());
    streams.unsubscribe(&terminal.id).await;
    terminal.write(b"healthy-during-replay\n").await.unwrap();
    timeout(Duration::from_secs(5), async {
        let mut output = vec![];
        while output
            .windows(7)
            .filter(|bytes| *bytes == b"healthy")
            .count()
            < 2
        {
            let SessionFrame::Binary(bytes) = fast_rx.recv().await.unwrap() else {
                panic!("expected independent live output");
            };
            output.extend_from_slice(&bytes[2..]);
        }
    })
    .await
    .unwrap();
    while rx.try_recv().is_ok() {}
    assert!(
        !timeout(Duration::from_secs(5), replay_task)
            .await
            .unwrap()
            .unwrap()
    );
    assert!(
        rx.try_recv().is_err(),
        "unsubscribed owner cannot publish a reserved replay frame"
    );
    streams
        .subscribe(&service, &request(&terminal.id))
        .await
        .unwrap();
    json(rx.recv().await.unwrap());
    assert!(!streams.deliver(
        slot,
        &owner,
        SessionFrame::Binary(vec![7, slot, b'!']),
        false
    ));
    assert!(rx.try_recv().is_err());
    assert!(!*stop.borrow());
    assert!(!terminal.session.is_closing());
    streams.shutdown();
    fast.shutdown();
    service.shutdown().await;
}

#[path = "terminal_delivery_tests.rs"]
mod terminal_delivery_tests;
