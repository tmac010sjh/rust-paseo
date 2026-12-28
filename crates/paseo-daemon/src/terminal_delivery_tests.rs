use super::*;

fn replay() -> ScreenReplay {
    ScreenReplay {
        metadata: json!({}),
        data: b"replay".to_vec(),
    }
}

#[tokio::test]
async fn closed_sockets_and_incomplete_frames_do_not_publish_or_retain_slots() {
    let (_home, service, record) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(4);
    let stopping = watch::channel(false).0;
    let streams = TerminalStreams::new(output, stopping.clone(), false);
    streams
        .subscribe(&service, &request(&record.id))
        .await
        .unwrap();
    let ack = json(rx.recv().await.unwrap());
    let slot = ack["payload"]["slot"].as_u64().unwrap() as u8;
    let id = ack["payload"]["subscriptionId"].as_str().unwrap();
    for (input, message) in [
        (&[INPUT][..], "Invalid terminal frame"),
        (&[RESIZE, slot, b'{'][..], "Invalid terminal resize payload"),
    ] {
        let err = streams.binary_input(input).await.unwrap_err();
        assert_eq!(
            (err.code, err.message.as_ref()),
            ("INVALID_REQUEST", message)
        );
    }
    streams.binary_input(&[OUTPUT, slot]).await.unwrap();
    assert!(rx.try_recv().is_err());
    streams.shutdown();
    streams.binary_input(&[RESIZE, slot, b'{']).await.unwrap();
    assert!(!streams.replay(slot, id, replay()).await);
    assert!(!streams.deliver(slot, id, SessionFrame::Binary(vec![OUTPUT, slot]), true));
    assert!(!streams.release(id));
    assert!(streams.state.lock().unwrap().streams.is_empty());
    assert!(!*stopping.borrow());
    drop(rx);
    assert!(!streams.replay(slot, id, replay()).await);
    assert!(*stopping.borrow());
    service.shutdown().await;
    record.session.wait().await;
}

#[tokio::test]
async fn occupied_slot_is_skipped_and_owner_ack_is_the_only_frame_before_release() {
    let (_home, service, record) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(4);
    let streams = TerminalStreams::with_ownership(output, watch::channel(false).0, false, true);
    for expected in [255, 0] {
        streams.state.lock().unwrap().next_slot = u8::MAX;
        streams
            .subscribe(&service, &request(&record.id))
            .await
            .unwrap();
        let ack = json(rx.recv().await.unwrap());
        assert_eq!(ack["payload"]["slot"], expected);
    }
    assert_eq!(streams.state.lock().unwrap().streams.len(), 2);
    assert!(rx.try_recv().is_err());
    streams.shutdown();
    assert!(streams.state.lock().unwrap().streams.is_empty());
    service.shutdown().await;
    record.session.wait().await;
}
