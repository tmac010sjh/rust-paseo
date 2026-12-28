use super::*;
use tokio::{
    io::AsyncReadExt,
    sync::{mpsc, oneshot},
};

#[test]
fn invalid_control_ids_never_take_capacity_or_close_the_current_generation() {
    let mut state = ControlState::new(NonZeroUsize::new(1).unwrap());
    for id in ["", "   ", &"é".repeat(513)] {
        for kind in ["connected", "disconnected"] {
            let bytes =
                serde_json::to_vec(&serde_json::json!({"type":kind,"connectionId":id})).unwrap();
            assert!(ControlMessage::parse(&bytes, bytes.len(), 1).is_none());
        }
        assert!(
            state
                .apply(ControlMessage::Connected {
                    connection_id: id.into()
                })
                .is_empty()
        );
    }
    let key = "é".repeat(512);
    let sync = serde_json::to_vec(
        &serde_json::json!({"type":"sync","connectionIds":[null," ","x".repeat(1025),key,key]}),
    )
    .unwrap();
    assert!(ControlMessage::parse(&sync, sync.len() - 1, 5).is_none());
    assert!(ControlMessage::parse(&sync, sync.len(), 4).is_none());
    let msg = ControlMessage::parse(&sync, sync.len(), 5).unwrap();
    assert_eq!(
        msg,
        ControlMessage::Sync {
            connection_ids: vec![key.clone(), key.clone()]
        }
    );
    let old = SessionToken {
        connection_id: key.clone(),
        generation: 1,
    };
    assert_eq!(state.apply(msg), [ControlAction::Open(old.clone())]);
    assert_eq!(state.reset(), [ControlAction::Close(old.clone())]);
    let current = SessionToken {
        connection_id: key.clone(),
        generation: 2,
    };
    assert_eq!(
        state.apply(ControlMessage::Connected { connection_id: key }),
        [ControlAction::Open(current.clone())]
    );
    state.complete(&old);
    assert_eq!(state.active_sessions(), 1);
    assert_eq!(state.reset(), [ControlAction::Close(current)]);
    assert!(state.reset().is_empty());
}

struct HoldData(mpsc::UnboundedSender<(SessionToken, oneshot::Sender<()>)>);
impl RelayDataHandler for HoldData {
    async fn serve(&self, ctx: RelaySessionContext, mut socket: RelayWebSocket) {
        let (tx, mut rx) = oneshot::channel();
        self.0.send((ctx.token, tx)).unwrap();
        tokio::select! { _=socket.next()=>{}, _=&mut rx=>{} }
    }
}

#[tokio::test]
async fn failed_data_upgrade_returns_its_slot_and_control_loss_reaps_the_replacement() {
    timeout(Duration::from_secs(15), exercise())
        .await
        .expect("relay admission or shutdown stalled");
}

async fn exercise() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let limits = RelayLimits {
        max_sessions: NonZeroUsize::new(1).unwrap(),
        data_connect_timeout: Duration::from_secs(2),
        reconnect_initial: Duration::from_secs(30),
        ..Default::default()
    };
    let (tx, mut starts) = mpsc::unbounded_channel();
    let bridge = RelayBridge::start(
        local_config(&listener),
        "local".into(),
        limits,
        HoldData(tx),
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    let accept = || async {
        tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap()
    };
    let mut control = accept().await;
    assert!(matches!(control.next().await, Some(Ok(Message::Ping(_)))));
    let command = |kind: &str| {
        Message::Text(
            serde_json::json!({"type":kind,"connectionId":"same"})
                .to_string()
                .into(),
        )
    };
    control.send(command("connected")).await.unwrap();
    let (mut stalled, _) = listener.accept().await.unwrap();
    let opened = *status.wait_for(|s| s.active_sessions == 1).await.unwrap();
    assert_eq!(opened.phase, BridgePhase::Ready);
    // Keep the TCP peer open without upgrading. The data deadline alone
    // must release capacity, without recycling the control connection.
    let timed_out = *status.wait_for(|s| s.active_sessions == 0).await.unwrap();
    assert_eq!(
        (timed_out.phase, timed_out.reconnect_attempt),
        (BridgePhase::Ready, 0)
    );
    let mut request = Vec::new();
    stalled.read_to_end(&mut request).await.unwrap();
    assert!(request.starts_with(b"GET "));
    assert!(matches!(
        starts.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    control.send(command("connected")).await.unwrap();
    let mut first = accept().await;
    let (a, mut prior) = starts.recv().await.unwrap();
    control.send(command("disconnected")).await.unwrap();
    control.send(command("connected")).await.unwrap();
    prior.closed().await;
    assert!(!matches!(first.next().await, Some(Ok(_))));
    let mut second = accept().await;
    let (b, mut current) = starts.recv().await.unwrap();
    assert_eq!(a.connection_id, b.connection_id);
    assert!(b.generation > a.generation);
    assert_eq!(status.borrow().active_sessions, 1);
    assert!(!current.is_closed());
    control.close(None).await.unwrap();
    let failure = *status
        .wait_for(|s| s.phase == BridgePhase::Backoff)
        .await
        .unwrap();
    assert_eq!((failure.active_sessions, failure.reconnect_attempt), (0, 1));
    current.closed().await;
    assert!(!matches!(second.next().await, Some(Ok(_))));
    bridge.stop().await.unwrap();
    assert_eq!(status.borrow_and_update().phase, BridgePhase::Stopped);
    assert!(status.changed().await.is_err());
    assert!(starts.recv().await.is_none());
}
