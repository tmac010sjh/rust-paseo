//! Retain the join handle independently so abort cannot mask a stale delivery.
use super::*;
use crate::{dispatch::SessionDispatcher, durable_queue::QueuedTurn, transport::SessionFrame};
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn detached_forwarders_exit_on_lost_closed_or_released_ownership() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let providers = d.provider_runs();
    let queue = providers.queue();
    let created = d
        .dispatch(json!({"type":"agent.create.request","requestId":"new",
        "config":{"provider":"pi","cwd":cwd.path()}}))
        .await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    for mode in ["released", "closed", "dropped"] {
        let (out, mut rx) = SessionOutput::channel(2);
        let stop = watch::channel(false).0;
        let observations = QueueObservations::with_ownership(true);
        let request = json!({"type":"agent.queue.sync.request","requestId":mode,"args":{"agentId":id},"subscribe":{}});
        observations
            .sync(&providers, &out, &stop, &request)
            .await
            .unwrap();
        let Some(SessionFrame::Json(ack)) = rx.recv().await else {
            panic!("missing sync receipt")
        };
        assert_eq!(ack["type"], "agent.queue.sync.response");
        assert_eq!(ack["payload"]["requestId"], mode);
        let sub = ack["payload"]["subscriptionId"].as_str().unwrap();
        let (agent, task) = observations
            .owners
            .lock()
            .unwrap()
            .tasks
            .remove(sub)
            .unwrap();
        assert_eq!(agent, id);
        assert_eq!(stop.receiver_count(), 1);
        let weak = Arc::downgrade(&observations.owners);
        match mode {
            "closed" => observations.shutdown(),
            "dropped" => drop(observations),
            _ => {}
        }
        assert_eq!(weak.upgrade().is_none(), mode == "dropped");
        let turn = QueuedTurn {
            id: mode.into(),
            seq: 0,
            enqueued_at: crate::dispatch::now(),
            text: mode.into(),
            message_id: Some(mode.into()),
            images: vec![],
            fingerprint: mode.into(),
            sender: json!({"kind":"user"}),
            held: true,
            dispatching: false,
            urgent: false,
            provider_switch: None,
            session_mode: None,
        };
        queue.enqueue(id, turn).await.unwrap();
        timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stop.receiver_count(), 0);
        assert!(!*stop.borrow());
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        let snapshot = d
            .dispatch(
                json!({"type":"agent.queue.sync.request","requestId":"read","args":{"agentId":id}}),
            )
            .await;
        assert_eq!(snapshot["payload"]["requestId"], "read");
        assert_eq!(snapshot["payload"]["sync"]["mode"], "snapshot");
        assert_eq!(queue.list(id).await.unwrap().last().unwrap().id, mode);
    }
    d.shutdown().await;
}
