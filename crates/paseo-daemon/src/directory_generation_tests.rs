use super::*;
use crate::transport::{SessionFrame, SessionOutput};
use tokio::sync::mpsc::error::TryRecvError;

#[tokio::test]
async fn old_directory_delivery_cannot_publish_after_legacy_id_reuse_or_disconnect() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::new(out, false);
    let mut subscribe =
        json!({"type":"fetch_agents_request","subscribe":{"subscriptionId":"reuse"}});
    let mut generation = |rid: &str| {
        subscribe["requestId"] = json!(rid);
        subscribe.clone()
    };
    let delivery = || Delivery {
        context: Arc::downgrade(&ctx),
        id: "reuse".into(),
        generation: ctx.directories.lock().unwrap()["reuse"].generation,
    };
    ctx.subscribe_directory(d.clone(), &generation("old"))
        .await
        .unwrap();
    let old = delivery();
    ctx.subscribe_directory(d.clone(), &generation("new"))
        .await
        .unwrap();
    let current = delivery();
    assert_ne!(old.generation, current.generation);
    for rid in ["old", "new"] {
        let SessionFrame::Json(ack) = rx.try_recv().unwrap() else {
            panic!("missing ACK")
        };
        assert_eq!(ack["type"], "fetch_agents_response");
        assert_eq!(ack["payload"]["requestId"], rid);
        assert_eq!(ack["payload"]["subscriptionId"], "reuse");
    }
    let removed = json!({"kind":"remove","agentId":"00000000-0000-4000-8000-000000000001"});
    old.publish("agent_update", removed.clone()).unwrap();
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    current.publish("agent_update", removed.clone()).unwrap();
    let SessionFrame::Json(frame) = rx.try_recv().unwrap() else {
        panic!("missing update")
    };
    assert_eq!(frame, json!({"type":"agent_update","payload":removed}));
    let release = json!({"requestId":"release","subscriptionId":"reuse"});
    assert!(ctx.release(&release).unwrap());
    assert!(!ctx.release(&release).unwrap());
    let SessionFrame::Json(ack) = rx.try_recv().unwrap() else {
        panic!("missing release")
    };
    assert_eq!(
        ack,
        json!({"type":"subscription.release.response","payload":release})
    );
    current.publish("agent_update", removed.clone()).unwrap();
    assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
    drop(ctx);
    assert!(current.context.upgrade().is_none());
    old.publish("agent_update", removed).unwrap();
    // A lagged label source can outlive the socket it used to stop.
    let (tx, changes) = broadcast::channel(1);
    for seq in [1, 2] {
        tx.send(Arc::new(json!({"seq":seq}))).unwrap();
    }
    drop(tx);
    old.labels(changes).await;
    assert!(rx.recv().await.is_none());
    d.shutdown().await;
}
