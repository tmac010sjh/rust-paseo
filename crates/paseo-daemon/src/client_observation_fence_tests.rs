use super::*;
use crate::{
    auth::{HelloRequest, LocalCredential},
    connected_clients::PeerIdentity,
    transport::SessionFrame,
};
use tokio::{
    sync::mpsc::error::TryRecvError,
    time::{Duration, timeout},
};

#[tokio::test(start_paused = true)]
async fn detached_presence_notifier_cannot_publish_to_a_released_or_closed_session() {
    let token = "f".repeat(43);
    let hello = HelloRequest::parse(json!({"type":"hello","clientId":"presence",
        "clientType":"browser","protocolVersion":1,
        "auth":{"kind":"localCredential","token":token}}))
    .unwrap()
    .authenticate(&LocalCredential::from_token(&token).unwrap(), 1)
    .unwrap();
    for reason in ["released", "shutdown", "dropped", "stopped"] {
        let registry = Arc::new(ConnectedClients::default());
        let (output, mut rx) = SessionOutput::channel(4);
        let stop = watch::channel(false).0;
        let observations = ClientObservations::with_ownership(true);
        observations
            .list(
                registry.clone(),
                "",
                &output,
                &stop,
                &json!({
                    "requestId":reason,"observe":true
                }),
            )
            .unwrap();
        let SessionFrame::Json(ack) = rx.try_recv().unwrap() else {
            panic!("expected ACK")
        };
        assert_eq!(ack["type"], "daemon.clients.list.response");
        assert_eq!(ack["payload"]["requestId"], reason);
        assert_eq!(ack["payload"]["sessions"], json!([]));
        let id = ack["payload"]["subscriptionId"].as_str().unwrap();
        // Retain the real task outside the map to test the ownership check
        // independently of the usual JoinHandle::abort fast path.
        let task = observations
            .owners
            .lock()
            .unwrap()
            .tasks
            .remove(id)
            .unwrap();
        let registration = registry.register(
            &hello,
            PeerIdentity {
                transport: "local",
                ip: None,
                user_agent: None,
            },
        );
        match reason {
            "released" => {
                assert!(
                    !observations
                        .release(
                            &output,
                            &stop,
                            &json!({"subscriptionId":id,"requestId":"again"})
                        )
                        .unwrap()
                );
            }
            "shutdown" => {
                observations.shutdown();
                let err = observations
                    .list(registry.clone(), "", &output, &stop, &json!({}))
                    .unwrap_err();
                assert_eq!(
                    (err.code, err.message.as_ref()),
                    ("CONFLICT", "Session is closing")
                );
            }
            "dropped" => drop(observations),
            "stopped" => {
                stop.send_replace(true);
            }
            _ => unreachable!(),
        }
        timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Arc::strong_count(&registry), 1);
        assert_eq!(*stop.borrow(), reason == "stopped");
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Empty)));
        drop(registration);
        assert_eq!(registry.snapshot("", true)[0]["socketCount"], 0);
    }
}
