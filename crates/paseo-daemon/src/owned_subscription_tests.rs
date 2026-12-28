//! Ownership regressions use real domain producers and the same release fence as RPC.
use super::*;
use crate::transport::{SessionFrame, SessionOutputReceiver};
use std::time::Duration;
use tokio::time::timeout;

fn value(frame: SessionFrame) -> Value {
    match frame {
        SessionFrame::Json(v) => v,
        SessionFrame::Stream(v) => {
            serde_json::from_str::<Value>(&v.render(usize::MAX).unwrap()).unwrap()["message"].take()
        }
        SessionFrame::Binary(_) => panic!("expected JSON or timeline"),
    }
}
async fn recv(rx: &mut SessionOutputReceiver) -> Value {
    value(
        timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    )
}
fn release(id: &str) -> Value {
    json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_timeline_subscriptions_release_fence_and_source_isolation() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
        .await
        .unwrap();
    let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","config":{"provider":"pi","cwd":home.path()}})).await;
    let agent = created["payload"]["agent"]["id"].as_str().unwrap();
    let timeline = DurableTimeline::new(
        dispatcher.storage().snapshot(),
        dispatcher.manager().clone(),
    );
    let (out, mut rx) = SessionOutput::channel(16);
    let context = SessionContext::with_ownership(out, false, true);
    let (other, _other_rx) = SessionOutput::channel(16);
    let other = SessionContext::with_ownership(other, false, true);
    let request = json!({"requestId":"observe","agentIds":[agent]});
    context.subscribe(&timeline, &request).await.unwrap();
    let a = recv(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    context.subscribe(&timeline, &request).await.unwrap();
    let b = recv(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b);
    assert!(!other.release(&release(&a)).unwrap());
    let event =
        json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"one"}});
    timeline.publish(agent, event.clone()).await.unwrap();
    let mut ids = vec![
        recv(&mut rx).await["payload"]["subscriptionId"].clone(),
        recv(&mut rx).await["payload"]["subscriptionId"].clone(),
    ];
    ids.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    let mut expected = vec![json!(a), json!(b)];
    expected.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    assert_eq!(ids, expected);
    assert!(context.release(&release(&a)).unwrap());
    assert_eq!(recv(&mut rx).await["type"], "subscription.release.response");
    timeline.publish(agent, event).await.unwrap();
    let row = recv(&mut rx).await;
    assert_eq!(row["payload"]["subscriptionId"], b);
    assert!(!context.release(&release(&a)).unwrap());
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err()
    );
    context.shutdown();
    assert!(context.tasks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn creation_read_only_and_multiple_owned_observations_are_releasable() {
    let home = tempfile::tempdir().unwrap();
    let store = paseo_storage::CreationStore::new(home.path());
    let (out, mut rx) = SessionOutput::channel(16);
    let context = SessionContext::with_ownership(out, false, true);
    let mut request = json!({"type":"creation.subscribe.request","requestId":"observe","kind":"agent","idempotencyKey":"pending"});
    context
        .subscribe_creation(store.clone(), &request)
        .await
        .unwrap();
    let a = recv(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    context
        .subscribe_creation(store.clone(), &request)
        .await
        .unwrap();
    let b = recv(&mut rx).await["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(context.creation_tasks.lock().unwrap().len(), 2);
    request["subscribe"] = json!(false);
    context.subscribe_creation(store, &request).await.unwrap();
    assert!(
        recv(&mut rx).await["payload"]
            .get("subscriptionId")
            .is_none()
    );
    assert_eq!(context.creation_tasks.lock().unwrap().len(), 2);
    assert!(context.release(&release(&a)).unwrap());
    recv(&mut rx).await;
    assert_eq!(context.creation_tasks.lock().unwrap().len(), 1);
    assert!(context.release(&release(&b)).unwrap());
    recv(&mut rx).await;
    assert!(context.creation_tasks.lock().unwrap().is_empty());
}

#[cfg(test)]
#[path = "creation_boundary_tests.rs"]
mod creation_boundary_tests;

#[path = "observer_drain_tests.rs"]
mod observer_drain_tests;
