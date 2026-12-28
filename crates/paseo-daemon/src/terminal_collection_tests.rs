use super::*;
use crate::{dispatch::SessionDispatcher, resource_locks::ResourceLocks, transport::SessionFrame};
use std::time::Duration;
use tokio::time::timeout;

fn json(frame: SessionFrame) -> Value {
    match frame {
        SessionFrame::Json(value) => value,
        SessionFrame::Binary(_) | SessionFrame::Stream(_) => panic!("collection frames are JSON"),
    }
}

async fn fixture() -> (tempfile::TempDir, Arc<TerminalService>, Storage, String) {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let storage = dispatcher.storage().snapshot();
    let service = TerminalService::new(home.path());
    let guard = ResourceLocks::default().lock("workspace".into()).await;
    let terminal = service
        .create(
            &json!({"command":"/bin/cat"}),
            home.path().to_owned(),
            "workspace".into(),
            guard,
        )
        .await
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    (home, service, storage, terminal)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_identical_queries_keep_two_streams_and_release_only_one() {
    let (_home, service, storage, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(16);
    let collection = TerminalCollections::with_ownership(output, watch::channel(false).0, true);
    collection
        .subscribe(service.clone(), storage.clone(), &json!({"requestId":"a"}))
        .await
        .unwrap();
    let a = json(rx.recv().await.unwrap())["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    collection
        .subscribe(service.clone(), storage, &json!({"requestId":"b"}))
        .await
        .unwrap();
    let b = json(rx.recv().await.unwrap())["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(a, b);
    assert_eq!(collection.state.lock().unwrap().queries.len(), 2);
    assert!(collection.release(&a));
    assert!(!collection.release(&a));
    service
        .rename(&json!({"terminalId":terminal,"title":"owned"}))
        .await
        .unwrap();
    let update = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(update["payload"]["subscriptionId"], b);
    assert_eq!(update["payload"]["terminals"][0]["title"], "owned");
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err()
    );
    collection.shutdown();
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_collection_stops_only_its_owner_and_does_not_wait_for_output() {
    let (_home, service, storage, terminal) = fixture().await;
    let (slow_output, _slow_rx) = SessionOutput::channel(1);
    let slow_stop = watch::channel(false).0;
    let mut stopped = slow_stop.subscribe();
    let slow = TerminalCollections::new(slow_output, slow_stop);
    let request = json!({"requestId":"initial"});
    slow.subscribe(service.clone(), storage.clone(), &request)
        .await
        .unwrap();
    let (fast_output, mut fast_rx) = SessionOutput::channel(4);
    let fast_stop = watch::channel(false).0;
    let fast = TerminalCollections::new(fast_output, fast_stop.clone());
    fast.subscribe(service.clone(), storage, &request)
        .await
        .unwrap();
    assert_eq!(
        json(fast_rx.recv().await.unwrap())["payload"]["requestId"],
        "initial"
    );
    timeout(
        Duration::from_secs(3),
        service.rename(&json!({"terminalId":terminal,"title":"updated"})),
    )
    .await
    .unwrap()
    .unwrap();
    timeout(Duration::from_secs(3), stopped.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stopped.borrow());
    let updated = json(
        timeout(Duration::from_secs(3), fast_rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(updated["payload"].get("requestId").is_none());
    assert_eq!(updated["payload"]["terminals"][0]["title"], "updated");
    assert!(!*fast_stop.borrow());
    slow.shutdown();
    fast.shutdown();
    assert!(slow.state.lock().unwrap().queries.is_empty());
    assert!(fast.state.lock().unwrap().queries.is_empty());
    service.shutdown().await;
}

#[tokio::test]
async fn invalidation_lag_coalesces_to_a_complete_snapshot_and_exit_removes_active_entry() {
    let (_home, service, storage, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(4);
    let stop = watch::channel(false).0;
    let collection = TerminalCollections::new(output, stop.clone());
    collection
        .subscribe(service.clone(), storage.clone(), &json!({}))
        .await
        .unwrap();
    assert_eq!(
        json(rx.recv().await.unwrap())["payload"]["terminals"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let mut probe = service.subscribe_changes();
    // No yield: the collection receiver also crosses the 32-entry ring capacity.
    for _ in 0..96 {
        service.notify_changed();
    }
    assert!(matches!(
        probe.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
    ));
    service
        .rename(&json!({"terminalId":terminal,"title":"after-lag"}))
        .await
        .unwrap();
    let snapshot = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(snapshot["payload"]["terminals"][0]["title"], "after-lag");
    service.get(&terminal).await.unwrap().session.close().await;
    let snapshot = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(snapshot["payload"]["terminals"], json!([]));
    assert!(!*stop.borrow());
    // The bounded final-screen record remains available by ID, outside active lists.
    assert_eq!(service.list().await.len(), 1);
    assert!(
        list(&service, &storage, &json!({"requestId":"list"}))
            .await
            .unwrap()["payload"]["terminals"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    collection.shutdown();
    service.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_query_replacement_fences_old_refresh_and_failed_query_keeps_old_owner() {
    let (home, service, storage, terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(8);
    let collection = TerminalCollections::new(output, watch::channel(false).0);
    let request = json!({"cwd":home.path(),"requestId":"old"});
    collection
        .subscribe(service.clone(), storage.clone(), &request)
        .await
        .unwrap();
    rx.recv().await.unwrap();
    let old = collection.state.lock().unwrap().queries[&key(&request)].owner;
    let invalid = json!({"cwd":home.path().join("missing"),"requestId":"invalid"});
    assert_eq!(
        collection
            .subscribe(service.clone(), storage.clone(), &invalid)
            .await
            .unwrap_err()
            .code,
        "NOT_FOUND"
    );
    assert_eq!(
        collection.state.lock().unwrap().queries[&key(&request)].owner,
        old
    );
    let new_request = json!({"cwd":home.path(),"requestId":"new"});
    collection
        .subscribe(service.clone(), storage.clone(), &new_request)
        .await
        .unwrap();
    assert_eq!(
        json(rx.recv().await.unwrap())["payload"]["requestId"],
        "new"
    );
    assert_ne!(
        collection.state.lock().unwrap().queries[&key(&request)].owner,
        old
    );
    service
        .rename(&json!({"terminalId":terminal,"title":"new-owner"}))
        .await
        .unwrap();
    let snapshot = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(snapshot["payload"]["terminals"][0]["title"], "new-owner");
    collection
        .unsubscribe(&json!({"workspaceId":"not-the-same-slot"}))
        .await;
    assert_eq!(collection.state.lock().unwrap().queries.len(), 1);
    collection.unsubscribe(&new_request).await;
    assert!(collection.state.lock().unwrap().queries.is_empty());
    service.notify_changed();
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    collection.shutdown();
    assert_eq!(
        collection
            .subscribe(service.clone(), storage, &request)
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    service.shutdown().await;
}

#[tokio::test]
async fn independent_collection_queries_are_bounded_and_exact_cancellation_frees_capacity() {
    let (_home, service, storage, _terminal) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(MAX_QUERIES + 2);
    let collection = TerminalCollections::new(output, watch::channel(false).0);
    for index in 0..MAX_QUERIES {
        collection
            .subscribe(
                service.clone(),
                storage.clone(),
                &json!({"workspaceId":index.to_string()}),
            )
            .await
            .unwrap();
        assert_eq!(
            json(rx.recv().await.unwrap())["payload"]["workspaceId"],
            index.to_string()
        );
    }
    assert_eq!(
        collection
            .subscribe(
                service.clone(),
                storage.clone(),
                &json!({"workspaceId":"overflow"})
            )
            .await
            .unwrap_err()
            .code,
        "CONFLICT"
    );
    // Replacing an existing query is allowed even at capacity.
    collection
        .subscribe(
            service.clone(),
            storage.clone(),
            &json!({"workspaceId":"0"}),
        )
        .await
        .unwrap();
    rx.recv().await.unwrap();
    collection.unsubscribe(&json!({"workspaceId":"0"})).await;
    collection
        .subscribe(service.clone(), storage, &json!({"workspaceId":"overflow"}))
        .await
        .unwrap();
    rx.recv().await.unwrap();
    assert_eq!(collection.state.lock().unwrap().queries.len(), MAX_QUERIES);
    collection.shutdown();
    assert!(collection.state.lock().unwrap().queries.is_empty());
    service.shutdown().await;
}

#[path = "collection_retirement_tests.rs"]
mod collection_retirement_tests;
