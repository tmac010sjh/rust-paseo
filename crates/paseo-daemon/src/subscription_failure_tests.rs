//! Local connection ownership, lag and acknowledgement barriers.
use super::*;
use tokio::sync::broadcast;

async fn pipeline(home: &std::path::Path) -> CheckoutPipeline {
    let registry = JsonRegistry::open(home.join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    let git = tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap();
    CheckoutPipeline::new(crate::git_execution::GitExecution::new(git), registry)
}

fn request() -> Value {
    json!({"type":"session.events.set_subscription.request","requestId":"watch",
        "events":["script_status_update","agent.provider_subagents.update","providers_snapshot_update"]})
}

#[tokio::test]
async fn owner_capacity_rejects_before_ack_and_release_allows_one_replacement() {
    let home = tempfile::tempdir().unwrap();
    let pipeline = pipeline(home.path()).await;
    let events = CheckoutEvents::new();
    let (output, mut rx) = SessionOutput::channel(4);
    let stop = watch::channel(false).0;
    let subscribe = || events.control(&pipeline, &output, &stop, &request());
    let mut ids = std::collections::HashSet::new();
    for _ in 0..32 {
        subscribe().unwrap();
        let SessionFrame::Json(ack) = rx.recv().await.unwrap() else {
            panic!("missing ack")
        };
        assert_eq!(ack["type"], "session.events.set_subscription.response");
        assert!(
            ids.insert(
                ack["payload"]["subscriptionId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            )
        );
    }
    let err = subscribe().unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Too many event subscriptions")
    );
    assert!(!*stop.borrow());
    assert!(rx.try_recv().is_err());
    let old = ids.iter().next().unwrap();
    events.control(&pipeline,&output,&stop,&json!({"type":"subscription.release.request","requestId":"release","subscriptionId":old})).unwrap();
    subscribe().unwrap();
    for kind in [
        "subscription.release.response",
        "session.events.set_subscription.response",
    ] {
        let SessionFrame::Json(ack) = rx.recv().await.unwrap() else {
            panic!("missing ack")
        };
        assert_eq!(ack["type"], kind);
        assert_eq!(
            ack["payload"]["subscriptionId"] == *old,
            kind == "subscription.release.response"
        );
    }
    events.shutdown();
    events
        .emit_server_info(&output, json!({"type":"status"}))
        .unwrap();
    assert!(rx.try_recv().is_err());
    assert!(events.owners.lock().unwrap().subscriptions.is_empty());
    assert_eq!(
        subscribe().unwrap_err().message.as_ref(),
        "Session is closing"
    );
    pipeline.shutdown();
}

#[tokio::test]
async fn a_full_connection_cannot_lose_an_ack_or_delta_silently() {
    let home = tempfile::tempdir().unwrap();
    let pipeline = pipeline(home.path()).await;
    for kind in [
        "ack",
        "child",
        "script",
        "providers",
        "script-lag",
        "providers-lag",
    ] {
        let events = CheckoutEvents::new();
        let (output, mut rx) = SessionOutput::channel(1);
        let (stop, mut stopping) = watch::channel(false);
        events
            .control(&pipeline, &output, &stop, &request())
            .unwrap();
        let (source, changes) = broadcast::channel(1);
        let (_projects, projects) = broadcast::channel(1);
        let (_permissions, permissions) = broadcast::channel(1);
        match kind {
            "ack" => {
                drop(changes);
                let error = events
                    .control(&pipeline, &output, &stop, &request())
                    .unwrap_err();
                assert_eq!(
                    (error.code, error.message.as_ref()),
                    ("CONFLICT", "Session output queue is full")
                );
            }
            "child" => events.start_children(
                changes,
                output.clone(),
                stop.clone(),
                ChildCapabilities::default(),
            ),
            "script" | "script-lag" => events.start_scripts(changes, output.clone(), stop.clone()),
            _ => {
                events.start_directory(projects, changes, permissions, output.clone(), stop.clone())
            }
        }
        if kind != "ack" {
            let event = match kind {
                "child" => "agent.provider_subagents.update",
                "script" | "script-lag" => "script_status_update",
                _ => "providers_snapshot_update",
            };
            let msg = Arc::new(json!({"type":event,"payload":{}}));
            source.send(msg.clone()).unwrap();
            if kind.ends_with("lag") {
                source.send(msg).unwrap();
            }
        }
        timeout(Duration::from_secs(3), stopping.wait_for(|value| *value))
            .await
            .unwrap()
            .unwrap();
        let SessionFrame::Json(ack) = rx.recv().await.unwrap() else {
            panic!("lost ack")
        };
        assert_eq!(ack["type"], "session.events.set_subscription.response");
        events.shutdown();
        assert!(rx.try_recv().is_err());
        assert_eq!(source.receiver_count(), 0);
        assert!(events.owners.lock().unwrap().subscriptions.is_empty());
    }
    pipeline.shutdown();
}

#[tokio::test]
async fn shutdown_fences_already_spawned_consumers_before_first_poll() {
    let home = tempfile::tempdir().unwrap();
    let pipeline = pipeline(home.path()).await;
    for closed in [true, false] {
        let events = CheckoutEvents::new();
        let (output, mut rx) = SessionOutput::channel(8);
        let stop = watch::channel(!closed).0;
        events
            .control(&pipeline, &output, &stop, &request())
            .unwrap();
        rx.recv().await.unwrap();
        let (source, _) = broadcast::channel(4);
        let (_projects, projects) = broadcast::channel(1);
        let (_permissions, permissions) = broadcast::channel(1);
        events.start(pipeline.clone(), output.clone(), stop.clone(), false);
        events.start_children(
            source.subscribe(),
            output.clone(),
            stop.clone(),
            ChildCapabilities::default(),
        );
        events.start_scripts(source.subscribe(), output.clone(), stop.clone());
        if closed {
            events.start_directory(
                projects,
                source.subscribe(),
                permissions,
                output.clone(),
                stop.clone(),
            );
            events.shutdown();
        }
        source
            .send(Arc::new(
                json!({"type":"providers_snapshot_update","payload":{}}),
            ))
            .unwrap();
        timeout(Duration::from_secs(3), source.closed())
            .await
            .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(*stop.borrow(), !closed);
        events.shutdown();
    }
    pipeline.shutdown();
}
