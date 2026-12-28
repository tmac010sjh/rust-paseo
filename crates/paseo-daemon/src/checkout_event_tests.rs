use super::*;
use crate::transport::SessionFrame;
use paseo_git::GitService;
use paseo_storage::JsonRegistry;
use std::time::Duration;
use tokio::{process::Command, time::timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn full_owner_output_closes_only_that_connection_and_release_fences_replay() {
    let home = tempfile::tempdir().unwrap();
    let output = Command::new("/usr/bin/git")
        .args(["init", "-q", "-b", "main"])
        .arg(home.path())
        .output()
        .await
        .unwrap();
    assert!(output.status.success());
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    registry.upsert(json!({"workspaceId":"a","cwd":home.path(),"kind":"local_checkout","branch":"main","archivedAt":null})).await.unwrap();
    let git = tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap();
    let pipeline = CheckoutPipeline::new(crate::git_execution::GitExecution::new(git), registry);
    let slow = CheckoutEvents::new();
    let healthy = CheckoutEvents::new();
    let (slow_output, _slow_receiver) = SessionOutput::channel(1);
    let (healthy_output, mut receiver) = SessionOutput::channel(16);
    let slow_stopping = watch::channel(false).0;
    let healthy_stopping = watch::channel(false).0;
    slow.start(
        pipeline.clone(),
        slow_output.clone(),
        slow_stopping.clone(),
        false,
    );
    healthy.start(
        pipeline.clone(),
        healthy_output.clone(),
        healthy_stopping.clone(),
        false,
    );
    let request = json!({"type":"session.events.set_subscription.request","requestId":"subscribe","events":["checkout_status_update"]});
    slow.control(&pipeline, &slow_output, &slow_stopping, &request)
        .unwrap();
    healthy
        .control(&pipeline, &healthy_output, &healthy_stopping, &request)
        .unwrap();
    let SessionFrame::Json(ack) = receiver.recv().await.unwrap() else {
        panic!("ACK must be JSON")
    };
    let id = ack["payload"]["subscriptionId"].as_str().unwrap();
    assert_eq!(ack["type"], "session.events.set_subscription.response");
    let update = timeout(Duration::from_secs(10), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    let SessionFrame::Json(update) = update else {
        panic!("status must be JSON")
    };
    assert_eq!(update["payload"]["subscriptionId"], id);
    timeout(Duration::from_secs(10), async {
        while !*slow_stopping.borrow() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(!*healthy_stopping.borrow());
    slow.shutdown();
    healthy.control(&pipeline, &healthy_output, &healthy_stopping,
        &json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})).unwrap();
    let SessionFrame::Json(released) = receiver.recv().await.unwrap() else {
        panic!("release must be JSON")
    };
    assert_eq!(released["type"], "subscription.release.response");
    // Waking the worker after release cannot enqueue an old-owner replay.
    pipeline.invalidate();
    assert!(
        timeout(Duration::from_millis(650), receiver.recv())
            .await
            .is_err()
    );
    assert!(!*healthy_stopping.borrow());
    healthy.shutdown();
    pipeline.shutdown();
}

#[tokio::test]
async fn child_controls_ack_before_push_release_one_owner_and_legacy_replace_the_slot() {
    let home = tempfile::tempdir().unwrap();
    let registry = JsonRegistry::open(home.path().join("workspaces.json"), "workspaceId")
        .await
        .unwrap();
    let git = tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap();
    let pipeline = CheckoutPipeline::new(crate::git_execution::GitExecution::new(git), registry);
    for legacy in [false, true] {
        let events = CheckoutEvents::new();
        let (output, mut receiver) = SessionOutput::channel(16);
        let stopping = watch::channel(false).0;
        let (children, source) = tokio::sync::broadcast::channel(8);
        events.start(pipeline.clone(), output.clone(), stopping.clone(), legacy);
        events.start_children(
            source,
            output.clone(),
            stopping.clone(),
            ChildCapabilities {
                projected: true,
                ..Default::default()
            },
        );
        let mut ids = vec![];
        for n in 0..2 {
            events.control(&pipeline, &output, &stopping, &json!({
                "type":"session.events.set_subscription.request", "requestId":format!("subscribe-{n}"),
                "events":["agent.provider_subagents.update"]
            })).unwrap();
            // No publication can overtake the ACK enqueued inside control's fence.
            let SessionFrame::Json(ack) = receiver.recv().await.unwrap() else {
                panic!("JSON ACK")
            };
            assert_eq!(ack["type"], "session.events.set_subscription.response");
            ids.push(
                ack["payload"]["subscriptionId"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        let wire = |id: &str| {
            Arc::new(reply(
                "agent.provider_subagents.update",
                json!({"kind":"remove","parentAgentId":"parent","subagentId":id}),
            ))
        };
        children.send(wire("before-release")).unwrap();
        let mut delivered = vec![];
        for _ in 0..if legacy { 1 } else { 2 } {
            let SessionFrame::Json(message) = timeout(Duration::from_secs(2), receiver.recv())
                .await
                .unwrap()
                .unwrap()
            else {
                panic!("JSON delta")
            };
            delivered.push(message["payload"]["subscriptionId"].clone());
        }
        if legacy {
            assert_eq!(delivered, [Value::Null]);
            assert_eq!(events.owners.lock().unwrap().subscriptions.len(), 1);
        } else {
            delivered.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            let mut expected = ids.iter().map(|id| json!(id)).collect::<Vec<_>>();
            expected.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
            assert_eq!(delivered, expected);
        }
        events.control(&pipeline, &output, &stopping, &json!({"type":"subscription.release.request","requestId":"release","subscriptionId":ids[0]})).unwrap();
        children.send(wire("after-release")).unwrap();
        let SessionFrame::Json(ack) = receiver.recv().await.unwrap() else {
            panic!("release ACK")
        };
        assert_eq!(ack["type"], "subscription.release.response");
        let SessionFrame::Json(message) = timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap()
        else {
            panic!("surviving owner")
        };
        assert_eq!(message["payload"]["subagentId"], "after-release");
        assert_eq!(
            message["payload"]["subscriptionId"],
            if legacy { Value::Null } else { json!(ids[1]) }
        );
        assert!(receiver.try_recv().is_err());
        assert!(!*stopping.borrow());
        events.shutdown();
        stopping.send_replace(true);
    }
    pipeline.shutdown();
}

#[tokio::test]
async fn lagged_child_stream_closes_only_that_connection_and_healthy_stream_continues() {
    let slow = CheckoutEvents::new();
    let healthy = CheckoutEvents::new();
    let (children, stale) = tokio::sync::broadcast::channel(1);
    let wire = Arc::new(reply(
        "agent.provider_subagents.update",
        json!({"kind":"remove","parentAgentId":"parent","subagentId":"child"}),
    ));
    children.send(wire.clone()).unwrap();
    children.send(wire.clone()).unwrap();
    let current = children.subscribe();
    let (slow_output, mut slow_rx) = SessionOutput::channel(8);
    let (healthy_output, mut healthy_rx) = SessionOutput::channel(8);
    let slow_stopping = watch::channel(false).0;
    let healthy_stopping = watch::channel(false).0;
    let mut stopped = slow_stopping.subscribe();
    let caps = ChildCapabilities {
        provider_subagents: true,
        ..Default::default()
    };
    slow.owners.lock().unwrap().legacy = true;
    healthy.owners.lock().unwrap().legacy = true;
    slow.start_children(stale, slow_output, slow_stopping.clone(), caps);
    healthy.start_children(current, healthy_output, healthy_stopping.clone(), caps);
    timeout(Duration::from_secs(2), stopped.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*slow_stopping.borrow());
    assert!(!*healthy_stopping.borrow());
    children.send(wire.clone()).unwrap();
    let SessionFrame::Json(message) = timeout(Duration::from_secs(2), healthy_rx.recv())
        .await
        .unwrap()
        .unwrap()
    else {
        panic!("healthy delta")
    };
    assert_eq!(message, *wire);
    assert!(slow_rx.try_recv().is_err());
    assert!(!*healthy_stopping.borrow());
    slow.shutdown();
    healthy.shutdown();
    healthy_stopping.send_replace(true);
}

#[test]
fn released_child_event_delivery_matches_120_modern_legacy_capability_vectors() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/child-events-oracle.json"
    ))
    .unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 120);
    for case in cases {
        let caps = case["caps"].as_array().unwrap();
        let has = |cap: &str| caps.iter().any(|value| value == cap);
        let mut owners = Owners {
            legacy: case["modern"] == false,
            child_caps: ChildCapabilities {
                provider_subagents: has("provider_subagents"),
                projected: has("projected_subagent_timeline"),
                notifications: has("timeline_notifications"),
                switches: false,
            },
            ..Owners::default()
        };
        for index in 0..case["wanted"].as_u64().unwrap() {
            owners.subscriptions.insert(
                format!("owner-{index}"),
                Owner {
                    children: true,
                    ..Owner::default()
                },
            );
        }
        let update = &case["update"];
        let payload = match update["type"].as_str().unwrap() {
            "upsert" => json!({"kind":"upsert","subagent":update["subagent"]}),
            "timeline" => {
                json!({"kind":"timeline","parentAgentId":update["parentAgentId"],"subagentId":update["subagentId"],"provider":update["provider"],"item":update["row"]["item"],"timestamp":update["row"]["timestamp"],"seq":update["row"]["seq"],"epoch":update["epoch"]})
            }
            "remove" => {
                json!({"kind":"remove","parentAgentId":update["parentAgentId"],"subagentId":update["subagentId"]})
            }
            _ => unreachable!(),
        };
        let wire = reply("agent.provider_subagents.update", payload);
        let (output, mut receiver) = SessionOutput::channel(8);
        emit_child(&owners, &output, &wire).unwrap();
        let mut messages = vec![];
        while let Ok(frame) = receiver.try_recv() {
            let SessionFrame::Json(message) = frame else {
                panic!("child JSON");
            };
            let _: paseo_protocol::ProviderSubagentUpdate =
                serde_json::from_value(message.clone()).unwrap();
            messages.push(message);
        }
        let mut expected = case["messages"].as_array().unwrap().clone();
        let order = |message: &Value| {
            message["payload"]["subscriptionId"]
                .as_str()
                .unwrap_or("")
                .to_owned()
        };
        messages.sort_by_key(order);
        expected.sort_by_key(order);
        assert_eq!(messages, expected, "{case}");
    }
}

#[tokio::test]
async fn child_release_and_slow_connection_fences_preserve_other_owners() {
    let owners = Arc::new(Mutex::new(Owners {
        child_caps: ChildCapabilities {
            projected: true,
            ..ChildCapabilities::default()
        },
        ..Owners::default()
    }));
    {
        let mut o = owners.lock().unwrap();
        for id in ["a", "b"] {
            o.subscriptions.insert(
                id.into(),
                Owner {
                    children: true,
                    ..Owner::default()
                },
            );
        }
    }
    let (output, mut receiver) = SessionOutput::channel(8);
    let wire = reply(
        "agent.provider_subagents.update",
        json!({"kind":"remove","parentAgentId":"parent","subagentId":"child"}),
    );
    {
        let mut o = owners.lock().unwrap();
        o.subscriptions.remove("a");
        output
            .try_send(reply(
                "subscription.release.response",
                json!({"requestId":"release","subscriptionId":"a"}),
            ))
            .unwrap();
        emit_child(&o, &output, &wire).unwrap();
    }
    let SessionFrame::Json(ack) = receiver.recv().await.unwrap() else {
        panic!()
    };
    assert_eq!(ack["type"], "subscription.release.response");
    let SessionFrame::Json(message) = receiver.recv().await.unwrap() else {
        panic!()
    };
    assert_eq!(message["payload"]["subscriptionId"], "b");
    assert!(receiver.try_recv().is_err());
    let (full, _blocked) = SessionOutput::channel(1);
    full.try_send(json!({})).unwrap();
    assert!(emit_child(&owners.lock().unwrap(), &full, &wire).is_err());
    emit_child(&owners.lock().unwrap(), &output, &wire).unwrap();
    assert!(receiver.try_recv().is_ok());
    owners.lock().unwrap().closed = true;
    emit_child(&owners.lock().unwrap(), &output, &wire).unwrap();
    assert!(receiver.try_recv().is_err());
}

#[path = "subscription_failure_tests.rs"]
mod subscription_failure_tests;
