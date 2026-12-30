use super::*;
use crate::dispatch::SessionDispatcher;
use crate::transport::{SessionFrame, SessionOutput};
use std::time::Duration;
use tokio::time::timeout;

fn json(frame: SessionFrame) -> Value {
    match frame {
        SessionFrame::Json(value) => value,
        SessionFrame::Stream(stream) => {
            let mut envelope: Value =
                serde_json::from_str(&stream.render(usize::MAX).unwrap()).unwrap();
            envelope["message"].take()
        }
        SessionFrame::Binary(_) => panic!("unexpected binary frame"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_directory_subscriptions_snapshot_stream_updates_and_release() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()},"title":"before"
        }))
        .await["payload"]["workspace"]
        .clone();
    let agent_id = "00000000-0000-4000-8000-000000000881";
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request","requestId":"agent","agentId":agent_id,
            "workspaceId":workspace["id"],"config":{"provider":"pi","cwd":cwd.path(),"title":"seed"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");

    let (output, mut rx) = SessionOutput::channel(32);
    let context = SessionContext::with_ownership(output, false, true);
    assert!(
        dispatcher
            .dispatch_session(
                json!({
                    "type":"fetch_agents_request","requestId":"agents","subscribe":{},
                    "filter":{"workspaceId":workspace["id"]}
                }),
                &context
            )
            .await
            .is_none()
    );
    let agents = json(rx.recv().await.unwrap());
    assert_eq!(agents["type"], "fetch_agents_response");
    assert_eq!(agents["payload"]["entries"].as_array().unwrap().len(), 1);
    let agent_subscription = agents["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();

    assert!(dispatcher.dispatch_session(json!({
        "type":"fetch_workspaces_request","requestId":"workspaces","subscribe":{"subscriptionId":"legacy-value"}
    }), &context).await.is_none());
    let workspaces = json(rx.recv().await.unwrap());
    assert_eq!(workspaces["type"], "fetch_workspaces_response");
    assert_eq!(workspaces["payload"]["entries"][0]["id"], workspace["id"]);
    let workspace_subscription = workspaces["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(
        workspace_subscription, "legacy-value",
        "owned hosts assign subscription IDs"
    );

    let second = dispatcher.dispatch(json!({
        "type":"agent.create.request","requestId":"second","agentId":"00000000-0000-4000-8000-000000000882",
        "workspaceId":workspace["id"],"config":{"provider":"pi","cwd":cwd.path(),"title":"arrived"}
    })).await;
    assert_eq!(second["type"], "agent.create.response", "{second}");
    let update = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let message = json(rx.recv().await.unwrap());
            if message["type"] == "agent_update"
                && message["payload"]["agent"]["id"] == "00000000-0000-4000-8000-000000000882"
            {
                break message;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(update["payload"]["kind"], "upsert");
    assert_eq!(update["payload"]["subscriptionId"], agent_subscription);

    // Agent and workspace observers run independently. Drain both before
    // asserting anything about the next ACK on the shared connection.
    let token = dispatcher.manager().begin_run(agent_id).await.unwrap();
    for (agent_status, workspace_status) in [("running", "running"), ("idle", "done")] {
        if agent_status == "idle" {
            dispatcher
                .manager()
                .finish_run(agent_id, token)
                .await
                .unwrap();
        }
        timeout(Duration::from_secs(3), async {
            let (mut agent_seen, mut workspace_seen) = (false, false);
            while !agent_seen || !workspace_seen {
                let message = json(rx.recv().await.unwrap());
                let payload = &message["payload"];
                match message["type"].as_str() {
                    Some("agent_update") => {
                        assert_eq!(payload["subscriptionId"], agent_subscription);
                        assert_eq!(payload["agent"]["id"], agent_id);
                        assert_eq!(payload["agent"]["status"], agent_status);
                        agent_seen = true;
                    }
                    Some("workspace_update") => {
                        assert_eq!(payload["subscriptionId"], workspace_subscription);
                        assert_eq!(payload["workspace"]["id"], workspace["id"]);
                        assert_eq!(payload["workspace"]["status"], workspace_status);
                        workspace_seen = true;
                    }
                    _ => panic!("unexpected directory message: {message}"),
                }
            }
        })
        .await
        .unwrap();
    }
    let archived = dispatcher
        .dispatch(json!({
            "type":"archive_agent_request","requestId":"archive","agentId":agent_id
        }))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    // Archival first cancels outstanding work. The observer can see that
    // intermediate idle commit before the durable archive marker.
    let removed = timeout(Duration::from_secs(3), async {
        loop {
            let message = json(rx.recv().await.unwrap());
            assert_eq!(message["type"], "agent_update");
            assert_eq!(message["payload"]["subscriptionId"], agent_subscription);
            if message["payload"]["kind"] == "remove" {
                break message;
            }
            assert_eq!(message["payload"]["agent"]["id"], agent_id);
            assert_eq!(message["payload"]["agent"]["status"], "idle");
        }
    })
    .await
    .unwrap();
    assert_eq!(removed["payload"]["agentId"], agent_id);

    assert!(dispatcher.dispatch_session(json!({
        "type":"subscription.release.request","requestId":"release","subscriptionId":agent_subscription
    }), &context).await.is_none());
    let released = json(rx.recv().await.unwrap());
    assert_eq!(
        released,
        json!({"type":"subscription.release.response","payload":{"requestId":"release","subscriptionId":agent_subscription}})
    );
    context.shutdown();
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn directory_sync_requests_fall_back_to_full_snapshot_without_claiming_sync_support() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let created = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()}
        }))
        .await;
    assert_eq!(created["type"], "workspace.create.response");
    let response = dispatcher
        .dispatch(json!({
            "type":"fetch_workspaces_request","requestId":"sync",
            "sync":{"generation":"expired","afterSeq":42}
        }))
        .await;
    assert_eq!(response["type"], "fetch_workspaces_response", "{response}");
    assert_eq!(response["payload"]["entries"].as_array().unwrap().len(), 1);
    assert!(response["payload"]["sync"].is_null());
    assert_eq!(
        dispatcher.initial_state()["payload"]["features"]["directorySync"],
        false
    );
    dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_directory_replacement_release_and_storage_removals() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let workspace = dispatcher
        .dispatch(json!({
            "type":"workspace.create.request","requestId":"workspace",
            "source":{"kind":"directory","path":cwd.path()},"title":"Seed"
        }))
        .await["payload"]["workspace"]["id"]
        .clone();
    let agent_id = "00000000-0000-4000-8000-000000000883";
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request","requestId":"seed","agentId":agent_id,
            "workspaceId":workspace,
            "config":{"provider":"pi","cwd":cwd.path(),"title":"Seed"}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let (output, mut rx) = SessionOutput::channel(16);
    let context = SessionContext::new(output, false);
    for (id, filter, size) in [
        ("legacy:1", json!({}), 1),
        ("legacy:2", json!({"workspaceId":"different"}), 0),
        ("legacy:2", json!({}), 1),
    ] {
        assert!(
            dispatcher
                .dispatch_session(
                    json!({
                        "type":"fetch_agents_request","requestId":"list","filter":filter,
                        "subscribe":{"subscriptionId":id}
                    }),
                    &context
                )
                .await
                .is_none()
        );
        let result = json(rx.recv().await.unwrap());
        assert_eq!(result["payload"]["subscriptionId"], id);
        assert_eq!(result["payload"]["entries"].as_array().unwrap().len(), size);
        assert_eq!(context.directories.lock().unwrap().len(), 1);
    }
    assert!(dispatcher.dispatch_session(json!({
        "type":"fetch_workspaces_request","requestId":"ws","subscribe":{"subscriptionId":"legacy:ws"}
    }), &context).await.is_none());
    let response = json(rx.recv().await.unwrap());
    assert_eq!(response["payload"]["entries"][0]["id"], workspace);
    dispatcher.storage().agents.remove(agent_id).await.unwrap();
    let event = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        event,
        json!({"type":"agent_update","payload":{"kind":"remove","agentId":agent_id}})
    );
    dispatcher
        .storage()
        .workspaces
        .remove(workspace.as_str().unwrap())
        .await
        .unwrap();
    let event = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(event["type"], "workspace_update");
    assert_eq!(event["payload"]["kind"], "remove");
    assert_eq!(event["payload"]["id"], workspace);
    assert!(event["payload"].get("subscriptionId").is_none());
    for id in ["legacy:ws", "legacy:2"] {
        assert!(context.release(&json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})).unwrap());
        assert_eq!(
            json(rx.recv().await.unwrap())["payload"]["subscriptionId"],
            id
        );
    }
    assert!(context.directories.lock().unwrap().is_empty());
    context.shutdown();
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn directory_capacity_is_checked_before_ack_and_recovered_on_release() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(2);
    let context = SessionContext::with_ownership(output, false, true);
    let request =
        json!({"type":"workspace.label.list.request","requestId":"labels","subscribe":{}});
    let mut last = Value::Null;
    for _ in 0..32 {
        assert!(
            dispatcher
                .dispatch_session(request.clone(), &context)
                .await
                .is_none()
        );
        last = json(rx.recv().await.unwrap())["payload"]["subscriptionId"].clone();
    }
    let error = dispatcher
        .dispatch_session(request.clone(), &context)
        .await
        .unwrap();
    assert_eq!(error["payload"]["code"], "CONFLICT");
    assert!(rx.try_recv().is_err());
    assert!(context.release(&json!({"type":"subscription.release.request","requestId":"release","subscriptionId":last})).unwrap());
    assert_eq!(
        json(rx.recv().await.unwrap())["type"],
        "subscription.release.response"
    );
    assert!(
        dispatcher
            .dispatch_session(request, &context)
            .await
            .is_none()
    );
    assert_eq!(
        json(rx.recv().await.unwrap())["type"],
        "workspace.label.list.response"
    );
    context.shutdown();
    assert!(context.directories.lock().unwrap().is_empty());
    dispatcher.shutdown().await;
}

#[test]
fn legacy_rewind_cursors_decode_only_the_released_positive_decimal_suffix() {
    let (output, _rx) = SessionOutput::channel(1);
    let context = SessionContext::new(output, false);
    for (epoch, expected, count) in [
        ("offline", "offline", 0),
        ("offline.r1", "offline", 1),
        ("offline.r12", "offline", 12),
        ("offline.r1.r2", "offline.r1", 2),
        ("offline.r0", "offline.r0", 0),
        ("offline.r01", "offline.r01", 0),
        ("offline.r+1", "offline.r+1", 0),
        ("offline.r-1", "offline.r-1", 0),
    ] {
        let mut cursor = json!({"epoch":epoch,"seq":4});
        context.normalize_timeline_cursor(&mut cursor);
        assert_eq!(
            cursor,
            json!({"epoch":expected,"seq":4,"retirementCount":count})
        );
    }
    context.timeline_rewind_operations.set(true).unwrap();
    let mut modern = json!({"epoch":"offline.r12","seq":4});
    context.normalize_timeline_cursor(&mut modern);
    assert_eq!(modern, json!({"epoch":"offline.r12","seq":4}));
}

#[tokio::test]
async fn c2_ack_binary_and_shared_stream_use_one_fifo() {
    let (_home, timeline) = fixture().await;
    let (a_tx, mut a_rx) = SessionOutput::channel(8);
    let a = SessionContext::new(a_tx.clone(), false);
    let (b_tx, mut b_rx) = SessionOutput::channel(8);
    let b = SessionContext::new(b_tx, false);
    a.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    b.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    a_tx.try_send_binary(vec![1, 2, 3]).unwrap();
    timeline.publish(AGENT, event()).await.unwrap();
    assert!(matches!(a_rx.recv().await.unwrap(), SessionFrame::Json(_)));
    assert!(matches!(
        a_rx.recv().await.unwrap(),
        SessionFrame::Binary(_)
    ));
    assert!(matches!(b_rx.recv().await.unwrap(), SessionFrame::Json(_)));
    let SessionFrame::Stream(a_frame) = a_rx.recv().await.unwrap() else {
        panic!("stream")
    };
    let SessionFrame::Stream(b_frame) = b_rx.recv().await.unwrap() else {
        panic!("stream")
    };
    assert!(Arc::ptr_eq(&a_frame.capsule, &b_frame.capsule));
    assert!(!Arc::ptr_eq(&a_frame.subscription, &b_frame.subscription));
    let weak = Arc::downgrade(&a_frame.capsule);
    drop((a_frame, b_frame));
    a.shutdown();
    b.shutdown();
    assert!(weak.upgrade().is_none());
}

const AGENT: &str = "00000000-0000-4000-8000-000000000888";
async fn fixture() -> (tempfile::TempDir, DurableTimeline) {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
    assert_eq!(response["type"], "agent.create.response", "{response}");
    (
        home,
        DurableTimeline::new(
            dispatcher.storage().snapshot(),
            dispatcher.manager().clone(),
        ),
    )
}
fn subscribe(ids: Value) -> Value {
    json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":ids})
}
fn event() -> Value {
    json!({"type":"timeline","provider":"pi","item":{"type":"assistant_message","text":"hello"}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_session_stops_without_blocking_healthy_session_or_writer() {
    let (_home, timeline) = fixture().await;
    let (slow_tx, _slow_rx) = SessionOutput::channel(1);
    let slow = SessionContext::new(slow_tx, false);
    let mut stopped = slow.stopping.subscribe();
    slow.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    // The unread ack occupies its entire queue. Delivery of the next event
    // closes this owner instead of waiting for that client to start reading.
    let (fast_tx, mut fast_rx) = SessionOutput::channel(8);
    let fast = SessionContext::new(fast_tx, false);
    fast.subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    let ack = json(fast_rx.recv().await.unwrap());
    timeline.publish(AGENT, event()).await.unwrap();
    timeout(Duration::from_secs(3), stopped.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stopped.borrow());
    let row = json(
        timeout(Duration::from_secs(3), fast_rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        row["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    assert_eq!(row["payload"]["seq"], 1);
    assert!(!*fast.stopping.borrow());
    slow.shutdown();
    assert!(slow.tasks.lock().unwrap().is_empty());
    timeline.publish(AGENT, event()).await.unwrap();
    assert_eq!(json(fast_rx.recv().await.unwrap())["payload"]["seq"], 2);
    fast.shutdown();
    assert!(fast.tasks.lock().unwrap().is_empty());
    drop(fast);
    assert!(
        timeout(Duration::from_secs(3), fast_rx.recv())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_replacement_preserves_old_owner_and_shutdown_rejects_new_tasks() {
    let (_home, timeline) = fixture().await;
    let (output, mut rx) = SessionOutput::channel(8);
    let context = SessionContext::new(output, false);
    context
        .subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap();
    let ack = json(rx.recv().await.unwrap());
    let error = context
        .subscribe(&timeline, &subscribe(json!([AGENT, "missing-agent"])))
        .await
        .unwrap_err();
    assert_eq!(error.code, "NOT_FOUND");
    timeline.publish(AGENT, event()).await.unwrap();
    let row = json(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(
        row["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    context.shutdown();
    let error = context
        .subscribe(&timeline, &subscribe(json!([AGENT])))
        .await
        .unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert!(context.tasks.lock().unwrap().is_empty());
}

#[cfg(test)]
#[path = "timeline_session_boundary_tests.rs"]
mod timeline_session_boundary_tests;

#[path = "session_release_tests.rs"]
mod session_release_tests;
#[path = "directory_subscription_failure_tests.rs"]
mod subscription_failure_tests;
