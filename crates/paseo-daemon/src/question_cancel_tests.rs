use super::*;
use futures_util::poll;

// A single runtime thread lets us drop the caller after enqueue and before
// the provider driver can poll the permission channel.
#[tokio::test]
async fn abandoned_answer_leaves_the_question_for_cancel_to_resolve_once() {
    timeout(Duration::from_secs(20), exercise())
        .await
        .expect("question cancellation or provider cleanup stalled");
}

async fn exercise() {
    let mut case = Replay::open().await;
    let d = case.f.dispatcher.clone();
    let id = super::super::warm_codex::codex(&case.f).await.id;
    case.f.agent = id.clone();
    let timeline = d.timeline_for_test();
    case.live = timeline.subscribe(&id, None).await.unwrap();
    let mut permissions = timeline.permission_events();
    let start = case
        .send("ask", "question-deny", "interrupt")
        .await
        .unwrap();
    assert_eq!(start["payload"]["accepted"], true);
    let turn = case.event("turn_started").await;
    let frame = permissions.recv().await.unwrap();
    assert_eq!(frame["type"], "agent_permission_request");
    assert_eq!(frame["payload"]["agentId"], id);
    let request = &frame["payload"]["request"];
    assert_eq!(request["name"], "request_user_input");
    let key = request["id"].as_str().unwrap();
    let call = request["metadata"]["itemId"].as_str().unwrap();
    let running = d.manager().get(&id).await.unwrap();
    let tx = case
        .f
        .runs
        .inner
        .active
        .read(&id, |r| r.unwrap().perm_tx.clone())
        .await;
    let decision = |rid: &str| {
        json!({"type":"agent_permission_response","agentId":id,
        "requestId":rid,"response":{"behavior":"deny"}})
    };
    {
        let capacity = tx.capacity();
        let mut answer = Box::pin(tokio::task::unconstrained(d.dispatch(decision(key))));
        assert!(poll!(&mut answer).is_pending());
        assert_eq!(tx.capacity(), capacity - 1);
    }
    // The next reply travels through the same FIFO and fences the abandoned one.
    let missing = |rid: &str, error: &str| {
        json!({"type":"rpc_error","payload":{
        "requestType":"agent_permission_response","requestId":rid,"code":"NOT_FOUND","error":error}})
    };
    assert_eq!(
        d.dispatch(decision("unknown")).await,
        missing("unknown", "Pending permission request not found")
    );
    assert_eq!(
        case.f.runs.pending_permissions(&id).await,
        vec![request.clone()]
    );
    assert_eq!(d.manager().get(&id).await.unwrap(), running);

    let stop = d
        .dispatch(json!({"type":"cancel_agent_request","requestId":"stop","agentId":id}))
        .await;
    assert_eq!(stop["type"], "cancel_agent_response");
    let payload = &stop["payload"];
    assert_eq!(payload["requestId"], "stop");
    assert_eq!(payload["agentId"], id);
    assert_eq!(payload["error"], Value::Null);
    assert_eq!(payload["agent"]["pendingPermissions"], json!([]));
    assert!(tx.is_closed());
    assert_eq!(
        *permissions.recv().await.unwrap(),
        json!({
        "type":"agent_permission_resolved","payload":{"agentId":id,"requestId":key,
        "resolution":{"behavior":"deny","interrupt":true}}})
    );
    assert_eq!(
        d.dispatch(decision(key)).await,
        missing(key, "No active run waiting for permission")
    );
    assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
    assert!(matches!(
        permissions.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));

    // The stop owner and driver can publish the terminal and dismissal in either order.
    while let Some(frame) = case.live.recv().now_or_never() {
        let frame = frame.unwrap();
        let event = &frame["payload"]["event"];
        match event["type"].as_str().unwrap() {
            "timeline" | "permission_requested" | "permission_resolved" => continue,
            "turn_canceled" => {
                assert_eq!(event["turnId"], turn);
                case.terminals.push((turn.clone(), "turn_canceled".into()));
            }
            other => panic!("unexpected event {other}"),
        }
    }
    assert_eq!(case.terminals.len(), 1);
    case.settled(1).await;
    assert_eq!(
        d.manager().get(&id).await.unwrap().revision,
        running.revision + 1
    );
    let page = d.storage().timelines.tail(&id, 16).await.unwrap();
    let history: Vec<_> = page
        .rows
        .iter()
        .map(|row| &row.entry.item)
        .filter(|item| item["callId"] == call)
        .map(|item| item["status"].as_str().unwrap())
        .collect();
    assert_eq!(history, ["running", "canceled"]);
    d.shutdown().await;
}
