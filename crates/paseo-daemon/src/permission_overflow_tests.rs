use super::*;
use std::collections::BTreeSet;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overflowing_a_live_permission_queue_resolves_every_owner_once_and_reaps_the_peer() {
    timeout(Duration::from_secs(30), exercise())
        .await
        .expect("permission drain stalled");
}

async fn exercise() {
    let mut case = Replay::open().await;
    let d = case.f.dispatcher.clone();
    let id = case.f.agent.clone();
    let peer = case.f.home.path().join("claude-peer");
    let marker = r#"            if text == "question-claude":"#;
    // The peer holds its last request until all existing requests are observable.
    let burst = r#"            if text == 'overflow':
                for index in range(17):
                    if index == 16:
                        audit_gate('full')
                    emit({'type':'control_request', 'request_id':f'ask-{index}',
                          'request':{'subtype':'can_use_tool', 'tool_name':'Read', 'input':{'index':index}}})
                continue
"#;
    let source = std::fs::read_to_string(&peer).unwrap();
    assert_eq!(source.matches(marker).count(), 1);
    std::fs::write(peer, source.replace(marker, &format!("{burst}{marker}"))).unwrap();
    let mut permissions = d.timeline_for_test().permission_events();
    let ack = case.send("owner", "overflow", "interrupt").await.unwrap();
    assert_eq!(ack["payload"]["accepted"], true);
    let mut gate = case.gate("full").await;
    let turn = case.event("turn_started").await;
    let running = d.manager().get(&id).await.unwrap();
    let mut pending = BTreeSet::new();
    for i in 0..16 {
        let frame = permissions.recv().await.unwrap();
        assert_eq!(frame["type"], "agent_permission_request");
        let req = &frame["payload"]["request"];
        assert_eq!(req["id"], format!("ask-{i}"));
        assert_eq!(req["input"], json!({"index":i}));
        assert!(pending.insert(req["id"].as_str().unwrap().to_owned()));
    }
    assert_eq!(
        d.pending_permissions().await["permissions"]
            .as_array()
            .unwrap()
            .len(),
        16
    );
    gate.write_all(b"G").await.unwrap();
    for _ in 0..16 {
        let frame = permissions.recv().await.unwrap();
        assert_eq!(frame["type"], "agent_permission_resolved");
        let p = &frame["payload"];
        assert_eq!(p["agentId"], id);
        assert!(pending.remove(p["requestId"].as_str().unwrap()));
        assert_eq!(p["resolution"], json!({"behavior":"deny","interrupt":true}));
    }
    assert!(pending.is_empty());
    let summary =
        "[PROVIDER_PERMISSION_OVERFLOW] Provider pending permission queue exceeded its limit";
    loop {
        let frame = case.live.recv().await.unwrap();
        let event = &frame["payload"]["event"];
        match event["type"].as_str().unwrap() {
            "permission_requested" | "permission_resolved" | "timeline" => continue,
            "turn_failed" => {
                assert_eq!(event["turnId"], turn);
                assert_eq!(event["code"], "PROVIDER_PERMISSION_OVERFLOW");
                assert_eq!(event["error"], summary);
                case.terminals.push((turn, "turn_failed".into()));
                break;
            }
            other => panic!("unexpected event {other}"),
        }
    }
    case.settled(1).await;
    let settled = d.manager().get(&id).await.unwrap();
    assert_eq!(settled.revision, running.revision + 1);
    assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
    let late=d.dispatch(json!({"type":"agent_permission_response","agentId":id,"requestId":"ask-0","response":{"behavior":"allow"}})).await;
    assert_eq!(
        late,
        json!({"type":"rpc_error","payload":{"requestType":"agent_permission_response","requestId":"ask-0","code":"NOT_FOUND","error":"No active run waiting for permission"}})
    );
    assert!(case.f.logs("permission_reply").await.is_empty());
    case.cancel().await;
    assert_eq!(d.manager().get(&id).await.unwrap(), settled);
    let answer = d
        .dispatch(json!({"type":"wait_for_finish_request","requestId":"final","agentId":id}))
        .await;
    assert_eq!(answer["payload"]["status"], "error");
    assert_eq!(answer["payload"]["error"], summary);
    assert!(matches!(
        permissions.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(case.live.recv().now_or_never().is_none());
    d.shutdown().await;
}
