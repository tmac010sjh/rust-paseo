use super::*;
use futures_util::poll;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lagged_waiter_recovers_a_pending_permission_then_rejects_a_late_decision() {
    timeout(Duration::from_secs(25), async {
        let mut case = Replay::open().await;
        let peer = case.f.home.path().join("claude-peer");
        let source = std::fs::read_to_string(&peer).unwrap().replace(
            r#"            if text == "question-claude":"#,
            "            if text == 'perm-request':\n                audit_gate(text)\n            if text == 'question-claude':",
        );
        std::fs::write(peer, source).unwrap();
        let d = case.f.dispatcher.clone();
        let id = case.f.agent.clone();
        let timeline = d.timeline_for_test();
        let mut permissions = timeline.permission_events();
        let start = case.send("ask", "perm-request", "interrupt");
        let mut gate = case.gate("perm-request").await;
        let turn = case.event("turn_started").await;
        let wait = |rid: &str| json!({"type":"wait_for_finish_request","requestId":rid,"agentId":id});
        let mut slow = Box::pin(tokio::task::unconstrained(d.dispatch(wait("slow"))));
        assert!(poll!(&mut slow).is_pending());
        let mut witness = timeline.subscribe(&id, None).await.unwrap();
        assert!(poll!(&mut slow).is_pending());
        assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
        gate.write_all(b"G").await.unwrap();
        assert_eq!(start.await.unwrap()["payload"]["accepted"],true);
        let request = permissions.recv().await.unwrap();
        assert_eq!(request["type"], "agent_permission_request");
        let key = request["payload"]["request"]["id"].as_str().unwrap();
        let token = case.token().await;
        // Park both subscribers until the permission event has left the ring.
        // Publish ordinary timeline events so the permission remains pending.
        for n in 0..=128 {
            let event = json!({"type":"timeline","provider":"claude","turnId":turn,
                "item":{"type":"assistant_message","text":format!("part-{n}")}});
            timeline.publish_run(&id,token,event).await.unwrap();
        }
        assert!(matches!(witness.recv().await,Err(tokio::sync::broadcast::error::RecvError::Lagged(_))));
        case.live = timeline.subscribe(&id, None).await.unwrap();
        for (rid, reply) in [("slow", slow.await),("fresh", d.dispatch(wait("fresh")).await)] {
            assert_eq!(reply["type"],"wait_for_finish_response");
            let p = &reply["payload"];
            assert_eq!(p["requestId"],rid);
            assert_eq!(p["status"],"permission");
            assert_eq!(p["error"],Value::Null);
            assert_eq!(p["lastMessage"],"part-128");
            let pending = p["final"]["pendingPermissions"].as_array().unwrap();
            assert_eq!(pending.len(),1);
            assert_eq!(pending[0]["id"],key);
        }
        let decision = |rid: &str| json!({"type":"agent_permission_response","requestId":rid,
            "agentId":id,"response":{"behavior":"deny","message":"offline"}});
        let error = |rid: &str, reason: &str| json!({"type":"rpc_error","payload":{"requestType":"agent_permission_response",
            "requestId":rid,"code":"NOT_FOUND","error":reason}});
        assert_eq!(d.dispatch(decision("unknown")).await,error("unknown","Pending permission request not found"));
        assert!(case.f.logs("permission_reply").await.is_empty());
        assert_eq!(d.pending_permissions().await["permissions"][0]["request"]["id"],key);
        let accepted = d.dispatch(decision(key)).await;
        assert_eq!(accepted["type"],"agent_permission_resolved");
        assert_eq!(accepted["payload"]["requestId"],key);
        assert_eq!(accepted["payload"]["resolution"]["behavior"],"deny");
        assert_eq!(permissions.recv().await.unwrap()["payload"],accepted["payload"]);
        assert_eq!(case.event("turn_completed").await,turn);
        case.settled(1).await;
        assert_eq!(d.dispatch(decision(key)).await,error(key,"No active run waiting for permission"));
        assert_eq!(case.f.logs("permission_reply").await.len(),1);
        assert_eq!(d.pending_permissions().await,json!({"permissions":[]}));
        assert!(matches!(permissions.try_recv(),Err(tokio::sync::broadcast::error::TryRecvError::Empty)));
        let done = d.dispatch(wait("done")).await;
        assert_eq!(done["payload"]["status"],"idle");
        assert_eq!(done["payload"]["lastMessage"],"perm-deny:offline");
        d.shutdown().await;
    }).await.expect("permission wait, decision or provider shutdown stalled");
}
