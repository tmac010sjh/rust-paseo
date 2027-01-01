use super::*;
use crate::durable_timeline::LIVE_EVENTS;
use futures_util::poll;
use tokio::sync::broadcast::error::RecvError;

async fn gated_permission() -> (Replay, UnixStream, String) {
    let mut case = Replay::open().await;
    let peer = case.f.home.path().join("claude-peer");
    let source = std::fs::read_to_string(&peer).unwrap();
    let marker = r#"            if text == "question-claude":"#;
    assert_eq!(source.matches(marker).count(), 1);
    let gate = "            if text == 'perm-request':\n                audit_gate(text)\n";
    std::fs::write(peer, source.replace(marker, &format!("{gate}{marker}"))).unwrap();
    // The peer acknowledges the turn before it parks at the permission gate.
    let start = case.send("ask", "perm-request", "interrupt").await.unwrap();
    assert_eq!(start["payload"]["accepted"], true, "{start}");
    let gate = case.gate("perm-request").await;
    let turn = case.event("turn_started").await;
    (case, gate, turn)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parked_waiter_skips_a_permission_revoked_by_stop() {
    timeout(Duration::from_secs(25), async {
        let (case, mut gate, _) = gated_permission().await;
        let d = &case.f.dispatcher;
        let id = &case.f.agent;
        let timeline = d.timeline_for_test();
        let mut permissions = timeline.permission_events();
        let wait = |rid: &str| {
            Box::pin(tokio::task::unconstrained(d.dispatch(json!({
                "type":"wait_for_finish_request", "requestId":rid, "agentId":id
            }))))
        };
        let mut live = wait("live");
        let mut parked = wait("parked");
        // Both waiters subscribe before the same prompt. Only one consumes
        // it before stop revokes it, with no overflow to discard the prompt.
        assert!(poll!(&mut live).is_pending());
        assert!(poll!(&mut parked).is_pending());
        let mut witness = timeline.subscribe(id, None).await.unwrap();
        assert!(poll!(&mut live).is_pending());
        assert!(poll!(&mut parked).is_pending());
        gate.write_all(b"G").await.unwrap();
        let request = permissions.recv().await.unwrap();
        let key = &request["payload"]["request"]["id"];
        assert_eq!(
            witness.recv().await.unwrap()["payload"]["event"]["type"],
            "permission_requested"
        );
        let prompt = live.await;
        assert_eq!(prompt["payload"]["status"], "permission");
        assert_eq!(
            prompt["payload"]["final"]["pendingPermissions"][0]["id"],
            *key
        );
        case.cancel().await;
        let revoked = permissions.recv().await.unwrap();
        assert_eq!(revoked["type"], "agent_permission_resolved");
        assert_eq!(revoked["payload"]["requestId"], *key);
        assert_eq!(revoked["payload"]["resolution"]["interrupt"], true);
        let answer = parked.await;
        assert_eq!(answer["payload"]["status"], "idle");
        assert_eq!(answer["payload"]["final"]["pendingPermissions"], json!([]));
        let late = d
            .dispatch(json!({"type":"agent_permission_response", "agentId":id,
            "requestId":key, "response":{"behavior":"allow"}}))
            .await;
        assert_eq!(late["payload"]["code"], "NOT_FOUND");
        assert!(case.f.logs("permission_reply").await.is_empty());
        d.shutdown().await;
    })
    .await
    .expect("stop stalled with an unread permission request");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lagged_waiter_recovers_a_pending_permission_then_rejects_a_late_decision() {
    timeout(Duration::from_secs(25), async {
        let (mut case, mut gate, turn) = gated_permission().await;
        let d = case.f.dispatcher.clone();
        let id = case.f.agent.clone();
        let timeline = d.timeline_for_test();
        let mut permissions = timeline.permission_events();
        let wait =
            |rid: &str| json!({"type":"wait_for_finish_request","requestId":rid,"agentId":id});
        let mut slow = Box::pin(tokio::task::unconstrained(d.dispatch(wait("slow"))));
        assert!(poll!(&mut slow).is_pending());
        let mut witness = timeline.subscribe(&id, None).await.unwrap();
        assert!(poll!(&mut slow).is_pending());
        // A parked waiter must release the mutation lock. Keep it occupied
        // through both reads to catch lock dependencies during lag recovery.
        let guard = timeout(
            Duration::from_secs(5),
            case.f.runs.inner.agent_locks.lock(id.clone()),
        )
        .await
        .expect("permission waiter retained the agent lock");
        assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
        gate.write_all(b"G").await.unwrap();
        let request = permissions.recv().await.unwrap();
        assert_eq!(request["type"], "agent_permission_request");
        let key = request["payload"]["request"]["id"].as_str().unwrap();
        let token = case.token().await;
        // Evict both the permission and the last durable message. Transient
        // attention events fill the real ring without a disk commit per slot.
        let message = json!({"type":"timeline","provider":"claude","turnId":turn,
            "item":{"type":"assistant_message","text":"before-lag"}});
        timeline.publish_run(&id, token, message).await.unwrap();
        let notice = json!({"type":"attention_required","provider":"claude",
            "reason":"permission","timestamp":crate::dispatch::now(),"shouldNotify":false});
        for _ in 0..LIVE_EVENTS.next_power_of_two() {
            timeline
                .publish_run(&id, token, notice.clone())
                .await
                .unwrap();
        }
        assert!(matches!(witness.recv().await, Err(RecvError::Lagged(skipped)) if skipped >= 2));
        assert_eq!(witness.recv().await.unwrap()["payload"]["event"], notice);
        case.live = timeline.subscribe(&id, None).await.unwrap();
        let (recovered, fresh) = timeout(Duration::from_secs(5), async {
            tokio::join!(slow, d.dispatch(wait("fresh")))
        })
        .await
        .expect("permission reads stalled under the agent lock");
        drop(guard);
        for (rid, reply) in [("slow", recovered), ("fresh", fresh)] {
            assert_eq!(reply["type"], "wait_for_finish_response");
            let p = &reply["payload"];
            assert_eq!(p["requestId"], rid);
            assert_eq!(p["status"], "permission");
            assert_eq!(p["error"], Value::Null);
            assert_eq!(p["lastMessage"], "before-lag");
            let pending = p["final"]["pendingPermissions"].as_array().unwrap();
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0]["id"], key);
        }
        let decision = |rid: &str| {
            json!({"type":"agent_permission_response","requestId":rid,
            "agentId":id,"response":{"behavior":"deny","message":"offline"}})
        };
        let error = |rid: &str, reason: &str| {
            json!({"type":"rpc_error","payload":{"requestType":"agent_permission_response",
            "requestId":rid,"code":"NOT_FOUND","error":reason}})
        };
        assert_eq!(
            d.dispatch(decision("unknown")).await,
            error("unknown", "Pending permission request not found")
        );
        assert!(case.f.logs("permission_reply").await.is_empty());
        assert_eq!(
            d.pending_permissions().await["permissions"][0]["request"]["id"],
            key
        );
        let accepted = d.dispatch(decision(key)).await;
        assert_eq!(accepted["type"], "agent_permission_resolved");
        assert_eq!(accepted["payload"]["requestId"], key);
        assert_eq!(accepted["payload"]["resolution"]["behavior"], "deny");
        assert_eq!(
            permissions.recv().await.unwrap()["payload"],
            accepted["payload"]
        );
        assert_eq!(case.event("turn_completed").await, turn);
        case.settled(1).await;
        assert_eq!(
            d.dispatch(decision(key)).await,
            error(key, "No active run waiting for permission")
        );
        assert_eq!(case.f.logs("permission_reply").await.len(), 1);
        assert_eq!(d.pending_permissions().await, json!({"permissions":[]}));
        assert!(matches!(
            permissions.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Empty)
        ));
        let done = d.dispatch(wait("done")).await;
        assert_eq!(done["payload"]["status"], "idle");
        assert_eq!(done["payload"]["lastMessage"], "perm-deny:offline");
        d.shutdown().await;
    })
    .await
    .expect("permission wait, decision or provider shutdown stalled");
}
