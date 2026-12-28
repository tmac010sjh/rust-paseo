use super::*;
use crate::{
    daemon_password::DaemonPasswordStore, session_context::SessionContext, transport::SessionOutput,
};
use std::time::Duration;
use tokio::time::timeout;

fn invalid<T>(result: Result<T>, message: &str) {
    let Err(e) = result else {
        panic!("invalid input accepted")
    };
    assert_eq!((e.code, e.message.as_ref()), ("INVALID_REQUEST", message));
}

#[test]
fn ids_environment_and_encoded_prompt_budgets_use_bytes_and_reject_partial_input() {
    for id in ["", ".", "..", "path/part", "a\\b", "x\0y", &"é".repeat(101)] {
        invalid(safe_id(id), "Invalid resource ID");
    }
    safe_id(&"é".repeat(100)).unwrap();
    assert_eq!(validate_env(Some(&Value::Null)).unwrap(), None);
    invalid(
        validate_env(Some(&json!({"field":false}))),
        "Invalid environment map",
    );
    let mut env: BTreeMap<String, String> =
        (0..128).map(|i| (format!("K{i}"), String::new())).collect();
    assert_eq!(validate_env(Some(&json!(env))).unwrap().unwrap(), env);
    env.insert("excess".into(), String::new());
    invalid(
        validate_env(Some(&json!(env))),
        "Too many environment variables",
    );
    let key = "k".repeat(256);
    let value = "v".repeat(16384);
    assert_eq!(
        validate_env(Some(&json!({(key.clone()):value})))
            .unwrap()
            .unwrap()[&key],
        value
    );
    for (k, v) in [
        ("", "x"),
        ("a=b", "x"),
        ("a\0b", "x"),
        (&format!("{key}x"), "x"),
        ("k", &format!("{value}x")),
        ("k", "bad\0value"),
    ] {
        invalid(
            validate_env(Some(&json!({(k):v}))),
            "Invalid environment entry",
        );
    }
    let limit = INITIAL_PROMPT_BYTES;
    let plain = json!({"initialPrompt":"a".repeat(limit)});
    assert_eq!(initial_prompt(&plain).unwrap().unwrap().len(), limit);
    invalid(
        initial_prompt(&json!({"initialPrompt":"\u{1}".repeat(limit)})),
        "Initial prompt exceeds encoded frame budget",
    );
    for prompt in [json!(""), json!("a".repeat(limit + 1)), Value::Null] {
        invalid(
            initial_prompt(&json!({"initialPrompt":prompt})),
            "Initial prompt must contain 1..1048576 text bytes",
        );
    }
    let stem = "x".repeat(58);
    assert_eq!(
        initial_session_title(&format!("  \n{stem}  🦀\nnext")),
        Some(stem.clone())
    );
    assert_eq!(
        initial_session_title(&format!("{stem}🦀!")),
        Some(format!("{stem}🦀"))
    );
    assert_eq!(initial_session_title("  \n \t"), None);
}

#[test]
fn background_visibility_does_not_imply_internal_access() {
    let internal = json!({"internal":true,"background":true});
    let background = json!({"background":true});
    assert!(!visible(&internal, &json!({"includeBackground":true})));
    assert!(!visible(
        &internal,
        &json!({"filter":{"includeInternal":true}})
    ));
    assert!(visible(
        &internal,
        &json!({"filter":{"includeInternal":true,"includeBackground":true}})
    ));
    assert!(visible(&background, &json!({"includeBackground":true})));
    assert!(!visible(&background, &json!({})));
    assert!(visible(&json!({}), &json!({})));
}

#[tokio::test]
async fn password_store_is_bound_to_exactly_one_registry_and_rebinding_is_idempotent() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let first = SessionDispatcher::open(a.path()).await.unwrap();
    let second = SessionDispatcher::open(b.path()).await.unwrap();
    let state = DaemonPasswordStore::new(None, false, None);
    first.bind_password_store(state.clone()).unwrap();
    first.bind_password_store(state.clone()).unwrap();
    assert_eq!(
        second
            .bind_password_store(state.clone())
            .unwrap_err()
            .to_string(),
        "Password state already belongs to another session registry"
    );
    assert_eq!(
        first
            .bind_password_store(DaemonPasswordStore::new(None, false, None))
            .unwrap_err()
            .to_string(),
        "Session registry already has another password state"
    );
    assert!(first.password_store.get().unwrap().same_store(&state));
    assert!(second.password_store.get().is_none());
    tokio::join!(first.shutdown(), second.shutdown());
}

#[tokio::test]
async fn revoked_session_cannot_create_agents_and_bad_requests_return_bounded_identifiers() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(4);
    let ctx = SessionContext::with_ownership(out, false, true);
    let (revoke, revoked) = tokio::sync::watch::channel(None);
    ctx.revoked.set(revoked).unwrap();
    let pong = d
        .dispatch_session(
            json!({"type":"ping","requestId":"ping","clientSentAt":77}),
            &ctx,
        )
        .await
        .unwrap();
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["payload"]["clientSentAt"], 77);
    assert_eq!(
        pong["payload"]["serverReceivedAt"],
        pong["payload"]["serverSentAt"]
    );
    for (id, kind, expected) in [
        ("", "bogus", "bogus"),
        (&"q".repeat(513), &"z".repeat(129), "invalid"),
    ] {
        let response = d.dispatch(json!({"type":kind,"requestId":id})).await;
        assert_eq!(
            response,
            json!({"type":"rpc_error","payload":{"requestType":expected,"requestId":"invalid-request","code":"INVALID_REQUEST","error":"Invalid session request"}})
        );
    }
    revoke.send_replace(Some("revoked"));
    assert_eq!(d.dispatch_session(json!({"type":"agent.create.request","requestId":"attempt","config":{"provider":"pi","cwd":home.path()}}),&ctx).await,None);
    assert!(d.storage().agents.list_all().is_empty());
    assert!(d.manager().list(true).await.is_empty());
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn malformed_close_items_payloads_are_rejected_before_any_resource_changes() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let agent_id = uuid::Uuid::new_v4().to_string();
    let created = dispatcher
        .dispatch(json!({
            "type":"agent.create.request",
            "requestId":"create-before-invalid-close",
            "agentId":agent_id,
            "config":{"provider":"pi","cwd":home.path()}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");

    for request in [
        json!({
            "type":"close_items_request",
            "requestId":"invalid-agent-after-valid-agent",
            "agentIds":[agent_id, 7]
        }),
        json!({
            "type":"close_items_request",
            "requestId":"invalid-terminal-after-valid-agent",
            "agentIds":[agent_id],
            "terminalIds":[false]
        }),
    ] {
        let request_id = request["requestId"].clone();
        assert_eq!(
            dispatcher.dispatch(request).await,
            json!({"type":"rpc_error","payload":{
                "requestId":request_id,
                "requestType":"close_items_request",
                "code":"INVALID_REQUEST",
                "error":"Invalid session request"
            }})
        );
        assert_eq!(
            dispatcher
                .storage()
                .agents
                .get(&agent_id)
                .unwrap()
                .archived_at,
            None,
            "protocol validation must reject malformed lists before dispatch side effects"
        );
    }

    let valid = dispatcher
        .dispatch(json!({
            "type":"close_items_request",
            "requestId":"valid-close",
            "agentIds":[agent_id]
        }))
        .await;
    assert_eq!(valid["type"], "close_items_response", "{valid}");
    assert!(
        dispatcher
            .storage()
            .agents
            .get(&agent_id)
            .unwrap()
            .archived_at
            .is_some()
    );
    dispatcher.shutdown().await;
}

#[tokio::test]
async fn waiting_timeout_is_not_a_terminal_event_and_late_finish_is_fenced() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let wait = |id: &str, rid: &str| json!({"type":"wait_for_finish_request","requestId":rid,"agentId":id,"timeoutMs":5});
    assert_eq!(
        d.dispatch(wait("missing", "absent")).await,
        json!({"type":"wait_for_finish_response","payload":{"requestId":"absent","status":"error","final":null,"lastMessage":null,"error":"Agent not found"}})
    );
    let create = json!({"type":"agent.create.request", "requestId":"create",
        "config":{"provider":"pi","cwd":home.path()}});
    let created = d.dispatch(create).await;
    let id = created["payload"]["agent"]["id"].as_str().unwrap();
    let timeline = d.timeline_for_test();
    let user = json!({"type":"timeline","provider":"pi","turnId":"round","item":{"type":"user_message","text":"start","clientMessageId":"msg"}});
    let run = timeline.begin_run(id, user, "fp".into()).await.unwrap();
    let running = d.manager().get(id).await.unwrap();
    let mut live = timeline.subscribe(id, None).await.unwrap();
    let result = timeout(Duration::from_secs(5), d.dispatch(wait(id, "pending")))
        .await
        .unwrap();
    assert_eq!(result["type"], "wait_for_finish_response");
    let p = &result["payload"];
    assert_eq!(p["requestId"], "pending");
    assert_eq!(p["status"], "timeout");
    assert_eq!(p["final"]["id"], id);
    assert_eq!(p["final"]["status"], "running");
    assert_eq!(p["error"], Value::Null);
    assert_eq!(p["lastMessage"], Value::Null);
    assert_eq!(d.manager().get(id).await.unwrap(), running);
    assert_eq!(d.storage().agents.get(id).unwrap().last_status, "running");
    let text = |s: &str| json!({"type":"timeline","provider":"pi","turnId":"round","item":{"type":"assistant_message","text":s}});
    timeline.publish_run(id, run, text("done")).await.unwrap();
    let end = json!({"type":"turn_completed","provider":"pi","turnId":"round"});
    timeline.finish_run(id, run, end.clone()).await.unwrap();
    let stale = timeline.finish_run(id, run, end).await.unwrap_err();
    assert_eq!(
        (stale.code, stale.message.as_ref()),
        ("STALE_RUN", "Provider run is no longer current")
    );
    timeline.cancel_run(id).await.unwrap();
    let settled = d.manager().get(id).await.unwrap();
    assert_eq!(settled.phase, AgentPhase::Idle);
    assert_eq!(settled.revision, running.revision + 1);
    assert_eq!(d.storage().agents.get(id).unwrap().last_status, "idle");
    let result = d.dispatch(wait(id, "settled")).await;
    assert_eq!(result["payload"]["requestId"], "settled");
    assert_eq!(result["payload"]["status"], "idle");
    assert_eq!(result["payload"]["lastMessage"], "done");
    assert_eq!(result["payload"]["final"]["status"], "idle");
    // This in-order marker proves there was no duplicate terminal event in between.
    timeline.publish(id, text("marker")).await.unwrap();
    for (kind, seq, text) in [
        ("timeline", Some(2), Some("done")),
        ("turn_completed", None, None),
        ("timeline", Some(3), Some("marker")),
    ] {
        let wire = timeout(Duration::from_secs(5), live.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(wire["payload"]["event"]["type"], kind);
        assert_eq!(wire["payload"]["seq"].as_u64(), seq);
        assert_eq!(wire["payload"]["event"]["item"]["text"].as_str(), text);
    }
    d.shutdown().await;
}
