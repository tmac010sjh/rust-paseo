//! Exercise the dispatcher boundaries between standalone calls, queued ACKs
//! and connection-owned observers. No network or discovery process is needed.
use super::*;
use crate::{
    session_context::SessionContext,
    transport::{SessionFrame, SessionOutput, SessionOutputReceiver},
};
use tokio::time::{Duration, timeout};

fn clients() -> Value {
    json!({"type":"daemon.clients.list.request","requestId":"clients","observe":true})
}
fn events() -> Value {
    json!({"type":"session.events.set_subscription.request","requestId":"events","events":["checkout_status_update"]})
}
fn release(id: &Value) -> Value {
    json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id})
}
fn heartbeat() -> Value {
    json!({"type":"client_heartbeat","deviceType":"web","focusedAgentId":null,"lastActivityAt":"2026-01-01T00:00:00Z","appVisible":true})
}
fn error(request: &Value, code: &str, message: &str) -> Value {
    let id = request["requestId"].as_str().unwrap_or("invalid-request");
    json!({"type":"rpc_error","payload":{"requestType":request["type"],"requestId":id,"code":code,"error":message}})
}
async fn read(rx: &mut SessionOutputReceiver, kind: &str) -> Value {
    let Some(SessionFrame::Json(frame)) = timeout(Duration::from_secs(5), rx.recv()).await.unwrap()
    else {
        panic!("expected an acknowledgement")
    };
    assert_eq!(frame["type"], kind);
    frame["payload"].clone()
}

#[tokio::test]
async fn standalone_observers_get_a_snapshot_or_an_explicit_protocol_error() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let unintegrated = "Request is not integrated yet";
    for (request, message) in [
        (clients(), unintegrated),
        (events(), unintegrated),
        (release(&json!("unknown")), unintegrated),
        (heartbeat(), unintegrated),
        (
            json!({"type":"unsubscribe_checkout_diff_request","subscriptionId":"slot"}),
            "Diff subscription release requires a live session",
        ),
        (
            json!({"type":"agent.timeline.set_subscription.request","agentIds":[],"requestId":"live"}),
            "Timeline subscriptions require a live session",
        ),
        (
            json!({"type":"subscribe_terminal_request","terminalId":"slot","requestId":"terminal"}),
            "Terminal streams and input require a live session",
        ),
        (
            json!({"type":"hosts.list.request","requestId":"hosts","observe":true}),
            "Host directory observation requires a live session",
        ),
    ] {
        assert_eq!(
            d.dispatch(request.clone()).await,
            error(&request, "UNSUPPORTED_REQUEST", message)
        );
    }
    let creation = json!({"type":"creation.subscribe.request","kind":"agent","idempotencyKey":"x","requestId":"watch"});
    assert_eq!(
        d.dispatch(creation).await,
        json!({"type":"creation.subscribe.response","payload":{"requestId":"watch","snapshot":null,"error":null}})
    );
    assert!(
        d.storage()
            .creations
            .read("agent", "x")
            .await
            .unwrap()
            .is_none()
    );
    assert!(d.manager().list(true).await.is_empty());
    assert!(d.storage().agents.list_all().is_empty());
    d.shutdown().await;
}

#[tokio::test]
async fn idle_abort_is_silent_and_missing_agent_permission_replies_stay_correlated() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    let mut updates = d.timeline_for_test().permission_events();
    let abort = |name| (name, json!({"type":"abort_request"}), None);
    let permission = |name, agent: &str, id: &str, response: &Value, message: &str| {
        let request = json!({"type":"agent_permission_response","agentId":agent,
            "requestId":id,"response":response});
        let reply = error(&request, "handler_error", message);
        (name, request, Some(reply))
    };
    let id = "rp13b-permission";
    let missing = "00000000-0000-4000-8000-000000000018";
    let unknown = format!("Request failed: Unknown agent '{missing}'");
    let invalid = "Request failed: requireAgent: agentId must be a UUID";
    let deny = json!({"behavior":"deny","message":"拒绝","interrupt":false});
    let allow = json!({"behavior":"allow","updatedInput":{}});
    let steps = [
        abort("abort-idle"),
        abort("abort-idle-retry"),
        permission(
            "permission-invalid-id",
            "rp13b-absent",
            id,
            &json!({"behavior":"deny"}),
            invalid,
        ),
        permission("permission-missing-deny", missing, id, &deny, &unknown),
        permission("permission-missing-allow", missing, id, &allow, &unknown),
        permission("permission-missing-retry", missing, id, &deny, &unknown),
        // Both SDK profiles reuse one permission ID. Switch IDs on the same
        // session to expose stale replies, then retry the original request.
        abort("abort-between-permissions"),
        permission("permission-new-id", missing, "second", &deny, &unknown),
        permission("permission-original-id", missing, id, &deny, &unknown),
    ];
    for (step, (name, request, expected)) in steps.into_iter().enumerate() {
        assert_eq!(d.dispatch_session(request, &ctx).await, expected, "{name}");
        assert!(
            d.storage().agents.list_all().is_empty(),
            "unexpected agent created by {name}"
        );

        // The SDK bounds each signal with a distinct ping, including retries.
        let barrier = format!("rp13b-after-{name}");
        let ping = json!({"type":"ping","requestId":barrier,"clientSentAt":step});
        let pong = d.dispatch_session(ping, &ctx).await.unwrap();
        assert_eq!(pong["type"], "pong", "{name}");
        assert_eq!(pong["payload"]["requestId"], barrier, "{name}");
        assert_eq!(pong["payload"]["clientSentAt"], step, "{name}");
        assert!(
            matches!(
                rx.try_recv(),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty)
            ),
            "unexpected queued message after {name}"
        );
        assert!(
            matches!(
                updates.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            ),
            "unexpected permission broadcast after {name}"
        );
    }
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn permission_retry_distinguishes_a_missing_agent_from_an_idle_one() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let id = Uuid::new_v4().to_string();
    let request = json!({"type":"agent_permission_response","agentId":id,
        "requestId":"retry","response":{"behavior":"deny"}});
    assert_eq!(
        d.dispatch(request.clone()).await,
        error(
            &request,
            "handler_error",
            &format!("Request failed: Unknown agent '{id}'")
        )
    );
    assert!(d.storage().agents.get(&id).is_none());

    let created = d
        .dispatch(json!({"type":"agent.create.request","agentId":id,
        "requestId":"create","config":{"provider":"pi","cwd":home.path()}}))
        .await;
    assert_eq!(created["payload"]["agent"]["id"], id);
    assert_eq!(
        d.dispatch(request.clone()).await,
        error(
            &request,
            "NOT_FOUND",
            "No active run waiting for permission"
        )
    );
    d.shutdown().await;
}

#[tokio::test]
async fn one_way_presence_and_interleaved_owners_never_duplicate_a_release_ack() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (out, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(out, false, true);
    let initial = ctx.stopping.receiver_count();
    assert_eq!(d.dispatch_session(heartbeat(), &ctx).await, None);
    assert_eq!(d.dispatch_session(clients(), &ctx).await, None);
    assert_eq!(d.dispatch_session(events(), &ctx).await, None);
    let a = read(&mut rx, "daemon.clients.list.response").await;
    let b = read(&mut rx, "session.events.set_subscription.response").await;
    assert_eq!(a["sessions"], json!([]));
    assert_eq!(a["requestId"], "clients");
    assert_eq!(b["requestId"], "events");
    assert!(
        a["subscriptionId"]
            .as_str()
            .unwrap()
            .starts_with("clients_")
    );
    assert!(
        b["subscriptionId"]
            .as_str()
            .unwrap()
            .starts_with("checkout_")
    );
    for id in [&b["subscriptionId"], &a["subscriptionId"]] {
        assert_eq!(ctx.stopping.receiver_count(), initial + 1);
        assert_eq!(d.dispatch_session(release(id), &ctx).await, None);
        assert_eq!(
            read(&mut rx, "subscription.release.response").await,
            json!({"requestId":"release","subscriptionId":id})
        );
    }
    timeout(Duration::from_secs(5), async {
        while ctx.stopping.receiver_count() != initial {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let pong = d
        .dispatch_session(
            json!({"type":"ping","requestId":"p","clientSentAt":1234}),
            &ctx,
        )
        .await
        .unwrap();
    assert_eq!(pong["type"], "pong");
    assert_eq!(pong["payload"]["requestId"], "p");
    assert_eq!(pong["payload"]["clientSentAt"], 1234);
    assert!(
        pong["payload"]["serverReceivedAt"].as_i64().unwrap()
            <= pong["payload"]["serverSentAt"].as_i64().unwrap()
    );
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    ctx.shutdown();
    for request in [clients(), events()] {
        assert_eq!(
            d.dispatch_session(request.clone(), &ctx).await,
            Some(error(&request, "CONFLICT", "Session is closing"))
        );
    }
    assert_eq!(ctx.stopping.receiver_count(), initial);
    d.shutdown().await;
}

#[tokio::test]
async fn failed_client_ack_or_release_stops_and_reclaims_the_observer() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    for fail_release in [false, true] {
        let (out, mut rx) = SessionOutput::channel(1);
        let ctx = SessionContext::with_ownership(out, false, true);
        let initial = ctx.stopping.receiver_count();
        let request = if fail_release {
            assert_eq!(d.dispatch_session(clients(), &ctx).await, None);
            let first = read(&mut rx, "daemon.clients.list.response").await;
            assert_eq!(ctx.stopping.receiver_count(), initial + 1);
            release(&first["subscriptionId"])
        } else {
            clients()
        };
        ctx.outbound.try_send(json!({"type":"occupied"})).unwrap();
        assert_eq!(
            d.dispatch_session(request.clone(), &ctx).await,
            Some(error(&request, "CONFLICT", "Session output queue is full"))
        );
        assert!(*ctx.stopping.borrow());
        timeout(Duration::from_secs(5), async {
            while ctx.stopping.receiver_count() != initial {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        read(&mut rx, "occupied").await;
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        ctx.shutdown();
    }
    d.shutdown().await;
}

#[tokio::test]
async fn rejected_legacy_replacement_keeps_the_acknowledged_creation_observer() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let lease = d
        .storage()
        .creations
        .begin("agent", "pending", "fp".into(), json!({"agentId":"local"}))
        .await
        .unwrap();
    let mut receipt = lease.read().await.unwrap();
    let (out, mut rx) = SessionOutput::channel(1);
    let ctx = SessionContext::with_ownership(out, false, false);
    let initial = ctx.stopping.receiver_count();
    let request = |id: &str| json!({"type":"creation.subscribe.request","requestId":id,"kind":"agent","idempotencyKey":"pending"});
    assert_eq!(d.dispatch_session(request("first"), &ctx).await, None);
    // Leave the first ACK queued. The second snapshot cannot be admitted.
    let replacement = request("second");
    assert_eq!(
        d.dispatch_session(replacement.clone(), &ctx).await,
        Some(error(
            &replacement,
            "CONFLICT",
            "Session output queue is full"
        ))
    );
    assert!(!*ctx.stopping.borrow());
    assert_eq!(
        read(&mut rx, "creation.subscribe.response").await,
        json!({"requestId":"first","snapshot":receipt.snapshot,"error":null})
    );
    receipt.snapshot["phase"] = json!("failed");
    receipt.snapshot["revision"] = json!(1);
    receipt.snapshot["error"] = json!("creation stopped");
    lease.save(receipt.clone()).await.unwrap();
    drop(lease);
    assert_eq!(read(&mut rx, "agent.create.update").await, receipt.snapshot);
    timeout(Duration::from_secs(5), async {
        while ctx.stopping.receiver_count() != initial {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("completed creation kept a live observer");
    assert!(!*ctx.stopping.borrow());
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    ctx.shutdown();
    let (out, mut rx) = SessionOutput::channel(1);
    let next = SessionContext::with_ownership(out, false, false);
    assert_eq!(d.dispatch_session(request("next"), &next).await, None);
    assert_eq!(
        read(&mut rx, "creation.subscribe.response").await,
        json!({"requestId":"next","snapshot":receipt.snapshot,"error":null})
    );
    assert_eq!(next.stopping.receiver_count(), initial);
    assert!(matches!(
        rx.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
    next.shutdown();
    d.shutdown().await;
}
