use super::*;
use crate::transport::{SessionFrame, SessionOutput, SessionOutputReceiver};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
};

fn get() -> Value {
    json!({"type":"get_daemon_config_request","requestId":"read"})
}

fn patch(enabled: bool) -> Value {
    json!({"type":"set_daemon_config_request","requestId":"patch",
           "config":{"autoArchiveAfterMerge":enabled}})
}

// Match the SDK's file identity check even when a write preserves the JSON.
fn config_stamp(path: &Path) -> (u64, std::time::SystemTime, u64) {
    let file = fs::metadata(path).unwrap();
    (file.ino(), file.modified().unwrap(), file.len())
}

async fn reload_without_rewrite(d: &SessionDispatcher, path: &Path) -> Value {
    let before = config_stamp(path);
    let request = json!({"type":"daemon.config.reload.request","requestId":"reload"});
    let response = d.dispatch(request).await;
    assert_eq!(config_stamp(path), before, "reload rewrote config.json");
    response
}

fn expected_reload(applied: &[&str], restart_required: &[&str]) -> Value {
    json!({"type":"daemon.config.reload.response","payload":{
        "requestId":"reload","appliedPaths":applied,
        "restartRequiredPaths":restart_required,"overrideControlledPaths":[]
    }})
}

#[tokio::test]
async fn reload_applies_only_valid_changes_and_keeps_the_last_good_snapshot() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.json");
    let edit = |flag: Value| {
        let data = json!({"daemon":{"relay":{"enabled":false},"autoArchiveAfterMerge":flag}});
        fs::write(&path, data.to_string()).unwrap();
    };
    edit(json!(false));
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        d.initial_state()["payload"]["features"]["daemonConfigReload"],
        true
    );
    let before = d.dispatch(get()).await;
    assert_eq!(
        before["payload"]["config"]["relay"],
        json!({"enabled":false,"requireProtectedSecurity":true})
    );
    assert_eq!(before["payload"]["config"]["autoArchiveAfterMerge"], false);
    edit(json!(true));
    let edited = config_stamp(&path);
    assert_eq!(d.dispatch(get()).await, before);
    assert_eq!(config_stamp(&path), edited);
    let applied = expected_reload(&["daemon.autoArchiveAfterMerge"], &[]);
    assert_eq!(reload_without_rewrite(&d, &path).await, applied);
    assert_eq!(
        reload_without_rewrite(&d, &path).await,
        expected_reload(&[], &[])
    );
    let mut after = before.clone();
    after["payload"]["config"]["autoArchiveAfterMerge"] = json!(true);
    assert_eq!(d.dispatch(get()).await, after);

    for (value, kind) in [
        (json!("false"), "string"),
        (json!(0), "number"),
        (Value::Null, "null"),
        (json!([]), "array"),
        (json!({}), "object"),
    ] {
        edit(value);
        let invalid = fs::read(&path).unwrap();
        assert_eq!(
            reload_without_rewrite(&d, &path).await,
            json!({"type":"rpc_error","payload":{
                "requestId":"reload","requestType":"daemon.config.reload.request","code":"handler_error",
                "error":format!("[Config] Invalid config in {}:\n  - daemon.autoArchiveAfterMerge: Invalid input: expected boolean, received {kind}",path.display())
            }})
        );
        assert_eq!(d.dispatch(get()).await, after);
        assert_eq!(fs::read(&path).unwrap(), invalid);
    }
    edit(json!(false));
    assert_eq!(reload_without_rewrite(&d, &path).await, applied);
    assert_eq!(d.dispatch(get()).await, before);
    d.shutdown().await;
}

#[tokio::test]
async fn removing_archive_flag_preserves_explicit_disabled_relay_policy() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.json");
    let relay = json!({"enabled":false,"requireProtectedSecurity":false});
    let initial = json!({"daemon":{"relay":relay,"autoArchiveAfterMerge":true}});
    fs::write(&path, initial.to_string()).unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let mut expected = d.dispatch(get()).await;
    assert_eq!(expected["payload"]["config"]["relay"], relay);
    assert_eq!(expected["payload"]["config"]["autoArchiveAfterMerge"], true);

    let edited = json!({"daemon":{"relay":relay}}).to_string();
    fs::write(&path, &edited).unwrap();
    assert_eq!(d.dispatch(get()).await, expected);
    assert_eq!(
        reload_without_rewrite(&d, &path).await,
        expected_reload(&["daemon.autoArchiveAfterMerge"], &[])
    );
    expected["payload"]["config"]["autoArchiveAfterMerge"] = json!(false);
    assert_eq!(d.dispatch(get()).await, expected);
    assert_eq!(fs::read_to_string(&path).unwrap(), edited);
    d.shutdown().await;
}

#[tokio::test]
async fn patch_preserves_other_fields_skips_retries_and_survives_restart() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.json");
    let mut doc = json!({"version":1,"daemon":{"relay":{"enabled":false},"extra":"<redacted>"},
                         "log":{"level":"warn"}});
    fs::write(&path, doc.to_string()).unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let mut mixed = patch(true);
    mixed["config"]["appendSystemPrompt"] = json!("extra");
    assert_eq!(d.dispatch(mixed).await["type"], "rpc_error");
    assert_eq!(fs::read_to_string(&path).unwrap(), doc.to_string());
    let first = d.dispatch(patch(true)).await;
    assert_eq!(first["type"], "set_daemon_config_response");
    let config = &first["payload"]["config"];
    assert_eq!(config["autoArchiveAfterMerge"], true);
    assert!(config.get("extra").is_none());
    doc["daemon"]["autoArchiveAfterMerge"] = json!(true);
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap(),
        doc
    );
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let saved = config_stamp(&path);
    assert_eq!(d.dispatch(patch(true)).await, first);
    assert_eq!(config_stamp(&path), saved);
    d.shutdown().await;
    drop(d);
    let restarted = SessionDispatcher::open(home.path()).await.unwrap();
    assert_eq!(
        &restarted.dispatch(get()).await["payload"]["config"],
        config
    );
    restarted.shutdown().await;
}

fn next(rx: &mut SessionOutputReceiver) -> Value {
    let SessionFrame::Json(frame) = rx.try_recv().unwrap() else {
        panic!("expected JSON")
    };
    frame
}

async fn subscribe(
    d: &Arc<SessionDispatcher>,
    ctx: &Arc<SessionContext>,
    rx: &mut SessionOutputReceiver,
) -> String {
    let request = json!({"type":"session.events.set_subscription.request","requestId":"sub",
                         "events":["status.daemon_config_changed"]});
    assert!(d.dispatch_session(request, ctx).await.is_none());
    let ack = next(rx);
    assert_eq!(ack["type"], "session.events.set_subscription.response");
    assert_eq!(ack["payload"]["requestId"], "sub");
    ack["payload"]["subscriptionId"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn config_status_precedes_reply_and_release_fences_subsequent_changes() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.json");
    let initial = json!({"version":1,"daemon":{"relay":{"enabled":false},
        "autoArchiveAfterMerge":false},"log":{"level":"warn"}});
    fs::write(&path, initial.to_string()).unwrap();
    let disk = || serde_json::from_slice::<Value>(&fs::read(&path).unwrap()).unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(output, false, true);
    let before = d.dispatch_session(get(), &ctx).await.unwrap();
    let mut enabled = before["payload"]["config"].clone();
    assert_eq!(enabled["relay"]["enabled"], false);
    assert_eq!(enabled["autoArchiveAfterMerge"], false);
    enabled["autoArchiveAfterMerge"] = json!(true);
    let id = subscribe(&d, &ctx, &mut rx).await;
    let response = d.dispatch_session(patch(true), &ctx).await.unwrap();
    assert_eq!(
        response,
        json!({"type":"set_daemon_config_response","payload":{"requestId":"patch","config":enabled}})
    );
    let status = |subscription_id: &str| {
        json!({"type":"status","payload":{
            "subscriptionId":subscription_id,"status":"daemon_config_changed","config":enabled
        }})
    };
    // Keep the notification queued until release, as on a slow connection.
    assert_eq!(rx.len(), 1);
    let mut saved = initial.clone();
    saved["daemon"]["autoArchiveAfterMerge"] = json!(true);
    assert_eq!(disk(), saved);
    assert_eq!(d.dispatch(patch(true)).await, response);
    let release =
        json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id});
    assert!(d.dispatch_session(release.clone(), &ctx).await.is_none());
    assert_eq!(next(&mut rx), status(&id));
    let released = next(&mut rx);
    assert_eq!(
        released,
        json!({"type":"subscription.release.response",
        "payload":{"requestId":"release","subscriptionId":id}})
    );
    let mut disable = patch(false);
    disable["requestId"] = json!("patch-off");
    let off = d.dispatch_session(disable, &ctx).await.unwrap();
    assert_eq!(
        off,
        json!({"type":"set_daemon_config_response","payload":{
            "requestId":"patch-off","config":before["payload"]["config"]
        }})
    );
    // The SDK reads back on the released connection before counting events.
    assert_eq!(d.dispatch_session(get(), &ctx).await.unwrap(), before);
    assert_eq!(disk(), initial);
    assert!(rx.try_recv().is_err());
    let renewed = subscribe(&d, &ctx, &mut rx).await;
    assert_ne!(renewed, id);
    // Retrying the old release must not cancel the new subscription.
    assert!(d.dispatch_session(release, &ctx).await.is_none());
    assert_eq!(next(&mut rx), released);
    assert_eq!(d.dispatch(patch(true)).await, response);
    assert_eq!(next(&mut rx), status(&renewed));
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn stopping_session_is_pruned_without_losing_a_live_subscribers_update() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(8);
    let closing = SessionContext::with_ownership(output, false, true);
    subscribe(&d, &closing, &mut rx).await;
    let (output, mut live_rx) = SessionOutput::channel(8);
    let live = SessionContext::with_ownership(output, false, true);
    let id = subscribe(&d, &live, &mut live_rx).await;

    // The writer can signal stop before session teardown clears its owners.
    closing.stopping.send_replace(true);
    let response = d.dispatch(patch(true)).await;
    assert_eq!(response["type"], "set_daemon_config_response");
    assert!(rx.try_recv().is_err());
    assert_eq!(d.daemon_config.lock().await.observers.len(), 1);
    let event = next(&mut live_rx);
    assert_eq!(event["payload"]["subscriptionId"], id);
    assert_eq!(event["payload"]["config"], response["payload"]["config"]);
    assert!(live_rx.try_recv().is_err());
    closing.shutdown();
    live.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn legacy_replacement_silences_config_events_without_an_owned_id() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::new(output, false);
    ctx.checkout_events.start(
        d.checkout_pipeline.clone(),
        ctx.outbound.clone(),
        ctx.stopping.clone(),
        true,
    );
    subscribe(&d, &ctx, &mut rx).await;
    let on = d.dispatch(patch(true)).await;
    assert_eq!(
        next(&mut rx),
        json!({"type":"status","payload":{
            "status":"daemon_config_changed","config":on["payload"]["config"]
        }})
    );
    let replace = json!({"type":"session.events.set_subscription.request","requestId":"replace",
                         "events":["status.server_info"]});
    assert!(d.dispatch_session(replace, &ctx).await.is_none());
    assert_eq!(next(&mut rx)["payload"]["requestId"], "replace");
    assert_eq!(
        d.dispatch(patch(false)).await["payload"]["config"]["autoArchiveAfterMerge"],
        false
    );
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn config_release_only_affects_the_owning_session() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(8);
    let owner = SessionContext::with_ownership(output, false, true);
    let id = subscribe(&d, &owner, &mut rx).await;
    let (other_output, mut other_rx) = SessionOutput::channel(8);
    let other = SessionContext::with_ownership(other_output, false, true);
    let other_id = subscribe(&d, &other, &mut other_rx).await;
    assert_ne!(id, other_id);

    // A release on the other connection cannot cancel the owner's subscription.
    for (request_id, target) in [("foreign", &id), ("own", &other_id)] {
        let release = json!({"type":"subscription.release.request","requestId":request_id,
                             "subscriptionId":target});
        assert!(d.dispatch_session(release, &other).await.is_none());
        assert_eq!(
            next(&mut other_rx),
            json!({"type":"subscription.release.response",
                   "payload":{"requestId":request_id,"subscriptionId":target}})
        );
    }
    let response = d.dispatch_session(patch(true), &other).await.unwrap();
    assert_eq!(response["payload"]["config"]["autoArchiveAfterMerge"], true);
    assert_eq!(
        next(&mut rx),
        json!({"type":"status","payload":{
            "subscriptionId":id,"status":"daemon_config_changed","config":response["payload"]["config"]
        }})
    );
    assert!(rx.try_recv().is_err());
    assert!(other_rx.try_recv().is_err());
    owner.shutdown();
    other.shutdown();
    d.shutdown().await;
}

#[tokio::test]
async fn reload_notifies_only_remaining_owners_after_a_successful_change() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("config.json");
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (output, mut rx) = SessionOutput::channel(8);
    let ctx = SessionContext::with_ownership(output, false, true);
    let first = subscribe(&d, &ctx, &mut rx).await;
    let second = subscribe(&d, &ctx, &mut rx).await;
    assert_ne!(first, second);
    let release = |id: &str| json!({"type":"subscription.release.request","requestId":"release","subscriptionId":id});
    assert!(d.dispatch_session(release(&first), &ctx).await.is_none());
    assert_eq!(next(&mut rx)["payload"]["subscriptionId"], first);

    // A failed disk write or reload must not change or publish the snapshot.
    fs::write(&path, r#"{"daemon":null}"#).unwrap();
    assert_eq!(d.dispatch(patch(true)).await["type"], "rpc_error");
    assert_eq!(reload_without_rewrite(&d, &path).await["type"], "rpc_error");
    assert_eq!(
        d.dispatch(get()).await["payload"]["config"]["autoArchiveAfterMerge"],
        false
    );
    assert!(rx.try_recv().is_err());

    let mut edit = json!({"daemon":{"autoArchiveAfterMerge":true,"relay":{"enabled":true}}});
    fs::write(&path, edit.to_string()).unwrap();
    let changed = expected_reload(&["daemon.autoArchiveAfterMerge"], &["daemon.relay"]);
    assert_eq!(reload_without_rewrite(&d, &path).await, changed);
    let mut current = d.dispatch(get()).await;
    assert_eq!(current["payload"]["config"]["relay"]["enabled"], false);
    assert_eq!(current["payload"]["config"]["autoArchiveAfterMerge"], true);
    assert_eq!(
        next(&mut rx),
        json!({"type":"status","payload":{
            "subscriptionId":second,"status":"daemon_config_changed","config":current["payload"]["config"]
        }})
    );
    // A no-op reload still reports the pending relay restart.
    assert_eq!(
        reload_without_rewrite(&d, &path).await,
        expected_reload(&[], &["daemon.relay"])
    );
    assert!(rx.try_recv().is_err());

    // The last owner can release while the file is invalid. Repairing it must
    // still update the snapshot without sending another status to that owner.
    edit["daemon"]["autoArchiveAfterMerge"] = json!("false");
    fs::write(&path, edit.to_string()).unwrap();
    assert_eq!(
        reload_without_rewrite(&d, &path).await["payload"]["code"],
        "handler_error"
    );
    assert_eq!(d.dispatch(get()).await, current);
    assert!(rx.try_recv().is_err());
    assert!(d.dispatch_session(release(&second), &ctx).await.is_none());
    assert_eq!(
        next(&mut rx),
        json!({"type":"subscription.release.response",
               "payload":{"requestId":"release","subscriptionId":second}})
    );
    edit["daemon"]["autoArchiveAfterMerge"] = json!(false);
    fs::write(&path, edit.to_string()).unwrap();
    assert_eq!(reload_without_rewrite(&d, &path).await, changed);
    current["payload"]["config"]["autoArchiveAfterMerge"] = json!(false);
    assert_eq!(d.dispatch(get()).await, current);
    assert!(rx.try_recv().is_err());
    ctx.shutdown();
    d.shutdown().await;
}
