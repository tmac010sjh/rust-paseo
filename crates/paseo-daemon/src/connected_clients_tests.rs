use super::*;
use crate::{
    client_observations::ClientObservations,
    transport::{SessionFrame, SessionOutput},
};
use tokio::time::timeout;

fn hello(id: &str, kind: &str) -> Hello {
    Hello {
        client_id: id.to_owned(),
        client_type: serde_json::from_value(json!(kind)).unwrap(),
        protocol_version: 1,
        terminal_chunked_replay: false,
        frame_options: Default::default(),
        owned_subscriptions: false,
        timeline_provider_switches: false,
        timeline_rewind_operations: false,
        workspace_waiting_status: false,
        projected_subagent_timeline: false,
        provider_subagents: false,
        timeline_notifications: false,
        client_info: json!({"name":"  test\n\u{202e}device\u{0000}  ","platform":"linux"}),
        app_version: Some("0.21.0".to_owned()),
        auth_method: "unprotected",
        auth_version: 0,
        host_link: false,
    }
}
fn peer(transport: &'static str) -> PeerIdentity {
    PeerIdentity {
        transport,
        ip: (transport == "local").then(|| "127.0.0.1".parse().unwrap()),
        user_agent: None,
    }
}
fn frame(frame: SessionFrame) -> Value {
    let SessionFrame::Json(v) = frame else {
        panic!("JSON expected")
    };
    v
}

#[test]
fn identities_aggregate_refresh_reconnect_and_expire_without_leaking_trust() {
    let registry = Arc::new(ConnectedClients::default());
    let mut identity = hello("client", "browser");
    let a = registry.register(&identity, peer("local"));
    let b = registry.register(&identity, peer("relay"));
    assert_eq!(a.id, b.id);
    let first = registry.snapshot(&a.id, false);
    assert_eq!(first[0]["socketCount"], 2);
    assert_eq!(first[0]["name"], "test device");
    assert_eq!(first[0]["transport"], "relay");
    assert!(first[0]["remoteIp"].is_null());
    drop(b);
    let cli = registry.register(&hello("internal", "cli"), peer("local_ipc"));
    assert_eq!(registry.snapshot(&a.id, false).as_array().unwrap().len(), 1);
    assert_eq!(
        registry.snapshot(&cli.id, false).as_array().unwrap().len(),
        2
    );
    identity.auth_method = "local_credential";
    let trusted = registry.register(&identity, peer("local"));
    assert_ne!(a.id, trusted.id);
    let id = a.id.clone();
    drop(a);
    let rows = registry.snapshot(&id, true);
    assert_eq!(rows[0]["socketCount"], 0);
    assert_eq!(rows[0]["isCurrentSession"], true);
    identity.auth_method = "unprotected";
    identity.client_info["name"] = json!("new metadata");
    let resumed = registry.register(&identity, peer("local"));
    assert_eq!(resumed.id, id);
    assert_eq!(
        registry.snapshot(&id, true)[0]["connectedAt"],
        first[0]["connectedAt"]
    );
    assert_eq!(registry.snapshot(&id, true)[0]["name"], "new metadata");
    drop(resumed);
    // Simulate the deadline without a 90-second test or changing production time.
    for entry in registry
        .shard(&serde_json::to_string(&("owner", "remote", "client")).unwrap())
        .lock()
        .unwrap()
        .values_mut()
    {
        if entry.id == id {
            entry.expires = Some(Instant::now() - Duration::from_secs(1));
        }
    }
    registry.reap();
    assert!(
        !registry
            .snapshot("", true)
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v["sessionId"] == id)
    );
    let after_expiry = registry.register(&identity, peer("local"));
    assert_ne!(after_expiry.id, id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observers_ack_before_update_release_replacement_and_slow_reader_isolation() {
    let registry = Arc::new(ConnectedClients::default());
    let current = registry.register(&hello("current", "browser"), peer("local"));
    let (out, mut rx) = SessionOutput::channel(16);
    let stop = watch::channel(false).0;
    let owners = ClientObservations::default();
    let req = json!({"type":"daemon.clients.list.request","requestId":"observe","observe":true});
    owners
        .list(registry.clone(), &current.id, &out, &stop, &req)
        .unwrap();
    let second = registry.register(&hello("second", "browser"), peer("local"));
    let ack = frame(rx.recv().await.unwrap());
    assert_eq!(ack["type"], "daemon.clients.list.response");
    let changed = frame(
        timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(changed["type"], "daemon.clients.changed");
    assert_eq!(changed["payload"]["sessions"].as_array().unwrap().len(), 2);
    assert_eq!(
        changed["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    owners
        .list(registry.clone(), &current.id, &out, &stop, &req)
        .unwrap();
    let new_ack = frame(rx.recv().await.unwrap());
    assert_ne!(
        ack["payload"]["subscriptionId"],
        new_ack["payload"]["subscriptionId"]
    );
    assert!(
        !owners
            .release(
                &out,
                &stop,
                &json!({"subscriptionId":ack["payload"]["subscriptionId"]})
            )
            .unwrap()
    );
    assert!(owners.release(&out,&stop,&json!({"requestId":"release","subscriptionId":new_ack["payload"]["subscriptionId"]})).unwrap());
    assert_eq!(
        frame(rx.recv().await.unwrap())["type"],
        "subscription.release.response"
    );
    drop(second);
    assert!(
        timeout(Duration::from_millis(180), rx.recv())
            .await
            .is_err()
    );
    let (slow, _rx) = SessionOutput::channel(1);
    let slow_stop = watch::channel(false).0;
    let mut stopped = slow_stop.subscribe();
    let slow_owners = ClientObservations::default();
    slow_owners
        .list(registry.clone(), &current.id, &slow, &slow_stop, &req)
        .unwrap();
    let _third = registry.register(&hello("third", "browser"), peer("local"));
    timeout(Duration::from_secs(3), stopped.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(*stopped.borrow());
    assert!(!*stop.borrow());
    owners.shutdown();
    assert!(
        owners
            .list(registry, &current.id, &out, &stop, &req)
            .is_err()
    );
}

#[tokio::test]
async fn hello_metadata_is_strict_and_auth_classification_uses_the_admission_result() {
    let credential = crate::auth::LocalCredential::from_token(&"A".repeat(43)).unwrap();
    let policy =
        crate::auth::SessionAdmission::NodeCompatible(crate::auth_admission::AdmissionPolicy::new(
            None,
            Some(credential),
            std::num::NonZeroUsize::new(1).unwrap(),
        ));
    for (auth, method) in [
        (None, "unprotected"),
        (
            Some(json!({"kind":"password","password":"test-only"})),
            "unprotected",
        ),
        (
            Some(json!({"kind":"localCredential","token":"wrong"})),
            "unprotected",
        ),
        (
            Some(json!({"kind":"localCredential","token":"A".repeat(43)})),
            "local_credential",
        ),
    ] {
        let mut value = json!({"type":"hello","clientId":" trimmed ","clientType":"browser","protocolVersion":1,
            "clientInfo":{"platform":"linux","name":"display","unrecognized":"must be removed"}});
        if let Some(auth) = auth {
            value["auth"] = auth;
        }
        let hello =
            crate::auth::authenticate_hello(&serde_json::to_vec(&value).unwrap(), &policy, 1)
                .await
                .unwrap();
        assert_eq!(hello.auth_method, method);
        assert_eq!(hello.client_id, "trimmed");
        assert!(hello.client_info.get("unrecognized").is_none());
        value["clientInfo"]["platform"] = json!(42);
        assert!(
            crate::auth::authenticate_hello(&serde_json::to_vec(&value).unwrap(), &policy, 1)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn latest_node_oracle_covers_local_credential_transport_boundary_and_auth_methods() {
    use crate::{
        auth::{LocalCredential, SessionAdmission, authenticate_hello, authenticate_relay_hello},
        auth_admission::AdmissionPolicy,
    };
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/admission-oracle.json"
    ))
    .unwrap();
    let hash = bcrypt::hash("synthetic-admission-latest", 4).unwrap();
    for row in fixture["rows"].as_array().unwrap() {
        let policy = SessionAdmission::NodeCompatible(AdmissionPolicy::new(
            row["configured"].as_bool().unwrap().then(|| hash.clone()),
            Some(LocalCredential::from_token(&"A".repeat(43)).unwrap()),
            std::num::NonZeroUsize::new(1).unwrap(),
        ));
        let mut request =
            json!({"type":"hello","clientId":"oracle","clientType":"browser","protocolVersion":1});
        request["auth"] = match row["credential"].as_str().unwrap() {
            "none" => Value::Null,
            "local_valid" => json!({"kind":"localCredential","token":"A".repeat(43)}),
            "local_invalid" => json!({"kind":"localCredential","token":"invalid"}),
            "password_valid" => json!({"kind":"password","password":"synthetic-admission-latest"}),
            "password_invalid" => json!({"kind":"password","password":"invalid"}),
            _ => unreachable!(),
        };
        if request["auth"].is_null() {
            request.as_object_mut().unwrap().remove("auth");
        }
        let bytes = serde_json::to_vec(&request).unwrap();
        let result = if row["local"] == true {
            authenticate_hello(&bytes, &policy, 1).await
        } else {
            authenticate_relay_hello(&bytes, &policy, 1).await
        };
        let actual = match result {
            Ok(hello) => json!({"auth_method":hello.auth_method}),
            Err(Some(rejection)) => json!({"rejection":rejection.reason()}),
            Err(None) => panic!("synthetic schema should be valid"),
        };
        assert_eq!(actual, row["result"]);
    }
}

#[tokio::test]
async fn password_publication_fences_delayed_registration_and_old_raii_cannot_remove_recreated_session()
 {
    use crate::daemon_password::DaemonPasswordStore;
    let registry = Arc::new(ConnectedClients::default());
    let store = DaemonPasswordStore::with_budget(None, false, None, 4, 1);
    assert!(store.bind_sessions(&registry));
    let (control, revoked) = watch::channel(None);
    let identity = hello("reused", "browser");
    let old = store
        .admit_current(0, false, || {
            registry.register_session(&identity, peer("local"), control)
        })
        .unwrap();
    let old_id = old.id.clone();
    let changed = store
        .set_password(Some("synthetic-fenced".into()), None, true)
        .await
        .unwrap();
    assert_eq!(changed.disconnected_session_count, 1);
    assert_eq!(*revoked.borrow(), Some("Password required"));
    assert!(
        store
            .admit_current(0, false, || registry.register(&identity, peer("local")))
            .is_none()
    );
    let new = store
        .admit_current(1, false, || registry.register(&identity, peer("local")))
        .unwrap();
    assert_ne!(new.id, old_id);
    drop(old);
    assert_eq!(registry.snapshot(&new.id, true)[0]["socketCount"], 1);
    // Retained trustworthy sessions bypass the epoch gate, never the credential gate.
    assert!(store.admit_current(0, true, || ()).is_some());
    let cleared = store.set_password(None, None, true).await.unwrap();
    assert_eq!(cleared.disconnected_session_count, 0);
    assert!(store.admit_current(0, false, || ()).is_some());
}

#[tokio::test]
async fn pending_rotation_notice_survives_a_subsequent_clear_and_noop_clear_does_not_wake_it() {
    use crate::daemon_password::DaemonPasswordStore;
    let store = DaemonPasswordStore::with_budget(None, false, None, 4, 1);
    let mut changes = Some(store.changes());
    store.set_password(None, None, true).await.unwrap();
    assert!(
        timeout(
            Duration::from_millis(20),
            crate::auth::wait_for_password_rotation(&mut changes)
        )
        .await
        .is_err()
    );
    store
        .set_password(Some("synthetic-rotate-clear".into()), None, true)
        .await
        .unwrap();
    store.set_password(None, None, true).await.unwrap();
    assert_eq!(
        timeout(
            Duration::from_secs(1),
            crate::auth::wait_for_password_rotation(&mut changes)
        )
        .await
        .unwrap(),
        "Password required"
    );
}

#[test]
fn legacy_user_agents_and_sanitization_match_node_metadata() {
    let registry = Arc::new(ConnectedClients::default());
    let mut h = hello("legacy", "mobile");
    h.client_info = Value::Null;
    let mut p = peer("local");
    p.user_agent = Some("Mozilla Macintosh Mac OS X Electron/42".into());
    let r = registry.register(&h, p);
    let row = &registry.snapshot(&r.id, false)[0];
    assert_eq!(row["appKind"], "desktop");
    assert_eq!(row["platform"], "macos");
    h.client_id = "browser".into();
    h.client_type = crate::auth::ClientType::Browser;
    let mut p = peer("local");
    p.user_agent = Some("Mozilla Linux Chrome/1 Edg/2".into());
    let r = registry.register(&h, p);
    let row = &registry.snapshot(&r.id, false)[0];
    assert_eq!(row["name"], "Edge on Linux");
    assert_eq!(row["browserName"], "Edge");
    assert_eq!(
        sanitize(&json!("\u{feff}foo\u{0085}bar\t\n  baz"), 128),
        Some("foo\u{0085}bar baz".into())
    );
}

#[cfg(test)]
#[path = "client_boundary_tests.rs"]
mod client_boundary_tests;

#[test]
fn disconnected_client_preserves_the_complete_display_and_revocation_contract() {
    let clients = Arc::new(ConnectedClients::default());
    let mut h = hello("retained", "cli");
    h.client_info = json!({
        "name":"named", "platform":"linux","appKind":"custom", "osName":"OS",
        "osVersion":"version", "deviceModel":"model", "browserName":"browser"
    });
    h.host_link = true;
    let first = clients.register(&h, peer("local"));
    let mut second_peer = peer("relay");
    second_peer.ip = Some("::ffff:127.0.0.2".parse().unwrap());
    let second = clients.register(&h, second_peer);
    let id = first.id.clone();
    let active = clients.snapshot("", false);
    let mut expected = json!({
        "principalId":"owner","deviceKey":"client:owner:retained","permissions":OWNER_PERMISSIONS,
        "connectedAt":active[0]["connectedAt"],"name":"named","platform":"linux",
        "appKind":"custom","osName":"OS","osVersion":"version","deviceModel":"model",
        "browserName":"browser","clientType":"cli","authMethod":"unprotected",
        "servesHostLink":true,"appVersion":"0.21.0","sessionId":id,"isCurrentSession":false,
        "socketCount":2,"transport":"relay","remoteIp":"127.0.0.2","ipSource":"direct"
    });
    assert!(expected["connectedAt"].is_string());
    assert_eq!(active, json!([expected]));
    drop(second);
    assert_eq!(clients.snapshot("", false)[0]["remoteIp"], "127.0.0.1");
    drop(first);
    expected["socketCount"] = json!(0);
    assert_eq!(clients.snapshot("", false), json!([expected]));

    h.client_info = Value::Null;
    h.app_version = None;
    h.host_link = false;
    h.auth_method = "password";
    let resumed = clients.register(&h, peer("local"));
    assert_eq!(resumed.id, id);
    expected["authMethod"] = json!("password");
    expected["socketCount"] = json!(1);
    expected["transport"] = json!("local");
    expected["remoteIp"] = json!("127.0.0.1");
    assert_eq!(clients.snapshot("", false), json!([expected]));
    drop(resumed);
    assert_eq!(clients.revoke_remote(None, "rotation"), 1);
    assert_eq!(clients.snapshot("", true), json!([]));
    assert_ne!(clients.register(&h, peer("local")).id, id);
}

#[test]
fn current_and_hidden_clients_update_explicitly_empty_metadata_on_resume() {
    let clients = Arc::new(ConnectedClients::default());
    let mut h = hello("blank", "mcp");
    let a = clients.register(&h, peer("local"));
    let id = a.id.clone();
    drop(a);
    h.client_info = json!({});
    h.app_version = Some("  ".into());
    let b = clients.register(&h, peer("relay"));
    assert_eq!(b.id, id);
    assert_eq!(clients.snapshot("", false), json!([]));
    let snapshot = clients.snapshot(&id, false);
    assert_eq!(snapshot[0]["appKind"], "mcp");
    for key in ["appVersion", "platform", "name", "osName", "browserName"] {
        assert_eq!(snapshot[0].get(key), Some(&Value::Null));
    }
    assert!(snapshot[0].get("servesHostLink").is_none());
}
