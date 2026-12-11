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
        owned_subscriptions: false,
        client_info: json!({"name":"  test\n\u{202e}device\u{0000}  ","platform":"linux"}),
        app_version: Some("0.21.0".to_owned()),
        auth_method: "unprotected",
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
