use super::*;

// Exercise the same wire representation that a client receives.
fn display_metadata(hello: &Hello, peer: &PeerIdentity) -> Value {
    let clients = Arc::new(ConnectedClients::default());
    let registration = clients.register(hello, peer.clone());
    clients.snapshot(&registration.id, true)[0].take()
}

#[test]
fn metadata_fallbacks_preserve_explicit_names_and_clip_at_utf16_boundaries() {
    let mut h = hello("session", "browser");
    h.client_info = Value::Null;
    for (ua, expected) in [
        ("iPhone Safari/1", "Safari on iOS"),
        ("Android OPR/1 Chrome/2", "Opera on Android"),
        ("CrOS Chrome/1", "Chrome on ChromeOS"),
        ("Windows NT Firefox/1", "Firefox on Windows"),
        ("Mac OS X FxiOS/1", "Firefox on macOS"),
        ("X11 CriOS/1", "Chrome on Linux"),
        ("Safari/1", "Safari"),
    ] {
        let mut p = peer("local");
        p.user_agent = Some(ua.into());
        let info = display_metadata(&h, &p);
        assert_eq!(info["appKind"], "web");
        assert_eq!(info["name"], expected);
    }
    let mut p = peer("local");
    p.user_agent = Some("unknown".into());
    assert_eq!(display_metadata(&h, &p)["browserName"], Value::Null);
    p.user_agent = Some("Electron/1".into());
    assert_eq!(display_metadata(&h, &p)["platform"], Value::Null);
    h.client_info = json!({"name":"named","appKind":"custom","platform":"linux"});
    let info = display_metadata(&h, &p);
    assert_eq!(info["name"], "named");
    assert_eq!(info["appKind"], "custom");
    assert_eq!(info["platform"], "linux");
    assert_eq!(sanitize(&json!("a🦀b"), 2).as_deref(), Some("a"));
    assert_eq!(sanitize(&json!("a🦀b"), 3).as_deref(), Some("a🦀"));
    assert_eq!(sanitize(&json!("\u{2066}\r\n\u{200e}"), 20), None);
}

#[tokio::test(start_paused = true)]
async fn grace_period_keeps_absent_metadata_but_expired_peers_cannot_reclaim_identity() {
    let registry = Arc::new(ConnectedClients::default());
    let mut h = hello("grace", "browser");
    let first = registry.register(&h, peer("local"));
    let id = first.id.clone();
    drop(first);
    tokio::time::advance(RECONNECT_GRACE - Duration::from_millis(1)).await;
    h.client_info = Value::Null;
    h.app_version = None;
    let mut p = peer("local");
    p.ip = Some("::ffff:127.0.0.1".parse().unwrap());
    let resumed = registry.register(&h, p);
    assert_eq!(resumed.id, id);
    let row = &registry.snapshot(&id, false)[0];
    assert_eq!(row["name"], "test device");
    assert_eq!(row["appVersion"], "0.21.0");
    assert_eq!(row["remoteIp"], "127.0.0.1");
    drop(resumed);
    tokio::time::advance(RECONNECT_GRACE).await;
    assert_eq!(registry.snapshot(&id, true), json!([]));
    let mut changes = registry.changes();
    assert_eq!(registry.revoke_remote(None, "expired"), 0);
    assert!(!changes.has_changed().unwrap());
    let mut p = peer("local");
    p.ip = Some("::1".parse().unwrap());
    let fresh = registry.register(&h, p);
    assert_ne!(fresh.id, id);
    assert_eq!(registry.snapshot(&id, false)[0]["remoteIp"], "::1");
    assert!(registry.snapshot(&id, false)[0]["name"].is_null());
    changes.borrow_and_update();
    registry.reap();
    assert!(!changes.has_changed().unwrap());
    let weak = Arc::downgrade(&registry);
    drop(registry);
    assert!(weak.upgrade().is_none());
    drop(fresh);
    assert!(changes.changed().await.is_err());
}

#[tokio::test]
async fn independent_observers_hit_the_bound_and_drop_all_registry_handles_on_shutdown() {
    let registry = Arc::new(ConnectedClients::default());
    let mut h = hello("link", "cli");
    h.host_link = true;
    let link = registry.register(&h, peer("local"));
    let mcp = registry.register(&hello("internal", "mcp"), peer("local"));
    let mut hub = hello("hub", "hub");
    hub.client_info = Value::Null;
    let current = registry.register(&hub, peer("relay"));
    let sessions = registry.snapshot(&current.id, false);
    assert_eq!(sessions.as_array().unwrap().len(), 2);
    assert_eq!(sessions[0]["name"], "Paseo Hub");
    assert_eq!(sessions[1]["sessionId"], link.id);
    assert_eq!(sessions[1]["servesHostLink"], true);
    assert_eq!(
        registry.snapshot(&mcp.id, true).as_array().unwrap().len(),
        3
    );
    let (out, mut rx) = SessionOutput::channel(1);
    let stop = watch::channel(false).0;
    let owners = ClientObservations::with_ownership(true);
    let req = json!({"requestId":"listen","observe":true});
    let list = |r: &Value| owners.list(registry.clone(), &current.id, &out, &stop, r);
    let mut ids = std::collections::HashSet::new();
    for _ in 0..32 {
        list(&req).unwrap();
        let response = frame(rx.try_recv().unwrap());
        assert!(
            ids.insert(
                response["payload"]["subscriptionId"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            )
        );
        assert_eq!(response["payload"]["sessions"], sessions);
    }
    let err = list(&req).unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Too many client subscriptions")
    );
    assert!(!*stop.borrow());
    list(&json!({"requestId":"once"})).unwrap();
    let release = json!({"requestId":"free","subscriptionId":ids.iter().next().unwrap()});
    let err = owners.release(&out, &stop, &release).unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        ("CONFLICT", "Session output queue is full")
    );
    assert!(*stop.borrow());
    assert!(!owners.release(&out, &stop, &release).unwrap());
    let err = list(&req).unwrap_err();
    assert_eq!(err.message, "Session output queue is full");
    let read = frame(rx.try_recv().unwrap());
    assert_eq!(read["payload"]["requestId"], "once");
    assert!(read["payload"].get("subscriptionId").is_none());
    owners.shutdown();
    assert_eq!(list(&req).unwrap_err().message, "Session is closing");
    timeout(Duration::from_secs(5), async {
        while stop.receiver_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(registry.changed.receiver_count(), 0);
    assert_eq!(Arc::strong_count(&registry), 1);
}
#[tokio::test(start_paused = true)]
async fn reconnect_capacity_evicts_only_the_oldest_disconnected_peer() {
    // Keep the per-shard limit intact and route all registrations to one shard.
    let mut clients = ConnectedClients::default();
    clients.shards.truncate(1);
    let clients = Arc::new(clients);
    let active = clients.register(&hello("online", "browser"), peer("local"));
    let first = clients.register(&hello("oldest", "browser"), peer("relay"));
    let old_id = first.id.clone();
    drop(first);
    tokio::time::advance(Duration::from_millis(1)).await;
    let mut last_id = String::new();
    for i in 0..MAX_RETAINED_PER_SHARD {
        let guard = clients.register(&hello(&format!("reconnect-{i}"), "browser"), peer("relay"));
        last_id = guard.id.clone();
    }
    let rows = clients.snapshot(&active.id, true);
    let rows = rows.as_array().unwrap();
    assert_eq!(rows.len(), MAX_RETAINED_PER_SHARD + 1);
    assert_eq!(rows[0]["sessionId"], active.id);
    assert_eq!(rows[0]["socketCount"], 1);
    assert!(rows.iter().all(|row| row["sessionId"] != old_id));
    let restored = clients.register(
        &hello(
            &format!("reconnect-{}", MAX_RETAINED_PER_SHARD - 1),
            "browser",
        ),
        peer("local"),
    );
    assert_eq!(restored.id, last_id);
    let fresh = clients.register(&hello("oldest", "browser"), peer("relay"));
    assert_ne!(fresh.id, old_id);
    let mut cli = hello("shell", "cli");
    cli.client_info = Value::Null;
    let mut remote = peer("local");
    remote.user_agent = Some("Linux Chrome/1".into());
    let info = display_metadata(&cli, &remote);
    assert_eq!(info["browserName"], Value::Null);
    assert_eq!(info["appKind"], "cli");
}
