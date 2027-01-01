use super::*;
use crate::{
    auth::HelloRequest, connected_clients::PeerIdentity, transport::SessionOutputReceiver,
};

struct Connection {
    session: LocalSession,
    commands: mpsc::Sender<serde_json::Value>,
    binary: mpsc::Sender<Vec<u8>>,
    output: SessionOutputReceiver,
}
fn connection() -> Connection {
    let token = "q".repeat(43);
    let hello = HelloRequest::parse(
        json!({"type":"hello","clientId":"test","clientType":"cli","protocolVersion":1,
        "auth":{"kind":"localCredential","token":token}}),
    )
    .unwrap()
    .authenticate(&LocalCredential::from_token(&token).unwrap(), 1)
    .unwrap();
    let (commands, inbound) = mpsc::channel(8);
    let (binary, binary_inbound) = mpsc::channel(2);
    let (outbound, output) = SessionOutput::channel(1);
    let session = LocalSession {
        peer: PeerIdentity {
            transport: "local",
            ip: None,
            user_agent: None,
        },
        hello,
        inbound,
        binary_inbound,
        outbound,
        password_store: None,
        revocation: watch::channel(None).0,
    };
    Connection {
        session,
        commands,
        binary,
        output,
    }
}

#[tokio::test]
async fn stale_admission_or_full_greeting_drops_registration_before_dispatch() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    let (_stop, stopping) = watch::channel(false);
    for (method, expected) in [
        ("unprotected", "Password required"),
        ("password", "Incorrect password"),
        ("revoked", "revoked"),
        ("full", ""),
    ] {
        let mut c = connection();
        let revoke = c.session.revocation.subscribe();
        match method {
            "full" => c.session.outbound.try_send(json!({"prior":true})).unwrap(),
            "revoked" => {
                c.session.revocation.send_replace(Some("revoked"));
            }
            _ => {
                c.session.hello.auth_method = method;
                c.session.hello.auth_version = 1;
                c.session.password_store = Some(crate::daemon_password::DaemonPasswordStore::new(
                    Some("configured".into()),
                    false,
                    None,
                ));
            }
        }
        c.commands
            .try_send(json!({"type":"ping","requestId":"never"}))
            .unwrap();
        serve_session(
            c.session,
            d.clone(),
            1,
            stopping.clone(),
            false,
            Some(metrics.clone()),
        )
        .await;
        assert_eq!(revoke.borrow().unwrap_or_default(), expected);
        if method == "full" {
            let Some(SessionFrame::Json(first)) = c.output.recv().await else {
                panic!("missing prior frame")
            };
            assert_eq!(first, json!({"prior":true}));
        }
        assert!(c.output.recv().await.is_none());
        assert!(c.commands.is_closed() && c.binary.is_closed());
        let info = metrics.diagnostics_response().1;
        assert_eq!(info.health.active_sessions, 0);
        assert_eq!(info.runtime.requests.count, 0);
        if matches!(method, "password" | "unprotected") {
            assert_eq!(d.connected_clients.snapshot("", true), json!([]));
        }
    }
    d.shutdown().await;
}

#[tokio::test]
async fn overflowing_each_ordered_lane_discards_later_mutation_and_drains_binary_owner() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let (_stop, stopping) = watch::channel(false);
    for (kind, count) in [
        ("terminal_input", 2),
        ("unsubscribe_checkout_diff_request", 5),
        ("daemon.clients.list.request", 5),
        ("ping", 1),
    ] {
        let metrics = Arc::new(RuntimeMetrics::default());
        let mut c = connection();
        // In a single poll, the biased receive loop fills a bounded lane
        // before any ordered worker can start. Leave the greeting unread.
        if kind != "ping" {
            c.binary.try_send(vec![0]).unwrap();
        }
        for i in 0..count {
            c.commands
                .try_send(json!({"type":kind,"requestId":i.to_string()}))
                .unwrap();
        }
        c.commands
            .try_send(json!({"type":"agent.create.request","requestId":"never",
            "config":{"provider":"pi","cwd":home.path()}}))
            .unwrap();
        timeout(
            Duration::from_secs(5),
            serve_session(
                c.session,
                d.clone(),
                1,
                stopping.clone(),
                false,
                Some(metrics.clone()),
            ),
        )
        .await
        .unwrap();
        assert!(c.commands.is_closed() && c.binary.is_closed());
        let Some(SessionFrame::Json(info)) = c.output.recv().await else {
            panic!("expected server info")
        };
        assert_eq!(info["type"], "status");
        assert_eq!(info["payload"]["status"], "server_info");
        assert!(c.output.recv().await.is_none());
        assert!(d.storage().agents.list_all().is_empty());
        let snapshot = metrics.diagnostics_response().1;
        assert_eq!(snapshot.health.active_sessions, 0);
        assert_eq!(snapshot.runtime.queue_depth, 0);
        assert_eq!(snapshot.runtime.requests.count, u64::from(kind == "ping"));
        let clients = d.connected_clients.snapshot("", true);
        assert_eq!(clients[0]["socketCount"], 0);
    }
    d.shutdown().await;
}

#[tokio::test]
async fn ordered_reply_does_not_leave_queue_depth_until_another_frame_arrives() {
    let home = tempfile::tempdir().unwrap();
    let d = SessionDispatcher::open(home.path()).await.unwrap();
    let metrics = Arc::new(RuntimeMetrics::default());
    // Other sessions retain their outstanding requests throughout this test.
    metrics.add_queue_depth(2);
    let mut c = connection();
    let (stop, stopping) = watch::channel(false);
    timeout(Duration::from_secs(5), async {
        let worker = tokio::spawn(serve_session(
            c.session,
            d.clone(),
            1,
            stopping,
            false,
            Some(metrics.clone()),
        ));
        c.output.recv().await.unwrap();
        for (i, kind) in ["ping", "daemon.clients.list.request"].iter().enumerate() {
            c.commands
                .try_send(json!({"type":kind,"requestId":i.to_string(),"observe":false,"includeInternal":true}))
                .unwrap();
            let Some(SessionFrame::Json(reply)) = c.output.recv().await else {
                panic!("missing response");
            };
            assert_eq!(reply["payload"]["requestId"], i.to_string());
            let snapshot = metrics.diagnostics_response().1;
            assert_eq!(snapshot.runtime.requests.count, (i + 1) as u64);
            assert_eq!(snapshot.runtime.queue_depth, 2, "{kind}");
        }
        stop.send(true).unwrap();
        worker.await.unwrap();
        assert_eq!(metrics.diagnostics_response().1.runtime.queue_depth, 2);
    })
    .await
    .unwrap();
    d.shutdown().await;
}
