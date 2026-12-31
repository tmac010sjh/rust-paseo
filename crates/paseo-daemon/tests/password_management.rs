//! Real loopback password RPC and socket lifetime tests. All data is synthetic;
//! assertions never format request credentials, persisted hashes or raw errors.
use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    auth_admission::AdmissionPolicy,
    daemon_password::DaemonPasswordStore,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_storage::HomeStorage;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpStream, time::timeout};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const FIRST: &str = "synthetic-live-first";
const SECOND: &str = "synthetic-live-second";

async fn receive(socket: &mut Socket, predicate: impl Fn(&Value) -> bool) -> Value {
    timeout(Duration::from_secs(15), async {
        loop {
            let frame = socket
                .next()
                .await
                .expect("missing frame")
                .expect("socket read failed");
            if let Message::Text(text) = frame {
                let envelope: Value = serde_json::from_str(&text).expect("invalid wire response");
                if let Some(message) = envelope.get("message") {
                    assert!(paseo_protocol::decode_daemon(text.as_bytes()).is_ok());
                    if predicate(message) {
                        return message.clone();
                    }
                } else if predicate(&envelope) {
                    return envelope;
                }
            }
        }
    })
    .await
    .expect("response deadline")
}
async fn request(socket: &mut Socket, message: Value) -> Value {
    let id = message["requestId"].clone();
    socket
        .send(Message::text(
            json!({"type":"session","message":message}).to_string(),
        ))
        .await
        .unwrap();
    receive(socket, |v| v["payload"]["requestId"] == id).await
}
async fn connect(address: std::net::SocketAddr, id: &str, auth: Option<Value>) -> Socket {
    let (mut socket, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
    let mut hello = json!({"type":"hello","clientId":id,"clientType":"browser","protocolVersion":1,"capabilities":{"owned_subscriptions":true}});
    if let Some(auth) = auth {
        hello["auth"] = auth;
    }
    socket.send(Message::text(hello.to_string())).await.unwrap();
    receive(&mut socket, |v| v["payload"]["status"] == "server_info").await;
    socket
}
async fn closed(socket: &mut Socket, reason: &str) {
    timeout(Duration::from_secs(10), async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Close(Some(close)))) => {
                    assert_eq!(u16::from(close.code), 4401);
                    assert_eq!(close.reason, reason);
                    return;
                }
                Some(Ok(Message::Close(None))) => panic!("missing auth revocation close reason"),
                Some(Ok(_)) => {}
                Some(Err(_)) => panic!("auth revocation socket read failed"),
                None => panic!("socket ended before auth revocation close frame"),
            }
        }
    })
    .await
    .expect("auth revocation deadline");
}
async fn status(socket: &mut Socket) -> Value {
    request(
        socket,
        json!({"type":"daemon.get_status.request","requestId":"status","includeProviders":false}),
    )
    .await
}
fn local_auth() -> Option<Value> {
    Some(json!({"kind":"localCredential","token":TOKEN}))
}
fn password_auth(password: &str) -> Option<Value> {
    Some(json!({"kind":"password","password":password}))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_password_rpc_revokes_logical_sessions_preserves_issuer_and_trusted_and_clears_without_eviction()
 {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(json!({"future":"keep","daemon":{"auth":{"mode":"nodeCompatible"}}}))
        .await
        .unwrap();
    let dispatcher = SessionDispatcher::open(temporary.path()).await.unwrap();
    let store = DaemonPasswordStore::new(None, false, Some(home.clone()));
    let admission = Arc::new(SessionAdmission::NodeCompatible(
        AdmissionPolicy::with_password_store(
            store.clone(),
            Some(LocalCredential::from_token(TOKEN).unwrap()),
        ),
    ));
    let server = SessionServer::bind_with_admission(
        SessionServerConfig {
            transport: paseo_daemon::transport::LocalTransportConfig {
                // Keep the pending hello alive across the bounded password RPC:
                // debug bcrypt can exceed the production five-second handshake.
                handshake_timeout: Duration::from_secs(30),
                ..Default::default()
            },
            ..Default::default()
        },
        dispatcher.clone(),
        admission,
        None,
    )
    .await
    .unwrap();
    let address = server.local_addr();
    let mut issuer = connect(address, "issuer", None).await;
    let mut sibling = connect(address, "issuer", None).await;
    let mut other_a = connect(address, "other", None).await;
    let mut other_b = connect(address, "other", None).await;
    let mut trusted = connect(address, "trusted", local_auth()).await;
    let mut grace = connect(address, "grace", None).await;
    grace.close(None).await.unwrap();
    drop(grace);
    let (mut pending, _) = connect_async(format!("ws://{address}/ws")).await.unwrap();
    // ACK proves the source event selection precedes the mutation on this socket.
    let first = request(&mut issuer,json!({"type":"session.events.set_subscription.request","requestId":"events-one","events":["status.server_info"]})).await;
    let second = request(&mut issuer,json!({"type":"session.events.set_subscription.request","requestId":"events-two","events":["status.server_info"]})).await;
    assert_ne!(
        first["payload"]["subscriptionId"],
        second["payload"]["subscriptionId"]
    );
    request(&mut issuer,json!({"type":"subscription.release.request","requestId":"release","subscriptionId":first["payload"]["subscriptionId"]})).await;
    let result = request(
        &mut issuer,
        json!({"type":"daemon.auth.password.set.request","requestId":"set","password":FIRST}),
    )
    .await;
    assert_eq!(result["type"], "daemon.auth.password.set.response");
    assert_eq!(result["payload"]["disconnectedSessionCount"], 2);
    assert_eq!(result["payload"]["passwordConfigured"], true);
    closed(&mut other_a, "Password required").await;
    closed(&mut other_b, "Password required").await;
    closed(&mut pending, "Password required").await;
    assert_eq!(
        status(&mut sibling).await["payload"]["passwordConfigured"],
        true
    );
    assert_eq!(
        status(&mut trusted).await["payload"]["passwordConfigured"],
        true
    );
    let rows = request(
        &mut issuer,
        json!({"type":"daemon.clients.list.request","requestId":"clients","includeInternal":true}),
    )
    .await;
    assert_eq!(rows["payload"]["sessions"].as_array().unwrap().len(), 2);
    assert_eq!(rows["payload"]["sessions"][0]["socketCount"], 2);
    let mut remote = connect(address, "remote", password_auth(FIRST)).await;
    for (id, current, code) in [
        ("missing", None, "current_password_required"),
        ("incorrect", Some("synthetic-wrong"), "incorrect_password"),
    ] {
        let mut message =
            json!({"type":"daemon.auth.password.set.request","requestId":id,"password":SECOND});
        if let Some(current) = current {
            message["currentPassword"] = json!(current);
        }
        let response = request(&mut remote, message).await;
        assert_eq!(response["type"], "rpc_error");
        assert_eq!(response["payload"]["code"], code);
    }
    let result = request(&mut remote,json!({"type":"daemon.auth.password.set.request","requestId":"rotate","password":SECOND,"currentPassword":FIRST})).await;
    assert_eq!(result["payload"]["disconnectedSessionCount"], 1);
    closed(&mut issuer, "Incorrect password").await;
    closed(&mut sibling, "Incorrect password").await;
    assert_eq!(
        status(&mut trusted).await["payload"]["passwordConfigured"],
        true
    );
    let result = request(&mut remote,json!({"type":"daemon.auth.password.set.request","requestId":"clear","password":null,"currentPassword":SECOND})).await;
    assert_eq!(result["payload"]["disconnectedSessionCount"], 0);
    assert_eq!(result["payload"]["passwordConfigured"], false);
    assert_eq!(
        status(&mut trusted).await["payload"]["passwordConfigured"],
        false
    );
    assert_eq!(
        status(&mut remote).await["payload"]["passwordConfigured"],
        false
    );
    let mut reopened = connect(address, "reopened", None).await;
    assert_eq!(
        status(&mut reopened).await["payload"]["passwordConfigured"],
        false
    );
    let config = home.read_config().await.unwrap().unwrap();
    assert_eq!(config["future"], "keep");
    assert!(config["daemon"]["auth"].get("password").is_none());
    assert_eq!(store.version(), 3);
    drop((
        issuer, sibling, other_a, other_b, pending, trusted, remote, reopened,
    ));
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn strict_local_admission_never_exposes_or_performs_password_mutation() {
    let home = tempfile::tempdir().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        dispatcher,
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut client = connect(server.local_addr(), "strict", local_auth()).await;
    let result = request(
        &mut client,
        json!({"type":"daemon.auth.password.set.request","requestId":"strict","password":FIRST}),
    )
    .await;
    assert_eq!(result["type"], "rpc_error");
    assert_eq!(result["payload"]["code"], "UNSUPPORTED_REQUEST");
    assert!(!home.path().join("config.json").exists());
    drop(client);
    server.shutdown().await.unwrap();
}

#[tokio::test]
async fn environment_managed_password_rpc_rejects_without_persistence() {
    let temporary = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(temporary.path());
    home.write_config(json!({"daemon":{"auth":{"mode":"nodeCompatible"}}}))
        .await
        .unwrap();
    let before = tokio::fs::read(temporary.path().join("config.json"))
        .await
        .unwrap();
    let store = DaemonPasswordStore::new(Some(bcrypt::hash(FIRST, 4).unwrap()), true, Some(home));
    let dispatcher = SessionDispatcher::open(temporary.path()).await.unwrap();
    let admission = Arc::new(SessionAdmission::NodeCompatible(
        AdmissionPolicy::with_password_store(
            store,
            Some(LocalCredential::from_token(TOKEN).unwrap()),
        ),
    ));
    let server = SessionServer::bind_with_admission(
        SessionServerConfig::default(),
        dispatcher,
        admission,
        None,
    )
    .await
    .unwrap();
    let mut client = connect(server.local_addr(), "managed", local_auth()).await;
    assert_eq!(
        status(&mut client).await["payload"]["passwordManagedByEnv"],
        true
    );
    for password in [json!(SECOND), Value::Null, json!("")] {
        let response = request(&mut client,json!({"type":"daemon.auth.password.set.request","requestId":"managed","password":password})).await;
        assert_eq!(response["payload"]["code"], "managed_by_env");
    }
    assert!(
        before
            == tokio::fs::read(temporary.path().join("config.json"))
                .await
                .unwrap()
    );
    drop(client);
    server.shutdown().await.unwrap();
}
