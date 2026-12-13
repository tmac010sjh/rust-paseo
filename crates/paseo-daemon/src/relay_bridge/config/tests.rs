//! Loopback TLS contract tests. Each fixture creates an ephemeral CA/key in
//! memory; no trust bypass, persisted private key, DNS, home or external relay.
//! Lifecycle probes observe ownership only; the final test additionally runs
//! real protected Noise, public admission, and application dispatch over TLS.
use std::{collections::HashMap, num::NonZeroUsize, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose, date_time_ymd,
};
use rustls::{AlertDescription, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};
use url::Url;

use super::{RelayConfig, ResolvedRelayConfig, tls_client_config};
use crate::relay_bridge::{
    BridgePhase, BridgeStatus, RelayBridge, RelayDataHandler, RelayLimits, RelaySessionContext,
    RelayWebSocket, SessionToken, WebSocketTransport,
};
use crate::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{RelaySessionConfig, SessionServer, SessionServerConfig},
};
use paseo_relay::{Frame, SecurityMode, crypto::export_public_key, open_client_secure_channel};
use paseo_storage::HomeStorage;

type MockSocket = WebSocketStream<TlsStream<TcpStream>>;
const DEADLINE: Duration = Duration::from_secs(5);

struct TestCa {
    certificate: Certificate,
    key: KeyPair,
}

impl TestCa {
    fn new() -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let certificate = params.self_signed(&key).unwrap();
        Self { certificate, key }
    }

    fn roots(&self) -> RootCertStore {
        let mut roots = RootCertStore::empty();
        roots.add(self.certificate.der().clone()).unwrap();
        roots
    }

    fn acceptor(&self, name: &str, expired: bool) -> TlsAcceptor {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.into()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        if expired {
            params.not_before = date_time_ymd(2000, 1, 1);
            params.not_after = date_time_ymd(2001, 1, 1);
        }
        let certificate = params
            .signed_by(&key, &self.certificate, &self.key)
            .unwrap();
        let server =
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![certificate.der().clone()],
                    PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                )
                .unwrap();
        TlsAcceptor::from(Arc::new(server))
    }
}

fn config(listener: &TcpListener, ca: Option<&TestCa>) -> ResolvedRelayConfig {
    let mut config = RelayConfig {
        enabled: Some(true),
        endpoint: Some(listener.local_addr().unwrap().to_string()),
        use_tls: Some(true),
        require_protected_security: Some(true),
        ..RelayConfig::default()
    }
    .resolve()
    .unwrap();
    // Private to this unit-test child module: normal callers can only obtain
    // the WebPKI verifier created by resolve(). The builder is production code.
    if let Some(ca) = ca {
        config.tls = Some(tls_client_config(ca.roots()).unwrap());
    }
    config
}

fn limits() -> RelayLimits {
    RelayLimits {
        max_sessions: NonZeroUsize::new(2).unwrap(),
        reconnect_initial: Duration::from_millis(10),
        reconnect_max: Duration::from_millis(20),
        ..RelayLimits::default()
    }
}

struct RecordingHandler {
    started: mpsc::UnboundedSender<RelaySessionContext>,
    dropped: mpsc::UnboundedSender<SessionToken>,
}

struct DropNotice {
    token: SessionToken,
    dropped: mpsc::UnboundedSender<SessionToken>,
}

impl Drop for DropNotice {
    fn drop(&mut self) {
        let _ = self.dropped.send(self.token.clone());
    }
}

impl RelayDataHandler for RecordingHandler {
    async fn serve(&self, context: RelaySessionContext, socket: RelayWebSocket) {
        assert!(matches!(
            socket.get_ref(),
            tokio_tungstenite::MaybeTlsStream::Rustls(_)
        ));
        let _notice = DropNotice {
            token: context.token.clone(),
            dropped: self.dropped.clone(),
        };
        let _socket = socket;
        self.started.send(context).unwrap();
        std::future::pending::<()>().await;
    }
}

fn handler() -> (
    RecordingHandler,
    mpsc::UnboundedReceiver<RelaySessionContext>,
    mpsc::UnboundedReceiver<SessionToken>,
) {
    let (started, starts) = mpsc::unbounded_channel();
    let (dropped, drops) = mpsc::unbounded_channel();
    (RecordingHandler { started, dropped }, starts, drops)
}

async fn accept(listener: &TcpListener, tls: &TlsAcceptor) -> (Url, MockSocket) {
    timeout(DEADLINE, async {
        let (stream, _) = listener.accept().await.unwrap();
        let stream = tls.accept(stream).await.unwrap();
        assert!(stream.get_ref().1.protocol_version().is_some());
        let mut url = None;
        let socket = accept_hdr_async(stream, |request: &Request, response: Response| {
            url = Some(Url::parse(&format!("wss://fixture.invalid{}", request.uri())).unwrap());
            Ok(response)
        })
        .await
        .unwrap();
        (url.unwrap(), socket)
    })
    .await
    .unwrap()
}

async fn reject(listener: &TcpListener, tls: &TlsAcceptor, expected: AlertDescription) {
    timeout(DEADLINE, async {
        let (stream, _) = listener.accept().await.unwrap();
        // The real bridge must reject the cert before the server can finish TLS
        // or run a WebSocket upgrade. Check the alert, not merely a disconnect.
        let error = tls.accept(stream).await.unwrap_err();
        let error = error
            .get_ref()
            .unwrap()
            .downcast_ref::<rustls::Error>()
            .unwrap();
        assert!(
            matches!(error, rustls::Error::AlertReceived(alert) if *alert == expected),
            "{error:?}"
        );
    })
    .await
    .unwrap();
}

async fn send(socket: &mut MockSocket, value: Value) {
    timeout(
        DEADLINE,
        socket.send(Message::Text(value.to_string().into())),
    )
    .await
    .unwrap()
    .unwrap();
}

async fn pong(socket: &mut MockSocket) {
    send(socket, json!({"type":"ping"})).await;
    timeout(DEADLINE, async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    assert_eq!(value["type"], "pong");
                    assert!(value["ts"].as_u64().unwrap() > 0);
                    return;
                }
                Message::Ping(_) | Message::Pong(_) => {}
                _ => panic!("unexpected mock relay frame"),
            }
        }
    })
    .await
    .unwrap();
}

async fn phase(status: &mut watch::Receiver<BridgeStatus>, expected: BridgePhase, sessions: usize) {
    timeout(DEADLINE, async {
        loop {
            let snapshot = *status.borrow_and_update();
            if snapshot.phase == expected && snapshot.active_sessions == sessions {
                return;
            }
            status.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

fn assert_url(url: &Url, connection_id: Option<&str>) {
    assert_eq!(url.path(), "/ws");
    let pairs = url.query_pairs().collect::<HashMap<_, _>>();
    assert_eq!(pairs.get("serverId").unwrap(), "fixture-server");
    assert_eq!(pairs.get("role").unwrap(), "server");
    assert_eq!(pairs.get("v").unwrap(), "2");
    assert_eq!(
        pairs.get("connectionId").map(|id| id.as_ref()),
        connection_id
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_tls_control_and_data_multiplex_reconnect_and_reclaim() {
    let ca = TestCa::new();
    let tls = ca.acceptor("127.0.0.1", false);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, mut drops) = handler();
    let bridge = RelayBridge::start(
        config(&listener, Some(&ca)),
        "fixture-server".into(),
        limits(),
        handler,
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    let (url, mut control) = accept(&listener, &tls).await;
    assert_url(&url, None);
    send(
        &mut control,
        json!({"type":"sync","connectionIds":["a","b"]}),
    )
    .await;
    let mut peers = HashMap::new();
    for _ in 0..2 {
        let (url, peer) = accept(&listener, &tls).await;
        let id = url
            .query_pairs()
            .find(|(key, _)| key == "connectionId")
            .unwrap()
            .1
            .into_owned();
        assert!(id == "a" || id == "b");
        assert_url(&url, Some(&id));
        assert!(peers.insert(id, peer).is_none());
    }
    let mut tokens = HashMap::new();
    for _ in 0..2 {
        let context = timeout(DEADLINE, starts.recv()).await.unwrap().unwrap();
        assert!(context.require_protected_security);
        assert_eq!(context.handshake_timeout, limits().handshake_timeout);
        assert!(
            tokens
                .insert(context.token.connection_id.clone(), context.token)
                .is_none()
        );
    }
    phase(&mut status, BridgePhase::Ready, 2).await;
    pong(&mut control).await;
    // Close the control WebSocket over TLS; both data tasks must be cancelled,
    // then a fresh control generation must reconnect using TLS as well.
    timeout(DEADLINE, control.close(None))
        .await
        .unwrap()
        .unwrap();
    let mut unreclaimed = tokens.clone();
    for _ in 0..2 {
        let token = timeout(DEADLINE, drops.recv()).await.unwrap().unwrap();
        assert_eq!(unreclaimed.remove(&token.connection_id), Some(token));
    }
    assert!(unreclaimed.is_empty());
    let (url, mut replacement_control) = accept(&listener, &tls).await;
    assert_url(&url, None);
    send(
        &mut replacement_control,
        json!({"type":"connected","connectionId":"a"}),
    )
    .await;
    let (url, _replacement_peer) = accept(&listener, &tls).await;
    assert_url(&url, Some("a"));
    let replacement = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    assert!(replacement.generation > tokens["a"].generation);
    phase(&mut status, BridgePhase::Ready, 1).await;
    pong(&mut replacement_control).await;
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    assert_eq!(
        timeout(DEADLINE, drops.recv()).await.unwrap().unwrap(),
        replacement
    );
    assert_eq!(status.borrow().phase, BridgePhase::Stopped);
    assert_eq!(status.borrow().active_sessions, 0);
    assert!(starts.try_recv().is_err());
    // The mock never sent application messages through TLS data sockets.
    drop(peers);
}

async fn rejected_control_certificate(
    name: &str,
    expired: bool,
    trust_ca: bool,
    expected: AlertDescription,
) {
    let ca = TestCa::new();
    let tls = ca.acceptor(name, expired);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, _) = handler();
    let bridge = RelayBridge::start(
        config(&listener, trust_ca.then_some(&ca)),
        "fixture-server".into(),
        limits(),
        handler,
    )
    .unwrap()
    .unwrap();
    for _ in 0..2 {
        reject(&listener, &tls, expected).await;
    }
    assert!(starts.try_recv().is_err());
    assert_eq!(bridge.status().borrow().active_sessions, 0);
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
}

#[tokio::test]
async fn webpki_roots_reject_untrusted_control_certificate_on_each_tls_retry() {
    rejected_control_certificate("127.0.0.1", false, false, AlertDescription::UnknownCA).await;
}

#[tokio::test]
async fn trusted_ca_does_not_bypass_control_hostname_validation() {
    rejected_control_certificate(
        "wrong.fixture.invalid",
        false,
        true,
        AlertDescription::BadCertificate,
    )
    .await;
}

#[tokio::test]
async fn trusted_ca_does_not_bypass_control_expiry_validation() {
    rejected_control_certificate(
        "127.0.0.1",
        true,
        true,
        AlertDescription::CertificateExpired,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_data_certificate_releases_only_its_slot_and_preserves_control() {
    let ca = TestCa::new();
    let tls = ca.acceptor("127.0.0.1", false);
    let wrong_name = ca.acceptor("wrong.fixture.invalid", false);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (handler, mut starts, mut drops) = handler();
    let bridge = RelayBridge::start(
        config(&listener, Some(&ca)),
        "fixture-server".into(),
        limits(),
        handler,
    )
    .unwrap()
    .unwrap();
    let mut status = bridge.status();
    let (_, mut control) = accept(&listener, &tls).await;
    send(
        &mut control,
        json!({"type":"connected","connectionId":"healthy"}),
    )
    .await;
    let (url, _healthy_peer) = accept(&listener, &tls).await;
    assert_url(&url, Some("healthy"));
    let healthy = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    phase(&mut status, BridgePhase::Ready, 1).await;
    send(
        &mut control,
        json!({"type":"connected","connectionId":"invalid-cert"}),
    )
    .await;
    reject(&listener, &wrong_name, AlertDescription::BadCertificate).await;
    phase(&mut status, BridgePhase::Ready, 1).await;
    assert!(starts.try_recv().is_err());
    assert!(drops.try_recv().is_err());
    pong(&mut control).await;
    send(
        &mut control,
        json!({"type":"connected","connectionId":"replacement"}),
    )
    .await;
    let (url, _replacement_peer) = accept(&listener, &tls).await;
    assert_url(&url, Some("replacement"));
    let replacement = timeout(DEADLINE, starts.recv())
        .await
        .unwrap()
        .unwrap()
        .token;
    phase(&mut status, BridgePhase::Ready, 2).await;
    timeout(DEADLINE, bridge.stop()).await.unwrap().unwrap();
    let mut reclaimed = Vec::new();
    for _ in 0..2 {
        reclaimed.push(timeout(DEADLINE, drops.recv()).await.unwrap().unwrap());
    }
    assert!(reclaimed.contains(&healthy) && reclaimed.contains(&replacement));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_noise_and_public_dispatcher_form_one_trusted_loopback_path() {
    let ca = TestCa::new();
    let tls = ca.acceptor("127.0.0.1", false);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let home_dir = tempfile::tempdir().unwrap();
    let home = HomeStorage::new(home_dir.path());
    const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    home.write_config(json!({"daemon":{"relay":{
        "enabled":true,
        "endpoint":listener.local_addr().unwrap().to_string(),
        "useTls":true,
        "requireProtectedSecurity":true
    }}}))
    .await
    .unwrap();
    home.write_server_id("fixture-server".into()).await.unwrap();
    home.write_local_credential(TOKEN.into()).await.unwrap();

    let mut config = SessionServerConfig::default();
    config.transport.listen = "127.0.0.1:0".parse().unwrap();
    let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
    let mut relay = RelaySessionConfig::load(&home).await.unwrap().unwrap();
    let client_public = export_public_key(&relay.keypair.public_key);
    relay.relay = relay.relay.with_test_tls_roots(ca.roots()).unwrap();
    relay.limits = RelayLimits {
        max_sessions: NonZeroUsize::new(2).unwrap(),
        reconnect_initial: Duration::from_millis(10),
        reconnect_max: Duration::from_millis(20),
        ..RelayLimits::default()
    };
    let server = SessionServer::bind_with_relay(
        config,
        dispatcher,
        LocalCredential::from_token(TOKEN).unwrap(),
        Some(relay),
    )
    .await
    .unwrap();

    let (url, mut control) = accept(&listener, &tls).await;
    assert_url(&url, None);
    send(
        &mut control,
        json!({"type":"connected","connectionId":"tls-client"}),
    )
    .await;
    let (url, socket) = accept(&listener, &tls).await;
    assert_url(&url, Some("tls-client"));
    let transport = WebSocketTransport::new(socket, 128 * 1024, Duration::from_secs(2));
    let mut channel = timeout(
        DEADLINE,
        open_client_secure_channel(transport, &client_public, SecurityMode::Protected),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(channel.security_mode(), SecurityMode::Protected);
    channel
        .send(&Frame::text(
            json!({
                "type":"hello", "clientId":"tls-e2ee", "clientType":"cli",
                "protocolVersion":1,
                "auth":{"kind":"localCredential","token":TOKEN}
            })
            .to_string(),
        ))
        .await
        .unwrap();
    let initial = timeout(DEADLINE, channel.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let initial: Value = serde_json::from_slice(&initial.data).unwrap();
    assert_eq!(initial["message"]["payload"]["status"], "server_info");
    channel
        .send(&Frame::text(
            json!({"type":"session","message":{
                "type":"project.list.request","requestId":"tls-projects"
            }})
            .to_string(),
        ))
        .await
        .unwrap();
    let response = timeout(DEADLINE, channel.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let response: Value = serde_json::from_slice(&response.data).unwrap();
    assert_eq!(response["message"]["type"], "project.list.response");
    assert_eq!(response["message"]["payload"]["requestId"], "tls-projects");

    pong(&mut control).await;
    timeout(DEADLINE, server.shutdown()).await.unwrap().unwrap();
    assert!(matches!(
        timeout(DEADLINE, channel.receive()).await,
        Ok(Ok(None)) | Ok(Err(_))
    ));
}
