//! Real loopback WebSocket + E2EE + shared admission/dispatcher, never production.
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::{LocalCredential, SessionAdmission},
    dispatch::SessionDispatcher,
    relay_bridge::{RelayConfig, RelayLimits, WebSocketTransport},
    server::{RelaySessionConfig, SessionServer, SessionServerConfig},
};
use paseo_relay::{
    ClientHandshake, EncryptedChannel, Frame, FrameKind, KeyPair, SecureChannel, SecurityMode,
    Transport, WireFrame,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, client_async, tungstenite::Message};

#[cfg(target_os = "linux")]
#[path = "support/fd_pressure.rs"]
mod fd_pressure;

#[path = "support/frame_codecs.rs"]
mod frame_codecs;

#[path = "support/outbound_capture.rs"]
mod outbound_capture;

#[path = "support/relay_password.rs"]
mod password_lifecycle;

#[path = "support/timeline_content.rs"]
mod timeline_content;

const WAIT: Duration = Duration::from_secs(10);
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
const AGENT: &str = "00000000-0000-4000-8000-000000000123";
type Socket = WebSocketStream<TcpStream>;
type Channel = SecureChannel<WebSocketTransport<TcpStream>>;

struct Fixture {
    // Keep the directory alive through server shutdown, including durable writes.
    home: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    server: SessionServer,
    listener: TcpListener,
    daemon: KeyPair,
}
impl Fixture {
    async fn new(
        require_protected: bool,
        config: SessionServerConfig,
        limits: RelayLimits,
    ) -> Self {
        Self::with_policy(require_protected, config, limits, None).await
    }
    async fn with_policy(
        require_protected: bool,
        config: SessionServerConfig,
        limits: RelayLimits,
        admission: Option<SessionAdmission>,
    ) -> Self {
        let home = TempDir::new().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        Self::bind(
            home,
            dispatcher,
            require_protected,
            config,
            limits,
            admission,
        )
        .await
    }
    async fn bind(
        home: TempDir,
        dispatcher: Arc<SessionDispatcher>,
        require_protected: bool,
        config: SessionServerConfig,
        limits: RelayLimits,
        admission: Option<SessionAdmission>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let daemon = KeyPair::generate();
        let relay = RelaySessionConfig {
            relay: RelayConfig {
                enabled: Some(true),
                endpoint: Some(listener.local_addr().unwrap().to_string()),
                use_tls: Some(false),
                require_protected_security: Some(require_protected),
                ..Default::default()
            }
            .resolve()
            .unwrap(),
            server_id: "loopback-e2ee".into(),
            keypair: daemon.clone(),
            limits,
        };
        let server = SessionServer::bind_with_admission(
            config,
            dispatcher.clone(),
            Arc::new(admission.unwrap_or_else(|| {
                SessionAdmission::LocalCredential(LocalCredential::from_token(TOKEN).unwrap())
            })),
            Some(relay),
        )
        .await
        .unwrap();
        Self {
            home,
            dispatcher,
            server,
            listener,
            daemon,
        }
    }
    async fn standard(require_protected: bool) -> Self {
        Self::new(
            require_protected,
            SessionServerConfig::default(),
            RelayLimits {
                reconnect_initial: Duration::from_millis(10),
                reconnect_max: Duration::from_millis(20),
                ..Default::default()
            },
        )
        .await
    }
    async fn socket(&self) -> Socket {
        timeout(WAIT, async {
            let (stream, _) = self.listener.accept().await.unwrap();
            stream.set_nodelay(true).unwrap();
            accept_async(stream).await.unwrap()
        })
        .await
        .unwrap()
    }
    async fn announce(&self, control: &mut Socket, id: &str) -> Socket {
        control
            .send(Message::text(
                json!({"type":"connected","connectionId":id}).to_string(),
            ))
            .await
            .unwrap();
        self.socket().await
    }
    async fn channel(&self, control: &mut Socket, id: &str, legacy: bool) -> Channel {
        let socket = self.announce(control, id).await;
        let (transport, endpoint) = handshake(socket, &self.daemon, legacy).await;
        SecureChannel::from_parts(transport, endpoint)
    }
    async fn healthy(&self, control: &mut Socket, id: &str, legacy: bool) -> Channel {
        let mut channel = self.channel(control, id, legacy).await;
        channel
            .send(&Frame::text(hello(Some(TOKEN)).to_string()))
            .await
            .unwrap();
        let initial = recv(&mut channel).await;
        assert_eq!(initial["message"]["payload"]["status"], "server_info");
        channel
    }
    async fn append(&self, n: u64) -> Value {
        let response = self.dispatcher.dispatch(json!({"type":"agent.timeline.append.request","requestId":format!("row-{n}"),"agentId":AGENT,
            "item":{"type":"plugin","id":format!("row-{n}"),"kind":"relay-test","version":1,"data":{"n":n}}})).await;
        assert_eq!(response["payload"]["seq"], n);
        response["payload"].clone()
    }
}
fn hello(token: Option<&str>) -> Value {
    let mut hello =
        json!({"type":"hello","clientId":"relay-test","clientType":"cli","protocolVersion":1});
    if let Some(token) = token {
        hello["auth"] = json!({"kind":"localCredential","token":token});
    }
    hello
}
async fn handshake(
    socket: Socket,
    pair: &KeyPair,
    legacy: bool,
) -> (WebSocketTransport<TcpStream>, EncryptedChannel) {
    handshake_with_limit(socket, pair, legacy, 128 * 1024).await
}
async fn handshake_with_limit(
    socket: Socket,
    pair: &KeyPair,
    legacy: bool,
    max_wire_bytes: usize,
) -> (WebSocketTransport<TcpStream>, EncryptedChannel) {
    timeout(WAIT, async {
        let mut transport = WebSocketTransport::new(socket, max_wire_bytes, Duration::from_secs(2));
        let mut handshake = if legacy {
            ClientHandshake::legacy(pair.public_key)
        } else {
            ClientHandshake::new(pair.public_key, SecurityMode::Protected)
        }
        .unwrap();
        transport.send(handshake.hello().clone()).await.unwrap();
        let ready = transport.receive().await.unwrap().unwrap();
        let endpoint = handshake.receive_ready(&ready).unwrap().unwrap();
        assert_eq!(
            endpoint.security_mode(),
            if legacy {
                SecurityMode::Legacy
            } else {
                SecurityMode::Protected
            }
        );
        (transport, endpoint)
    })
    .await
    .unwrap()
}
async fn recv(channel: &mut Channel) -> Value {
    let frame = timeout(WAIT, channel.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(frame.kind, FrameKind::Text);
    outbound_capture::capture("relay", std::str::from_utf8(&frame.data).unwrap());
    serde_json::from_slice(&frame.data).unwrap()
}
async fn call(channel: &mut Channel, request: Value) -> Value {
    let id = request["requestId"].clone();
    channel
        .send(&Frame::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    let value = recv(channel).await;
    assert_eq!(value["type"], "session");
    assert_eq!(value["message"]["payload"]["requestId"], id);
    value["message"].clone()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn web_project_picker_on_protected_relay_without_daemon_password() {
    let admission = SessionAdmission::from_config(
        Some(&json!({"daemon":{"auth":{"mode":"nodeCompatible"}}})),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .unwrap();
    let fixture = Fixture::with_policy(
        true,
        SessionServerConfig::default(),
        RelayLimits::default(),
        Some(admission),
    )
    .await;
    let mut control = fixture.socket().await;
    let mut channel = fixture.channel(&mut control, "picker", false).await;
    channel
        .send(&Frame::text(hello(None).to_string()))
        .await
        .unwrap();
    let info = recv(&mut channel).await;
    assert_eq!(
        info["message"]["payload"]["features"]["projectCreateDirectory"],
        true
    );
    let tmp = TempDir::new().unwrap();
    let result=call(&mut channel,json!({"type":"project.create_directory.request","requestId":"new","parentPath":tmp.path(),"name":"project"})).await;
    assert_eq!(
        result["payload"]["directoryPath"],
        json!(tmp.path().join("project"))
    );
    let found=call(&mut channel,json!({"type":"directory_suggestions_request","requestId":"q","query":tmp.path().join("proj")})).await;
    assert_eq!(
        found["payload"]["directories"],
        json!([tmp.path().join("project")])
    );
    fixture.server.shutdown().await.unwrap();
}

async fn healthy_rpc(channel: &mut Channel) {
    assert_eq!(
        call(
            channel,
            json!({"type":"project.list.request","requestId":"healthy"})
        )
        .await["type"],
        "project.list.response"
    );
}
async fn pong(control: &mut Socket) {
    control
        .send(Message::text("{\"type\":\"ping\"}"))
        .await
        .unwrap();
    timeout(WAIT, async {
        loop {
            match control.next().await.unwrap().unwrap() {
                Message::Text(text) => {
                    assert_eq!(
                        serde_json::from_str::<Value>(&text).unwrap()["type"],
                        "pong"
                    );
                    break;
                }
                Message::Ping(_) | Message::Pong(_) => {}
                _ => panic!("control unexpectedly closed"),
            }
        }
    })
    .await
    .unwrap();
}
async fn closed(transport: &mut WebSocketTransport<TcpStream>) {
    // No authenticated application data may emerge after a rejected frame.
    assert!(matches!(
        timeout(WAIT, transport.receive()).await.unwrap(),
        Ok(None) | Err(_)
    ));
}
async fn local_hello(fixture: &Fixture, value: &Value) -> (Socket, Option<Value>) {
    let stream = TcpStream::connect(fixture.server.local_addr())
        .await
        .unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(format!("ws://{}", fixture.server.local_addr()), stream)
        .await
        .unwrap();
    socket.send(Message::text(value.to_string())).await.unwrap();
    let message = timeout(WAIT, socket.next()).await.unwrap();
    let value = match message {
        Some(Ok(Message::Text(text))) => Some(serde_json::from_str(&text).unwrap()),
        _ => None,
    };
    (socket, value)
}

async fn local_healthy_rpc(socket: &mut Socket) {
    socket.send(Message::text(json!({"type":"session","message":{"type":"project.list.request","requestId":"healthy-local"}}).to_string())).await.unwrap();
    timeout(WAIT, async {
        loop {
            let Some(Ok(Message::Text(text))) = socket.next().await else {
                panic!("missing local RPC");
            };
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["message"]["payload"]["requestId"] == "healthy-local" {
                assert_eq!(frame["message"]["type"], "project.list.response");
                return;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_node_policy_limits_local_credentials_to_direct_transport_and_keeps_relay_password_compatibility()
 {
    let hash = bcrypt::hash("synthetic-relay-password", 4).unwrap();
    // The final hash matches Node config syntax but has an invalid bcrypt cost:
    // it must require authentication and fail password checks, never short-cut.
    let bad_cost = hash.replacen("$04$", "$99$", 1);
    for password_hash in [None, Some(&hash), Some(&bad_cost)] {
        let mut auth = json!({"mode":"nodeCompatible"});
        if let Some(hash) = password_hash {
            auth["password"] = json!(hash);
        }
        let admission = SessionAdmission::from_config(
            Some(&json!({"daemon":{"auth":auth}})),
            LocalCredential::from_token(TOKEN).unwrap(),
        )
        .unwrap();
        // Local and relay cases share failure pacing. Its 5 s backoff can
        // consume the entire default hello deadline before a verdict is sent.
        // The separate deadline test exercises timeout during verification.
        let mut config = SessionServerConfig::default();
        config.transport.handshake_timeout = WAIT;
        let fixture =
            Fixture::with_policy(false, config, RelayLimits::default(), Some(admission)).await;
        let mut control = fixture.socket().await;
        let (mut healthy, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
        assert_eq!(
            initial.unwrap()["message"]["payload"]["status"],
            "server_info"
        );
        let mut cases = vec![
            (hello(None), password_hash.map(|_| "password_required")),
            (hello(Some(TOKEN)), None),
            (
                hello(Some("wrong")),
                password_hash.map(|_| "incorrect_password"),
            ),
            (hello(Some("")), password_hash.map(|_| "incorrect_password")),
        ];
        for password in ["synthetic-relay-password", "wrong", ""] {
            let mut value = hello(None);
            value["auth"] = json!({"kind":"password","password":password});
            let rejection = match password_hash {
                None => None,
                Some(h) if h == &hash && password == "synthetic-relay-password" => None,
                Some(_) => Some("incorrect_password"),
            };
            cases.push((value, rejection));
        }
        for (i, (value, rejection)) in cases.iter().enumerate() {
            let (mut local, initial) = local_hello(&fixture, value).await;
            let initial = initial.expect("valid hello must produce an admission decision");
            for legacy in [false, true] {
                let mut channel = fixture
                    .channel(&mut control, &format!("case-{i}-{legacy}"), legacy)
                    .await;
                channel.send(&Frame::text(value.to_string())).await.unwrap();
                let remote = recv(&mut channel).await;
                let remote_rejection = if value["auth"]["kind"] == "localCredential" {
                    Some("incorrect_password")
                } else {
                    *rejection
                };
                if let Some(reason) = rejection {
                    assert_eq!(initial["reason"], *reason);
                } else {
                    assert_eq!(initial["message"]["payload"]["status"], "server_info");
                }
                if let Some(reason) = remote_rejection {
                    assert_eq!(remote["reason"], reason);
                    assert!(matches!(
                        timeout(WAIT, channel.receive()).await.unwrap(),
                        Ok(None) | Err(_)
                    ));
                } else {
                    assert_eq!(initial["message"]["payload"]["status"], "server_info");
                    assert_eq!(remote["message"]["payload"]["status"], "server_info");
                    healthy_rpc(&mut channel).await;
                }
                let _ = channel.close(1000, "test complete").await;
            }
            let _ = local.close(None).await;
            local_healthy_rpc(&mut healthy).await;
            pong(&mut control).await;
        }
        // Full wire validation precedes the no-hash short-cut too.
        for (i, invalid) in [
            json!(null),
            json!({"kind":"unknown"}),
            json!({"kind":"password","password":null}),
        ]
        .into_iter()
        .enumerate()
        {
            let mut value = hello(None);
            value["auth"] = invalid;
            let (_, initial) = local_hello(&fixture, &value).await;
            assert!(initial.is_none());
            let mut channel = fixture
                .channel(&mut control, &format!("malformed-{i}"), false)
                .await;
            channel.send(&Frame::text(value.to_string())).await.unwrap();
            assert!(matches!(
                timeout(WAIT, channel.receive()).await.unwrap(),
                Ok(None) | Err(_)
            ));
            local_healthy_rpc(&mut healthy).await;
            pong(&mut control).await;
        }
        let mut incompatible = hello(None);
        incompatible["protocolVersion"] = json!(2);
        let (_, initial) = local_hello(&fixture, &incompatible).await;
        assert_eq!(initial.unwrap()["reason"], "incompatible_protocol");
        let mut channel = fixture.channel(&mut control, "wrong-version", false).await;
        channel
            .send(&Frame::text(incompatible.to_string()))
            .await
            .unwrap();
        assert_eq!(recv(&mut channel).await["reason"], "incompatible_protocol");
        fixture.server.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn password_budget_wait_and_hashing_obey_both_ingress_hello_deadlines() {
    let hash = bcrypt::hash("synthetic-relay-password", 4)
        .unwrap()
        .replacen("$04$", "$12$", 1);
    let admission =
        SessionAdmission::NodeCompatible(paseo_daemon::auth_admission::AdmissionPolicy::new(
            Some(hash),
            Some(LocalCredential::from_token(TOKEN).unwrap()),
            NonZeroUsize::new(1).unwrap(),
        ));
    let mut config = SessionServerConfig::default();
    config.transport.handshake_timeout = Duration::from_millis(40);
    let fixture = Fixture::with_policy(true, config, RelayLimits::default(), Some(admission)).await;
    let mut control = fixture.socket().await;
    let (mut healthy, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
    assert_eq!(
        initial.unwrap()["message"]["payload"]["status"],
        "server_info"
    );
    let mut password = hello(None);
    password["auth"] = json!({"kind":"password","password":"slow-synthetic-check"});
    let (_, initial) = local_hello(&fixture, &password).await;
    assert!(
        initial.is_none(),
        "local password computation must hit the hello deadline"
    );
    let mut channel = fixture
        .channel(&mut control, "bounded-password-wait", false)
        .await;
    channel
        .send(&Frame::text(password.to_string()))
        .await
        .unwrap();
    assert!(matches!(
        timeout(Duration::from_millis(200), channel.receive())
            .await
            .unwrap(),
        Ok(None) | Err(_)
    ));
    local_healthy_rpc(&mut healthy).await;
    pong(&mut control).await;
    let (_, initial) = local_hello(&fixture, &hello(Some(TOKEN))).await;
    assert_eq!(
        initial.unwrap()["message"]["payload"]["status"],
        "server_info"
    );
    fixture.server.shutdown().await.unwrap();
}

async fn run_case(legacy: bool) {
    let fixture = Fixture::standard(!legacy).await;
    let mut control = fixture.socket().await;
    let created = fixture
        .dispatcher
        .dispatch(
            json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,
        "config":{"provider":"pi","cwd":fixture.home.path()}}),
        )
        .await;
    assert_eq!(created["type"], "agent.create.response");
    let mut channel = fixture.healthy(&mut control, "remote", legacy).await;
    healthy_rpc(&mut channel).await;
    let ack = call(&mut channel, json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":[AGENT]})).await;
    fixture.append(1).await;
    let live = recv(&mut channel).await;
    assert_eq!(
        live["message"]["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    assert_eq!(live["message"]["payload"]["seq"], 1);
    let cursor = json!({"epoch":live["message"]["payload"]["epoch"],"seq":1});
    // Control disconnect cancels this generation's data sockets and subscriptions.
    control.close(None).await.unwrap();
    assert!(matches!(
        timeout(WAIT, channel.receive()).await.unwrap(),
        Ok(None) | Err(_)
    ));
    fixture.append(2).await;
    let mut control = fixture.socket().await;
    let mut channel = fixture.healthy(&mut control, "remote", legacy).await;
    let ack = call(&mut channel, json!({"type":"agent.timeline.set_subscription.request","requestId":"restore","agentIds":[AGENT],"cursors":{AGENT:cursor}})).await;
    assert_eq!(ack["payload"]["timelines"][AGENT], "behind");
    let page = call(&mut channel, json!({"type":"fetch_agent_timeline_request","requestId":"missed","agentId":AGENT,"projection":"canonical","cursor":cursor})).await;
    assert_eq!(page["payload"]["entries"][0]["seqStart"], 2);
    fixture.append(3).await;
    let live = recv(&mut channel).await;
    assert_eq!(
        live["message"]["payload"]["subscriptionId"],
        ack["payload"]["subscriptionId"]
    );
    assert_eq!(live["message"]["payload"]["seq"], 3);
    pong(&mut control).await;
    fixture.server.shutdown().await.unwrap();
    assert!(matches!(
        timeout(WAIT, channel.receive()).await.unwrap(),
        Ok(None) | Err(_)
    ));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protected_relay_control_reconnect_restores_authentication_and_timeline_subscription() {
    run_case(false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn legacy_relay_control_reconnect_restores_authentication_and_timeline_subscription() {
    run_case(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_noise_and_legacy_downgrade_close_only_the_bad_socket() {
    let fixture = Fixture::standard(true).await;
    let mut control = fixture.socket().await;
    let mut healthy = fixture.healthy(&mut control, "healthy", false).await;
    for (id, frame) in [
        ("bad-json", WireFrame::Text("not-json".into())),
        (
            "bad-protected",
            WireFrame::Text(json!({"type":"e2ee_hello","key":"key","protected":null}).to_string()),
        ),
        (
            "bad-noise",
            WireFrame::Text(
                json!({"type":"e2ee_hello","key":"key","protected":{"v":1,"message":"AAAA"}})
                    .to_string(),
            ),
        ),
        (
            "legacy-downgrade",
            ClientHandshake::legacy(fixture.daemon.public_key)
                .unwrap()
                .hello()
                .clone(),
        ),
        ("binary-hello", WireFrame::Binary(vec![1, 2, 3])),
    ] {
        let socket = fixture.announce(&mut control, id).await;
        let mut transport = WebSocketTransport::new(socket, 128 * 1024, Duration::from_secs(2));
        transport.send(frame).await.unwrap();
        closed(&mut transport).await;
        healthy_rpc(&mut healthy).await;
        pong(&mut control).await;
    }
    fixture.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn encrypted_hello_rejections_and_tampered_or_oversize_records_are_session_local() {
    let mut config = SessionServerConfig::default();
    config.transport.message_bytes = NonZeroUsize::new(64 * 1024).unwrap();
    let fixture = Fixture::new(true, config, RelayLimits::default()).await;
    let mut control = fixture.socket().await;
    let mut healthy = fixture.healthy(&mut control, "healthy", false).await;
    for (id, token, reason) in [
        ("missing-auth", None, "password_required"),
        (
            "wrong-auth",
            Some("BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"),
            "incorrect_password",
        ),
    ] {
        let mut bad = fixture.channel(&mut control, id, false).await;
        bad.send(&Frame::text(hello(token).to_string()))
            .await
            .unwrap();
        let rejected = recv(&mut bad).await;
        assert_eq!(rejected["type"], "hello.rejected");
        assert_eq!(rejected["reason"], reason);
        assert!(
            timeout(WAIT, bad.receive())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        healthy_rpc(&mut healthy).await;
    }
    for (id, oversize) in [("tampered", false), ("oversize", true)] {
        let socket = fixture.announce(&mut control, id).await;
        let (mut transport, mut endpoint) = handshake(socket, &fixture.daemon, false).await;
        transport
            .send(
                endpoint
                    .encode(&Frame::text(hello(Some(TOKEN)).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let wire = transport.receive().await.unwrap().unwrap();
        assert!(matches!(
            endpoint.receive(&wire).unwrap(),
            paseo_relay::channel::ChannelEvent::Frame(_)
        ));
        let frame = if oversize {
            Frame::text("x".repeat(64 * 1024 + 1))
        } else {
            Frame::text("{\"type\":\"ping\"}")
        };
        let mut wire = endpoint.encode(&frame).unwrap();
        if !oversize {
            let WireFrame::Binary(bytes) = &mut wire else {
                panic!("v0.21 protected text must use negotiated binary ciphertext");
            };
            *bytes.last_mut().unwrap() ^= 1;
        }
        transport.send(wire).await.unwrap();
        closed(&mut transport).await;
        healthy_rpc(&mut healthy).await;
        pong(&mut control).await;
    }
    fixture.server.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn noise_deadline_releases_capacity_and_remote_admission_survives_full_local_limit() {
    let mut config = SessionServerConfig::default();
    config.transport.max_connections = NonZeroUsize::new(1).unwrap();
    let fixture = Fixture::new(
        true,
        config,
        RelayLimits {
            max_sessions: NonZeroUsize::new(1).unwrap(),
            handshake_timeout: Duration::from_millis(150),
            ..Default::default()
        },
    )
    .await;
    let stream = TcpStream::connect(fixture.server.local_addr())
        .await
        .unwrap();
    let (mut local, _) = client_async(format!("ws://{}", fixture.server.local_addr()), stream)
        .await
        .unwrap();
    local
        .send(Message::text(hello(Some(TOKEN)).to_string()))
        .await
        .unwrap();
    assert!(local.next().await.unwrap().unwrap().is_text());
    let mut control = fixture.socket().await;
    let socket = fixture.announce(&mut control, "hung-noise").await;
    let mut hung = WebSocketTransport::new(socket, 128 * 1024, Duration::from_secs(2));
    closed(&mut hung).await;
    // Completion can race the control notice; explicitly retire the old ID.
    control
        .send(Message::text(
            "{\"type\":\"disconnected\",\"connectionId\":\"hung-noise\"}",
        ))
        .await
        .unwrap();
    let mut remote = fixture.healthy(&mut control, "replacement", false).await;
    healthy_rpc(&mut remote).await;
    local
        .send(Message::text("{\"type\":\"ping\"}"))
        .await
        .unwrap();
    assert_eq!(
        local.next().await.unwrap().unwrap().to_text().unwrap(),
        "{\"type\":\"pong\"}"
    );
    fixture.server.shutdown().await.unwrap();
}

#[path = "support/relay_session_limits.rs"]
mod relay_session_limits;
