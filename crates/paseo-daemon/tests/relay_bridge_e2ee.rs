//! Real loopback WebSocket + E2EE + shared admission/dispatcher, never production.
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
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
        let home = TempDir::new().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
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
        let server = SessionServer::bind_with_relay(
            config,
            dispatcher.clone(),
            LocalCredential::from_token(TOKEN).unwrap(),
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
    timeout(WAIT, async {
        let mut transport = WebSocketTransport::new(socket, 128 * 1024, Duration::from_secs(2));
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
    let fixture = Fixture::standard(true).await;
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
            let WireFrame::Text(text) = &mut wire else {
                unreachable!()
            };
            let mut bytes = paseo_relay::base64::decode(text).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            *text = paseo_relay::base64::encode(&bytes);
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
