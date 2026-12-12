use std::{sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use paseo_daemon::{
    auth::LocalCredential,
    dispatch::SessionDispatcher,
    server::{SessionServer, SessionServerConfig},
};
use paseo_protocol::DaemonSessionMessage;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{net::TcpStream, sync::Barrier, time::timeout};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

#[path = "support/outbound_capture.rs"]
mod outbound_capture;

const AGENT: &str = "00000000-0000-4000-8000-000000000123";
const TOKEN: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
struct Fixture {
    home: TempDir,
    _cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
}
impl Fixture {
    async fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":cwd.path()}})).await;
        assert_eq!(response["type"], "agent.create.response", "{response}");
        Self {
            home,
            _cwd: cwd,
            dispatcher,
        }
    }
    async fn append(&self, n: u64) -> Value {
        let response = self.dispatcher.dispatch(append_request(n)).await;
        assert_eq!(
            response["type"], "agent.timeline.append.response",
            "{response}"
        );
        assert_eq!(response["payload"]["seq"], n);
        response
    }
    async fn fetch(&self, direction: &str, cursor: Option<Value>, limit: usize) -> Value {
        let mut request = fetch_request();
        request["direction"] = json!(direction);
        request["limit"] = json!(limit);
        if let Some(cursor) = cursor {
            request["cursor"] = cursor;
        }
        let response = self.dispatcher.dispatch(request).await;
        assert_eq!(
            response["type"], "fetch_agent_timeline_response",
            "{response}"
        );
        response["payload"].clone()
    }
}
fn append_request(n: u64) -> Value {
    json!({"type":"agent.timeline.append.request","requestId":format!("append-{n}"),"agentId":AGENT,"item":{"type":"plugin","id":format!("row-{n}"),"kind":"test","version":1,"data":{"n":n}}})
}
fn fetch_request() -> Value {
    json!({"type":"fetch_agent_timeline_request","requestId":"fetch","agentId":AGENT,"projection":"canonical","limit":100})
}
fn sequences(payload: &Value) -> Vec<u64> {
    payload["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["seqStart"].as_u64().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn canonical_disk_paging_and_restart_reset_keep_every_committed_sequence() {
    let fixture = Fixture::new().await;
    // More than the hot-window row count; before/after must use bounded disk pages.
    for n in 1..=530 {
        fixture.append(n).await;
    }
    let tail = fixture.fetch("tail", None, 4).await;
    assert_eq!(sequences(&tail), vec![527, 528, 529, 530]);
    let epoch = tail["epoch"].clone();
    let before = fixture
        .fetch("before", Some(json!({"epoch":epoch,"seq":20})), 3)
        .await;
    assert_eq!(sequences(&before), vec![17, 18, 19]);
    assert_eq!(before["hasOlder"], true);
    assert_eq!(before["hasNewer"], true);
    let after = fixture
        .fetch("after", Some(json!({"epoch":epoch,"seq":2})), 3)
        .await;
    assert_eq!(sequences(&after), vec![3, 4, 5]);
    let empty = fixture
        .fetch("after", Some(json!({"epoch":epoch,"seq":530})), 10)
        .await;
    assert_eq!(sequences(&empty), Vec::<u64>::new());
    assert_eq!(empty["hasNewer"], false);
    // Omitted direction defaults to after when a cursor is supplied.
    let mut request = fetch_request();
    request["cursor"] = json!({"epoch":epoch,"seq":528});
    let response = fixture.dispatcher.dispatch(request).await;
    assert_eq!(sequences(&response["payload"]), vec![529, 530]);
    let restarted = SessionDispatcher::open(fixture.home.path()).await.unwrap();
    let mut request = fetch_request();
    request["cursor"] = json!({"epoch":epoch,"seq":0});
    request["limit"] = json!(2);
    let response = restarted.dispatch(request).await;
    assert_eq!(
        response["type"], "fetch_agent_timeline_response",
        "{response}"
    );
    assert_eq!(response["payload"]["reset"], true);
    assert_eq!(response["payload"]["staleCursor"], true);
    assert_eq!(sequences(&response["payload"]), vec![529, 530]);
    let response = restarted.dispatch(append_request(531)).await;
    assert_eq!(response["payload"]["seq"], 531);
}

#[tokio::test]
async fn provider_subagents_list_reads_persisted_children_without_enabling_feature() {
    let fixture = Fixture::new().await;
    let request = json!({"type":"agent.provider_subagents.list.request","requestId":"r","parentAgentId":AGENT});
    let mut expected = json!({"type":"agent.provider_subagents.list.response","payload":{
        "requestId":"r","parentAgentId":AGENT,"subagents":[],"error":null
    }});
    assert_eq!(fixture.dispatcher.dispatch(request.clone()).await, expected);
    let update = fixture
        .dispatcher
        .storage()
        .timelines
        .apply_child(
            AGENT,
            "pi",
            json!({"type":"upsert","id":"child","title":"Persisted child","timestamp":"2026-01-01T00:00:00.000Z"}),
        )
        .await
        .unwrap()
        .unwrap();
    expected["payload"]["subagents"] = json!([update["subagent"]]);
    assert_eq!(fixture.dispatcher.dispatch(request.clone()).await, expected);
    let archived = fixture
        .dispatcher
        .dispatch(json!({"type":"archive_agent_request","requestId":"archive","agentId":AGENT}))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    let restarted = SessionDispatcher::open(fixture.home.path()).await.unwrap();
    assert_eq!(restarted.dispatch(request).await, expected);
    assert_ne!(
        restarted.initial_state()["payload"]["features"]["providerSubagents"],
        true
    );
}

#[tokio::test]
async fn provider_subagents_list_errors_are_typed_and_do_not_expose_private_history() {
    let fixture = Fixture::new().await;
    let request = json!({"type":"agent.provider_subagents.list.request","requestId":"r","parentAgentId":AGENT});
    let mut expected = json!({"type":"agent.provider_subagents.list.response","payload":{
        "requestId":"r","parentAgentId":AGENT,"subagents":[],"error":null
    }});
    let missing = "00000000-0000-4000-8000-000000000124";
    let mut unknown = request.clone();
    unknown["parentAgentId"] = json!(missing);
    let response = fixture.dispatcher.dispatch(unknown).await;
    assert_eq!(response["type"], expected["type"]);
    assert_eq!(response["payload"]["parentAgentId"], missing);
    assert_eq!(response["payload"]["subagents"], json!([]));
    assert_eq!(
        response["payload"]["error"],
        format!("Agent not found: {missing}")
    );
    fixture
        .dispatcher
        .storage()
        .agents
        .update(AGENT, |record| {
            record.extra.insert("internal".into(), json!(true));
            Ok(())
        })
        .await
        .unwrap();
    expected["payload"]["error"] = json!(format!("Unknown agent '{AGENT}'"));
    assert_eq!(fixture.dispatcher.dispatch(request.clone()).await, expected);
    fixture
        .dispatcher
        .storage()
        .agents
        .update(AGENT, |record| {
            record.extra.remove("internal");
            Ok(())
        })
        .await
        .unwrap();
    let timelines = &fixture.dispatcher.storage().timelines;
    timelines
        .apply_child(
            AGENT,
            "claude",
            json!({"type":"upsert","id":"private","title":"secret-child-title"}),
        )
        .await
        .unwrap();
    let reference = timelines.control(AGENT).await.unwrap().children.unwrap();
    let file = fixture.home.path().join("timelines").join(format!(
        "{AGENT}.children.{}.{}.json",
        reference.generation, reference.sha256
    ));
    std::fs::write(file, "secret-corrupt-payload").unwrap();
    expected["payload"]["error"] = json!("Invalid persisted resource");
    assert_eq!(fixture.dispatcher.dispatch(request).await, expected);
    let page = fixture
        .dispatcher
        .dispatch(json!({
            "type":"agent.provider_subagents.timeline.get.request","requestId":"page",
            "parentAgentId":AGENT,"subagentId":"private"
        }))
        .await;
    assert_eq!(
        page["type"],
        "agent.provider_subagents.timeline.get.response"
    );
    assert_eq!(page["payload"]["error"], "Invalid persisted resource");
    assert_eq!(page["payload"]["rows"], json!([]));
    assert_eq!(page["payload"]["provider"], Value::Null);
}

#[tokio::test]
async fn whole_turns_require_projected_history_and_sessionless_subscriptions_fail() {
    let fixture = Fixture::new().await;
    let mut request = fetch_request();
    request["wholeTurns"] = json!(true);
    let response = fixture.dispatcher.dispatch(request).await;
    assert_eq!(response["payload"]["code"], "UNSUPPORTED_REQUEST");
    let response = fixture.dispatcher.dispatch(json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":[AGENT]})).await;
    assert_eq!(response["payload"]["code"], "UNSUPPORTED_REQUEST");
    fixture.append(1).await;
    let archived = fixture
        .dispatcher
        .dispatch(json!({"type":"archive_agent_request","requestId":"archive","agentId":AGENT}))
        .await;
    assert_eq!(archived["type"], "agent_archived");
    let response = fixture.dispatcher.dispatch(append_request(2)).await;
    assert_eq!(response["payload"]["code"], "CONFLICT");
    assert_eq!(sequences(&fixture.fetch("tail", None, 10).await), vec![1]);
}

type Socket = WebSocketStream<TcpStream>;
async fn connect(address: std::net::SocketAddr) -> Socket {
    let stream = TcpStream::connect(address).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut socket, _) = client_async(format!("ws://{address}"), stream)
        .await
        .unwrap();
    socket.send(Message::text(json!({"type":"hello","clientId":"durable-test","clientType":"cli","protocolVersion":1,"auth":{"kind":"localCredential","token":TOKEN}}).to_string())).await.unwrap();
    assert_eq!(receive(&mut socket).await["type"], "status");
    socket
}
async fn receive(socket: &mut Socket) -> Value {
    let frame = timeout(Duration::from_secs(20), socket.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let Message::Text(text) = frame else {
        panic!("expected a session JSON text frame; connection closed or sent a control frame");
    };
    outbound_capture::capture("local", &text);
    let wrapped: Value = serde_json::from_str(&text).unwrap();
    let response = wrapped["message"].clone();
    serde_json::from_value::<DaemonSessionMessage>(response.clone()).unwrap();
    response
}
async fn call(socket: &mut Socket, request: Value) -> Value {
    socket
        .send(Message::text(
            json!({"type":"session","message":request}).to_string(),
        ))
        .await
        .unwrap();
    receive(socket).await
}
async fn subscribe(socket: &mut Socket, cursor: Option<Value>) -> Value {
    let mut request = json!({"type":"agent.timeline.set_subscription.request","requestId":"subscribe","agentIds":[AGENT,AGENT]});
    if let Some(cursor) = cursor {
        request["cursors"] = json!({AGENT:cursor});
    }
    let response = call(socket, request).await;
    assert_eq!(
        response["type"], "agent.timeline.set_subscription.response",
        "{response}"
    );
    assert_eq!(response["payload"]["agentIds"], json!([AGENT]));
    response["payload"].clone()
}
async fn live(socket: &mut Socket, id: &Value, seq: u64) -> Value {
    let response = receive(socket).await;
    assert_eq!(response["type"], "agent_stream", "{response}");
    assert_eq!(response["payload"]["subscriptionId"], *id);
    assert_eq!(response["payload"]["seq"], seq);
    assert_eq!(response["payload"]["event"]["item"]["data"]["n"], seq);
    response["payload"].clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_formal_subscribers_reconnect_without_missing_or_reordering_durable_rows() {
    timeout(Duration::from_secs(60), async {
        let fixture = Fixture::new().await;
        // Reserve the full bounded 64-event burst plus control frames. This is
        // a delivery/reconnect test, independent of worker scheduling; the
        // default 32-slot slow-owner eviction is tested separately.
        let mut config = SessionServerConfig::default();
        config.transport.channel_capacity = std::num::NonZeroUsize::new(128).unwrap();
        let server = SessionServer::bind(
            config,
            fixture.dispatcher.clone(),
            LocalCredential::from_token(TOKEN).unwrap(),
        )
        .await
        .unwrap();
        let address = server.local_addr();
        let ready = Arc::new(Barrier::new(51));
        let drained = Arc::new(Barrier::new(51));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..50 {
            let ready = ready.clone();
            let drained = drained.clone();
            tasks.spawn(async move {
                let mut socket = connect(address).await;
                let ack = subscribe(&mut socket, None).await;
                assert!(ack.get("timelines").is_none());
                ready.wait().await;
                let mut last = Value::Null;
                for seq in 1..=64 {
                    last = live(&mut socket, &ack["subscriptionId"], seq).await;
                }
                socket.close(None).await.unwrap();
                drained.wait().await;
                json!({"epoch":last["epoch"],"seq":64})
            });
        }
        ready.wait().await;
        for n in 1..=64 {
            fixture.append(n).await;
        }
        drained.wait().await;
        let mut cursors = vec![];
        while let Some(result) = tasks.join_next().await {
            cursors.push(result.unwrap());
        }
        for n in 65..=80 {
            fixture.append(n).await;
        }
        let resumed = Arc::new(Barrier::new(51));
        for cursor in cursors {
            let resumed = resumed.clone();
            tasks.spawn(async move {
                let mut socket = connect(address).await;
                let ack = subscribe(&mut socket, Some(cursor.clone())).await;
                assert_eq!(ack["timelines"][AGENT], "behind");
                let mut request = fetch_request();
                request["cursor"] = cursor;
                let page = call(&mut socket, request).await;
                assert_eq!(page["type"], "fetch_agent_timeline_response", "{page}");
                assert_eq!(sequences(&page["payload"]), (65..=80).collect::<Vec<_>>());
                resumed.wait().await;
                let row = live(&mut socket, &ack["subscriptionId"], 81).await;
                socket.close(None).await.unwrap();
                row
            });
        }
        resumed.wait().await;
        fixture.append(81).await;
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
        server.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscription_freshness_replacement_and_unsubscribe_follow_actual_head() {
    let fixture = Fixture::new().await;
    let server = SessionServer::bind(
        SessionServerConfig::default(),
        fixture.dispatcher.clone(),
        LocalCredential::from_token(TOKEN).unwrap(),
    )
    .await
    .unwrap();
    let mut socket = connect(server.local_addr()).await;
    let first = fixture.append(1).await;
    let epoch = first["payload"]["epoch"].clone();
    let behind = subscribe(&mut socket, Some(json!({"epoch":epoch,"seq":0}))).await;
    assert_eq!(behind["timelines"][AGENT], "behind");
    let current = subscribe(&mut socket, Some(json!({"epoch":epoch,"seq":1}))).await;
    assert_eq!(current["timelines"][AGENT], "current");
    assert_ne!(current["subscriptionId"], behind["subscriptionId"]);
    fixture.append(2).await;
    live(&mut socket, &current["subscriptionId"], 2).await;
    let unsubscribed = call(&mut socket, json!({"type":"agent.timeline.set_subscription.request","requestId":"unsubscribe","agentIds":[]})).await;
    assert_eq!(unsubscribed["payload"]["agentIds"], json!([]));
    fixture.append(3).await;
    // A following RPC is the very next frame: the former stream has no owner.
    let list = call(
        &mut socket,
        json!({"type":"project.list.request","requestId":"list"}),
    )
    .await;
    assert_eq!(list["type"], "project.list.response", "{list}");
    socket.close(None).await.unwrap();
    server.shutdown().await.unwrap();
}
