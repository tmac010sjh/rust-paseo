//! Reconnect a real WebSocket observer while the native Codex turn is open.
use super::*;

async fn subscribe(server: &SessionServer, agent: &str) -> (Socket, Value) {
    let mut socket = connect(server.local_addr()).await;
    let ack = call(
        &mut socket,
        json!({"type":"agent.timeline.set_subscription.request",
        "requestId":"watch", "agentIds":[agent]}),
    )
    .await;
    assert_eq!(ack["type"], "agent.timeline.set_subscription.response");
    let id = ack["payload"]["subscriptionId"].clone();
    assert!(id.is_string());
    (socket, id)
}

async fn event(socket: &mut Socket, subscription: &Value, kind: &str) -> Value {
    let frame = receive(socket).await;
    assert_eq!(frame["type"], "agent_stream");
    assert_eq!(frame["payload"]["subscriptionId"], *subscription);
    let event = &frame["payload"]["event"];
    assert_eq!(event["type"], kind, "{event}");
    event.clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_codex_steer_survives_resubscription_without_restarting_or_canceling() {
    let f = Fixture::new(1).await;
    let server = f.server().await;
    let agent = f.create("codex").await;
    let mut control = connect(server.local_addr()).await;
    let (mut old, first) = subscribe(&server, &agent).await;
    accepted(&call(&mut control, send(&agent, "start", "await-human-steer")).await);
    let user = event(&mut old, &first, "timeline").await;
    let turn = &user["turnId"];
    assert!(turn.is_string());
    assert_eq!(
        event(&mut old, &first, "turn_started").await["turnId"],
        *turn
    );
    let ready = event(&mut old, &first, "timeline").await;
    assert_eq!(ready["turnId"], *turn);
    assert_eq!(ready["item"]["text"], "waiting for input");
    old.close(None).await.unwrap();
    let (mut new, second) = subscribe(&server, &agent).await;
    let text = "keep the current turn 🌏";
    let mut input = send(&agent, "now", text);
    input["activeTurnBehavior"] = json!("steer");
    let ack = call(&mut control, input).await;
    accepted(&ack);
    assert_eq!(ack["payload"]["requestId"], "now");
    assert_eq!(ack["payload"]["activeTurnBehavior"], "steer");
    assert!(ack["payload"]["error"].is_null());
    assert!(ack["payload"].get("deliveryStatus").is_none());
    let answer = event(&mut new, &second, "timeline").await;
    assert_eq!(answer["turnId"], *turn);
    assert_eq!(answer["item"]["text"], "Offline steer accepted");
    assert_eq!(
        event(&mut new, &second, "turn_completed").await["turnId"],
        *turn
    );
    f.wait_idle(&agent).await;
    let launches = f.logs("spawn").await;
    assert_eq!(launches.len(), 1);
    assert_eq!(f.logs("prompt").await.len(), 1);
    let steers = f.logs("steer").await;
    assert_eq!(steers.len(), 1);
    assert_eq!(steers[0]["pid"], launches[0]["pid"]);
    assert_eq!(steers[0]["turn"], "native-turn-1");
    assert_eq!(steers[0]["text"], text);

    // The next turn fences the previous stream and must reuse the only slot.
    accepted(&call(&mut control, send(&agent, "next", "after steer")).await);
    let next = event(&mut new, &second, "timeline").await;
    assert_ne!(next["turnId"], *turn);
    assert_eq!(next["item"]["clientMessageId"], "next");
    for kind in ["turn_started", "timeline", "turn_completed"] {
        assert_eq!(
            event(&mut new, &second, kind).await["turnId"],
            next["turnId"]
        );
    }
    assert_eq!(f.logs("spawn").await, launches);
    assert_eq!(f.logs("prompt").await.len(), 2);
    new.close(None).await.unwrap();
    control.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    reaped(launches).await;
}
