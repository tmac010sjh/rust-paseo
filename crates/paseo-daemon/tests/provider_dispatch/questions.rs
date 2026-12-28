use super::*;

async fn pending(control: &mut Socket, agent: &str) -> Value {
    call(
        control,
        json!({"type":"fetch_agent_request","requestId":"fetch-question","agentId":agent}),
    )
    .await["payload"]["agent"]["pendingPermissions"]
        .clone()
}

async fn event(socket: &mut Socket, kind: &str) -> Value {
    timeout(Duration::from_secs(15), async {
        loop {
            let message = receive(socket).await;
            if message["type"] == kind {
                return message["payload"].clone();
            }
        }
    })
    .await
    .expect("missing session event")
}

async fn answer(control: &mut Socket, agent: &str, request: &Value, response: Value) -> Value {
    call(control, json!({"type":"agent_permission_response","agentId":agent,"requestId":request["id"],"response":response})).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_question_permissions_use_session_events_and_resume_over_websocket() {
    let fixture = Fixture::new(2).await;
    let server = fixture.server().await;
    let agent = fixture.create("codex").await;
    let mut control = connect(server.local_addr()).await;
    let mut observer = connect(server.local_addr()).await;
    let sub = call(&mut observer, json!({"type":"session.events.set_subscription.request","requestId":"questions","events":["agent_permission_request","agent_permission_resolved"]})).await;
    assert_eq!(
        sub["type"], "session.events.set_subscription.response",
        "{sub}"
    );
    for (prompt, kind, name) in [
        ("question", "question", "request_user_input"),
        ("question-legacy", "question", "request_user_input"),
        ("question-multi", "question", "request_user_input"),
        ("question-deny", "question", "request_user_input"),
        ("question-elicitation", "tool", "CodexMcpElicitation"),
        ("question-async", "question", "request_user_input_async"),
        (
            "question-async-retry",
            "question",
            "request_user_input_async",
        ),
        (
            "question-async-active",
            "question",
            "request_user_input_async",
        ),
    ] {
        accepted(&call(&mut control, send(&agent, prompt, prompt)).await);
        let payload = event(&mut observer, "agent_permission_request").await;
        assert_eq!(payload["agentId"], agent);
        let request = &payload["request"];
        assert_eq!(request["kind"], kind);
        assert_eq!(request["name"], name);
        if prompt == "question-async" {
            fixture.wait_idle(&agent).await;
        }
        assert_eq!(pending(&mut control, &agent).await, json!([request]));
        if prompt == "question" {
            assert_eq!(
                request["input"]["questions"][0]["options"][1]["label"],
                "Blue"
            );
            let bad = answer(
                &mut control,
                &agent,
                request,
                json!({"behavior":"allow","updatedInput":{"answers":{"Color":"Blue"}}}),
            )
            .await;
            assert_eq!(bad["payload"]["code"], "INVALID_REQUEST", "{bad}");
            assert_eq!(pending(&mut control, &agent).await, json!([request]));
        }
        let reply = match prompt {
            "question-elicitation" => json!({"behavior":"allow"}),
            "question-deny" => json!({"behavior":"deny"}),
            "question-multi" => {
                json!({"behavior":"allow","updatedInput":{"answers":{"Color":"Red, Blue"}}})
            }
            "question-async" | "question-async-active" | "question-async-retry" => {
                json!({"behavior":"allow","updatedInput":{"answers":{"Question 1":"Blue"}}})
            }
            _ => {
                json!({"behavior":"allow","updatedInput":{"answers":{"Color":"Blue","Note":"synthetic note"}}})
            }
        };
        if prompt == "question-async-retry" {
            let failed = answer(&mut control, &agent, request, reply.clone()).await;
            assert_eq!(failed["type"], "rpc_error", "{failed}");
            assert_eq!(pending(&mut control, &agent).await, json!([request]));
        }
        let expected_resolution = json!({"behavior":reply["behavior"]});
        let resolved = answer(&mut control, &agent, request, reply).await;
        assert_eq!(resolved["type"], "agent_permission_resolved", "{resolved}");
        let resolution = event(&mut observer, "agent_permission_resolved").await;
        assert_eq!(resolution["requestId"], request["id"]);
        assert_eq!(resolution["resolution"], expected_resolution);
        assert_eq!(resolved["payload"]["resolution"], resolution["resolution"]);
        fixture.wait_idle(&agent).await;
        assert_eq!(pending(&mut control, &agent).await, json!([]));
        let page = fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&agent, 10)
            .await
            .unwrap();
        let expected = match prompt {
            "question-async" => "Offline async answer accepted",
            "question-async-active" | "question-async-retry" => "Offline steer accepted",
            "question-multi" => "Offline multi-select accepted",
            "question-elicitation" => "Offline approval accepted",
            "question-deny" => "Offline question dismissed",
            _ => "Offline answer accepted",
        };
        let items = page
            .rows
            .iter()
            .map(|row| &row.entry.item)
            .collect::<Vec<_>>();
        assert!(
            items
                .iter()
                .all(|item| !item.to_string().contains("synthetic note"))
        );
        assert_eq!(
            items
                .iter()
                .rev()
                .find(|item| item["type"] == "assistant_message")
                .unwrap()["text"],
            expected
        );
        if name == "request_user_input" {
            let history: Vec<_> = items
                .iter()
                .filter(|item| item["callId"] == request["metadata"]["itemId"])
                .collect();
            assert_eq!(history.len(), 2);
            assert_eq!(history[0]["status"], "running");
            if prompt == "question-deny" {
                assert_eq!(history[1]["status"], "failed");
            } else {
                assert_eq!(history[1]["status"], "completed");
                assert!(history[1]["metadata"]["answers"]["note"].is_null());
            }
        }
        assert_eq!(
            answer(&mut control, &agent, request, json!({"behavior":"deny"})).await["type"],
            "rpc_error"
        );
    }
    fixture.dispatcher.shutdown().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_question_survives_restart_and_stop_dismisses_it() {
    let mut fixture = Fixture::new(1).await;
    let agent = fixture.create("codex").await;
    accepted(
        &fixture
            .dispatcher
            .dispatch(send(&agent, "first", "question-async"))
            .await,
    );
    fixture.wait_idle(&agent).await;
    fixture.dispatcher.shutdown().await;
    fixture.dispatcher =
        SessionDispatcher::open_with_providers(fixture.home.path(), fixture.config.clone())
            .await
            .unwrap();
    let server = fixture.server().await;
    let mut control = connect(server.local_addr()).await;
    let restored = pending(&mut control, &agent).await;
    let request = &restored[0];
    assert_eq!(request["name"], "request_user_input_async");
    let bad = answer(
        &mut control,
        &agent,
        request,
        json!({"behavior":"allow","updatedInput":{"answers":{"0":" "}}}),
    )
    .await;
    assert_eq!(bad["payload"]["code"], "INVALID_REQUEST");
    assert_eq!(pending(&mut control, &agent).await, restored);
    let canceled = call(
        &mut control,
        json!({"type":"cancel_agent_request","requestId":"cancel","agentId":agent}),
    )
    .await;
    assert_eq!(canceled["type"], "cancel_agent_response", "{canceled}");
    assert_eq!(pending(&mut control, &agent).await, json!([]));
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    fixture.dispatcher.shutdown().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_ask_user_question_round_trip_uses_the_original_question_text() {
    let fixture = Fixture::new(1).await;
    let server = fixture.server().await;
    let mut control = connect(server.local_addr()).await;
    let agent = fixture.create("claude").await;
    accepted(&call(&mut control, send(&agent, "claude", "question-claude")).await);
    let request = timeout(Duration::from_secs(10), async {
        loop {
            let pending = pending(&mut control, &agent).await;
            if !pending[0].is_null() {
                break pending[0].clone();
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(request["kind"], "question");
    assert_eq!(request["input"]["questions"][0]["allowOther"], true);
    let response = answer(
        &mut control,
        &agent,
        &request,
        json!({"behavior":"allow","updatedInput":{"answers":{"Color":"Blue"}}}),
    )
    .await;
    assert_eq!(response["type"], "agent_permission_resolved", "{response}");
    fixture.wait_idle(&agent).await;
    assert_eq!(
        fixture.logs("permission_reply").await[0]["text"],
        "Offline Claude answer accepted"
    );
    fixture.dispatcher.shutdown().await;
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dismiss_restored_question_once_without_launching_an_answer_turn() {
    let mut f = Fixture::new(1).await;
    let agent = f.create("codex").await;
    accepted(
        &f.dispatcher
            .dispatch(send(&agent, "initial", "question-async"))
            .await,
    );
    f.wait_idle(&agent).await;
    f.dispatcher.shutdown().await;
    let launches = f.logs("spawn").await;
    assert_eq!(launches.len(), 1);
    reaped(launches.clone()).await;
    f.dispatcher = SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
        .await
        .unwrap();
    let server = f.server().await;
    let mut control = connect(server.local_addr()).await;
    let requests = pending(&mut control, &agent).await;
    assert_eq!(requests.as_array().unwrap().len(), 1);
    let request = &requests[0];
    assert_eq!(request["name"], "request_user_input_async");
    let response = json!({"behavior":"deny","interrupt":true});
    assert_eq!(
        answer(&mut control, &agent, request, response.clone()).await,
        json!({"type":"agent_permission_resolved","payload":{"agentId":agent,"requestId":request["id"],"resolution":response}})
    );
    assert_eq!(pending(&mut control, &agent).await, json!([]));
    let repeated = answer(&mut control, &agent, request, response).await;
    assert_eq!(repeated["type"], "rpc_error");
    assert_eq!(repeated["payload"]["requestId"], request["id"]);
    assert_eq!(repeated["payload"]["code"], "NOT_FOUND");
    assert_eq!(
        repeated["payload"]["error"],
        "No active run waiting for permission"
    );
    let page = f
        .dispatcher
        .storage()
        .timelines
        .tail(&agent, 16)
        .await
        .unwrap();
    let dismissed = page
        .rows
        .iter()
        .filter(|row| {
            row.entry.item["detail"]["text"]
                .as_str()
                .is_some_and(|s| s.ends_with("Dismissed"))
        })
        .collect::<Vec<_>>();
    assert_eq!(dismissed.len(), 1);
    assert_eq!(dismissed[0].entry.item["status"], "completed");
    control.close(None).await.unwrap();
    server.shutdown().await.unwrap();
    assert_eq!(f.logs("spawn").await, launches);
    assert_eq!(f.logs("prompt").await.len(), 1);
    f.dispatcher = SessionDispatcher::open_with_providers(f.home.path(), f.config.clone())
        .await
        .unwrap();
    let fetched = f
        .dispatcher
        .dispatch(json!({"type":"fetch_agent_request","requestId":"final","agentId":agent}))
        .await;
    assert_eq!(fetched["payload"]["agent"]["pendingPermissions"], json!([]));
    f.dispatcher.shutdown().await;
}
