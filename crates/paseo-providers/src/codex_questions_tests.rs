use super::*;

fn starting() -> CodexCodec {
    let mut codec = CodexCodec::new();
    codec
        .start(&SessionSpec::new(ProviderKind::Codex, "codex", "/tmp"))
        .unwrap();
    codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    codec
        .on_frame(json!({"id":2,"result":{"thread":{"id":"thread"}}}))
        .unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "local".into(),
            text: "hello".into(),
        })
        .unwrap();
    codec
}

fn question(method: &str) -> Value {
    json!({"method":method,"id":"3","params":{"threadId":"thread","turnId":"native","itemId":"ask",
        "questions":[{"id":"color","header":"Colors","question":"Which colors?","multiSelect":true,
            "options":[{"label":"Red","description":"Warm"},{"label":"Blue"}]},
            {"id":"note","header":"Note","question":"Any details?","isOther":true}]}})
}

#[test]
fn codex_question_roundtrip() {
    for method in ["item/tool/requestUserInput", "tool/requestUserInput"] {
        let mut codec = starting();
        codec
            .on_frame(json!({"id":3,"result":{"turn":{"id":"native"}}}))
            .unwrap();
        let events = codec.on_frame(question(method)).unwrap();
        assert!(
            events.iter().any(|a| matches!(a, Action::Emit(_))),
            "{events:?}"
        );
        let reply = Command::ReplyPermission {
            request_id: "permission-ask".into(),
            decision: PermissionDecision::Allow {
                updated_input: Some(json!({"answers":{"Colors":"Red, Blue","Note":" hello "}})),
            },
        };
        assert_eq!(
            codec.on_command(reply.clone()).unwrap(),
            vec![Action::WriteJson(
                json!({"id":"3","result":{"answers":{"color":{"answers":["Red","Blue"]},"note":{"answers":["hello"]}}}})
            )]
        );
        assert!(codec.on_command(reply).is_err());
    }
}

#[test]
fn questions_buffer_during_start_and_failed_answers_are_retryable() {
    let mut codec = starting();
    let ask = question("item/tool/requestUserInput");
    assert!(codec.on_frame(ask.clone()).unwrap().is_empty());
    let started = codec
        .on_frame(json!({"id":3,"result":{"turn":{"id":"native"}}}))
        .unwrap();
    assert!(
        started
            .iter()
            .any(|a| matches!(a, Action::Emit(Event::InteractiveRequest { .. })))
    );
    assert!(codec.on_frame(ask).unwrap().is_empty());
    assert!(
        codec
            .on_command(Command::ReplyPermission {
                request_id: "permission-ask".into(),
                decision: PermissionDecision::Allow {
                    updated_input: Some(json!({"answers":{"Colors":"Red"}}))
                },
            })
            .is_err()
    );
    assert_eq!(
        codec
            .on_command(Command::ReplyPermission {
                request_id: "permission-ask".into(),
                decision: PermissionDecision::Cancel,
            })
            .unwrap(),
        vec![Action::WriteJson(json!({"id":"3","result":{"answers":{}}}))]
    );
}

#[test]
fn mcp_declines_unsupported_forms_and_preserves_resolution_id() {
    let mut codec = starting();
    codec
        .on_frame(json!({"id":3,"result":{"turn":{"id":"native"}}}))
        .unwrap();
    let request = |mode: &str, required: Value| {
        json!({"method":"mcpServer/elicitation/request","id":17,
        "params":{"threadId":"thread","serverName":"offline","message":"Proceed?","mode":mode,
        "requestedSchema":{"required":required},"_meta":{"codex_approval_kind":"mcp_tool_call","tool_name":"demo"}}})
    };
    for frame in [request("url", json!([])), request("form", json!(["value"]))] {
        assert_eq!(
            codec.on_frame(frame).unwrap(),
            vec![Action::WriteJson(
                json!({"id":17,"result":{"action":"decline","content":null,"_meta":null}})
            )]
        );
    }
    let actions = codec.on_frame(request("openai/form", json!([]))).unwrap();
    let [Action::Emit(Event::InteractiveRequest { request, .. })] = actions.as_slice() else {
        panic!("missing interactive elicitation: {actions:?}");
    };
    assert_eq!(request["mcp"], json!({"server":"offline","tool":"demo"}));
    assert_eq!(codec.on_frame(json!({"method":"serverRequest/resolved","params":{"threadId":"thread","requestId":"17"}})).unwrap(), vec![]);
    assert_eq!(codec.on_frame(json!({"method":"serverRequest/resolved","params":{"threadId":"thread","requestId":17}})).unwrap(), vec![
        Action::WriteJson(json!({"id":17,"result":{"action":"cancel","content":null,"_meta":null}})),
        Action::Emit(Event::PermissionCancelled{request_id:request["id"].as_str().unwrap().into()}),
    ]);
}

#[test]
fn foreign_turn_cannot_consume_input_and_interrupt_clears_the_native_request() {
    let mut codec = starting();
    codec
        .on_frame(json!({"id":3,"result":{"turn":{"id":"native"}}}))
        .unwrap();
    let ask = question("tool/requestUserInput");
    for field in ["threadId", "turnId"] {
        let mut foreign = ask.clone();
        foreign["params"][field] = json!("foreign");
        assert_eq!(
            codec.on_frame(foreign).unwrap(),
            vec![Action::WriteJson(json!({"id":"3","result":{"answers":{}}}))]
        );
    }
    let actions = codec.on_frame(ask).unwrap();
    let [Action::Emit(Event::InteractiveRequest { turn_id, request })] = actions.as_slice() else {
        panic!("missing question")
    };
    assert_eq!(turn_id, "local");
    assert_eq!(
        request["input"]["questions"][0]["options"][0]["description"],
        "Warm"
    );
    assert_eq!(request["input"]["questions"][1]["options"], json!([]));
    assert_eq!(
        request["metadata"]["questions"],
        request["input"]["questions"]
    );
    assert_eq!(
        codec.on_command(Command::Interrupt).unwrap()[0],
        Action::WriteJson(json!({"id":"3","result":{"answers":{}}}))
    );
    assert!(
        codec
            .on_command(Command::ReplyPermission {
                request_id: "permission-ask".into(),
                decision: PermissionDecision::Cancel
            })
            .is_err()
    );
}

#[test]
fn async_question_has_the_official_form_and_is_emitted_once() {
    let mut codec = starting();
    codec
        .on_frame(json!({"id":3,"result":{"turn":{"id":"native"}}}))
        .unwrap();
    let completed = json!({"method":"item/completed","params":{"threadId":"thread","turnId":"native",
        "item":{"type":"agentMessage","id":"item","delivery":"async","questions":[{"title":" Choose ","options":["A","B"]},{"title":"Why?"}]}}});
    let expected = json!({"id":"permission-item","provider":"codex","name":"request_user_input_async","kind":"question","title":"Question","input":{"questions":[
        {"id":"0","header":"Question 1","question":"Choose","options":[{"label":"A"},{"label":"B"}],"isOther":true},
        {"id":"1","header":"Question 2","question":"Why?","options":[],"isOther":true}]}});
    assert_eq!(
        codec.on_frame(completed.clone()).unwrap(),
        vec![Action::Emit(Event::InteractiveRequest {
            turn_id: "local".into(),
            request: expected
        })]
    );
    assert!(codec.on_frame(completed).unwrap().is_empty());
    assert_eq!(codec.pending_count(), 0);
}

#[test]
fn repeated_headers_keep_distinct_free_text_and_secret_answers_out_of_history() {
    let mut ask = question("item/tool/requestUserInput");
    let note = &mut ask["params"]["questions"][1];
    note["header"] = json!("Colors");
    note["isSecret"] = json!(true);
    let (kind, request) = questions::question_request(&ask["params"]).unwrap();
    let input = json!({"answers":{"Colors":"private test note","Which colors?":"Blue","Any details?":"private test note"}});
    let result = kind
        .result(&PermissionDecision::Allow {
            updated_input: Some(input.clone()),
        })
        .unwrap();
    assert_eq!(result["answers"]["color"]["answers"], json!(["Blue"]));
    assert_eq!(
        result["answers"]["note"]["answers"],
        json!(["private test note"])
    );
    let item = question_timeline_item(
        &request,
        Some(&json!({"behavior":"allow","updatedInput":input})),
    )
    .unwrap();
    assert!(!item.to_string().contains("private test note"));
    assert_eq!(item["metadata"]["answers"], json!({"color":["Blue"]}));
}

#[test]
fn repeated_question_text_uses_distinct_headers_and_rejects_ambiguous_answers() {
    let mut ask = question("tool/requestUserInput");
    let note = &mut ask["params"]["questions"][1];
    note["question"] = json!("Which colors?");
    note["isSecret"] = json!(true);
    let (kind, request) = questions::question_request(&ask["params"]).unwrap();
    let input =
        json!({"answers":{"Colors":"Red","Note":"private note","Which colors?":"private note"}});
    let result = kind
        .result(&PermissionDecision::Allow {
            updated_input: Some(input.clone()),
        })
        .unwrap();
    assert_eq!(result["answers"]["color"]["answers"], json!(["Red"]));
    assert_eq!(
        result["answers"]["note"]["answers"],
        json!(["private note"])
    );
    let item = question_timeline_item(
        &request,
        Some(&json!({"behavior":"allow","updatedInput":input})),
    )
    .unwrap();
    assert!(!item.to_string().contains("private note"));
    assert!(
        kind.result(&PermissionDecision::Allow {
            updated_input: Some(json!({"answers":{"Which colors?":"ambiguous"}})),
        })
        .is_err()
    );
}
