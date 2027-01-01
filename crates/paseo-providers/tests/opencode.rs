use paseo_providers::{OpenCodeCodec, ProviderRegistry, contract::*};
use serde_json::{Value, json};

fn rpc(codec: &mut OpenCodeCodec, id: u64, result: Value) -> Vec<Action> {
    codec
        .on_frame(json!({"jsonrpc":"2.0","id":id,"result":result}))
        .unwrap()
}
fn write(actions: &[Action]) -> &Value {
    let Action::WriteJson(value) = &actions[0] else {
        panic!("expected RPC")
    };
    value
}
fn update(codec: &mut OpenCodeCodec, update: Value) -> Vec<Action> {
    codec.on_frame(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":update}})).unwrap()
}
fn start(resume: bool) -> OpenCodeCodec {
    let mut spec = SessionSpec::new(ProviderKind::OpenCode, "opencode", "/isolated");
    spec.permission_mode = PermissionMode::Plan;
    spec.model = Some("local/test".into());
    let handle = ResumeHandle {
        provider: spec.provider,
        native_id: "s".into(),
        cwd: spec.cwd.clone(),
    };
    spec.resume = resume.then(|| handle.clone());
    let mut c = OpenCodeCodec::default();
    c.configure(&mut spec).unwrap();
    assert_eq!(spec.args, ["acp"]);
    assert_eq!(write(&c.start(&spec).unwrap())["method"], "initialize");
    let open = rpc(
        &mut c,
        1,
        json!({"protocolVersion":1,"agentCapabilities":{"loadSession":true}}),
    );
    assert_eq!(
        write(&open)["method"],
        if resume {
            "session/load"
        } else {
            "session/new"
        }
    );
    if resume {
        assert_eq!(write(&open)["params"]["sessionId"], "s");
        assert!(update(&mut c,json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"old"}})).is_empty());
    }
    let mode = rpc(
        &mut c,
        2,
        if resume {
            json!({})
        } else {
            json!({"sessionId":"s"})
        },
    );
    assert_eq!(write(&mode)["params"]["modeId"], "plan");
    assert_eq!(
        write(&rpc(&mut c, 3, json!({})))["params"]["modelId"],
        "local/test"
    );
    assert_eq!(
        rpc(&mut c, 4, json!({})),
        vec![
            Action::Emit(Event::PersistenceUpdated(handle)),
            Action::Emit(Event::Ready)
        ]
    );
    let prompt = c
        .on_command(Command::Send {
            turn_id: "t".into(),
            text: "hello".into(),
        })
        .unwrap();
    assert_eq!(write(&prompt)["params"]["prompt"][0]["text"], "hello");
    c
}
#[test]
fn resumed_stream_never_replays_or_mixes_sessions() {
    assert!(ProviderRegistry::new().contains("opencode".parse().unwrap()));
    let mut c = start(true);
    assert!(c.on_frame(json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"other","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"other"}}}})).unwrap().is_empty());
    let delta = update(
        &mut c,
        json!({"sessionUpdate":"agent_message_chunk","messageId":"m","content":{"type":"text","text":"fresh"}}),
    );
    assert!(matches!(&delta[..],[Action::Emit(Event::TextDelta{text,..})] if text=="fresh"));
    assert!(matches!(
        &rpc(&mut c, 5, json!({"stopReason":"end_turn"}))[..],
        [Action::Emit(Event::TurnFinished {
            outcome: TurnOutcome::Completed,
            ..
        })]
    ));
}
#[test]
fn permission_is_bound_to_tool_and_never_grants_persistent_access() {
    for (decision, expected) in [
        (
            PermissionDecision::Allow {
                updated_input: None,
            },
            "once",
        ),
        (PermissionDecision::Deny { message: None }, "reject"),
    ] {
        let mut c = start(false);
        let pending = json!({"toolCallId":"a","title":"read","rawInput":{},"status":"pending","sessionUpdate":"tool_call"});
        assert!(update(&mut c, pending.clone()).is_empty());
        let tool = update(
            &mut c,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","title":"read","status":"in_progress","rawInput":{"filePath":"x"}}),
        );
        assert!(
            matches!(&tool[..],[Action::Emit(Event::ToolCall{input,..})] if input["filePath"]=="x")
        );
        let req=c.on_frame(json!({"jsonrpc":"2.0","method":"session/request_permission","id":0,"params":{"sessionId":"s","toolCall":pending,"options":[{"kind":"allow_always","optionId":"always"},{"kind":"allow_once","optionId":"once"},{"kind":"reject_once","optionId":"reject"}]}})).unwrap();
        let Action::Emit(Event::PermissionRequest {
            request_id, input, ..
        }) = &req[0]
        else {
            panic!()
        };
        assert_eq!(input["filePath"], "x");
        let reply = Command::ReplyPermission {
            request_id: request_id.clone(),
            decision,
        };
        let res = c.on_command(reply.clone()).unwrap();
        assert_eq!(write(&res)["id"], 0);
        assert_eq!(write(&res)["result"]["outcome"]["optionId"], expected);
        assert!(c.on_command(reply).is_err());
        let done = update(
            &mut c,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":"completed","rawOutput":"data"}),
        );
        assert!(matches!(&done[..],[Action::Emit(Event::ToolResult{result,..})] if result=="data"));
    }
}
#[test]
fn cancellation_exit_and_malformed_responses() {
    let mut c = start(false);
    assert_eq!(
        write(&c.on_command(Command::Interrupt).unwrap())["method"],
        "session/cancel"
    );
    assert!(matches!(
        &rpc(&mut c, 5, json!({"stopReason":"cancelled"}))[..],
        [Action::Emit(Event::TurnFinished {
            outcome: TurnOutcome::Interrupted,
            ..
        })]
    ));
    let mut c = start(false);
    assert!(
        c.on_frame(json!({"jsonrpc":"2.0","id":99,"result":{}}))
            .is_err()
    );
    assert!(matches!(
        &c.on_exit(Some(1)).unwrap()[..],
        [Action::Emit(Event::TurnFinished {
            outcome: TurnOutcome::Failed { .. },
            ..
        })]
    ));
    let mut spec = SessionSpec::new(ProviderKind::OpenCode, "opencode", "/tmp");
    spec.permission_mode = PermissionMode::Bypass;
    assert!(OpenCodeCodec::default().configure(&mut spec).is_err());
}

fn permission(id: u64) -> Value {
    json!({"jsonrpc":"2.0","method":"session/request_permission","id":id,
        "params":{"sessionId":"s","toolCall":{"toolCallId":"r","title":"read"},
            "options":[{"kind":"allow_once","optionId":"once"},
                       {"kind":"allow_always","optionId":"always"},
                       {"kind":"reject_once","optionId":"no"}]}})
}

fn pending(c: &mut OpenCodeCodec) -> String {
    pending_for(c, 42, "r")
}

fn pending_for(c: &mut OpenCodeCodec, rpc_id: u64, tool_id: &str) -> String {
    let mut frame = permission(rpc_id);
    frame["params"]["toolCall"]["toolCallId"] = json!(tool_id);
    let actions = c.on_frame(frame).unwrap();
    let [Action::Emit(Event::PermissionRequest { request_id, .. })] = &actions[..] else {
        panic!("expected one permission request");
    };
    request_id.clone()
}

#[test]
fn terminal_tool_update_revokes_only_its_own_pending_permission() {
    for status in ["completed", "failed"] {
        let mut c = start(false);
        for id in ["a", "b"] {
            update(
                &mut c,
                json!({"sessionUpdate":"tool_call","toolCallId":id,"status":"in_progress"}),
            );
        }
        let a = pending_for(&mut c, 42, "a");
        let b = pending_for(&mut c, 43, "b");
        let actions = update(
            &mut c,
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","status":status}),
        );
        assert_eq!(
            write(&actions),
            &json!({"jsonrpc":"2.0","id":42,"result":{"outcome":{"outcome":"cancelled"}}})
        );
        assert!(matches!(&actions[1..], [
            Action::Emit(Event::PermissionCancelled { request_id }),
            Action::Emit(Event::ToolResult { tool_id, is_error, .. })
        ] if request_id == &a && tool_id == "a" && *is_error == (status == "failed")));
        assert_eq!(c.pending_count(), 1);
        let approve = |request_id| Command::ReplyPermission {
            request_id,
            decision: PermissionDecision::Allow {
                updated_input: None,
            },
        };
        assert!(c.on_command(approve(a)).is_err());
        let reply = c.on_command(approve(b)).unwrap();
        assert_eq!(write(&reply)["id"], 43);
        assert_eq!(write(&reply)["result"]["outcome"]["optionId"], "once");
        assert_eq!(c.pending_count(), 0);
    }
}

#[test]
fn permission_choices_fail_closed_on_missing_or_ambiguous_ids() {
    let mut c = start(false);
    let mut frame = permission(42);
    frame["params"]["sessionId"] = json!("other");
    let mut cases = vec![frame];
    for (key, val) in [
        (
            "options",
            json!([{"kind":"allow_always","optionId":"always"}]),
        ),
        (
            "options",
            json!([{"kind":"allow_once","optionId":"a"},{"kind":"allow_always","optionId":"a"}]),
        ),
        (
            "options",
            json!([{"kind":"allow_once","optionId":"a"},{"kind":"allow_once","optionId":"b"}]),
        ),
        ("toolCall", json!({})),
    ] {
        let mut frame = permission(42);
        frame["params"][key] = val;
        cases.push(frame);
    }
    for frame in cases {
        let result = c.on_frame(frame).unwrap();
        assert_eq!(
            write(&result)["result"]["outcome"],
            json!({"outcome":"cancelled"})
        );
        assert_eq!(c.pending_count(), 0);
    }
    let mut frame = permission(42);
    frame["params"]["options"][2]["optionId"] = json!("always");
    let actions = c.on_frame(frame).unwrap();
    let Action::Emit(Event::PermissionRequest { request_id, .. }) = &actions[0] else {
        panic!("expected permission request");
    };
    assert!(c.on_frame(permission(42)).is_err());
    let reply = |decision| Command::ReplyPermission {
        request_id: request_id.clone(),
        decision,
    };
    assert!(
        c.on_command(reply(PermissionDecision::Allow {
            updated_input: Some(json!({}))
        }))
        .is_err()
    );
    assert_eq!(c.pending_count(), 1);
    let result = c
        .on_command(reply(PermissionDecision::Deny { message: None }))
        .unwrap();
    assert_eq!(
        write(&result)["result"]["outcome"],
        json!({"outcome":"cancelled"})
    );
    assert_eq!(c.pending_count(), 0);
}

#[test]
fn interrupt_releases_pending_rpc_and_rejects_late_approval_in_next_turn() {
    let mut c = start(false);
    let request_id = pending(&mut c);
    let actions = c.on_command(Command::Interrupt).unwrap();
    assert_eq!(write(&actions)["method"], "session/cancel");
    assert_eq!(
        write(&actions[1..]),
        &json!({"jsonrpc":"2.0","id":42,
        "result":{"outcome":{"outcome":"cancelled"}}})
    );
    assert_eq!(
        actions[2],
        Action::Emit(Event::PermissionCancelled {
            request_id: request_id.clone()
        })
    );
    assert_eq!(c.pending_count(), 0);
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    assert_eq!(
        write(&c.on_frame(permission(43)).unwrap())["result"]["outcome"]["outcome"],
        "cancelled"
    );
    assert_eq!(
        rpc(&mut c, 5, json!({"stopReason":"end_turn"})),
        vec![Action::Emit(Event::TurnFinished {
            turn_id: "t".into(),
            outcome: TurnOutcome::Interrupted
        })]
    );
    let prompt = c
        .on_command(Command::Send {
            turn_id: "next".into(),
            text: "again".into(),
        })
        .unwrap();
    assert_eq!(write(&prompt)["params"]["sessionId"], "s");
    assert!(
        c.on_command(Command::ReplyPermission {
            request_id,
            decision: PermissionDecision::Allow {
                updated_input: None
            }
        })
        .is_err()
    );
    let failure = c
        .on_frame(json!({"jsonrpc":"2.0","id":6,"error":{"code":-32000},
        "result":{"stopReason":"end_turn"}}))
        .unwrap();
    assert!(matches!(&failure[..], [Action::Emit(Event::TurnFinished {
        turn_id, outcome: TurnOutcome::Failed {..}})] if turn_id=="next"));
}

#[test]
fn close_or_native_exit_drains_permissions_and_finishes_only_once() {
    for close in [true, false] {
        let mut c = start(false);
        let request_id = pending(&mut c);
        let actions = if close {
            c.on_command(Command::Close)
        } else {
            c.on_exit(Some(137))
        }
        .unwrap();
        assert_eq!(
            actions[0],
            Action::Emit(Event::PermissionCancelled { request_id })
        );
        let Action::Emit(Event::TurnFinished { turn_id, outcome }) = &actions[1] else {
            panic!("missing terminal event");
        };
        assert_eq!(turn_id, "t");
        if close {
            assert_eq!(*outcome, TurnOutcome::Interrupted);
            assert_eq!(&actions[2..], &[Action::Close]);
        } else {
            assert!(matches!(outcome, TurnOutcome::Failed { .. }));
            assert_eq!(actions.len(), 2);
        }
        assert_eq!(c.pending_count(), 0);
        assert!(c.on_exit(None).unwrap().is_empty());
    }
}

#[test]
fn selection_and_resume_do_not_fall_back_to_another_session() {
    let mut spec = SessionSpec::new(ProviderKind::OpenCode, "opencode", "/isolated");
    for bad in ["model", "/model", "provider/", "a/with space", "a/x\n"] {
        spec.model = Some(bad.into());
        assert!(OpenCodeCodec::default().configure(&mut spec).is_err());
    }
    spec.model = Some("provider/owner/model".into());
    spec.resume = Some(ResumeHandle {
        provider: spec.provider,
        native_id: "s".into(),
        cwd: spec.cwd.clone(),
    });
    OpenCodeCodec::default().configure(&mut spec).unwrap();
    for step in 1..=4 {
        let mut c = OpenCodeCodec::default();
        c.start(&spec).unwrap();
        if step > 1 {
            rpc(
                &mut c,
                1,
                json!({"protocolVersion":1,"agentCapabilities":{"loadSession":true}}),
            );
        }
        if step > 2 {
            let mode = rpc(&mut c, 2, json!({}));
            assert_eq!(write(&mode)["params"]["modeId"], "build");
        }
        if step > 3 {
            let model = rpc(&mut c, 3, json!({}));
            assert_eq!(write(&model)["params"]["modelId"], "provider/owner/model");
        }
        let response = match step {
            1 => json!({"result":{"protocolVersion":1,"agentCapabilities":{"loadSession":false}}}),
            2 => json!({"result":{"sessionId":"other"}}),
            _ => json!({"error":{"code":-32602}}),
        };
        let mut frame = response;
        frame["id"] = json!(step);
        frame["jsonrpc"] = json!("2.0");
        assert!(c.on_frame(frame).is_err());
        assert!(
            c.on_command(Command::Send {
                turn_id: "t".into(),
                text: "unsafe".into()
            })
            .is_err()
        );
    }
}
