use super::*;

fn load() -> CodexCodec {
    let mut spec = SessionSpec::new(ProviderKind::Codex, "offline", "/offline");
    spec.queue_capacity = 1;
    spec.max_frame_bytes = 256;
    spec.model = Some("local/example".into());
    spec.effort = Some(" high ".into());
    spec.env
        .insert("CODEX_THREAD_CONFIG_JSON".into(), "false".into());
    let mut c = CodexCodec::default();
    c.configure(&mut spec).unwrap();
    c.configure(&mut spec).unwrap();
    assert_eq!(spec.args, ["app-server"]);
    c.start(&spec).unwrap();
    assert!(c.start(&spec).is_err());
    let init = c.on_frame(json!({"id":1,"result":{}})).unwrap();
    assert!(
        matches!(&init[1],Action::WriteJson(v) if v["params"]["model"]=="example" && v["params"].get("config").is_none())
    );
    c
}
fn ready() -> CodexCodec {
    let mut c = load();
    c.on_frame(
        json!({"id":2,"result":{"thread":{"id":"thread","turns":[{"id":"old"},{"id":"old"},{}]}}}),
    )
    .unwrap();
    assert_eq!(c.state(), CodexState::Ready);
    assert_eq!(c.thread_id(), Some("thread"));
    c
}
fn send(id: &str, text: &str) -> Command {
    Command::Send {
        turn_id: id.into(),
        text: text.into(),
    }
}
fn starting() -> CodexCodec {
    let mut c = ready();
    let a = c.on_command(send("t", "ask")).unwrap();
    assert!(matches!(&a[0],Action::WriteJson(v) if v["params"]["effort"]=="high"));
    c
}
fn run() -> CodexCodec {
    let mut c = starting();
    assert_eq!(
        c.on_frame(json!({"id":3,"result":{"turn":{"id":"n"}}}))
            .unwrap(),
        [Action::TurnStarted {
            turn_id: "t".into()
        }]
    );
    c
}
fn failure(mut c: CodexCodec, frame: Value, reason: &str) {
    let mut a = c.on_frame(frame).unwrap();
    assert_eq!(a.pop(), Some(Action::Close));
    assert_eq!(
        a.pop(),
        Some(Action::Emit(Event::SessionFailed {
            message: reason.into()
        }))
    );
    assert_eq!(c.state(), CodexState::Failed);
    assert_eq!(c.pending_count(), 0);
    assert!(c.on_frame(json!({})).unwrap().is_empty());
    assert!(matches!(
        c.on_command(Command::Interrupt),
        Err(ProviderError::Closed)
    ));
    assert!(c.on_exit(Some(1)).unwrap().is_empty());
}
fn delta(id: &str, text: &str) -> Value {
    json!({"method":"item/agentMessage/delta","params":{"itemId":id,"delta":text}})
}
fn full(id: &str, text: &str) -> Value {
    json!({"method":"item/completed","params":{"item":{"id":id,"type":"agentMessage","text":text}}})
}

#[test]
fn malformed_frames_and_retired_ids_fail_once() {
    for (frame, reason) in [
        (Value::Null, "Codex frame must be a JSON object"),
        (json!({"id":2}), "Codex response missing result/error"),
        (
            json!({"id":2,"result":{}}),
            "Codex thread response missing thread",
        ),
        (
            json!({"id":2,"result":{"thread":{"id":" "}}}),
            "Codex thread response missing native ID",
        ),
        (
            json!({"id":2,"result":{"thread":{"id":"thread","cwd":"/other"}}}),
            "Codex resumed thread cwd mismatch",
        ),
        (
            json!({"id":2,"error":{}}),
            "Codex thread/start RPC error 0: unknown RPC error",
        ),
    ] {
        failure(load(), frame, reason);
    }
    for id in [
        json!(true),
        json!(1.2),
        json!("a".repeat(1025)),
        Value::Null,
    ] {
        failure(
            load(),
            json!({"id":id}),
            "Codex RPC ID must be an integer or a string of at most 1024 bytes",
        );
    }
    failure(
        starting(),
        json!({"id":3,"result":{}}),
        "Codex turn/start response missing native turn ID",
    );
    failure(
        starting(),
        json!({"id":3,"result":{"turn":{"id":"old"}}}),
        "Codex reused a retired native turn ID",
    );
    for (frame, reason) in [
        (
            json!({"method":"item/reasoning/textDelta","params":{}}),
            "Codex delta is not text",
        ),
        (
            delta(&"a".repeat(1025), "x"),
            "Codex message ID exceeds limit",
        ),
        (
            delta("m", &"x".repeat(257)),
            "Codex turn content exceeds state limit",
        ),
        (
            full("m", &"x".repeat(257)),
            "Codex turn content exceeds state limit",
        ),
        (
            json!({"method":"item/started","params":{"item":{"type":"webSearch"}}}),
            "Codex tool missing item ID",
        ),
        (
            json!({"method":"item/completed","params":{"item":{"type":"agentMessage"}}}),
            "Codex completed message missing ID/text",
        ),
        (
            json!({"method":"turn/completed","params":{"turn":{"status":"pending"}}}),
            "Codex terminal turn has invalid status",
        ),
    ] {
        failure(run(), frame, reason);
    }
}

#[test]
fn independent_budgets_for_pre_start_content_tools_and_requests() {
    let mut c = starting();
    assert!(c.on_frame(delta("m", "x")).unwrap().is_empty());
    failure(
        c,
        delta("m", "y"),
        "Codex pre-response event buffer overflow",
    );
    failure(
        starting(),
        delta("m", &"x".repeat(256)),
        "Codex pre-response event buffer overflow",
    );
    for last in [full("5", "y"), delta("5", "x")] {
        let mut c = run();
        for id in 1..=4 {
            assert_eq!(c.on_frame(delta(&id.to_string(), "x")).unwrap().len(), 1);
        }
        failure(c, last, "Codex message state overflow");
    }
    let mut c = run();
    let tool = |id: usize| json!({"method":"item/started","params":{"item":{"type":"webSearch","id":id.to_string()}}});
    for id in 1..=4 {
        assert_eq!(c.on_frame(tool(id)).unwrap().len(), 1);
        assert!(c.on_frame(tool(id)).unwrap().is_empty());
    }
    failure(c, tool(5), "Codex tool state overflow");
    let approval = |id| json!({"id":id,"method":"item/fileChange/requestApproval","params":{}});
    let mut c = run();
    assert!(
        matches!(&c.on_frame(approval(4)).unwrap()[..],[Action::Emit(Event::PermissionRequest{tool_name,..})] if tool_name=="CodexFileChange")
    );
    assert!(c.on_frame(approval(4)).unwrap().is_empty());
    failure(c, approval(5), "Codex approval queue overflow");
}

#[test]
fn streamed_prefixes_and_tool_results_keep_data_and_error_boundaries() {
    let mut c = run();
    c.on_frame(delta("m", "hello")).unwrap();
    for text in ["he", "hello"] {
        assert!(c.on_frame(full("m", text)).unwrap().is_empty());
    }
    assert_eq!(
        c.on_frame(full("m", "hello world")).unwrap(),
        [Action::Emit(Event::TextDelta {
            turn_id: "t".into(),
            message_id: Some("m".into()),
            text: " world".into()
        })]
    );
    for (extra, error) in [
        (json!({"status":"declined"}), true),
        (json!({"exitCode":1}), true),
        (json!({"error":{}}), true),
        (json!({"exitCode":0,"error":null}), false),
    ] {
        let mut item = extra;
        item["type"] = json!("commandExecution");
        item["id"] = json!("tool");
        let prefix = "a".repeat(MAX_CODEX_TOOL_OUTPUT_BYTES - 1);
        item["aggregatedOutput"] = json!(format!("{prefix}中"));
        let a = c
            .on_frame(json!({"method":"item/completed","params":{"item":item}}))
            .unwrap();
        let [
            Action::Emit(Event::ToolResult {
                is_error, result, ..
            }),
        ] = &a[..]
        else {
            panic!("{a:?}")
        };
        assert_eq!(*is_error, error);
        assert_eq!(result["aggregatedOutput"], format!("{prefix}..."));
    }
    failure(
        c,
        full("m", "different"),
        "Codex completed message conflicts with streamed content",
    );
}

#[test]
fn compact_interrupt_waits_for_native_identity_and_duplicate_starts_are_inert() {
    let mut c = ready();
    for id in ["", &"a".repeat(1025)] {
        assert!(c.on_command(send(id, "x")).is_err());
    }
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    assert!(
        c.on_command(Command::Steer { text: "x".into() })
            .unwrap()
            .is_empty()
    );
    assert!(
        c.on_command(Command::SteerQuestion { text: "x".into() })
            .is_err()
    );
    c.on_command(send("t", "/compact")).unwrap();
    assert!(c.on_command(send("new", "x")).is_err());
    assert!(c.on_frame(json!({"id":3,"result":{}})).unwrap().is_empty());
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    let start = json!({"method":"turn/started","params":{"turn":{"id":"n"}}});
    let actions = c.on_frame(start.clone()).unwrap();
    assert!(
        matches!(&actions[..],[Action::TurnStarted{turn_id},Action::WriteJson(r)] if turn_id=="t" && r["params"]["turnId"]=="n" && r["method"]=="turn/interrupt")
    );
    assert!(c.on_frame(start).unwrap().is_empty());
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    assert_eq!(c.state(), CodexState::Interrupting);
    let reply = c
        .on_frame(json!({"id":"req","method":"tool/requestUserInput","params":{}}))
        .unwrap();
    assert_eq!(
        reply,
        [Action::WriteJson(
            json!({"id":"req","result":{"answers":{}}})
        )]
    );
    failure(
        c,
        json!({"id":4,"error":{"code":-7,"message":"late"}}),
        "Codex turn/interrupt RPC error -7: late",
    );
}

#[test]
fn buffered_terminal_stops_replay_and_retired_history_remains_bounded() {
    for compact in [false, true] {
        let mut c = ready();
        c.on_command(send("t", if compact { "/compact" } else { "hello" }))
            .unwrap();
        let terminal =
            json!({"method":"turn/completed","params":{"turn":{"id":"n","status":"completed"}}});
        assert!(c.on_frame(terminal.clone()).unwrap().is_empty());
        let start = if compact {
            c.on_frame(json!({"id":3,"result":{}})).unwrap();
            json!({"method":"turn/started","params":{"turn":{"id":"n"}}})
        } else {
            json!({"id":3,"result":{"turn":{"id":"n"}}})
        };
        assert_eq!(
            c.on_frame(start).unwrap(),
            [
                Action::TurnStarted {
                    turn_id: "t".into()
                },
                Action::Emit(Event::TurnFinished {
                    turn_id: "t".into(),
                    outcome: TurnOutcome::Completed
                })
            ]
        );
        assert!(c.on_frame(terminal).unwrap().is_empty());
        for i in 0..257 {
            c.retire(i.to_string());
        }
        assert_eq!(c.retired.len(), 256);
        assert_eq!(c.retired.front().unwrap(), "1");
        assert!(c.on_exit(Some(0)).unwrap().is_empty());
        assert_eq!(c.state(), CodexState::Closed);
    }
}
