use super::*;

fn spec() -> SessionSpec {
    SessionSpec::new(ProviderKind::Antigravity, "offline", "/offline")
}
fn send(id: &str) -> Command {
    Command::Send {
        turn_id: id.into(),
        text: "hello".into(),
    }
}
fn reject<T>(result: Result<T>, reason: &str) {
    assert!(
        matches!(result,Err(ProviderError::Protocol(s)) if s==format!("Antigravity: {reason}")),
        "{reason}"
    );
}
#[test]
fn configuration_rejects_ambiguous_arguments_before_modifying_argv() {
    let mut c = AntigravityCodec::new();
    let mut wrong = SessionSpec::new(ProviderKind::Claude, "offline", "/offline");
    reject(c.configure(&mut wrong), "wrong provider kind");
    reject(c.start(&wrong), "invalid codec start");
    for (arg, model, dir, reason) in [
        (
            "-pinline",
            "m",
            "d",
            "extra arguments override a managed option",
        ),
        ("-v", "", "d", "model must be nonempty and contain no NUL"),
        (
            "--verbose",
            "m\0x",
            "d",
            "model must be nonempty and contain no NUL",
        ),
        (
            "--verbose",
            "m",
            "",
            "workspace paths must be nonempty UTF-8 without NUL",
        ),
        (
            "--verbose",
            "m",
            "d\0x",
            "workspace paths must be nonempty UTF-8 without NUL",
        ),
    ] {
        let mut s = spec();
        s.args.push(arg.into());
        s.model = Some(model.into());
        s.add_dirs.push(dir.into());
        reject(c.configure(&mut s), reason);
        assert_eq!(s.args, [arg]);
    }
    let cases: [fn(&mut SessionSpec); 4] = [
        |s| s.queue_capacity = 0,
        |s| s.max_frame_bytes = 0,
        |s| s.request_timeout = std::time::Duration::ZERO,
        |s| s.turn_idle_timeout = std::time::Duration::ZERO,
    ];
    for change in cases {
        let mut s = spec();
        change(&mut s);
        assert!(
            matches!(c.start(&s),Err(ProviderError::Protocol(s)) if s.starts_with("queue/frame limits"))
        );
    }
    for id in [String::new(), "x".repeat(1025)] {
        let mut s = spec();
        s.resume = Some(ResumeHandle {
            provider: s.provider,
            native_id: id,
            cwd: s.cwd.clone(),
        });
        assert!(
            matches!(c.start(&s),Err(ProviderError::Protocol(s)) if s=="resume provider/native ID/cwd mismatch")
        );
    }
}

#[test]
fn late_events_do_not_resurrect_interrupted_or_exited_turns() {
    let mut c = AntigravityCodec::new();
    reject(c.on_frame(json!({})), "frame before start");
    reject(c.on_command(send("a")), "command before start");
    let mut closed = AntigravityCodec::new();
    closed.on_exit(Some(1)).unwrap();
    reject(closed.start(&spec()), "invalid codec start");
    c.start(&spec()).unwrap();
    reject(c.start(&spec()), "invalid codec start");
    assert!(
        c.on_frame(json!({"event":"step_update","step_update":{}}))
            .unwrap()
            .is_empty()
    );
    assert!(
        c.result(&json!({"status":"SUCCESS","response":"","num_turns":1}))
            .unwrap()
            .is_empty()
    );
    for id in [String::new(), "x".repeat(1025)] {
        reject(
            c.on_command(send(&id)),
            "IDs must be nonempty and at most 1024 bytes",
        );
    }
    c.on_command(send("a")).unwrap();
    assert!(matches!(
        c.on_command(send("b")),
        Err(ProviderError::Backpressure("Antigravity turn"))
    ));
    assert!(
        matches!(c.on_command(Command::Steer{text:"x".into()}),Err(ProviderError::Protocol(msg)) if msg=="Steer not supported by this provider")
    );
    reject(
        c.on_frame(json!({"event":"init","conversation_id":""})),
        "IDs must be nonempty and at most 1024 bytes",
    );
    c.result(&json!({"status":"SUCCESS","response":"","num_turns":2}))
        .unwrap();
    c.on_command(send("b")).unwrap();
    reject(
        c.result(&json!({"status":"ERROR","response":"","num_turns":1})),
        "cumulative num_turns regressed",
    );
    assert_eq!(
        c.on_command(Command::Interrupt).unwrap(),
        [
            Action::Emit(ProviderEvent::TurnFinished {
                turn_id: "b".into(),
                outcome: TurnOutcome::Interrupted
            }),
            Action::Close
        ]
    );
    assert!(matches!(
        c.on_command(send("c")),
        Err(ProviderError::Closed)
    ));
    assert!(c.on_frame(json!({})).unwrap().is_empty());
    assert!(c.on_exit(Some(1)).unwrap().is_empty());
}

#[test]
fn repeated_steps_cannot_change_tool_identity_or_bypass_step_limit() {
    let mut c = AntigravityCodec::new();
    c.start(&spec()).unwrap();
    c.on_command(send("a")).unwrap();
    let turn = c.turn.as_mut().unwrap();
    let tool =
        |info: Value| json!({"step_type":"tool","state":"ACTIVE","step_index":0,"tool_info":info});
    reject(
        turn.step(&tool(json!({"name":"read","parameters":[]}))),
        "tool parameters must be an object",
    );
    let initial = tool(json!({"name":"read"}));
    assert_eq!(turn.step(&initial).unwrap().len(), 1);
    for i in 1..1024 {
        turn.ensure_step(i).unwrap();
    }
    reject(turn.ensure_step(1024), "too many steps");
    assert!(turn.step(&initial).unwrap().is_empty());
    for info in [
        json!({"name":"write"}),
        json!({"parameters":{"path":"new"}}),
    ] {
        reject(
            turn.step(&tool(info)),
            "tool identity changed during a step",
        );
    }
    assert_eq!(turn.steps.len(), 1024);
    assert_eq!(turn.steps[&0].tool, Some(("read".into(), json!({}))));
}
