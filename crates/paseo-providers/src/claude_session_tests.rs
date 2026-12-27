use super::*;

fn spec() -> SessionSpec {
    SessionSpec::new(ProviderKind::Claude, "offline", "/offline")
}
fn start(limit: usize) -> ClaudeCodec {
    let mut s = spec();
    s.queue_capacity = 1;
    s.max_frame_bytes = limit;
    let mut c = ClaudeCodec::new();
    c.start(&s).unwrap();
    c
}
fn response(id: usize, subtype: &str) -> Value {
    json!({"type":"control_response","response":{"request_id":format!("claude-control-{id}"),"subtype":subtype}})
}
fn send(id: &str) -> Command {
    Command::Send {
        turn_id: id.into(),
        text: "ask".into(),
    }
}
fn running(limit: usize) -> ClaudeCodec {
    let mut c = start(limit);
    assert_eq!(
        c.on_frame(response(1, "success")).unwrap(),
        [Action::Emit(ProviderEvent::Ready)]
    );
    c.on_command(send("t")).unwrap();
    c
}
fn protocol_error(a: Result<Vec<Action>>, expected: &str) {
    assert!(
        matches!(&a,Err(ProviderError::Protocol(s)) if s==expected),
        "{a:?}"
    );
}
fn permission(id: &str, input: Value) -> Value {
    json!({"type":"control_request","request_id":id,"request":{"subtype":"can_use_tool","tool_name":"Read","input":input}})
}
fn reply(id: &str, updated: Value) -> Command {
    Command::ReplyPermission {
        request_id: id.into(),
        decision: PermissionDecision::Allow {
            updated_input: Some(updated),
        },
    }
}

#[test]
fn handshake_and_session_identity_fail_closed() {
    let mut c = ClaudeCodec::new();
    protocol_error(
        c.on_frame(Value::Null),
        "Claude frame received before start",
    );
    let mut s = spec();
    s.provider = ProviderKind::Codex;
    assert!(c.configure(&mut s).is_err());
    assert!(c.start(&s).is_err());
    for arg in [
        "--session-id=other",
        "--resume",
        "--output-format=json",
        "--model=x",
        "--fork-session",
    ] {
        let mut s = spec();
        s.args.push(arg.into());
        assert!(c.configure(&mut s).is_err());
        assert_eq!(s.args, [arg]);
    }
    let mut s = spec();
    s.fresh_session_id = Some(uuid::Uuid::new_v4().to_string());
    c.start(&s).unwrap();
    assert!(c.start(&s).is_err());
    protocol_error(c.on_command(send("t")), "Claude handshake not complete");
    protocol_error(
        c.on_frame(response(1, "partial")),
        "invalid control response subtype",
    );
    assert_eq!(c.pending_count(), 1);
    protocol_error(
        c.on_frame(json!({"type":"result"})),
        "Claude turn output before expected session identity",
    );
    protocol_error(
        c.on_frame(json!({"type":"system","session_id":"other"})),
        "Claude expected session ID mismatch",
    );
    protocol_error(
        c.on_frame(json!({"type":"system","session_id":"x".repeat(1025)})),
        "Claude native session ID exceeds limit",
    );
    assert_eq!(
        c.on_frame(response(1, "error")).unwrap(),
        [
            Action::Emit(ProviderEvent::SessionFailed {
                message: "Claude control request failed".into()
            }),
            Action::Close
        ]
    );
    assert_eq!(c.pending_count(), 0);
    assert!(c.on_frame(response(1, "success")).unwrap().is_empty());
    assert!(c.on_exit(None).unwrap().is_empty());
    assert!(matches!(
        c.on_command(send("t")),
        Err(ProviderError::Closed)
    ));
    let mut c = start(1024);
    assert_eq!(
        c.on_frame(json!({"type":"system","session_id":"first"}))
            .unwrap()
            .len(),
        1
    );
    protocol_error(
        c.on_frame(json!({"type":"system","session_id":"second"})),
        "Claude native session ID changed (including resume mismatch)",
    );
}

#[test]
fn redelivered_permissions_block_new_turns_until_cancelled_or_answered() {
    let mut c = start(1024);
    let request = permission("r", json!({"path":"file"}));
    let mut init = response(1, "success");
    init["response"]["pending_permission_requests"] = json!([request, request]);
    assert!(matches!(
        &c.on_frame(init).unwrap()[..],
        [
            Action::Emit(ProviderEvent::Ready),
            Action::Emit(ProviderEvent::PermissionRequest { turn_id: None, .. })
        ]
    ));
    assert!(matches!(
        c.on_command(send("t")),
        Err(ProviderError::Backpressure(_))
    ));
    protocol_error(
        c.on_frame(permission("r", json!({}))),
        "conflicting permission request ID",
    );
    protocol_error(
        c.on_frame(permission("s", json!({}))),
        "Claude pending permission state overflow",
    );
    protocol_error(
        c.on_command(reply("r", json!(1))),
        "updatedInput must be an object",
    );
    assert_eq!(c.pending_count(), 1);
    let cancel = json!({"type":"control_cancel_request","request_id":"r"});
    assert_eq!(
        c.on_frame(cancel.clone()).unwrap(),
        [Action::Emit(ProviderEvent::PermissionCancelled {
            request_id: "r".into()
        })]
    );
    assert!(c.on_frame(cancel).unwrap().is_empty());
    assert_eq!(c.pending_count(), 0);
    protocol_error(
        c.on_frame(permission("s", json!({"big":"x".repeat(1024)}))),
        "Claude pending permission state overflow",
    );
    for id in ["", &"x".repeat(1025)] {
        assert!(c.on_command(send(id)).is_err());
    }
    c.on_command(send("t")).unwrap();
    assert!(c.on_command(send("t2")).is_err());
    let mut q = permission("q", json!({"questions":[{"question":"Ask?","header":"H"}]}));
    q["request"]["tool_name"] = json!("AskUserQuestion");
    assert!(matches!(
        &c.on_frame(q).unwrap()[..],
        [Action::Emit(ProviderEvent::InteractiveRequest { .. })]
    ));
    protocol_error(
        c.on_command(reply("q", json!({"answers":{"H":" "}}))),
        "Missing question answer",
    );
    let a = c
        .on_command(reply("q", json!({"answers":{"H":" yes "}})))
        .unwrap();
    let [Action::WriteJson(v)] = &a[..] else {
        panic!("{a:?}")
    };
    assert_eq!(
        v["response"]["response"]["updatedInput"],
        json!({"questions":[{"question":"Ask?","header":"H"}],"answers":{"Ask?":"yes"}})
    );
    assert_eq!(c.pending_count(), 1);
}

#[test]
fn repeated_interrupt_rejection_and_exit_emit_one_terminal() {
    let mut c = running(1024);
    assert_eq!(c.on_command(Command::Interrupt).unwrap().len(), 1);
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    let mut rejected = response(2, "error");
    rejected["response"]["error"] = json!("late");
    protocol_error(c.on_frame(rejected), "late");
    assert_eq!(
        c.on_exit(Some(0)).unwrap(),
        [Action::Emit(ProviderEvent::TurnFinished {
            turn_id: "t".into(),
            outcome: TurnOutcome::Interrupted
        })]
    );
    assert!(c.on_exit(None).unwrap().is_empty());
    assert_eq!(c.pending_count(), 0);
    let mut c = start(256);
    assert!(matches!(
        &c.on_exit(Some(0)).unwrap()[..],
        [Action::Emit(ProviderEvent::SessionFailed { .. })]
    ));
}

fn stream(event: Value) -> Value {
    json!({"type":"stream_event","event":event})
}
fn message() -> Value {
    stream(json!({"type":"message_start","message":{"id":"m"}}))
}
fn delta(i: usize, text: &str) -> Value {
    stream(
        json!({"type":"content_block_delta","index":i,"delta":{"type":"text_delta","text":text}}),
    )
}
fn snapshot_at(i: usize, text: &str) -> Value {
    stream(
        json!({"type":"content_block_start","index":i,"content_block":{"type":"text","text":text}}),
    )
}

#[test]
fn snapshots_and_deltas_share_byte_and_block_limits() {
    // The complete envelope must fit the sidechain budget. Exercise the
    // cumulative text limit with several individually valid frames.
    let mut c = running(1024);
    protocol_error(
        c.on_frame(delta(0, "a")),
        "content block before message_start",
    );
    c.on_frame(message()).unwrap();
    for _ in 0..4 {
        assert_eq!(c.on_frame(delta(0, &"a".repeat(255))).unwrap().len(), 1);
    }
    c.on_frame(delta(1, "last")).unwrap();
    assert!(c.on_frame(snapshot_at(1, "las")).unwrap().is_empty());
    protocol_error(
        c.on_frame(snapshot_at(1, "test")),
        "Claude snapshot conflicts with streamed content",
    );
    protocol_error(
        c.on_frame(snapshot_at(1, "last!")),
        "Claude turn content exceeds state limit",
    );
    let mut c = running(1024);
    c.on_frame(message()).unwrap();
    for _ in 0..2 {
        c.on_frame(delta(0, &"b".repeat(511))).unwrap();
    }
    protocol_error(
        c.on_frame(delta(0, "中")),
        "Claude turn content exceeds state limit",
    );
    let mut c = running(4096);
    c.on_frame(message()).unwrap();
    for i in 0..1024 {
        c.on_frame(snapshot_at(i, "x")).unwrap();
    }
    assert!(c.on_frame(snapshot_at(1, "x")).unwrap().is_empty());
    assert_eq!(c.on_frame(delta(1, "y")).unwrap().len(), 1);
    for frame in [delta(1024, "y"), snapshot_at(1024, "x")] {
        protocol_error(c.on_frame(frame), "Claude content block state overflow");
    }
}

#[test]
fn tool_id_budget_and_recent_result_window() {
    let tool = |id: String| json!({"type":"assistant","message":{"id":"m","content":[{"type":"tool_use","id":id,"name":"Read","input":{}}]}});
    let mut c = running(1);
    protocol_error(
        c.assistant(&tool("xx".into())),
        "Claude tool state overflow",
    );
    let mut c = running(8192);
    for i in 0..1024 {
        assert_eq!(c.assistant(&tool(i.to_string())).unwrap().len(), 2);
    }
    assert_eq!(c.assistant(&tool("1".into())).unwrap().len(), 1);
    protocol_error(
        c.assistant(&tool("next".into())),
        "Claude tool state overflow",
    );
    let result = |id: String| json!({"type":"result","uuid":id,"subtype":"success"});
    let mut c = start(256);
    c.on_frame(response(1, "success")).unwrap();
    protocol_error(
        c.on_frame(result("x".repeat(1025))),
        "Claude result UUID exceeds limit",
    );
    for i in 0..257 {
        let id = i.to_string();
        c.on_command(send(&id)).unwrap();
        let a = c.on_frame(result(id.clone())).unwrap();
        assert_eq!(
            a.last(),
            Some(&Action::Emit(ProviderEvent::TurnFinished {
                turn_id: id.clone(),
                outcome: TurnOutcome::Completed
            }))
        );
        assert!(c.on_frame(result(id)).unwrap().is_empty());
    }
    assert_eq!(c.results.len(), 256);
    assert_eq!(c.results.front().unwrap(), "1");
}

#[test]
fn history_requires_an_idle_identified_session_and_rewind_never_writes_to_the_cli() {
    use crate::contract::{PromptHistoryFailure, RewindFailure};
    let read = |c: &mut ClaudeCodec| {
        c.on_command(Command::ReadPromptHistory { request_id: 17 })
            .unwrap()
    };
    let refused = |reason| {
        [Action::PromptHistoryComplete {
            request_id: 17,
            result: Err(reason),
        }]
    };
    let busy = || refused(PromptHistoryFailure::Busy);
    let mut c = start(4096);
    assert_eq!(read(&mut c), busy());
    c.on_frame(response(1, "success")).unwrap();
    assert_eq!(read(&mut c), refused(PromptHistoryFailure::Unavailable));
    let handle = ResumeHandle {
        provider: ProviderKind::Claude,
        native_id: "offline".into(),
        cwd: spec().cwd,
    };
    assert_eq!(
        c.on_frame(json!({"type":"system", "session_id":"offline"}))
            .unwrap(),
        [Action::Emit(ProviderEvent::PersistenceUpdated(handle))]
    );
    let lookup = [Action::ReadClaudePromptHistory {
        request_id: 17,
        session_id: "offline".into(),
    }];
    assert_eq!(read(&mut c), lookup);
    c.on_frame(permission("permit", json!({}))).unwrap();
    assert_eq!(read(&mut c), busy());
    assert_eq!(c.pending_count(), 1);
    c.on_frame(json!({"type":"control_cancel_request","request_id":"permit"}))
        .unwrap();
    assert_eq!(read(&mut c), lookup);
    c.on_command(send("active")).unwrap();
    assert_eq!(read(&mut c), busy());
    assert_eq!(
        c.on_command(Command::RewindConversation {
            request_id: 18,
            message_id: "original".into()
        })
        .unwrap(),
        [Action::RewindComplete {
            request_id: 18,
            result: Err(RewindFailure::NotApplied)
        }]
    );
    assert_eq!(
        c.on_frame(json!({"type":"result","subtype":"error","result":"declined"}))
            .unwrap(),
        [Action::Emit(ProviderEvent::TurnFinished {
            turn_id: "active".into(),
            outcome: TurnOutcome::Failed {
                message: "declined".into()
            }
        })]
    );
    assert_eq!(c.pending_count(), 0);
    assert_eq!(read(&mut c), lookup);
}

#[test]
fn invalid_permissions_and_idle_output_leave_no_state_for_the_next_command() {
    let mut c = start(4096);
    c.on_frame(response(1, "success")).unwrap();
    let mut unsupported = permission("other", json!({}));
    unsupported["request"]["subtype"] = json!("other");
    assert_eq!(
        c.on_frame(unsupported).unwrap(),
        [Action::WriteJson(json!({
            "type":"control_response", "response":{"subtype":"error","request_id":"other","error":"Unsupported control request subtype"}
        }))]
    );
    for id in ["", &"x".repeat(1025)] {
        protocol_error(
            c.on_frame(permission(id, json!({}))),
            "Claude request_id must be nonempty and at most 1024 bytes",
        );
    }
    protocol_error(
        c.on_frame(permission("p", json!([]))),
        "can_use_tool requires an input object",
    );
    for frame in [
        message(),
        delta(0, "stale"),
        json!({"type":"assistant","message":{"content":[]}}),
        json!({"type":"result","subtype":"success","result":"late"}),
    ] {
        assert!(c.on_frame(frame).unwrap().is_empty());
    }
    assert_eq!(c.pending_count(), 0);
    assert!(c.on_command(Command::Interrupt).unwrap().is_empty());
    c.on_command(send("next")).unwrap();
    protocol_error(
        c.on_frame(delta(0, "discard")),
        "content block before message_start",
    );
    c.on_frame(message()).unwrap();
    protocol_error(
        c.on_frame(stream(json!({"type":"content_block_delta"}))),
        "content block requires an index",
    );
    assert_eq!(
        c.on_frame(delta(0, "text")).unwrap(),
        [Action::Emit(ProviderEvent::TextDelta {
            turn_id: "next".into(),
            message_id: Some("m".into()),
            text: "text".into()
        })]
    );
    // A divergent result snapshot cannot be appended as a second text stream.
    assert_eq!(
        c.on_frame(json!({"type":"result","subtype":"success","result":"unrelated"}))
            .unwrap(),
        [
            Action::TurnStarted {
                turn_id: "next".into()
            },
            Action::Emit(ProviderEvent::TurnFinished {
                turn_id: "next".into(),
                outcome: TurnOutcome::Completed
            })
        ]
    );
    assert_eq!(c.pending_count(), 0);
}
