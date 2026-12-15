//! Core PRD §5.2: official headless event protocol, temporary fake_agy only.
use paseo_providers::{
    AntigravityCatalog, AntigravityCodec, ProviderLimits, ProviderRegistry, SessionHandle,
    antigravity::{permission_from_mode, permission_to_mode},
    antigravity_catalog::parse_models,
    contract::*,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;
use tokio::time::{Instant, timeout};

struct Peer {
    home: TempDir,
    spec: SessionSpec,
}
impl Peer {
    fn new(case: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("fake_agy");
        fs::write(&binary, include_bytes!("fixtures/fake_agy.py")).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut spec = SessionSpec::new(ProviderKind::Antigravity, binary, home.path());
        for key in [
            "HOME",
            "TMPDIR",
            "XDG_CONFIG_HOME",
            "XDG_DATA_HOME",
            "XDG_CACHE_HOME",
        ] {
            spec.env
                .insert(key.into(), home.path().to_str().unwrap().into());
        }
        spec.env.insert("FAKE_AGY_CASE".into(), case.into());
        spec.env
            .insert("PYTHONDONTWRITEBYTECODE".into(), "1".into());
        spec.shutdown_timeout = Duration::from_millis(300);
        Self { home, spec }
    }
    fn file(&self, name: &str) -> PathBuf {
        self.home.path().join(name)
    }
    async fn spawn(&self) -> SessionHandle {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match ProviderRegistry::new().spawn(self.spec.clone()).await {
                Ok(session) => return session,
                Err(ProviderError::Io(ref error))
                    if error.raw_os_error() == Some(libc::ETXTBSY) && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await
                }
                Err(error) => panic!("fake_agy launch failed: {error}"),
            }
        }
    }
    fn catalog(&self) -> AntigravityCatalog {
        self.catalog_with(ProviderLimits::default())
    }
    fn catalog_with(&self, limits: ProviderLimits) -> AntigravityCatalog {
        AntigravityCatalog::new(self.spec.clone(), limits).unwrap()
    }
    fn calls(&self, arg: &str) -> usize {
        fs::read_to_string(self.file("discovery-calls"))
            .unwrap_or_default()
            .lines()
            .filter(|s| *s == arg)
            .count()
    }
}
async fn next(session: &mut SessionHandle) -> ProviderEvent {
    timeout(Duration::from_secs(5), session.events.recv())
        .await
        .expect("event deadline")
        .expect("event stream closed")
}
async fn ready(session: &mut SessionHandle) -> ResumeHandle {
    assert_eq!(next(session).await, ProviderEvent::Ready);
    let ProviderEvent::PersistenceUpdated(handle) = next(session).await else {
        panic!("missing conversation handle")
    };
    handle
}
async fn close(session: &mut SessionHandle) {
    let report = timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.pending_count, 0, "{report:?}");
    assert!(report.error.is_none(), "{report:?}");
}
async fn turn(session: &mut SessionHandle, id: &str) {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: "offline prompt".into(),
        })
        .await
        .unwrap();
    // The daemon waits for admission before consuming public events.
    timeout(Duration::from_secs(3), session.wait_turn_started(id))
        .await
        .expect("missing native agy admission")
        .unwrap();
    let (mut text, mut tools, mut results) = (String::new(), 0, 0);
    loop {
        match next(session).await {
            ProviderEvent::PersistenceUpdated(_) => {}
            ProviderEvent::TextDelta {
                turn_id,
                text: delta,
                ..
            } => {
                assert_eq!(turn_id, id);
                text.push_str(&delta);
            }
            ProviderEvent::ToolCall {
                turn_id,
                name,
                input,
                ..
            } => {
                assert_eq!(turn_id, id);
                assert_eq!(name, "run_command");
                assert_eq!(input, json!({"CommandLine":"echo offline"}));
                tools += 1;
            }
            ProviderEvent::ToolResult {
                turn_id,
                result,
                is_error,
                ..
            } => {
                assert_eq!(turn_id, id);
                assert!(!is_error);
                assert_eq!(result, "ok");
                results += 1;
            }
            ProviderEvent::TurnFinished { turn_id, outcome } => {
                assert_eq!(turn_id, id);
                assert_eq!(outcome, TurnOutcome::Completed);
                break;
            }
            event => panic!("unexpected native turn event: {event:?}"),
        }
    }
    assert_eq!(text, "Hello 🌏\u{2028}\n done");
    assert_eq!((tools, results), (1, 1));
}
async fn wait_file(path: &Path) {
    timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("mock marker missing");
}
async fn assert_dead(pid: i32) {
    timeout(Duration::from_secs(5), async {
        while unsafe { libc::kill(pid, 0) } == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("session process survived cleanup");
}
fn active_codec(limit: usize) -> AntigravityCodec {
    let peer = Peer::new("normal");
    let mut spec = peer.spec.clone();
    spec.max_frame_bytes = limit;
    let mut codec = AntigravityCodec::new();
    codec.start(&spec).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "turn".into(),
            text: "offline".into(),
        })
        .unwrap();
    codec
}
fn result(status: &str, response: &str, count: u64) -> Value {
    json!({"event":"result","result":{"conversation_id":"agy-native","status":status,"response":response,"num_turns":count}})
}
fn step(index: u64, state: &str, text: &str) -> Value {
    json!({"event":"step_update","step_update":{"step_index":index,"state":state,"step_type":"agent_response","text_delta":text}})
}

#[test]
fn kind_aliases_registry_and_permission_roundtrips() {
    for name in ["agy", "antigravity"] {
        assert_eq!(
            ProviderKind::try_from(name).unwrap(),
            ProviderKind::Antigravity
        );
    }
    assert_eq!(
        serde_json::to_string(&ProviderKind::Antigravity).unwrap(),
        "\"antigravity\""
    );
    assert_eq!(
        serde_json::from_str::<ProviderKind>("\"antigravity\"").unwrap(),
        ProviderKind::Antigravity
    );
    for kind in [
        ProviderKind::Antigravity,
        ProviderKind::Claude,
        ProviderKind::Codex,
    ] {
        assert!(ProviderRegistry::new().contains(kind));
    }
    assert!(ProviderKind::try_from("unknown").is_err());
    for mode in [
        PermissionMode::Default,
        PermissionMode::AcceptEdits,
        PermissionMode::Plan,
        PermissionMode::Bypass,
    ] {
        let (native, bypass) = permission_to_mode(mode);
        assert_eq!(permission_from_mode(native, bypass).unwrap(), mode);
    }
    assert!(permission_from_mode("unknown", true).is_err());
}
#[test]
fn managed_flags_efforts_add_dirs_resume_and_override_rejection() {
    let peer = Peer::new("normal");
    for effort in ["low", "medium", "high", "xhigh", "max"] {
        let mut spec = peer.spec.clone();
        spec.effort = Some(effort.into());
        spec.model = Some("mock-model".into());
        spec.add_dirs = vec![peer.file("with spaces"), peer.file("中文")];
        spec.resume = Some(ResumeHandle {
            provider: ProviderKind::Antigravity,
            native_id: "old-id".into(),
            cwd: spec.cwd.clone(),
        });
        AntigravityCodec::new().configure(&mut spec).unwrap();
        assert_eq!(spec.args[0], "--print=");
        for pair in [
            ["--model", "mock-model"],
            ["--effort", effort],
            ["--conversation", "old-id"],
            ["--input-format", "stream-json"],
            ["--output-format", "stream-json"],
        ] {
            assert!(spec.args.windows(2).any(|a| a == pair));
        }
        assert_eq!(spec.args.iter().filter(|s| *s == "--add-dir").count(), 2);
    }
    for flag in [
        "--",
        "--mode=auto",
        "--resume",
        "--conversation",
        "-r",
        "-rsecret",
        "-c",
        "-p=prompt",
        "--settings={}",
        "--print",
        "--print=unexpected",
        "--input-format=text",
        "--output-format",
        "--effort",
        "--add-dir",
        "--dangerously-skip-permissions",
    ] {
        let mut spec = peer.spec.clone();
        spec.args = vec![flag.into()];
        assert!(
            AntigravityCodec::new().configure(&mut spec).is_err(),
            "{flag}"
        );
    }
    for effort in ["", "none", "HIGH", "bad"] {
        let mut spec = peer.spec.clone();
        spec.effort = Some(effort.into());
        assert!(AntigravityCodec::new().configure(&mut spec).is_err());
    }
    let mut spec = peer.spec.clone();
    spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Claude,
        native_id: "other".into(),
        cwd: spec.cwd.clone(),
    });
    assert!(AntigravityCodec::new().start(&spec).is_err());
    spec.resume.as_mut().unwrap().provider = ProviderKind::Antigravity;
    spec.resume.as_mut().unwrap().cwd = peer.file("other");
    assert!(AntigravityCodec::new().configure(&mut spec).is_err());
}
#[test]
fn native_capabilities_reject_claude_control_frames_and_permission_replies() {
    let caps = AntigravityCodec::CAPABILITIES;
    assert!(!caps.permission_requests && !caps.cooperative_cancel && !caps.thinking_text);
    let mut codec = active_codec(4096);
    assert!(
        codec
            .on_frame(json!({"type":"assistant","message":{"content":"wrong protocol"}}))
            .is_err()
    );
    let error = codec
        .on_command(Command::ReplyPermission {
            request_id: "none".into(),
            decision: PermissionDecision::Deny { message: None },
        })
        .unwrap_err();
    assert!(error.to_string().contains("use ACP"));
    // Unsupported replies must never write a fake control_response to agy.
    assert_eq!(codec.pending_count(), 1);
    let actions = codec.on_command(Command::Interrupt).unwrap();
    assert!(actions.contains(&Action::Close));
    assert!(actions.iter().all(|a| !matches!(a, Action::WriteJson(_))));
    assert_eq!(codec.pending_count(), 0);
}
#[test]
fn official_two_turn_golden_matches_native_text_boundaries_and_resume_handle() {
    let peer = Peer::new("normal");
    let mut codec = AntigravityCodec::new();
    codec.start(&peer.spec).unwrap();
    let lines: Vec<_> = include_str!("fixtures/agy_headless_golden.jsonl")
        .lines()
        .collect();
    let actions = codec.on_line(lines[0].as_bytes()).unwrap();
    assert!(
        matches!(&actions[0], Action::Emit(ProviderEvent::PersistenceUpdated(h)) if h.native_id == "9ec58bfd-4d67-4f5e-83a5-9d907e9c6b1f")
    );
    for (id, range) in [("first", 1..5), ("second", 5..8)] {
        let input = codec
            .on_command(Command::Send {
                turn_id: id.into(),
                text: "prompt".into(),
            })
            .unwrap();
        assert_eq!(
            input,
            [Action::WriteJson(
                json!({"event":"user","message":{"content":"prompt"}})
            )]
        );
        let mut text = String::new();
        let mut starts = 0;
        let mut ends = 0;
        for line in &lines[range] {
            for action in codec.on_line(line.as_bytes()).unwrap() {
                match action {
                    Action::TurnStarted { turn_id } => {
                        assert_eq!(turn_id, id);
                        starts += 1;
                    }
                    Action::Emit(ProviderEvent::TextDelta {
                        turn_id,
                        text: delta,
                        ..
                    }) => {
                        assert_eq!(turn_id, id);
                        text.push_str(&delta);
                    }
                    Action::Emit(ProviderEvent::TurnFinished { turn_id, outcome }) => {
                        assert_eq!(turn_id, id);
                        assert_eq!(outcome, TurnOutcome::Completed);
                        ends += 1;
                    }
                    _ => panic!("unexpected golden action"),
                }
            }
        }
        assert_eq!(text, "apple\n");
        assert_eq!((starts, ends), (1, 1));
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_multi_turn_modes_efforts_tools_and_resume() {
    for shape in ["stream", "done_only"] {
        for mode in [
            PermissionMode::Default,
            PermissionMode::AcceptEdits,
            PermissionMode::Plan,
            PermissionMode::Bypass,
        ] {
            let mut peer = Peer::new("fragmented");
            peer.spec.permission_mode = mode;
            peer.spec.env.insert("FAKE_AGY_SHAPE".into(), shape.into());
            peer.spec.effort = Some("max".into());
            peer.spec.model = Some("mock-model".into());
            peer.spec.env.insert("FAKE_AGY_EFFORT".into(), "max".into());
            peer.spec
                .env
                .insert("FAKE_AGY_MODEL".into(), "mock-model".into());
            peer.spec.add_dirs = vec![peer.file("dir with spaces")];
            let mut session = peer.spawn().await;
            let handle = ready(&mut session).await;
            assert_eq!(handle.provider, ProviderKind::Antigravity);
            assert_eq!(handle.native_id, "agy-native");
            assert_eq!(handle.cwd, peer.spec.cwd);
            for id in ["first", "second"] {
                turn(&mut session, id).await;
            }
            close(&mut session).await;
            peer.spec.resume = Some(handle);
            let mut session = peer.spawn().await;
            assert_eq!(next(&mut session).await, ProviderEvent::Ready);
            turn(&mut session, "resumed").await;
            close(&mut session).await;
            let argv: Vec<String> =
                serde_json::from_slice(&fs::read(peer.file("argv.json")).unwrap()).unwrap();
            assert!(
                argv.windows(2)
                    .any(|p| p == ["--conversation", "agy-native"])
            );
            assert!(
                argv.windows(2)
                    .any(|p| p == ["--mode", permission_to_mode(mode).0])
            );
            assert_eq!(
                argv.contains(&"--dangerously-skip-permissions".into()),
                mode == PermissionMode::Bypass
            );
        }
    }
}
#[tokio::test]
async fn first_prompt_can_precede_init_and_stderr_is_drained() {
    let peer = Peer::new("lazy_init");
    let mut session = peer.spawn().await;
    assert_eq!(next(&mut session).await, ProviderEvent::Ready);
    turn(&mut session, "before-init").await;
    close(&mut session).await;
    let peer = Peer::new("stderr");
    let mut session = peer.spawn().await;
    ready(&mut session).await;
    turn(&mut session, "stderr").await;
    let report = session.close().await.unwrap();
    assert_eq!(report.stderr_bytes, 200000);
    assert!(report.error.is_none());
}
#[tokio::test]
async fn policy_denials_and_tool_errors_are_not_permission_requests() {
    for case in ["denied", "tool_error"] {
        let peer = Peer::new(case);
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "policy".into(),
                text: "offline".into(),
            })
            .await
            .unwrap();
        let (mut calls, mut results, mut denials) = (0, 0, 0);
        loop {
            match next(&mut session).await {
                ProviderEvent::ToolCall { .. } => calls += 1,
                ProviderEvent::ToolResult {
                    result, is_error, ..
                } => {
                    assert_eq!(is_error, case == "tool_error");
                    if case == "denied" {
                        assert_eq!(result, Value::Null);
                    } else {
                        assert_eq!(result["type"], "TOOL_ERROR");
                    }
                    results += 1;
                }
                ProviderEvent::PermissionDenied { action, .. } => {
                    assert_eq!(action, "command");
                    denials += 1;
                }
                ProviderEvent::TextDelta { .. } => {}
                ProviderEvent::TurnFinished { outcome, .. } => {
                    assert_eq!(outcome, TurnOutcome::Completed);
                    break;
                }
                event => panic!("unexpected policy event: {event:?}"),
            }
        }
        assert_eq!(
            (calls, results, denials),
            (1, 1, usize::from(case == "denied"))
        );
        close(&mut session).await;
    }
}
#[test]
fn tool_step_can_finish_as_subagent_and_done_only_errors_have_both_events() {
    let mut c = active_codec(4096);
    let started = json!({"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"tool","tool_info":{"name":"invoke_subagent","parameters":{}}}});
    assert!(matches!(
        &c.on_frame(started).unwrap()[0],
        Action::Emit(ProviderEvent::ToolCall { .. })
    ));
    let done = json!({"event":"step_update","step_update":{"step_index":1,"state":"DONE","step_type":"subagent","subagent_info":{"subagents":[]}}});
    assert!(matches!(
        &c.on_frame(done.clone()).unwrap()[0],
        Action::Emit(ProviderEvent::ToolResult { .. })
    ));
    assert!(c.on_frame(done).unwrap().is_empty());
    let error = json!({"event":"step_update","step_update":{"step_index":2,"state":"ERROR","step_type":"tool","tool_info":{"name":"run_command","parameters":{},"error":{"message":"denied"}}}});
    let actions = c.on_frame(error).unwrap();
    assert_eq!(actions.len(), 2);
    assert!(matches!(
        &actions[1],
        Action::Emit(ProviderEvent::ToolResult { is_error: true, .. })
    ));
}
#[test]
fn admission_needs_a_step_or_new_successful_result() {
    let mut codec = active_codec(4096);
    let started = Action::TurnStarted {
        turn_id: "turn".into(),
    };
    let init = json!({"event":"init","conversation_id":"agy-native"});
    assert!(!codec.on_frame(init).unwrap().contains(&started));
    assert!(
        codec
            .on_frame(step(1, "ACTIVE", ""))
            .unwrap()
            .contains(&started)
    );
    assert!(
        !codec
            .on_frame(step(1, "DONE", "hi"))
            .unwrap()
            .contains(&started)
    );
    assert!(
        !codec
            .on_frame(result("SUCCESS", "hi", 1))
            .unwrap()
            .contains(&started)
    );
    let mut rejected = active_codec(4096);
    assert!(
        !rejected
            .on_frame(result("ERROR", "", 0))
            .unwrap()
            .contains(&started)
    );
}
#[test]
fn cumulative_results_dedup_without_replaying_resumed_history() {
    let mut c = active_codec(4096);
    c.on_frame(result("SUCCESS", "one", 41)).unwrap();
    c.on_command(Command::Send {
        turn_id: "second".into(),
        text: "offline".into(),
    })
    .unwrap();
    assert!(c.on_frame(result("SUCCESS", "one", 41)).unwrap().is_empty());
    assert_eq!(c.pending_count(), 1);
    let actions = c.on_frame(result("SUCCESS", "two", 42)).unwrap();
    assert!(actions.contains(&Action::TurnStarted {
        turn_id: "second".into()
    }));
    assert!(actions.iter().any(
        |a| matches!(a, Action::Emit(ProviderEvent::TextDelta { text, .. }) if text == "two")
    ));
    assert_eq!(c.pending_count(), 0);
}
#[test]
fn final_response_compares_last_message_after_tools_and_only_adds_missing_suffix() {
    let mut c = active_codec(4096);
    c.on_frame(step(1, "DONE", "Checking.\n")).unwrap();
    c.on_frame(step(3, "ACTIVE", "answer")).unwrap();
    let actions = c.on_frame(result("SUCCESS", "answer!", 1)).unwrap();
    assert_eq!(
        actions
            .iter()
            .filter_map(|a| match a {
                Action::Emit(ProviderEvent::TextDelta { text, .. }) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>(),
        ["!"]
    );
    let mut c = active_codec(4096);
    c.on_frame(step(1, "ACTIVE", "streamed")).unwrap();
    assert!(c.on_frame(result("SUCCESS", "conflict", 1)).is_err());
}
#[test]
fn all_native_result_statuses_preserve_failure_and_interruption() {
    for status in [
        "SUCCESS",
        "ERROR",
        "CANCELED",
        "INTERRUPTED",
        "INVALID",
        "WAITING",
        "RUNNING",
    ] {
        let mut c = active_codec(4096);
        let mut frame = result(status, "", 1);
        frame["result"]["error"] = json!({"message":"structured failure"});
        let actions = c.on_frame(frame).unwrap();
        let expected = match status {
            "SUCCESS" => TurnOutcome::Completed,
            "CANCELED" | "INTERRUPTED" => TurnOutcome::Interrupted,
            _ => TurnOutcome::Failed {
                message: "{\"message\":\"structured failure\"}".into(),
            },
        };
        assert!(actions.contains(&Action::Emit(ProviderEvent::TurnFinished {
            turn_id: "turn".into(),
            outcome: expected
        })));
        assert_eq!(c.pending_count(), 0);
    }
    assert!(
        active_codec(4096)
            .on_frame(result("unknown", "", 1))
            .is_err()
    );
}
#[test]
fn known_bad_frames_fail_unknown_extensions_are_ignored_and_state_is_bounded() {
    for frame in [
        json!({"event":"step_update","step_update":[]}),
        step(1, "bad", "text"),
        json!({"event":"step_update","step_update":{"step_index":-1,"state":"DONE","step_type":"agent_response"}}),
        json!({"event":"result","result":{"status":"SUCCESS","response":5,"num_turns":1}}),
    ] {
        assert!(active_codec(4096).on_frame(frame).is_err());
    }
    let mut c = active_codec(256);
    assert!(
        c.on_frame(json!({"event":"future","unrecognized":true}))
            .unwrap()
            .is_empty()
    );
    for _ in 0..4 {
        c.on_frame(step(1, "ACTIVE", &"x".repeat(64))).unwrap();
    }
    assert!(c.on_frame(step(1, "ACTIVE", "overflow")).is_err());
    c.on_exit(Some(1)).unwrap();
    assert_eq!(c.pending_count(), 0);
    let mut c = active_codec(4096);
    for index in 0..1024 {
        c.on_frame(step(index, "DONE", "")).unwrap();
    }
    assert!(c.on_frame(step(1024, "DONE", "")).is_err());
}
#[test]
fn thinking_tokens_do_not_become_text_optional_extension_is_explicit() {
    let mut c = active_codec(4096);
    let actions = c.on_frame(json!({"event":"step_update","step_update":{"step_index":1,"state":"ACTIVE","step_type":"agent_response","thinking_delta":"optional text","usage":{"thinking_tokens":100}}})).unwrap();
    assert!(
        matches!(&actions[0], Action::Emit(ProviderEvent::ThinkingDelta { text, .. }) if text == "optional text")
    );
    let actions = c.on_frame(json!({"event":"step_update","step_update":{"step_index":1,"state":"DONE","step_type":"agent_response","usage":{"thinking_tokens":100}}})).unwrap();
    assert!(actions.is_empty());
}
async fn failed(peer: &Peer, active: bool) {
    let mut session = peer.spawn().await;
    assert_eq!(next(&mut session).await, ProviderEvent::Ready);
    if active {
        session
            .send(Command::Send {
                turn_id: "failed".into(),
                text: "offline".into(),
            })
            .await
            .unwrap();
    }
    let (mut failure, mut ends) = (0, 0);
    while let Some(event) = timeout(Duration::from_secs(5), session.events.recv())
        .await
        .unwrap()
    {
        match event {
            ProviderEvent::SessionFailed { .. } => failure += 1,
            ProviderEvent::TurnFinished { outcome, .. } => {
                assert!(matches!(outcome, TurnOutcome::Failed { .. }));
                ends += 1;
            }
            ProviderEvent::PersistenceUpdated(_) => {}
            event => panic!("unexpected failure event {event:?}"),
        }
    }
    assert_eq!((failure, ends), (1, usize::from(active)));
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0);
    assert!(report.error.is_some());
}
#[tokio::test]
async fn malformed_frames_abnormal_exit_resume_mismatch_and_pre_init_errors() {
    for case in ["crash", "zero_exit", "malformed", "partial", "oversize"] {
        let mut peer = Peer::new(case);
        peer.spec.max_frame_bytes = 1024;
        failed(&peer, true).await;
    }
    failed(&Peer::new("idle_exit"), false).await;
    failed(&Peer::new("early_error"), false).await;
    let mut peer = Peer::new("mismatch");
    peer.spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Antigravity,
        native_id: "agy-native".into(),
        cwd: peer.spec.cwd.clone(),
    });
    failed(&peer, false).await;
}
#[tokio::test]
async fn interrupt_closes_group_and_resume_starts_a_new_process_without_control_rpc() {
    for case in ["interrupt", "ignore_interrupt", "flood"] {
        let mut peer = Peer::new(case);
        peer.spec.queue_capacity = 2;
        let mut session = peer.spawn().await;
        let handle = ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "cancel".into(),
                text: "offline".into(),
            })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::TextDelta { .. }
        ));
        if case == "flood" {
            wait_file(&peer.file("flooding")).await;
        }
        session.interrupt().unwrap();
        session.interrupt().unwrap();
        let mut ends = 0;
        while let Some(event) = timeout(Duration::from_secs(5), session.events.recv())
            .await
            .unwrap()
        {
            match event {
                ProviderEvent::TurnFinished {
                    outcome: TurnOutcome::Interrupted,
                    ..
                } => ends += 1,
                ProviderEvent::TextDelta { .. } => {}
                event => panic!("unexpected interrupt {event:?}"),
            }
        }
        assert_eq!(ends, 1);
        close(&mut session).await;
        let inputs = fs::read_to_string(peer.file("inputs.jsonl")).unwrap();
        assert!(!inputs.contains("control_"));
        peer.spec
            .env
            .insert("FAKE_AGY_CASE".into(), "normal".into());
        peer.spec.resume = Some(handle);
        let mut resumed = peer.spawn().await;
        assert_eq!(next(&mut resumed).await, ProviderEvent::Ready);
        turn(&mut resumed, "resumed").await;
        close(&mut resumed).await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sessions_and_drop_reap_only_their_own_descendants() {
    let mut tasks = vec![];
    for ordinal in 0..12 {
        tasks.push(tokio::spawn(async move {
            let peer = Peer::new(if ordinal == 0 { "descendant" } else { "normal" });
            let mut session = peer.spawn().await;
            ready(&mut session).await;
            turn(&mut session, "first").await;
            if ordinal == 0 {
                wait_file(&peer.file("descendant")).await;
                let pid = fs::read_to_string(peer.file("pid"))
                    .unwrap()
                    .parse()
                    .unwrap();
                let descendant = fs::read_to_string(peer.file("descendant"))
                    .unwrap()
                    .parse()
                    .unwrap();
                drop(session);
                assert_dead(pid).await;
                assert_dead(descendant).await;
            } else {
                turn(&mut session, "second").await;
                close(&mut session).await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}
#[tokio::test]
async fn blocked_stdin_and_full_output_queue_cannot_block_close() {
    for case in ["slow_stdin", "flood"] {
        let mut peer = Peer::new(case);
        peer.spec.queue_capacity = 2;
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        session
            .send(Command::Send {
                turn_id: "one".into(),
                text: "x".repeat(1024 * 1024),
            })
            .await
            .unwrap();
        wait_file(&peer.file(if case == "slow_stdin" {
            "not-reading"
        } else {
            "flooding"
        }))
        .await;
        let started = Instant::now();
        close(&mut session).await;
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
#[test]
fn model_parser_accepts_json_and_tables_but_not_corrupt_prose() {
    let native = parse_models(include_bytes!("fixtures/agy_models_golden.txt")).unwrap();
    assert_eq!(native.len(), 4);
    assert_eq!(native[0].id, "gemini-4-neon-xhigh");
    assert_eq!(native[0].metadata["name"], "Gemini 4 Neon (XHigh)");
    assert!(parse_models(b"-injected\tBad Model").is_err());
    let too_many =
        serde_json::to_vec(&(0..4097).map(|n| format!("model-{n}")).collect::<Vec<_>>()).unwrap();
    assert!(parse_models(&too_many).is_err());
    for input in [
        r#"["gemini-test","claude-test"]"#,
        r#"{"models":[{"id":"gemini-test","name":"Gemini","privateToken":"discard"},{"id":"claude-test"}]}"#,
        "Available models:\nID NAME\n---\ngemini-test Gemini Test\nclaude-test Claude Test",
        "gemini-test\nclaude-test",
    ] {
        let models = parse_models(input.as_bytes()).unwrap();
        assert_eq!(models.len(), 2);
        assert_eq!(models[0].id, "gemini-test");
        assert!(
            models
                .iter()
                .all(|m| m.provider == "antigravity" && !m.metadata.contains_key("privateToken"))
        );
    }
    assert!(parse_models(b"[]").unwrap().is_empty());
    for input in [
        "",
        " ",
        "{broken",
        "{}",
        r#"[{}]"#,
        r#"["duplicate","duplicate"]"#,
        r#"["bad id"]"#,
        "Please login first",
        "Available models:",
    ] {
        assert!(parse_models(input.as_bytes()).is_err(), "{input}");
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn discovery_singleflight_shares_success_and_negative_caches() {
    for case in ["normal", "probe_table", "probe_failure"] {
        let peer = Peer::new(case);
        let catalog = peer.catalog();
        let mut tasks = vec![];
        for _ in 0..64 {
            let catalog = catalog.clone();
            tasks.push(tokio::spawn(async move {
                let (models, available) = tokio::join!(catalog.models(), catalog.available());
                if case == "probe_failure" {
                    assert!(models.is_err());
                    assert!(available.is_err());
                } else {
                    assert_eq!(models.unwrap().len(), 2);
                    assert!(available.unwrap());
                }
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(peer.calls("models"), 1);
        assert_eq!(peer.calls("--help"), 1);
        for _ in 0..10 {
            let _ = catalog.models().await;
            let _ = catalog.available().await;
        }
        assert_eq!(peer.calls("models"), 1);
        assert_eq!(peer.calls("--help"), 1);
    }
}
#[tokio::test]
async fn cancelled_first_discovery_reader_does_not_cancel_the_shared_probe() {
    let peer = Peer::new("probe_gate");
    let catalog = peer.catalog();
    let first = {
        let catalog = catalog.clone();
        tokio::spawn(async move { catalog.models().await })
    };
    wait_file(&peer.file("discovery-calls")).await;
    first.abort();
    fs::write(peer.file("release-probe"), "release").unwrap();
    assert_eq!(catalog.models().await.unwrap().len(), 2);
    assert_eq!(peer.calls("models"), 1);
}
#[tokio::test]
async fn discovery_error_and_success_ttl_expire_and_instances_do_not_share_home() {
    let peer = Peer::new("probe_failure");
    let catalog = peer.catalog_with(ProviderLimits {
        catalog_ttl: Duration::from_millis(100),
        catalog_error_ttl: Duration::from_millis(100),
        ..ProviderLimits::default()
    });
    assert!(catalog.models().await.is_err());
    assert!(catalog.models().await.is_err());
    assert_eq!(peer.calls("models"), 1);
    tokio::time::sleep(Duration::from_millis(120)).await;
    fs::write(
        &peer.spec.binary,
        "#!/usr/bin/python3\nprint('[\"recovered\"]')\n",
    )
    .unwrap();
    let first = catalog.models().await.unwrap();
    assert_eq!(first[0].id, "recovered");
    assert!(std::sync::Arc::ptr_eq(
        &first,
        &catalog.models().await.unwrap()
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(!std::sync::Arc::ptr_eq(
        &first,
        &catalog.models().await.unwrap()
    ));
    let other = Peer::new("normal");
    assert_eq!(other.catalog().models().await.unwrap()[0].id, "gemini-test");
    assert_eq!(other.calls("models"), 1);
}
#[tokio::test]
async fn discovery_timeouts_output_limits_bad_json_and_missing_binary_fail_closed() {
    for case in [
        "probe_timeout",
        "probe_descendant",
        "probe_oversize",
        "probe_bad_json",
    ] {
        let peer = Peer::new(case);
        let catalog = peer.catalog_with(ProviderLimits {
            request_timeout: Duration::from_secs(2),
            max_frame_bytes: 1024,
            ..ProviderLimits::default()
        });
        let started = Instant::now();
        assert!(catalog.models().await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(catalog.models().await.is_err());
        assert_eq!(peer.calls("models"), 1);
        if case == "probe_descendant" {
            assert_dead(
                fs::read_to_string(peer.file("descendant"))
                    .unwrap()
                    .parse()
                    .unwrap(),
            )
            .await;
        }
    }
    let mut peer = Peer::new("normal");
    peer.spec.binary = peer.file("missing");
    assert!(peer.catalog().available().await.is_err());
    assert!(peer.catalog().models().await.is_err());
}
