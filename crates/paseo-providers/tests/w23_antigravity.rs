//! Core PRD §5.2: no real agy process or network calls are used here.
use paseo_providers::{
    AntigravityCatalog, AntigravityCodec, ProviderLimits, ProviderRegistry, SessionHandle,
    antigravity::{permission_from_mode, permission_to_mode},
    antigravity_catalog::parse_models,
    contract::*,
};
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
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
        ProviderRegistry::new()
            .spawn(self.spec.clone())
            .await
            .unwrap()
    }
    fn catalog(&self) -> AntigravityCatalog {
        self.catalog_with(ProviderLimits::default())
    }
    fn catalog_with(&self, limits: ProviderLimits) -> AntigravityCatalog {
        AntigravityCatalog::new(self.spec.clone(), limits).unwrap()
    }
    fn argv(&self) -> Vec<String> {
        serde_json::from_slice(&fs::read(self.file("argv.json")).unwrap()).unwrap()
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
async fn ready(session: &mut SessionHandle, resume: bool) -> ResumeHandle {
    assert_eq!(next(session).await, ProviderEvent::Ready);
    if resume {
        ResumeHandle {
            provider: ProviderKind::Antigravity,
            native_id: "agy-native".into(),
            cwd: PathBuf::new(),
        }
    } else {
        let ProviderEvent::PersistenceUpdated(handle) = next(session).await else {
            panic!("missing conversation handle")
        };
        handle
    }
}
async fn close(session: &mut SessionHandle) {
    let report = timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.pending_count, 0, "{report:?}");
    assert!(report.error.is_none(), "{report:?}");
}
async fn turn(session: &mut SessionHandle, id: &str, bypass: bool, deny: bool) {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: "offline prompt".into(),
        })
        .await
        .unwrap();
    let (mut text, mut thinking, mut tools, mut results, mut permissions) =
        (String::new(), String::new(), 0, 0, 0);
    loop {
        match next(session).await {
            ProviderEvent::TextDelta {
                turn_id,
                text: delta,
                ..
            } => {
                assert_eq!(turn_id, id);
                text.push_str(&delta);
            }
            ProviderEvent::ThinkingDelta { turn_id, text, .. } => {
                assert_eq!(turn_id, id);
                thinking.push_str(&text);
            }
            ProviderEvent::ToolCall {
                turn_id,
                name,
                input,
                ..
            } => {
                assert_eq!(turn_id, id);
                assert_eq!(name, "Bash");
                assert_eq!(input, json!({"command":"echo offline"}));
                tools += 1;
            }
            ProviderEvent::ToolResult {
                turn_id,
                result,
                is_error,
                ..
            } => {
                assert_eq!(turn_id, id);
                assert_eq!(is_error, deny);
                assert_eq!(result, if deny { "denied" } else { "ok" });
                results += 1;
            }
            ProviderEvent::PermissionRequest {
                request_id,
                turn_id,
                tool_name,
                input,
            } => {
                assert_eq!(turn_id.as_deref(), Some(id));
                assert_eq!(tool_name, "Bash");
                assert_eq!(input, json!({"command":"echo offline"}));
                permissions += 1;
                session
                    .send(Command::ReplyPermission {
                        request_id,
                        decision: if deny {
                            PermissionDecision::Deny {
                                message: Some("test deny".into()),
                            }
                        } else {
                            PermissionDecision::Allow {
                                updated_input: Some(json!({"command":"echo allowed"})),
                            }
                        },
                    })
                    .await
                    .unwrap();
            }
            ProviderEvent::TurnFinished { turn_id, outcome } => {
                assert_eq!(turn_id, id);
                assert_eq!(outcome, TurnOutcome::Completed);
                break;
            }
            event => panic!("unexpected turn event: {event:?}"),
        }
    }
    assert_eq!(text, "Hello 🌏\u{2028}\n done");
    assert_eq!(thinking, "reason");
    assert_eq!((tools, results, permissions), (1, 1, usize::from(!bypass)));
}

#[test]
fn kind_aliases_registry_and_permission_roundtrips() {
    assert_eq!(
        ProviderKind::try_from("agy").unwrap(),
        ProviderKind::Antigravity
    );
    assert_eq!(
        ProviderKind::try_from("antigravity").unwrap(),
        ProviderKind::Antigravity
    );
    assert_eq!(
        serde_json::to_string(&ProviderKind::Antigravity).unwrap(),
        "\"antigravity\""
    );
    assert_eq!(
        serde_json::from_str::<ProviderKind>("\"antigravity\"").unwrap(),
        ProviderKind::Antigravity
    );
    assert!(ProviderRegistry::new().contains(ProviderKind::Antigravity));
    assert!(ProviderRegistry::new().contains(ProviderKind::Claude));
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
fn launch_flags_efforts_paths_and_policy_override_rejection() {
    let peer = Peer::new("normal");
    for effort in ["low", "medium", "high", "xhigh", "max"] {
        let mut spec = peer.spec.clone();
        spec.model = Some("model with spaces".into());
        spec.effort = Some(effort.into());
        spec.add_dirs = vec![peer.file("dir with spaces"), peer.file("中文")];
        spec.resume = Some(ResumeHandle {
            provider: ProviderKind::Antigravity,
            native_id: "old-id".into(),
            cwd: spec.cwd.clone(),
        });
        AntigravityCodec::new().configure(&mut spec).unwrap();
        for pair in [
            ["--model", "model with spaces"],
            ["--effort", effort],
            ["--conversation", "old-id"],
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
        "-c",
        "-p=prompt",
        "--settings={}",
        "--print",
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
    for effort in ["", "none", "HIGH", "invalid"] {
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
    spec.resume.as_mut().unwrap().cwd = peer.file("different-cwd");
    assert!(AntigravityCodec::new().configure(&mut spec).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_turn_streaming_tools_permission_modes_and_resume() {
    for shape in ["stream", "direct"] {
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
            peer.spec
                .env
                .insert("FAKE_AGY_MODEL".into(), "mock-model".into());
            peer.spec.env.insert("FAKE_AGY_EFFORT".into(), "max".into());
            peer.spec.add_dirs = vec![peer.file("dir with spaces")];
            let mut session = peer.spawn().await;
            let handle = ready(&mut session, false).await;
            assert_eq!(handle.provider, ProviderKind::Antigravity);
            assert_eq!(handle.native_id, "agy-native");
            assert_eq!(handle.cwd, peer.spec.cwd);
            for id in ["first", "second"] {
                turn(&mut session, id, mode == PermissionMode::Bypass, false).await;
            }
            close(&mut session).await;
            peer.spec.resume = Some(handle);
            let mut session = peer.spawn().await;
            ready(&mut session, true).await;
            turn(
                &mut session,
                "resumed",
                mode == PermissionMode::Bypass,
                false,
            )
            .await;
            close(&mut session).await;
            let argv = peer.argv();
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
async fn denied_permissions_turn_end_and_stderr_drain() {
    for case in ["normal", "turn_end", "stderr"] {
        for shape in ["stream", "direct"] {
            let mut peer = Peer::new(case);
            peer.spec.env.insert("FAKE_AGY_SHAPE".into(), shape.into());
            let mut session = peer.spawn().await;
            ready(&mut session, false).await;
            turn(&mut session, "denied", false, true).await;
            let report = session.close().await.unwrap();
            assert_eq!(report.pending_count, 0);
            assert!(report.error.is_none(), "{report:?}");
            if case == "stderr" {
                assert_eq!(report.stderr_bytes, 200000);
            }
        }
    }
}

#[tokio::test]
async fn cooperative_interrupt_is_idempotent_and_session_reusable() {
    let peer = Peer::new("interrupt");
    let mut session = peer.spawn().await;
    ready(&mut session, false).await;
    for id in ["cancel-one", "cancel-two"] {
        session
            .send(Command::Send {
                turn_id: id.into(),
                text: "wait".into(),
            })
            .await
            .unwrap();
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::TextDelta { .. }
        ));
        session.interrupt().unwrap();
        session.interrupt().unwrap();
        assert_eq!(
            next(&mut session).await,
            ProviderEvent::TurnFinished {
                turn_id: id.into(),
                outcome: TurnOutcome::Interrupted
            }
        );
    }
    close(&mut session).await;
    let inputs = fs::read_to_string(peer.file("inputs.jsonl")).unwrap();
    assert_eq!(
        inputs
            .lines()
            .filter(|s| s.contains("control_request"))
            .count(),
        2
    );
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
            event => panic!("unexpected failure event: {event:?}"),
        }
    }
    assert_eq!((failure, ends), (1, usize::from(active)));
    let report = session.close().await.unwrap();
    assert_eq!(report.pending_count, 0);
    assert!(report.error.is_some());
}
#[tokio::test]
async fn abnormal_exit_bad_frames_and_resume_mismatch_finish_once() {
    for case in ["crash", "zero_exit", "malformed", "partial", "oversize"] {
        let mut peer = Peer::new(case);
        peer.spec.max_frame_bytes = 1024;
        failed(&peer, true).await;
    }
    failed(&Peer::new("idle_exit"), false).await;
    let mut peer = Peer::new("mismatch");
    peer.spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Antigravity,
        native_id: "agy-native".into(),
        cwd: peer.spec.cwd.clone(),
    });
    failed(&peer, false).await;
}

#[tokio::test]
async fn uncooperative_interrupt_and_full_event_queue_are_bounded() {
    for case in ["ignore_interrupt", "flood"] {
        let mut peer = Peer::new(case);
        peer.spec.queue_capacity = 2;
        let mut session = peer.spawn().await;
        ready(&mut session, false).await;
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
        let (mut ends, mut failures) = (0, 0);
        while let Some(event) = timeout(Duration::from_secs(5), session.events.recv())
            .await
            .unwrap()
        {
            match event {
                ProviderEvent::TurnFinished {
                    outcome: TurnOutcome::Interrupted,
                    ..
                } => ends += 1,
                ProviderEvent::SessionFailed { .. } => failures += 1,
                _ => {}
            }
        }
        let report = session.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert_eq!((ends, failures), (1, 1));
        assert!(report.error.is_some());
    }
}

async fn wait_file(path: &std::path::Path) {
    timeout(Duration::from_secs(5), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("mock did not publish marker");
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
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sessions_close_drop_and_descendant_cleanup_are_isolated() {
    let mut tasks = vec![];
    for ordinal in 0..12 {
        tasks.push(tokio::spawn(async move {
            let peer = Peer::new(if ordinal == 0 { "descendant" } else { "normal" });
            let mut session = peer.spawn().await;
            ready(&mut session, false).await;
            turn(&mut session, "first", false, false).await;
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
                turn(&mut session, "second", false, false).await;
                close(&mut session).await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }
}

#[tokio::test]
async fn blocked_stdin_close_never_waits_for_the_write_queue() {
    let peer = Peer::new("slow_stdin");
    let mut session = peer.spawn().await;
    ready(&mut session, false).await;
    session
        .send(Command::Send {
            turn_id: "one".into(),
            text: "x".repeat(1024 * 1024),
        })
        .await
        .unwrap();
    wait_file(&peer.file("not-reading")).await;
    // The peer consumed only 128 bytes of our 1 MiB frame, then stopped reading.
    let started = Instant::now();
    let report = timeout(Duration::from_secs(5), session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(report.pending_count, 0);
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn model_parser_handles_structured_and_table_output_and_rejects_corruption() {
    for input in [
        r#"["gemini-test", "claude-test"]"#,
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
async fn discovery_models_and_availability_are_singleflight_and_cache_hits_do_not_spawn() {
    for case in ["normal", "probe_table"] {
        let peer = Peer::new(case);
        let catalog = peer.catalog();
        let mut tasks = vec![];
        for _ in 0..64 {
            let catalog = catalog.clone();
            tasks.push(tokio::spawn(async move {
                let (models, available) = tokio::join!(catalog.models(), catalog.available());
                assert_eq!(models.unwrap().len(), 2);
                assert!(available.unwrap());
            }));
        }
        for task in tasks {
            task.await.unwrap();
        }
        assert_eq!(peer.calls("models"), 1);
        assert_eq!(peer.calls("--help"), 1);
        for _ in 0..10 {
            catalog.models().await.unwrap();
            catalog.available().await.unwrap();
        }
        assert_eq!(peer.calls("models"), 1);
        assert_eq!(peer.calls("--help"), 1);
    }
}

#[tokio::test]
async fn discovery_error_ttl_cancelled_first_reader_and_recovery() {
    let peer = Peer::new("probe_failure");
    let limits = ProviderLimits {
        catalog_error_ttl: Duration::from_millis(100),
        ..ProviderLimits::default()
    };
    let mut catalog = peer.catalog_with(limits);
    let first = {
        let c = catalog.clone();
        tokio::spawn(async move { c.models().await })
    };
    wait_file(&peer.file("discovery-calls")).await;
    first.abort();
    for _ in 0..10 {
        assert!(catalog.models().await.is_err());
    }
    assert_eq!(peer.calls("models"), 1);
    tokio::time::sleep(Duration::from_millis(120)).await;
    // Replace only the fake executable: the fixed cache config remains unchanged.
    fs::write(
        &peer.spec.binary,
        "#!/usr/bin/python3\nprint('[\"recovered\"]')\n",
    )
    .unwrap();
    assert_eq!(catalog.models().await.unwrap()[0].id, "recovered");
    // A different instance/home must not reuse the previous discovery.
    let other = Peer::new("normal");
    catalog = other.catalog();
    assert_eq!(catalog.models().await.unwrap()[0].id, "gemini-test");
    assert_eq!(other.calls("models"), 1);
}

#[tokio::test]
async fn discovery_timeouts_bad_output_and_descendants_are_bounded() {
    for case in [
        "probe_timeout",
        "probe_descendant",
        "probe_oversize",
        "probe_bad_json",
    ] {
        let peer = Peer::new(case);
        let limits = ProviderLimits {
            request_timeout: Duration::from_millis(250),
            max_frame_bytes: 1024,
            ..ProviderLimits::default()
        };
        let catalog = peer.catalog_with(limits);
        let started = Instant::now();
        assert!(catalog.models().await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(catalog.models().await.is_err());
        assert_eq!(peer.calls("models"), 1);
        if case == "probe_descendant" {
            let pid = fs::read_to_string(peer.file("descendant"))
                .unwrap()
                .parse()
                .unwrap();
            assert_dead(pid).await;
        }
    }
    let mut peer = Peer::new("normal");
    peer.spec.binary = peer.file("missing-binary");
    let catalog = peer.catalog();
    assert!(catalog.available().await.is_err());
    assert!(catalog.models().await.is_err());
}

fn codec() -> AntigravityCodec {
    let peer = Peer::new("normal");
    let mut codec = AntigravityCodec::new();
    codec.start(&peer.spec).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "turn".into(),
            text: "offline".into(),
        })
        .unwrap();
    codec
}
#[test]
fn stale_frames_duplicate_terminals_and_foreign_children_do_not_affect_next_turn() {
    let mut codec = codec();
    assert!(
        codec
            .on_frame(json!({"type":"text_delta","turn_id":"foreign","text":"wrong"}))
            .unwrap()
            .is_empty()
    );
    assert!(
        codec
            .on_frame(
                json!({"type":"assistant","parent_tool_use_id":"child","session_id":"foreign"})
            )
            .unwrap()
            .is_empty()
    );
    let result = json!({"type":"result","uuid":"result-one","subtype":"success","result":"answer"});
    let actions = codec.on_frame(result.clone()).unwrap();
    assert_eq!(
        actions
            .iter()
            .filter(|a| matches!(a, Action::Emit(ProviderEvent::TurnFinished { .. })))
            .count(),
        1
    );
    codec
        .on_command(Command::Send {
            turn_id: "second".into(),
            text: "offline".into(),
        })
        .unwrap();
    assert!(codec.on_frame(result).unwrap().is_empty());
    assert_eq!(codec.pending_count(), 1);
    codec.on_command(Command::Close).unwrap();
    assert_eq!(codec.pending_count(), 0);
}
#[test]
fn permission_correlation_cancellation_and_invalid_updates() {
    for control in [false, true] {
        let mut codec = codec();
        let request =
            json!({"subtype":"can_use_tool","tool_name":"Bash","input":{},"tool_use_id":"tool"});
        let mut frame = if control {
            json!({"type":"control_request","request_id":"request","request":request})
        } else {
            json!({"type":"permission_request","request_id":"request","tool_name":"Bash","input":{},"tool_use_id":"tool"})
        };
        assert_eq!(codec.on_frame(frame.clone()).unwrap().len(), 1);
        assert!(codec.on_frame(frame.clone()).unwrap().is_empty());
        assert!(
            codec
                .on_command(Command::ReplyPermission {
                    request_id: "request".into(),
                    decision: PermissionDecision::Allow {
                        updated_input: Some(json!([]))
                    }
                })
                .is_err()
        );
        assert_eq!(codec.pending_count(), 2);
        if control {
            frame["request"]["tool_name"] = json!("changed");
        } else {
            frame["tool_name"] = json!("changed");
        }
        assert!(codec.on_frame(frame).is_err());
        codec
            .on_frame(json!({"type":"control_cancel_request","request_id":"request"}))
            .unwrap();
        assert!(
            codec
                .on_command(Command::ReplyPermission {
                    request_id: "request".into(),
                    decision: PermissionDecision::Deny { message: None }
                })
                .is_err()
        );
        codec.on_exit(Some(1)).unwrap();
        assert_eq!(codec.pending_count(), 0);
    }
}
#[test]
fn state_is_bounded_for_repeated_deltas_permissions_and_tool_json() {
    let peer = Peer::new("normal");
    let mut spec = peer.spec.clone();
    spec.max_frame_bytes = 256;
    spec.queue_capacity = 1;
    let mut codec = AntigravityCodec::new();
    codec.start(&spec).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "turn".into(),
            text: "offline".into(),
        })
        .unwrap();
    for _ in 0..3 {
        codec
            .on_frame(json!({"type":"text_delta","text":"x".repeat(64)}))
            .unwrap();
    }
    assert!(
        codec
            .on_frame(json!({"type":"text_delta","text":"x".repeat(128)}))
            .is_err()
    );
    codec.on_exit(None).unwrap();
    assert_eq!(codec.pending_count(), 0);
    let mut codec = AntigravityCodec::new();
    codec.start(&spec).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "turn".into(),
            text: "offline".into(),
        })
        .unwrap();
    codec
        .on_frame(
            json!({"type":"permission_request","request_id":"one","tool_name":"Bash","input":{}}),
        )
        .unwrap();
    assert!(codec.on_frame(json!({"type":"permission_request","request_id":"two","tool_name":"Bash","input":{}})).is_err());
    codec.on_exit(None).unwrap();
    assert_eq!(codec.pending_count(), 0);
}
#[test]
fn conflicting_snapshots_malformed_tools_and_failed_results_are_explicit() {
    let mut c = codec();
    c.on_frame(json!({"type":"text_delta","text":"prefix"}))
        .unwrap();
    assert!(
        c.on_frame(json!({"type":"assistant","content":"different"}))
            .is_err()
    );
    let mut c = codec();
    assert!(
        c.on_frame(json!({"type":"tool_result","id":"unknown","result":"wrong"}))
            .is_err()
    );
    assert!(c.on_line(b"{broken").is_err());
    let actions = c.on_frame(json!({"type":"result","subtype":"error_during_execution","is_error":true,"result":"failed"})).unwrap();
    assert!(actions.iter().any(|a| matches!(a, Action::Emit(ProviderEvent::TurnFinished { outcome: TurnOutcome::Failed { message }, .. }) if message == "failed")));
    assert_eq!(c.pending_count(), 0);
}
