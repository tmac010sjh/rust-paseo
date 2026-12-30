use paseo_providers::{
    AgentProvider, PiProvider, PiTurn, ProviderEvent, ProviderLimits, SessionConfig, TurnStatus,
};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Duration};
use tokio::time::{sleep, timeout};

struct Harness {
    _temp: tempfile::TempDir,
    config: SessionConfig,
    provider: PiProvider,
    root: PathBuf,
}
impl Harness {
    fn new(case: &str, capacity: usize) -> Self {
        Self::with_request_timeout(case, capacity, Duration::from_secs(2))
    }

    fn with_request_timeout(case: &str, capacity: usize, request_timeout: Duration) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let home = root.join("home");
        fs::create_dir(&home).unwrap();
        let executable = root.join("fake pi");
        fs::write(&executable, include_bytes!("fixtures/fake_pi.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let mut config = SessionConfig::new(root.clone(), home, "");
        config.model = Some("xc/gpt-6.1-sol".into());
        config.thinking = Some("max".into());
        config.session_file = Some(root.join("persistent.jsonl"));
        config.env.insert("FAKE_PI_CASE".into(), case.into());
        for (env, file) in [
            ("FAKE_PROMPT_LOG", "prompts.jsonl"),
            ("FAKE_ABORT_LOG", "aborts.jsonl"),
            ("FAKE_SPAWN_LOG", "spawns.jsonl"),
        ] {
            config
                .env
                .insert(env.into(), root.join(file).to_string_lossy().into_owned());
        }
        config.env.insert(
            "FAKE_FIXTURE".into(),
            format!("{}/tests/fixtures/stream.jsonl", env!("CARGO_MANIFEST_DIR")),
        );
        let limits = ProviderLimits {
            event_capacity: capacity,
            request_timeout,
            shutdown_grace: Duration::from_millis(80),
            ..ProviderLimits::default()
        };
        let provider = PiProvider::new(executable, config.clone(), limits).unwrap();
        Self {
            _temp: temp,
            config,
            provider,
            root,
        }
    }
    fn records(&self, file: &str) -> Vec<Value> {
        fs::read_to_string(self.root.join(file))
            .unwrap_or_default()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_persistent_pi_handshake_timeouts_reap_and_recover() {
    // Match the daemon's production setup: reap adopted descendants from each
    // provider process group so a disappearing /proc entry proves no zombie.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0,
        "enable test-process subreaping",
    );
    use paseo_providers::{ProviderError, startup::StartupCategory};
    for round in 0..4 {
        let mut starts = tokio::task::JoinSet::new();
        // A concurrent fork can briefly inherit another fixture's writable
        // descriptor and make exec fail with ETXTBSY. Finish every script
        // before starting any processes, keeping all handshakes concurrent.
        let fixtures: Vec<_> = (0..4)
            .map(|_| {
                let mut h = Harness::with_request_timeout(
                    "stubborn_handshake",
                    8,
                    Duration::from_millis(800),
                );
                h.config.env.insert(
                    "FAKE_CHILD_PID".into(),
                    h.root.join("child.pid").to_string_lossy().into_owned(),
                );
                h
            })
            .collect();
        for h in fixtures {
            starts.spawn(async move {
                let result = timeout(
                    Duration::from_secs(5),
                    h.provider.open_session(h.config.clone()),
                )
                .await
                .expect("Pi handshake and cleanup must remain bounded");
                let error = match result {
                    Err(ProviderError::Startup(failure)) => failure,
                    Err(error) => panic!("expected structured startup failure: {error}"),
                    Ok(mut session) => {
                        let _ = session.close().await;
                        panic!("silent Pi handshake unexpectedly succeeded");
                    }
                };
                assert_eq!(error.category, StartupCategory::Timeout);
                assert_eq!(error.exit_code, Some(137));
                let parent = h.records("spawns.jsonl")[0]["pid"].as_u64().unwrap() as u32;
                let child: u32 = fs::read_to_string(h.root.join("child.pid"))
                    .expect("stubborn descendant started")
                    .parse()
                    .unwrap();
                // Disappearance, not merely a zombie state, proves both were reaped
                // before the startup failure was returned to the caller.
                for pid in [parent, child] {
                    assert!(
                        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
                        "Pi process {pid} was not reaped before the error response"
                    );
                }
            });
        }
        while let Some(result) = starts.join_next().await {
            result.expect("concurrent persistent Pi timeout");
        }
        let h = Harness::new("stream", 8);
        let mut session = timeout(
            Duration::from_secs(5),
            h.provider.open_session(h.config.clone()),
        )
        .await
        .expect("healthy Pi handshake remains responsive")
        .unwrap();
        assert_eq!(
            session.runtime_info().session_id.as_deref(),
            Some("fake-session")
        );
        session.close().await.unwrap();
        let status = fs::read_to_string("/proc/self/status").unwrap();
        eprintln!(
            "persistent Pi timeout stress round={round} rss={:?}",
            status.lines().find(|line| line.starts_with("VmRSS:"))
        );
    }
}

async fn collect(turn: &mut PiTurn) -> Vec<ProviderEvent> {
    collect_with_timeout(turn, Duration::from_secs(5)).await
}

async fn collect_with_timeout(turn: &mut PiTurn, budget: Duration) -> Vec<ProviderEvent> {
    timeout(budget, async {
        let mut out = vec![];
        while let Some(event) = turn.recv().await {
            out.push(event);
        }
        out
    })
    .await
    .unwrap()
}
fn terminal(events: &[ProviderEvent], status: TurnStatus) {
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, ProviderEvent::TurnEnd { .. }))
            .count(),
        1
    );
    assert_eq!(events.last(), Some(&ProviderEvent::TurnEnd { status }));
}
fn running(pid: u32) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .is_some_and(|s| {
            !matches!(
                s.rsplit_once(") ").unwrap().1.chars().next().unwrap(),
                'Z' | 'X'
            )
        })
}
async fn stopped(pid: u32) {
    timeout(Duration::from_secs(4), async {
        while running(pid) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiple_turns_and_resume_reuse_process_and_actual_inspect() {
    let h = Harness::new("multi", 8);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let info = serde_json::to_value(session.inspect().await.unwrap()).unwrap();
    assert_eq!(
        info,
        json!({"provider":"pi", "model":"xc/gpt-6.1-sol", "thinkingOptionId":"max", "sessionId":"fake-session", "modeId":null})
    );
    let mut ids = vec![];
    for prompt in ["first", "second", "third"] {
        let mut turn = session.send(prompt).await.unwrap();
        ids.push(turn.id().to_owned());
        let events = collect(&mut turn).await;
        terminal(&events, TurnStatus::Completed);
        assert!(
            events
                .iter()
                .any(|e| matches!(e, ProviderEvent::Text { text, .. } if text == prompt))
        );
    }
    ids.sort();
    ids.dedup();
    assert_eq!(ids.len(), 3);
    assert_eq!(h.records("spawns.jsonl").len(), 1);
    let handle = session.describe_persistence().unwrap();
    let persisted = serde_json::to_string(&handle).unwrap();
    assert!(!persisted.contains("FAKE_") && !persisted.contains("HOME"));
    let mut resume = SessionConfig::from_resume(&handle, h.config.home.clone()).unwrap();
    resume.env = h.config.env.clone();
    session.close().await.unwrap();
    stopped(session.pid()).await;
    let mut resumed = h.provider.open_session(resume).await.unwrap();
    let events = collect(&mut resumed.send("history").await.unwrap()).await;
    terminal(&events, TurnStatus::Completed);
    let text = events
        .iter()
        .filter_map(|e| {
            if let ProviderEvent::Text { text, .. } = e {
                Some(text.as_str())
            } else {
                None
            }
        })
        .collect::<String>();
    assert!(text.contains("first") && text.contains("third"));
    resumed.close().await.unwrap();
    assert_eq!(h.records("spawns.jsonl").len(), 2);
}

fn rewind_peer(h: &Harness) {
    let peer = include_str!("fixtures/fake_pi.py").replace(
        "    elif kind == \"prompt\":",
        r#"    elif kind == "prompt" and command["message"].startswith("/paseo_rewind "):
        import base64
        payload = command["message"].split()[1]
        payload = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        target = payload["targetId"]
        def confirm(request, ok):
            send({"type": "extension_ui_request", "method": "notify", "message":
                "paseo_rewind_result " + json.dumps({"requestId": request, "ok": ok,
                    "cut": {"kind": "at_target"}, "notApplied": target != "unknown",
                    "error": "fake-sensitive-value"})})
        confirm("unrelated", True)
        if target == "result-without-ack":
            confirm(payload["requestId"], True)
            continue
        if target == "ack-failure":
            response(command, error="fake-sensitive-value")
            continue
        if target == "u2":
            # Real Pi sends the notification before the prompt ACK.
            confirm(payload["requestId"], True)
            response(command, {"agentInvoked": False})
            continue
        response(command, {"agentInvoked": False})
        if target == "timeout":
            continue
        if target == "delayed":
            record(os.environ.get("FAKE_REWIND_LOG"), {"accepted": True})
            time.sleep(0.1)
        if target == "malformed":
            send({"type": "extension_ui_request", "method": "notify",
                "message": "paseo_rewind_result {"})
            continue
        confirm(payload["requestId"], target in ("ack-first", "delayed"))
    elif kind == "prompt":"#,
    );
    fs::write(h.root.join("fake pi"), peer).unwrap();
}

#[tokio::test]
async fn rewind_requires_correlated_confirmation_and_reclaims_unanswered_process() {
    let h = Harness::new("multi", 8);
    rewind_peer(&h);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let control = session.control();
    assert_eq!(
        control.rewind_conversation("u2").await.unwrap(),
        json!({"kind":"at_target"})
    );
    assert_eq!(
        control.rewind_conversation("ack-first").await.unwrap(),
        json!({"kind":"at_target"})
    );
    for target in ["missing", "", " u2 "] {
        assert!(
            control
                .rewind_conversation(target)
                .await
                .unwrap_err()
                .to_string()
                .contains("RewindNotAppliedError")
        );
    }
    let mut turn = session.send("hang").await.unwrap();
    assert!(turn.recv().await.is_some());
    assert!(
        control
            .rewind_conversation("u2")
            .await
            .unwrap_err()
            .to_string()
            .contains("busy")
    );
    session.interrupt().await.unwrap();
    terminal(&collect(&mut turn).await, TurnStatus::Canceled);
    assert_eq!(
        control.rewind_conversation("timeout").await,
        Err(paseo_providers::ProviderError::Timeout)
    );
    stopped(session.pid()).await;
    assert!(session.send("after timeout").await.is_err());
    session.close().await.unwrap();
}

#[tokio::test]
async fn rewind_unconfirmed_outcomes_reclaim_process_and_hide_diagnostics() {
    use paseo_providers::ProviderError;

    for target in ["result-without-ack", "ack-failure", "malformed", "unknown"] {
        // The request budget also covers starting the interpreter and handshaking.
        let h = Harness::new("multi", 8);
        rewind_peer(&h);
        let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
        let error = session
            .control()
            .rewind_conversation(target)
            .await
            .unwrap_err();
        assert!(
            matches!(
                (target, &error),
                ("result-without-ack", ProviderError::Timeout)
                    | ("ack-failure" | "unknown", ProviderError::Protocol(_))
                    | ("malformed", ProviderError::InvalidFrame)
            ),
            "unexpected rewind failure for {target}"
        );
        assert!(!error.to_string().contains("fake-sensitive-value"));
        stopped(session.pid()).await;
        assert!(session.inspect().await.is_err());
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn abandoned_rewind_finishes_before_the_next_control_without_resubmission() {
    let mut h = Harness::new("multi", 8);
    rewind_peer(&h);
    h.config.env.insert(
        "FAKE_REWIND_LOG".into(),
        h.root.join("rewind.jsonl").to_string_lossy().into_owned(),
    );
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let control = session.control();
    let pending = tokio::spawn(async move { control.rewind_conversation("delayed").await });
    timeout(Duration::from_secs(2), async {
        while h.records("rewind.jsonl").is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    session.inspect().await.unwrap();
    assert_eq!(h.records("rewind.jsonl"), vec![json!({"accepted":true})]);
    session.close().await.unwrap();
}

#[tokio::test]
async fn close_interrupts_rewind_and_cleans_private_extension() {
    let mut h = Harness::new("multi", 8);
    rewind_peer(&h);
    h.config.env.insert(
        "FAKE_LAUNCH_LOG".into(),
        h.root.join("launch.jsonl").to_string_lossy().into_owned(),
    );
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let record = h.records("launch.jsonl").pop().unwrap();
    let args = record["args"].as_array().unwrap();
    let index = args.iter().position(|a| a == "--extension").unwrap();
    let extension = PathBuf::from(args[index + 1].as_str().unwrap());
    assert_eq!(
        fs::metadata(&extension).unwrap().permissions().mode() & 0o777,
        0o600
    );
    let control = session.control();
    let pending = tokio::spawn(async move { control.rewind_conversation("timeout").await });
    sleep(Duration::from_millis(30)).await;
    session.control().close();
    assert!(pending.await.unwrap().is_err());
    session.close().await.unwrap();
    stopped(session.pid()).await;
    assert!(!extension.exists());
}

#[tokio::test]
async fn active_turn_steer_rejections_and_interrupt_then_send() {
    let h = Harness::new("multi", 8);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    assert!(session.steer("idle").await.is_err());
    let mut turn = session.send("hang").await.unwrap();
    assert!(turn.recv().await.is_some());
    assert!(session.send("overlap").await.is_err());
    assert!(session.steer("reject").await.is_err());
    // RPC inspect during streaming must not discard text or terminate the turn.
    session.inspect().await.unwrap();
    session.steer("correction").await.unwrap();
    let events = collect(&mut turn).await;
    terminal(&events, TurnStatus::Completed);
    assert!(
        events
            .iter()
            .any(|e| matches!(e, ProviderEvent::Text { text, .. } if text == "correction"))
    );
    let mut turn = session.send("hang").await.unwrap();
    assert!(turn.recv().await.is_some());
    session.interrupt().await.unwrap();
    terminal(&collect(&mut turn).await, TurnStatus::Canceled);
    terminal(
        &collect(&mut session.send("after cancel").await.unwrap()).await,
        TurnStatus::Completed,
    );
    assert!(running(session.pid()));
    assert_eq!(h.records("aborts.jsonl").len(), 1);
    session.close().await.unwrap();
}

#[tokio::test]
async fn rejected_prompt_and_handled_no_turn_allow_next_turn() {
    let h = Harness::new("multi", 4);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let events = collect(&mut session.send("reject").await.unwrap()).await;
    terminal(&events, TurnStatus::Failed);
    assert!(events.iter().any(|e| matches!(e, ProviderEvent::Error { message } if message.contains("fixture prompt rejected"))));
    terminal(
        &collect(&mut session.send("no-turn").await.unwrap()).await,
        TurnStatus::Completed,
    );
    terminal(
        &collect(&mut session.send("valid").await.unwrap()).await,
        TurnStatus::Completed,
    );
    session.close().await.unwrap();
}

#[tokio::test]
async fn protocol_stream_contains_turn_id_and_official_tool_updates() {
    let h = Harness::new("stream", 8);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let mut turn = session.send("schema").await.unwrap();
    let id = turn.id().to_owned();
    let mut values = vec![];
    while let Some(event) = turn.recv_protocol_event().await.unwrap() {
        let value = serde_json::to_value(event).unwrap();
        assert_eq!(value["turnId"], id);
        values.push(value);
    }
    assert_eq!(values.last().unwrap()["type"], "turn_completed");
    let tools: Vec<_> = values
        .iter()
        .filter(|v| v["item"]["type"] == "tool_call")
        .collect();
    assert_eq!(tools.len(), 3);
    assert_eq!(tools[1]["item"]["detail"]["output"], "fi");
    assert_eq!(tools[2]["item"]["status"], "completed");
    assert!(tools.iter().all(|t| t["item"]["callId"] == "call-1"));
    session.close().await.unwrap();
}

#[tokio::test]
async fn eof_with_a_full_queue_preserves_the_failed_tool_and_diagnostic() {
    let h = Harness::new("missing_write_result", 1);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let mut turn = session.send("write once").await.unwrap();
    turn.wait_started().await.unwrap();
    // Do not drain until the peer and actor have exited. No cleanup wait can
    // depend on a free channel slot.
    stopped(session.pid()).await;
    let events = collect(&mut turn).await;
    assert!(matches!(events.as_slice(), [
        ProviderEvent::ToolCall{..},
        ProviderEvent::ToolResult{is_error:true,..},
        ProviderEvent::IncompleteToolCall{recovery},
        ProviderEvent::TurnEnd{status:TurnStatus::Failed}
    ] if recovery.phase == paseo_providers::PiToolPhase::ExecutionResult
       && recovery.stream_end == paseo_providers::PiStreamEnd::Eof));
    session.close().await.unwrap();
}

#[tokio::test]
async fn saturated_queue_close_drop_and_abandoned_turn_always_reclaim() {
    for action in ["close", "drop owner", "drop turn"] {
        let h = Harness::new("flood", 1);
        let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
        let pid = session.pid();
        let mut turn = session.send("fill").await.unwrap();
        assert!(turn.recv().await.is_some());
        sleep(Duration::from_millis(20)).await;
        match action {
            "close" => {
                timeout(Duration::from_secs(2), session.close())
                    .await
                    .unwrap()
                    .unwrap();
                terminal(&collect(&mut turn).await, TurnStatus::Canceled);
            }
            "drop owner" => {
                drop(session);
                terminal(&collect(&mut turn).await, TurnStatus::Canceled);
            }
            _ => {
                drop(turn);
            }
        }
        stopped(pid).await;
    }
}

#[tokio::test]
async fn unanswered_control_and_unsettled_abort_are_bounded() {
    for case in ["multi", "multi_abort_hang"] {
        let h = Harness::new(case, 4);
        let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
        let mut turn = session.send("hang").await.unwrap();
        assert!(turn.recv().await.is_some());
        if case == "multi" {
            assert!(session.steer("timeout").await.is_err());
        } else {
            session.interrupt().await.unwrap();
        }
        terminal(&collect(&mut turn).await, TurnStatus::Failed);
        stopped(session.pid()).await;
        assert!(session.send("after failure").await.is_err());
        session.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_persistent_sessions_never_share_turn_state() {
    const SESSIONS: usize = 24;
    const WAIT_BUDGET: Duration = Duration::from_secs(30);
    // This budget includes interpreter startup. Exercise the production default
    // under concurrent load; keep 2s budgets in the deliberately unresponsive tests.
    let request_budget = ProviderLimits::default().request_timeout;
    let h = Harness::with_request_timeout("multi", 4, request_budget);
    let ready = std::sync::Arc::new(tokio::sync::Barrier::new(SESSIONS));
    let mut jobs = tokio::task::JoinSet::new();
    for i in 0..SESSIONS {
        let mut config = h.config.clone();
        config.session_file = Some(h.root.join(format!("session-{i}.jsonl")));
        let provider = h.provider.clone();
        let ready = ready.clone();
        jobs.spawn(async move {
            let started = std::time::Instant::now();
            let mut session = provider.open_session(config).await.unwrap_or_else(|error| {
                panic!(
                    "session {i} startup failed after {:?}: {error}",
                    started.elapsed()
                )
            });
            let startup = started.elapsed();
            // No participant can close before all 24 processes have completed the
            // handshake. This preserves actual concurrency despite a larger deadline.
            timeout(WAIT_BUDGET, ready.wait())
                .await
                .unwrap_or_else(|_| panic!("session {i} readiness barrier timed out"));
            let info = serde_json::to_value(session.inspect().await.unwrap()).unwrap();
            assert_eq!(info["provider"], "pi", "session {i} provider");
            assert_eq!(info["model"], "xc/gpt-6.1-sol", "session {i} model");
            assert_eq!(info["thinkingOptionId"], "max", "session {i} thinking");
            for round in 0..3 {
                let prompt = format!("session {i} round {round}");
                let mut turn = session.send(&prompt).await.unwrap();
                let events = collect_with_timeout(&mut turn, WAIT_BUDGET).await;
                terminal(&events, TurnStatus::Completed);
                let text = events
                    .iter()
                    .filter_map(|e| {
                        if let ProviderEvent::Text { text, .. } = e {
                            Some(text.as_str())
                        } else {
                            None
                        }
                    })
                    .collect::<String>();
                assert_eq!(text, prompt);
            }
            let pid = session.pid();
            session.close().await.unwrap();
            stopped(pid).await;
            (pid, startup)
        });
    }
    let mut pids = std::collections::BTreeSet::new();
    let mut max_startup = Duration::ZERO;
    while let Some(result) = jobs.join_next().await {
        let (pid, startup) = result.unwrap();
        assert!(pids.insert(pid), "each session must have its own process");
        max_startup = max_startup.max(startup);
    }
    assert_eq!(pids.len(), SESSIONS);
    let records = h.records("spawns.jsonl");
    assert_eq!(records.len(), SESSIONS);
    let recorded: std::collections::BTreeSet<_> = records
        .into_iter()
        .map(|record| record["pid"].as_u64().unwrap() as u32)
        .collect();
    assert_eq!(recorded, pids);
    eprintln!(
        "persistent concurrency: sessions={SESSIONS}, rounds=3, request_budget_ms={}, max_startup_ms={}",
        request_budget.as_millis(),
        max_startup.as_millis()
    );
}

#[tokio::test]
async fn persistent_rpc_matches_independent_original_live_session_oracle() {
    let h = Harness::new("stream", 8);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let expected: Value =
        serde_json::from_str(include_str!("fixtures/live_snapshot.json")).unwrap();
    assert_eq!(
        serde_json::to_value(session.inspect().await.unwrap()).unwrap(),
        expected["inspect"]
    );
    for turn in expected["turns"].as_array().unwrap() {
        let mut stream = session
            .send(turn["prompt"].as_str().unwrap())
            .await
            .unwrap();
        let mut actual: Vec<Value> = vec![];
        while let Some(event) = stream.recv_protocol_event().await.unwrap() {
            let mut value = serde_json::to_value(event).unwrap();
            value.as_object_mut().unwrap().remove("turnId");
            if value["type"] == "turn_started" {
                continue;
            }
            if let Some(previous) = actual.last_mut()
                && (value["item"]["type"] == "assistant_message"
                    || value["item"]["type"] == "reasoning")
                && previous["item"]["type"] == value["item"]["type"]
                && (value["item"]["type"] != "assistant_message"
                    || previous["item"]["messageId"] == value["item"]["messageId"])
            {
                previous["item"]["text"] = json!(format!(
                    "{}{}",
                    previous["item"]["text"].as_str().unwrap(),
                    value["item"]["text"].as_str().unwrap()
                ));
            } else {
                actual.push(value);
            }
        }
        // Protocol schemas use f64 for Zod numbers; compare parsed formal events.
        let actual: Vec<paseo_protocol::AgentStreamEvent> =
            serde_json::from_value(json!(actual)).unwrap();
        let expected: Vec<paseo_protocol::AgentStreamEvent> =
            serde_json::from_value(turn["events"].clone()).unwrap();
        assert_eq!(actual, expected);
    }
    assert_eq!(h.records("spawns.jsonl").len(), 1);
    session.close().await.unwrap();
}

#[tokio::test]
async fn legacy_clear_queue_rejection_still_aborts_and_resumes() {
    let h = Harness::new("multi_legacy_queue", 4);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let mut turn = session.send("hang").await.unwrap();
    assert!(turn.recv().await.is_some());
    session.interrupt().await.unwrap();
    terminal(&collect(&mut turn).await, TurnStatus::Canceled);
    terminal(
        &collect(&mut session.send("after legacy abort").await.unwrap()).await,
        TurnStatus::Completed,
    );
    session.close().await.unwrap();
}

fn identity_peer(h: &Harness) {
    let peer = include_str!("fixtures/fake_pi.py").replace(
        "    elif kind == \"prompt\":",
        r#"    elif kind == "prompt" and case.startswith("identity"):
        record(os.environ.get("FAKE_PROMPT_LOG"), command["message"])
        def capture(identity):
            send({"type":"extension_ui_request", "method":"notify", "message":
                "paseo_submitted_user_entry " + json.dumps({"id": identity})})
        if case == "identity_before_ack": capture("native-exact")
        response(command, {"agentInvoked": True})
        if case == "identity_after_ack": capture("native-exact")
        if case == "identity_malformed":
            send({"type":"extension_ui_request", "method":"notify", "message":"paseo_submitted_user_entry {private"})
            continue
        for n in range(4):
            send({"type":"message_update", "assistantMessageEvent":{"type":"text_delta", "delta":"offline"}})
        if case == "identity_at_end": capture("native-exact")
        if case != "identity_absent": capture("native-steer")
        send({"type":"agent_end", "willRetry":False, "messages":[]})
        send({"type":"agent_settled"})
    elif kind == "prompt":"#,
    );
    fs::write(h.root.join("fake pi"), peer).unwrap();
}

#[tokio::test]
async fn exact_prompt_identity_survives_ack_order_stream_pressure_and_later_steers() {
    for case in [
        "identity_before_ack",
        "identity_after_ack",
        "identity_at_end",
        "identity_absent",
    ] {
        let h = Harness::new(case, 1);
        identity_peer(&h);
        let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
        let mut turn = session.send("identical text").await.unwrap();
        let mut identity = turn.prompt_identity();
        turn.wait_started().await.unwrap();
        if matches!(case, "identity_before_ack" | "identity_after_ack") {
            timeout(Duration::from_secs(3), async {
                while identity.borrow().is_none() {
                    identity.changed().await.unwrap();
                }
            })
            .await
            .unwrap();
            assert_eq!(identity.borrow().as_deref(), Some("native-exact"));
        }
        terminal(&collect(&mut turn).await, TurnStatus::Completed);
        assert_eq!(
            identity.borrow().as_deref(),
            if case == "identity_absent" {
                None
            } else {
                Some("native-exact")
            }
        );
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_identity_is_static_failure_and_reclaims_process() {
    let h = Harness::new("identity_malformed", 8);
    identity_peer(&h);
    let mut session = h.provider.open_session(h.config.clone()).await.unwrap();
    let mut turn = session.send("same text").await.unwrap();
    terminal(&collect(&mut turn).await, TurnStatus::Failed);
    assert!(turn.prompt_identity().borrow().is_none());
    stopped(session.pid()).await;
    session.close().await.unwrap();
}
