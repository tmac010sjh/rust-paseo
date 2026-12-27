use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use paseo_providers::{
    AgentProvider, PiMode, PiProvider, ProviderError, ProviderEvent, ProviderLimits,
    ProviderSession, SessionConfig, TurnStatus,
};
use serde_json::Value;
use tempfile::TempDir;
use tokio::{
    task::JoinSet,
    time::{sleep, timeout},
};

struct Harness {
    _temp: TempDir,
    root: PathBuf,
    executable: PathBuf,
    config: SessionConfig,
    limits: ProviderLimits,
}

impl Harness {
    fn new(case: &str) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_path_buf();
        let home = root.join("isolated-home");
        let cwd = root.join("working directory");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&cwd).unwrap();
        let executable = root.join("fake pi");
        fs::write(&executable, include_bytes!("fixtures/fake_pi.py")).unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
        let mut config = SessionConfig::new(cwd, home, "你好 \"fixture\"");
        config.model = Some("requested/will-be-overridden".into());
        config.thinking = Some("low".into());
        for (key, value) in [
            ("FAKE_PI_CASE", case.to_string()),
            (
                "FAKE_FIXTURE",
                format!("{}/tests/fixtures/stream.jsonl", env!("CARGO_MANIFEST_DIR")),
            ),
            (
                "FAKE_SPAWN_LOG",
                root.join("spawns.jsonl").to_string_lossy().into_owned(),
            ),
            (
                "FAKE_LAUNCH_LOG",
                root.join("launches.jsonl").to_string_lossy().into_owned(),
            ),
            (
                "FAKE_ABORT_LOG",
                root.join("aborts.jsonl").to_string_lossy().into_owned(),
            ),
            (
                "FAKE_PROMPT_LOG",
                root.join("prompts.jsonl").to_string_lossy().into_owned(),
            ),
            (
                "FAKE_CHILD_PID",
                root.join("child.pid").to_string_lossy().into_owned(),
            ),
            ("FAKE_INJECT", "injected".into()),
            ("PI_OFFLINE", "0".into()),
        ] {
            config.env.insert(key.into(), value);
        }
        Self {
            _temp: temp,
            root,
            executable,
            config,
            limits: ProviderLimits {
                shutdown_grace: Duration::from_millis(100),
                request_timeout: Duration::from_secs(3),
                ..ProviderLimits::default()
            },
        }
    }

    fn provider(&self) -> PiProvider {
        PiProvider::new(
            self.executable.clone(),
            self.config.clone(),
            self.limits.clone(),
        )
        .unwrap()
    }

    fn records(&self, name: &str) -> Vec<Value> {
        fs::read_to_string(self.root.join(name))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

async fn collect(session: &mut ProviderSession) -> Vec<ProviderEvent> {
    timeout(Duration::from_secs(8), async {
        let mut events = vec![];
        while let Some(event) = session.recv().await {
            events.push(event);
        }
        events
    })
    .await
    .expect("stream must finish without hanging")
}

fn terminal(events: &[ProviderEvent], status: TurnStatus) {
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProviderEvent::TurnEnd { .. }))
            .count(),
        1
    );
    assert_eq!(events.last(), Some(&ProviderEvent::TurnEnd { status }));
}

async fn wait_for_file(path: &Path) {
    timeout(Duration::from_secs(5), async {
        while fs::metadata(path).map_or(true, |meta| meta.len() == 0) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn process_running(pid: u32) -> bool {
    // A reparented zombie has stopped running but may await PID 1's reap on this host.
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .ok()
        .is_some_and(|stat| {
            let state = stat.rsplit_once(") ").unwrap().1.chars().next().unwrap();
            state != 'Z' && state != 'X'
        })
}

async fn assert_stopped(pid: u32) {
    timeout(Duration::from_secs(3), async {
        while process_running(pid) {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("test process {pid} is still running"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn truncated_openai_responses_call_becomes_failed_not_silent_or_replayed() {
    let h = Harness::new("responses_truncated");
    let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
    let events = collect(&mut session).await;
    terminal(&events, TurnStatus::Failed);

    assert!(
        matches!(events[0],ProviderEvent::IncompleteToolCall { recovery }
        if recovery.phase == paseo_providers::PiToolPhase::ToolCallCompletion
        && recovery.stop_reason == paseo_providers::PiStopReason::Error
        && recovery.stream_end == paseo_providers::PiStreamEnd::Eof)
    );
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains("call_responses")
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProviderEvent::ToolResult { .. }))
            .count(),
        0,
        "the upstream rejected call never reached execution and must not get an orphan result"
    );
    assert_eq!(session.wait().await.unwrap().status, TurnStatus::Failed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_stream_tools_inspect_and_launch_environment() {
    let h = Harness::new("split");
    let provider: Arc<dyn AgentProvider> = Arc::new(h.provider());
    assert_eq!(provider.id(), "pi");
    let mut session = provider.start_session(h.config.clone()).await.unwrap();
    let events = collect(&mut session).await;
    terminal(&events, TurnStatus::Completed);
    assert_eq!(events.len(), 10);
    let message_ids: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            ProviderEvent::MessageStart { message_id } => Some(message_id.as_deref()),
            _ => None,
        })
        .collect();
    assert_eq!(message_ids, vec![Some("reply-1"), Some("reply-2")]);
    assert!(matches!(events[0], ProviderEvent::MessageStart { .. }));
    assert!(matches!(events[7], ProviderEvent::MessageStart { .. }));
    assert_eq!(
        events[1],
        ProviderEvent::Thinking {
            content_index: 0,
            text: "Check first.".into()
        }
    );
    assert!(events.contains(&ProviderEvent::Text {
        content_index: 1,
        text: h.config.prompt.clone()
    }));
    assert!(
        matches!(&events[4], ProviderEvent::ToolCall { call_id, name, .. } if call_id == "call-1" && name == "bash")
    );
    assert!(
        matches!(&events[5], ProviderEvent::ToolUpdate { call_id, result } if call_id == "call-1" && result["content"][0]["text"] == "fi")
    );
    assert!(
        matches!(&events[6], ProviderEvent::ToolResult { result, is_error: false, .. } if result["content"][0]["text"] == "fixture")
    );
    let info = session.runtime_info();
    assert_eq!(info.provider, "pi");
    assert_eq!(info.model.as_deref(), Some("xc/gpt-6.1-sol"));
    assert_eq!(info.thinking_option_id.as_deref(), Some("max"));
    assert_eq!(info.session_id.as_deref(), Some("fake-session"));
    let launch = &h.records("launches.jsonl")[0];
    assert_eq!(
        launch["args"],
        serde_json::json!([
            "--mode",
            "rpc",
            "--model",
            "requested/will-be-overridden",
            "--thinking",
            "low",
            "--no-session"
        ])
    );
    assert_eq!(launch["cwd"], h.config.cwd.to_str().unwrap());
    assert_eq!(launch["env"]["PI_OFFLINE"], "1");
    assert_eq!(launch["env"]["HOME"], h.config.home.to_str().unwrap());
    assert_eq!(
        launch["env"]["PI_CODING_AGENT_DIR"],
        h.config.home.join(".pi/agent").to_str().unwrap()
    );
    assert_eq!(launch["env"]["FAKE_INJECT"], "injected");
    assert_eq!(
        h.records("prompts.jsonl"),
        vec![Value::String(h.config.prompt.clone())]
    );
    assert_eq!(session.wait().await.unwrap().status, TurnStatus::Completed);
    assert_stopped(session.pid()).await;
}

#[tokio::test]
async fn json_mode_provider_flag_session_path_and_literal_prompt() {
    let mut h = Harness::new("stream");
    h.config.mode = PiMode::Json;
    h.config.upstream_provider = Some("xc".into());
    h.config.model = Some("gpt-6.1-sol".into());
    h.config.thinking = Some("max".into());
    h.config.session_file = Some(h.root.join("session with spaces.jsonl"));
    h.config.prompt = format!(
        "--literal $(touch {}) `echo unsafe`",
        h.root.join("shell-injection").display()
    );
    let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
    let events = collect(&mut session).await;
    terminal(&events, TurnStatus::Completed);
    assert!(!h.root.join("shell-injection").exists());
    let args = &h.records("launches.jsonl")[0]["args"];
    assert_eq!(args[2], "--provider");
    assert_eq!(args[3], "xc");
    assert_eq!(args[8], "--session");
    assert_eq!(
        args[9],
        h.config.session_file.as_ref().unwrap().to_str().unwrap()
    );
    assert_eq!(args[10], "--print");
    assert_eq!(args[11], "--");
    assert_eq!(args[12], h.config.prompt);
    assert_eq!(
        session.runtime_info().model,
        None,
        "JSON mode must not invent runtime inspect state"
    );
}

#[tokio::test]
async fn abnormal_exit_drains_stderr_and_reports_real_exit_code() {
    let h = Harness::new("crash");
    let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
    let events = collect(&mut session).await;
    terminal(&events, TurnStatus::Failed);
    assert!(
        matches!(&events[0], ProviderEvent::Error { message } if message.contains("23") && !message.contains("fake-sensitive-value"))
    );
    assert_eq!(session.wait().await.unwrap().exit_code, Some(23));
}

#[tokio::test]
async fn invalid_and_oversized_frames_fail_without_echoing_the_payload() {
    for (case, message) in [
        ("malformed", "invalid Pi JSONL frame"),
        ("oversized", "Pi frame exceeded the configured limit"),
        ("truncated_tool_call", "invalid Pi JSONL frame"),
    ] {
        let mut h = Harness::new(case);
        h.limits.max_frame_bytes = 2048;
        let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
        let events = collect(&mut session).await;
        terminal(&events, TurnStatus::Failed);
        assert_eq!(
            events[0],
            ProviderEvent::Error {
                message: message.into()
            }
        );
        assert!(
            !events
                .iter()
                .any(|event| matches!(event, ProviderEvent::ToolCall { .. })),
            "an incomplete tool call escaped the failed JSONL frame: {events:?}"
        );
        assert_stopped(session.pid()).await;
    }
}

#[tokio::test]
async fn silent_pi_turn_times_out_and_reaps_the_rpc_process() {
    let mut h = Harness::new("hang");
    h.limits.turn_idle_timeout = Duration::from_millis(150);
    let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
    let pid = session.pid();
    let events = collect(&mut session).await;
    terminal(&events, TurnStatus::Failed);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ProviderEvent::Error { message } if message.contains("timed out"))),
        "silent Pi turn ended without a timeout: {events:?}"
    );
    assert_stopped(pid).await;
}

#[tokio::test]
async fn rpc_handshake_failure_and_timeout_are_bounded() {
    for (case, expected) in [
        ("bad_handshake", "state unavailable"),
        ("hang_handshake", "timed out"),
    ] {
        let mut h = Harness::new(case);
        if case == "hang_handshake" {
            h.limits.request_timeout = Duration::from_millis(500);
        }
        let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
        let events = collect(&mut session).await;
        terminal(&events, TurnStatus::Failed);
        assert!(
            matches!(&events[0], ProviderEvent::Error { message } if message.contains(expected)),
            "{case}: {events:?}"
        );
        assert_stopped(session.pid()).await;
    }
}

#[tokio::test]
async fn cancel_sends_rpc_abort_and_escalates_when_ignored() {
    for case in ["hang", "abort_hang"] {
        let h = Harness::new(case);
        let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
        assert!(matches!(
            timeout(Duration::from_secs(3), session.recv())
                .await
                .unwrap(),
            Some(ProviderEvent::Text { .. })
        ));
        session.cancel();
        session.cancel();
        terminal(&collect(&mut session).await, TurnStatus::Canceled);
        assert_eq!(h.records("aborts.jsonl").len(), 1);
        assert_stopped(session.pid()).await;
    }
}

#[tokio::test]
async fn full_event_queue_does_not_block_cancel_or_lose_the_terminal() {
    let mut h = Harness::new("flood");
    h.limits.event_capacity = 1;
    let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
    wait_for_file(&h.root.join("prompts.jsonl")).await;
    // Cancel without consuming the flooded queue; wait itself must finish.
    let exit = timeout(Duration::from_secs(3), session.close())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(exit.status, TurnStatus::Canceled);
    terminal(&collect(&mut session).await, TurnStatus::Canceled);
    assert_stopped(session.pid()).await;
}

#[tokio::test]
async fn dropped_handle_and_orphaned_descendants_are_reclaimed() {
    for case in ["child", "orphan"] {
        let h = Harness::new(case);
        let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
        wait_for_file(&h.root.join("child.pid")).await;
        let child: u32 = fs::read_to_string(h.root.join("child.pid"))
            .unwrap()
            .parse()
            .unwrap();
        let parent = session.pid();
        if case == "orphan" {
            terminal(&collect(&mut session).await, TurnStatus::Failed);
        }
        drop(session);
        assert_stopped(parent).await;
        assert_stopped(child).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_sessions_keep_their_output_separate() {
    let h = Harness::new("stream");
    let provider = Arc::new(h.provider());
    let mut tasks = JoinSet::new();
    for i in 0..24 {
        let provider = Arc::clone(&provider);
        let mut config = h.config.clone();
        config.home = h.config.home.join(format!("session-{i}"));
        fs::create_dir_all(&config.home).unwrap();
        config.prompt = format!("session-{i}");
        tasks.spawn(async move {
            let expected = config.prompt.clone();
            let mut session = provider.start_session(config).await.unwrap();
            let events = collect(&mut session).await;
            terminal(&events, TurnStatus::Completed);
            let texts: Vec<_> = events
                .iter()
                .filter_map(|e| {
                    if let ProviderEvent::Text { text, .. } = e {
                        Some(text.as_str())
                    } else {
                        None
                    }
                })
                .collect();
            assert_eq!(texts, vec!["Hello ", expected.as_str(), "Done."]);
            assert_stopped(session.pid()).await;
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    assert_eq!(h.records("spawns.jsonl").len(), 24);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn catalog_success_failure_and_timeout_are_singleflight_and_cached() {
    for case in ["stream", "catalog_error", "catalog_timeout"] {
        // Include Python startup under the concurrent-session load in the normal
        // 3s budget. A 500ms deadline can kill a spawned interpreter before it
        // records its PID, which makes a valid singleflight look like zero spawns.
        let h = Harness::new(case);
        let provider = Arc::new(h.provider());
        let mut tasks = JoinSet::new();
        for _ in 0..48 {
            let provider = Arc::clone(&provider);
            tasks.spawn(async move { provider.catalog().await });
        }
        let mut previous = None;
        while let Some(result) = tasks.join_next().await {
            let result = result.unwrap();
            if case == "stream" {
                let catalog = result.unwrap();
                assert_eq!(catalog.models[0].qualified_id(), "xc/gpt-6.1-sol");
                assert_eq!(catalog.runtime.thinking_option_id.as_deref(), Some("max"));
                if let Some(previous) = previous {
                    assert!(Arc::ptr_eq(&previous, &catalog));
                }
                previous = Some(catalog);
            } else if case == "catalog_error" {
                assert_eq!(
                    result.unwrap_err(),
                    ProviderError::Rpc("offline catalog unavailable".into())
                );
            } else {
                assert_eq!(result.unwrap_err(), ProviderError::Timeout);
            }
        }
        assert_eq!(
            h.records("spawns.jsonl").len(),
            1,
            "{case}: one subprocess for 48 readers"
        );
        let _ = provider.catalog().await;
        assert_eq!(
            h.records("spawns.jsonl").len(),
            1,
            "{case}: TTL includes failures"
        );
    }
}

#[tokio::test]
async fn timed_out_wait_keeps_ownership_and_json_cancel_needs_no_rpc() {
    for mode in [PiMode::Rpc, PiMode::Json] {
        let mut h = Harness::new("flood");
        h.config.mode = mode;
        h.limits.event_capacity = 1;
        let mut session = h.provider().start_session(h.config.clone()).await.unwrap();
        assert!(session.recv().await.is_some());
        assert!(
            timeout(Duration::from_millis(20), session.wait())
                .await
                .is_err()
        );
        assert_eq!(
            timeout(Duration::from_secs(3), session.close())
                .await
                .unwrap()
                .unwrap()
                .status,
            TurnStatus::Canceled
        );
        terminal(&collect(&mut session).await, TurnStatus::Canceled);
        if mode == PiMode::Json {
            assert!(h.records("aborts.jsonl").is_empty());
        }
        assert_stopped(session.pid()).await;
    }
}

#[tokio::test]
async fn canceling_the_first_catalog_reader_does_not_abandon_the_refresh() {
    let h = Harness::new("stream");
    let provider = Arc::new(h.provider());
    let first = {
        let provider = Arc::clone(&provider);
        tokio::spawn(async move { provider.catalog().await })
    };
    wait_for_file(&h.root.join("spawns.jsonl")).await;
    first.abort();
    let catalog = timeout(Duration::from_secs(4), provider.catalog())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(catalog.models.len(), 1);
    assert_eq!(h.records("spawns.jsonl").len(), 1);
}

#[path = "pi_integration/wire.rs"]
mod wire;
