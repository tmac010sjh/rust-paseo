//! Offline native-session preparation boundaries required before provider switching.

#[test]
fn send_message_text_limit_matches_initial_prompt_limit() {
    assert_eq!(MAX_MESSAGE_TEXT_BYTES, 1024 * 1024);
    assert!(validate_message_text(&"x".repeat(16 * 1024 + 1)).is_ok());
    assert!(validate_message_text(&"x".repeat(MAX_MESSAGE_TEXT_BYTES)).is_ok());
    assert!(validate_message_text(&"x".repeat(MAX_MESSAGE_TEXT_BYTES + 1)).is_err());
    assert!(validate_message_text("").is_err());
}

#[tokio::test]
async fn default_provider_admission_allows_high_concurrency_and_enforces_cap() {
    let default_limit = ProviderLaunchConfig::default().max_processes;
    assert!(
        default_limit >= 32,
        "ProviderLaunchConfig::default().max_processes must stay >= 32 (got {default_limit}); upstream LLM concurrency is governed by model-pool"
    );
    assert_eq!(default_limit, 64);

    let fixture = Fixture::new("").await;
    let processes = fixture.runs.inner.processes.clone();
    let running: Vec<_> = (0..default_limit)
        .map(|_| processes.clone().try_acquire_owned().unwrap())
        .collect();
    assert!(processes.clone().try_acquire_owned().is_err());

    drop(running.into_iter().next());
    assert!(processes.try_acquire_owned().is_ok());
}
#[cfg(target_os = "linux")]
#[path = "async_lifetime_tests.rs"]
mod async_lifetime;
#[path = "stop_tests.rs"]
mod stop_tests;
#[path = "provider_switch_runs_tests.rs"]
mod switch_tests;
use super::*;
use crate::{dispatch::SessionDispatcher, manager::AgentPhase};
use tempfile::TempDir;
use tokio::time::{sleep, timeout};

struct Fixture {
    home: TempDir,
    _cwd: TempDir,
    dispatcher: Arc<SessionDispatcher>,
    runs: ProviderRuns,
    agent: String,
}

impl Fixture {
    async fn new(handshake: &str) -> Self {
        Self::new_with_idle_timeout(handshake, PROVIDER_TOOL_IDLE_TIMEOUT).await
    }

    async fn new_with_idle_timeout(handshake: &str, idle_timeout: Duration) -> Self {
        Self::with_limits(
            ProviderLaunchConfig::default().max_processes,
            handshake,
            idle_timeout,
        )
        .await
    }

    async fn with_limit(limit: usize, handshake: &str) -> Self {
        Self::with_limits(limit, handshake, PROVIDER_TOOL_IDLE_TIMEOUT).await
    }

    async fn with_limits(limit: usize, handshake: &str, idle_timeout: Duration) -> Self {
        Self::with_provider(
            "claude",
            handshake,
            ProviderLaunchConfig {
                max_processes: limit,
                worker_idle_timeout: idle_timeout,
                startup_timeout: Duration::from_secs(5),
                ..ProviderLaunchConfig::default()
            },
        )
        .await
    }

    async fn with_provider(provider: &str, handshake: &str, config: ProviderLaunchConfig) -> Self {
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        // Reuse the normal integration peer, adding faults only before the
        // target's handshake. The descendant ignores TERM to exercise reaping.
        let peer = include_str!("../tests/fixtures/provider_peer.py").replace(
            "turn = None",
            "if provider == 'codex' and os.environ.get('PREPARE_FAULT'):\n    descendant()\n    if os.environ['PREPARE_FAULT'] == 'reject':\n        emit({'invalid': 'handshake'})\n        sys.exit(2)\n    while True:\n        time.sleep(0.01)\nturn = None",
        ).replace(
            "        if kind == \"get_state\":",
            "        if kind == \"get_state\":\n            if os.environ.get('PI_PREPARE_FAULT'):\n                descendant()\n                if os.environ['PI_PREPARE_FAULT'] == 'reject':\n                    emit({'type':'response','id':message['id'],'success':False,'error':'private fault detail'})\n                    continue\n                if os.environ['PI_PREPARE_FAULT'] == 'identity':\n                    pi_reply(message, {})\n                    continue\n                while True:\n                    time.sleep(0.01)",
        ).replace(
            // Anchored to the stdin loop (not the `inject_failure` branch, which
            // shares the same `if provider == "pi":` prefix). `str::replace`
            // rewrites every match, so an unanchored pattern silently corrupts
            // the fixture into invalid Python and every peer exits with code 1.
            "    if provider == \"pi\":\n        if kind == \"get_state\":",
            "    if os.environ.get('SWITCH_TURN_FAULT') == provider and kind in ('prompt', 'user', 'turn/start'):\n        log('rejected_prompt')\n        sys.exit(2)\n    if provider == \"pi\":\n        if kind == \"get_state\":",
        );
        for provider in ["pi", "claude", "codex"] {
            let binary = home.path().join(format!("{provider}-peer"));
            tokio::fs::write(&binary, &peer).await.unwrap();
            tokio::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
                .await
                .unwrap();
        }
        let mut config = ProviderLaunchConfig {
            pi: home.path().join("pi-peer"),
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            shutdown_timeout: Duration::from_millis(100),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
            ..config
        };
        if let Some(provider) = handshake.strip_prefix("turn-") {
            config
                .env
                .insert("SWITCH_TURN_FAULT".into(), provider.into());
        } else if let Some(fault) = handshake.strip_prefix("pi-") {
            config.env.insert("PI_PREPARE_FAULT".into(), fault.into());
        } else if !handshake.is_empty() {
            config.env.insert("PREPARE_FAULT".into(), handshake.into());
        }
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        let agent = uuid::Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(
                json!({"type":"agent.create.request","requestId":"create","agentId":agent,
            "config":{"provider":provider,"cwd":cwd.path()}}),
            )
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let timeline = Arc::new(DurableTimeline::new(
            dispatcher.storage().snapshot(),
            dispatcher.manager().clone(),
        ));
        let runs = ProviderRuns::new(
            dispatcher.storage().snapshot(),
            timeline,
            Arc::new(ResourceLocks::default()),
            config,
            None,
        )
        .unwrap();
        Self {
            home,
            _cwd: cwd,
            dispatcher,
            runs,
            agent,
        }
    }

    async fn prepare(&self, provider: &str) -> Result<PreparedCodec> {
        let mut target = (*self.dispatcher.storage().agents.get(&self.agent).unwrap()).clone();
        target.provider = provider.into();
        target.extra.remove("providerResume");
        self.runs
            .prepare_codec(
                &target,
                self.home.path().join("target-home"),
                BTreeMap::new(),
            )
            .await
    }

    async fn prepare_pi(&self) -> Result<PreparedPi> {
        let mut target = (*self.dispatcher.storage().agents.get(&self.agent).unwrap()).clone();
        target.provider = "pi".into();
        // A source handle is intentionally present: fresh preparation must
        // ignore it, even when the source has an old Pi file from another segment.
        target.extra.insert(
            "providerResume".into(),
            json!({"provider":"claude","native_id":"source-session"}),
        );
        self.runs.prepare_pi(&target, true).await
    }

    async fn logs(&self, kind: &str) -> Vec<Value> {
        tokio::fs::read_to_string(self.home.path().join("peer.jsonl"))
            .await
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|row| row["kind"] == kind)
            .collect()
    }

    async fn reaped(&self) {
        timeout(Duration::from_secs(8), async {
            for kind in ["spawn", "descendant"] {
                for row in self.logs(kind).await {
                    let pid = row["pid"].as_u64().unwrap();
                    while tokio::fs::metadata(format!("/proc/{pid}")).await.is_ok() {
                        sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        })
        .await
        .unwrap();
    }

    async fn assert_source_unchanged(&self, before: &AgentRecord) {
        let after = self.dispatcher.storage().agents.get(&self.agent).unwrap();
        assert_eq!(after.as_ref(), before);
        assert!(
            self.dispatcher
                .storage()
                .timelines
                .tail(&self.agent, 10)
                .await
                .unwrap()
                .rows
                .is_empty()
        );
        assert!(self.logs("prompt").await.is_empty());
    }
}

fn assert_startup_error(
    error: &DispatchError,
    provider: &str,
    category: paseo_providers::startup::StartupCategory,
    stage: paseo_providers::startup::StartupStage,
) {
    assert_eq!(error.code, "INTERNAL_ERROR");
    let diagnostic = error.startup.as_ref().expect("startup evidence retained");
    uuid::Uuid::parse_str(&diagnostic.correlation_id).unwrap();
    assert_eq!(diagnostic.provider, provider);
    assert_eq!(diagnostic.failure.category, category);
    assert_eq!(diagnostic.failure.stage, stage);
    assert!(!diagnostic.failure.cause.is_empty());
    assert_eq!(
        error.message,
        format!(
            "Provider startup failed [{}; correlation_id={}]",
            category.as_str(),
            diagnostic.correlation_id
        )
    );
    assert!(
        !serde_json::to_string(diagnostic)
            .unwrap()
            .contains("private fault detail")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_preparation_waits_for_ready_without_prompt_receipt_or_source_mutation() {
    let fixture = Fixture::new("").await;
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    for provider in ["claude", "codex"] {
        let mut prepared = fixture.prepare(provider).await.unwrap();
        // Codex assigns its thread before Ready. Claude acknowledges controls
        // first and can assign its native session later; do not invent an ID or
        // wait forever for persistence that a real CLI may defer until turn 1.
        if provider == "codex" {
            let identity = prepared.persistence.as_ref().expect("ready Codex thread");
            assert_eq!(identity["provider"], provider);
            assert_eq!(identity["native_id"], format!("{provider}-offline-session"));
        } else {
            assert!(prepared.persistence.is_none());
            let identity = timeout(Duration::from_secs(2), prepared.handle.events.recv())
                .await
                .unwrap()
                .unwrap();
            let CodecEvent::PersistenceUpdated(identity) = identity else {
                panic!("Claude late identity lost before turn admission");
            };
            assert_eq!(identity.native_id, "claude-offline-session");
        }
        fixture.assert_source_unchanged(&before).await;
        assert_eq!(
            fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase,
            AgentPhase::Idle
        );
        prepared.handle.close().await.unwrap();
    }
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_target_preparation_reaps_descendants_and_preserves_source() {
    let fixture = Fixture::new("reject").await;
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let error = fixture.prepare("codex").await.err().unwrap();
    assert_startup_error(
        &error,
        "codex",
        error.startup.as_ref().unwrap().failure.category,
        paseo_providers::startup::StartupStage::Handshake,
    );
    // The deliberately malformed frame races the subsequent exit(2): either
    // originating failure is valid. Only the exit path guarantees code 2;
    // protocol cleanup can terminate the process before it exits naturally.
    assert!(matches!(
        error.startup.as_ref().unwrap().failure.category,
        paseo_providers::startup::StartupCategory::Exited
            | paseo_providers::startup::StartupCategory::Protocol
    ));
    if error.startup.as_ref().unwrap().failure.category
        == paseo_providers::startup::StartupCategory::Exited
    {
        assert_eq!(error.startup.unwrap().failure.exit_code, Some(2));
    }
    assert_eq!(fixture.logs("spawn").await.len(), 1);
    assert_eq!(fixture.logs("descendant").await.len(), 1);
    fixture.reaped().await;
    fixture.assert_source_unchanged(&before).await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn target_preparation_does_not_interrupt_running_source_or_rebind_its_identity() {
    let fixture = Fixture::new("").await;
    fixture
        .runs
        .send(
            &json!({"type":"send_agent_message_request", "agentId":fixture.agent,
        "messageId":"live-source", "text":"hang"}),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while fixture.logs("descendant").await.is_empty()
            || !fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .extra
                .contains_key("providerResume")
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert_eq!(before.extra["providerResume"]["provider"], "claude");
    let mut target = fixture.prepare("codex").await.unwrap();
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap(),
        before
    );
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .phase,
        AgentPhase::Running
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    assert_eq!(fixture.logs("prompt").await[0]["provider"], "claude");
    target.handle.close().await.unwrap();
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .phase,
        AgentPhase::Running
    );
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_target_preparation_still_reaps_unregistered_process_group() {
    let fixture = Arc::new(Fixture::new("hold").await);
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let owner = fixture.clone();
    let task = tokio::spawn(async move { owner.prepare("codex").await });
    timeout(Duration::from_secs(5), async {
        while fixture.logs("descendant").await.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    task.abort();
    assert!(task.await.err().unwrap().is_cancelled());
    fixture.reaped().await;
    fixture.assert_source_unchanged(&before).await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_preparation_uses_independent_private_files_and_never_sends_a_prompt() {
    let fixture = Fixture::new("").await;
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let old_file = crate::pi_sessions::default_file(fixture.home.path(), &fixture.agent);
    tokio::fs::create_dir_all(old_file.parent().unwrap())
        .await
        .unwrap();
    tokio::fs::write(&old_file, b"old source history\n")
        .await
        .unwrap();
    let mut first = fixture.prepare_pi().await.unwrap();
    let second = fixture.prepare_pi().await.unwrap();
    let a = Path::new(first.persistence["nativeHandle"].as_str().unwrap());
    let b = Path::new(second.persistence["nativeHandle"].as_str().unwrap());
    assert_ne!(a, b);
    assert_ne!(a, old_file);
    assert_ne!(
        first.persistence["native_id"],
        second.persistence["native_id"]
    );
    assert_eq!(first.persistence["provider"], "pi");
    for file in [a, b] {
        assert_eq!(
            tokio::fs::metadata(file)
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            tokio::fs::metadata(file.parent().unwrap())
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
    assert_eq!(
        tokio::fs::read(&old_file).await.unwrap(),
        b"old source history\n"
    );
    fixture.assert_source_unchanged(&before).await;
    first.session.close().await.unwrap();
    drop(second);
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_preparation_failures_and_cancellation_reap_processes_and_preserve_source() {
    for fault in ["pi-reject", "pi-identity", "pi-hold"] {
        let fixture = Arc::new(Fixture::new(fault).await);
        let before = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        if fault == "pi-hold" {
            let owner = fixture.clone();
            let task = tokio::spawn(async move { owner.prepare_pi().await });
            timeout(Duration::from_secs(5), async {
                while fixture.logs("descendant").await.is_empty() {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            task.abort();
            assert!(task.await.err().unwrap().is_cancelled());
        } else {
            let error = fixture.prepare_pi().await.err().unwrap();
            let (category, stage) = if fault == "pi-reject" {
                (
                    paseo_providers::startup::StartupCategory::Protocol,
                    paseo_providers::startup::StartupStage::Handshake,
                )
            } else {
                (
                    paseo_providers::startup::StartupCategory::Preparation,
                    paseo_providers::startup::StartupStage::Preparation,
                )
            };
            assert_startup_error(&error, "pi", category, stage);
            assert!(
                !error
                    .message
                    .contains(fixture.home.path().to_str().unwrap())
            );
        }
        assert_eq!(fixture.logs("spawn").await.len(), 1);
        assert_eq!(fixture.logs("descendant").await.len(), 1);
        fixture.reaped().await;
        fixture.assert_source_unchanged(&before).await;
        fixture.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_preparation_preserves_the_running_source_and_its_native_identity() {
    let fixture = Fixture::new("").await;
    fixture
        .runs
        .send(
            &json!({"type":"send_agent_message_request","agentId":fixture.agent,
        "messageId":"source-live","text":"hang"}),
        )
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while fixture.logs("descendant").await.is_empty()
            || !fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .extra
                .contains_key("providerResume")
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let mut target = fixture.prepare_pi().await.unwrap();
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap(),
        before
    );
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .phase,
        AgentPhase::Running
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    target.session.close().await.unwrap();
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_ordinary_turn_persists_actual_identity_and_resumes_the_prepared_file() {
    let fixture = Fixture::new("").await;
    let mut prepared = fixture.prepare_pi().await.unwrap();
    let identity = prepared.persistence.clone();
    prepared.session.close().await.unwrap();
    let cwd = fixture._cwd.path().to_string_lossy().into_owned();
    fixture
        .dispatcher
        .storage()
        .agents
        .update(&fixture.agent, move |record| {
            record.provider = "pi".into();
            record.extra.insert("providerResume".into(), identity);
            Ok(())
        })
        .await
        .unwrap();
    fixture
        .dispatcher
        .manager()
        .restore_provider(&fixture.agent, "pi")
        .await
        .unwrap();
    for (message, text) in [("first", "target-only-message"), ("second", "history")] {
        fixture
            .runs
            .send(
                &json!({"type":"send_agent_message_request","agentId":fixture.agent,
            "messageId":message,"text":text}),
            )
            .await
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase
                != AgentPhase::Idle
            {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    let record = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert_eq!(record.extra["providerResume"], prepared.persistence);
    assert_eq!(record.extra["providerResume"]["cwd"], cwd);
    let prompts = fixture.logs("prompt").await;
    assert_eq!(prompts.len(), 2);
    assert!(
        prompts
            .iter()
            .all(|row| row["session_file"] == prepared.persistence["nativeHandle"])
    );
    let rows = fixture
        .dispatcher
        .storage()
        .timelines
        .tail(&fixture.agent, 20)
        .await
        .unwrap()
        .rows;
    assert!(rows.iter().any(|row| {
        row.entry.item["type"] == "assistant_message"
            && row.entry.item["text"].as_str().is_some_and(|text| {
                text.contains("target-only-message") && text.contains("\"type\": \"session\"")
            })
    }));
    assert!(!crate::pi_sessions::default_file(fixture.home.path(), &fixture.agent).exists());
    let fetched = fixture
        .dispatcher
        .dispatch(json!({"type":"fetch_agent_request","requestId":"fetch","agentId":fixture.agent}))
        .await;
    assert_eq!(
        fetched["payload"]["agent"]["persistence"]["nativeHandle"],
        prepared.persistence["nativeHandle"],
        "{fetched}"
    );
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

/// Provider saturation is backpressure: an otherwise valid agent turn waits
/// for a running provider to release a slot, then starts without CONFLICT.
#[tokio::test]
async fn saturated_agent_start_waits_for_provider_capacity() {
    let fixture = Fixture::new("").await;
    let capacity = fixture.runs.inner.config.max_processes;
    let mut held = Vec::with_capacity(capacity);
    for _ in 0..capacity {
        held.push(
            fixture
                .runs
                .inner
                .processes
                .clone()
                .try_acquire_owned()
                .expect("test should occupy every provider slot"),
        );
    }
    assert!(
        fixture
            .runs
            .inner
            .processes
            .clone()
            .try_acquire_owned()
            .is_err(),
        "negative control: immediate admission fails at saturation"
    );

    let runs = fixture.runs.clone();
    let agent = fixture.agent.clone();
    let waiting = tokio::spawn(async move {
        runs.send(&json!({"agentId":agent,"text":"start after capacity is free"}))
            .await
    });
    tokio::task::yield_now().await;
    assert!(
        !waiting.is_finished(),
        "full capacity should queue the agent start"
    );

    drop(held.pop());
    let outcome = timeout(Duration::from_secs(5), waiting)
        .await
        .expect("released capacity should wake the queued agent start")
        .expect("agent start task should not panic")
        .expect("waiting for capacity must not return CONFLICT");
    assert!(matches!(outcome, SendOutcome::Started { .. }));

    let runs = fixture.runs.clone();
    let shutdown_waiter = tokio::spawn(async move { runs.acquire_process().await });
    tokio::task::yield_now().await;
    assert!(
        !shutdown_waiter.is_finished(),
        "all slots should remain occupied before shutdown"
    );
    fixture.runs.shutdown().await;
    assert!(
        timeout(Duration::from_secs(1), shutdown_waiter)
            .await
            .expect("shutdown should wake process-capacity waiters")
            .expect("shutdown waiter should not panic")
            .is_err(),
        "closed process capacity must not admit a new provider"
    );

    drop(held);
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
    assert_eq!(
        fixture.runs.inner.processes.available_permits(),
        capacity,
        "all capacity must be returned after shutdown"
    );
}

/// Regression for `paseo archive <id>` timing out at 15s on oracle-db.
///
/// The CLI only reaches the daemon's archive RPC, so the stall has to be inside
/// `archive_agent`: it cancels the run and then used to wait on the driver
/// `JoinHandle` with no bound. A driver stuck in provider close/reap therefore
/// blocked the RPC until the CLI gave up, leaving the agent unarchived.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn archive_does_not_wait_forever_for_stopped_provider_driver() {
    let fixture = Fixture::new("").await;
    let runs = fixture.dispatcher.provider_runs();
    let token = fixture
        .dispatcher
        .manager()
        .begin_run(&fixture.agent)
        .await
        .unwrap();
    // A provider can still be in its close/reap tail after the visible agent
    // status has settled to idle, so the CLI permits archive without --force.
    fixture
        .dispatcher
        .manager()
        .cancel(&fixture.agent)
        .await
        .unwrap();
    let (stop, _stopped) = watch::channel(false);
    // Model a driver parked in provider teardown: it observes the stop signal
    // but never finishes, which is what an unresponsive provider child does.
    // The guard records cancellation, since an aborted task runs no cleanup.
    struct CancelGuard(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for CancelGuard {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let guard = CancelGuard(cancelled.clone());
    let task = tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<Result<()>>().await
    });
    let abort = task.abort_handle();
    runs.inner
        .active
        .write(&fixture.agent, |active| {
            active.insert(
                fixture.agent.clone(),
                ActiveRun {
                    id: fixture.agent.clone(),
                    token,
                    provider_name: "claude".into(),
                    stop,
                    perm_tx: mpsc::channel(MAX_PENDING_PERMISSIONS).0,
                    pending_permissions: Arc::new(Mutex::new(BTreeMap::new())),
                    steer_tx: mpsc::channel(1).0,
                    task,
                    closed: None,
                },
            );
        })
        .await;

    // The bound must stay well under the 15s CLI budget: provider shutdown
    // grace is 100ms in this fixture, so the close deadline is ~3s.
    let archived = timeout(
        Duration::from_secs(10),
        fixture.dispatcher.dispatch(json!({
            "type":"archive_agent_request",
            "requestId":"archive-stalled-driver",
            "agentId":fixture.agent,
        })),
    )
    .await;
    if archived.is_err() {
        abort.abort();
    }
    assert_eq!(
        archived.unwrap()["type"],
        "agent_archived",
        "archiving must finish even when a stopped provider driver fails to exit"
    );
    // The stalled driver must be cancelled rather than left occupying the slot,
    // otherwise a wedged run keeps a process permit forever.
    assert!(
        cancelled.load(std::sync::atomic::Ordering::Acquire),
        "the bounded close must abort a driver that ignores the stop signal"
    );
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_activity_keeps_a_longer_than_idle_deadline_round_alive() {
    let fixture = Fixture::new_with_idle_timeout("", Duration::from_millis(400)).await;
    let mut live = fixture
        .runs
        .inner
        .timeline
        .subscribe(&fixture.agent, None)
        .await
        .unwrap();
    let started_at = tokio::time::Instant::now();
    let started = fixture
        .runs
        .send(&json!({
            "type":"send_agent_message_request",
            "agentId":fixture.agent,
            "messageId":"active-round",
            "text":"active-long"
        }))
        .await
        .unwrap();
    assert!(matches!(started, SendOutcome::Started { .. }));

    // Each delta is persisted before fanout. Bound the wait for each expected
    // step without charging earlier commits against the final close and reap.
    let mut expected = [
        "active-long",
        "active-0",
        "active-1",
        "active-2",
        "active-3",
        "active-4",
        "active-5",
    ]
    .into_iter();
    let step_timeout = Duration::from_secs(8);
    let mut deadline = tokio::time::Instant::now() + step_timeout;
    let terminal = loop {
        let frame = tokio::time::timeout_at(deadline, live.recv())
            .await
            .unwrap_or_else(|_| panic!("stalled with {} provider deltas left", expected.len()))
            .unwrap();
        let event = &frame["payload"]["event"];
        match event["type"].as_str() {
            Some("timeline") if event["item"]["type"] == "assistant_message" => {
                let text = expected.next().expect("unexpected extra provider delta");
                assert_eq!(event["item"]["text"], text);
                deadline = tokio::time::Instant::now() + step_timeout;
            }
            Some("turn_completed" | "turn_failed" | "turn_canceled") => break event.clone(),
            _ => {}
        }
    };
    assert_eq!(terminal["type"], "turn_completed", "{terminal}");
    assert_ne!(terminal["code"], "WORKER_LIVENESS_TIMEOUT");
    assert_eq!(
        expected.len(),
        0,
        "turn completed before all provider deltas"
    );
    assert!(
        started_at.elapsed() >= Duration::from_millis(450),
        "the activity fixture must run beyond the injected idle threshold"
    );

    assert_eq!(fixture.logs("spawn").await.len(), 1);
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_idle_timeout_reaps_resources_and_allows_a_followup_round() {
    let fixture = Fixture::new_with_idle_timeout("", Duration::from_millis(80)).await;
    let mut live = fixture
        .runs
        .inner
        .timeline
        .subscribe(&fixture.agent, None)
        .await
        .unwrap();
    let started = fixture
        .runs
        .send(&json!({
            "type":"send_agent_message_request",
            "agentId":fixture.agent,
            "messageId":"silent-round",
            "text":"hang"
        }))
        .await
        .unwrap();
    assert!(matches!(started, SendOutcome::Started { .. }));

    timeout(Duration::from_secs(8), async {
        loop {
            let phase = fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase;
            let finished = fixture
                .runs
                .inner
                .active
                .read(&fixture.agent, |active| {
                    active.is_none_or(|run| run.task.is_finished())
                })
                .await;
            if phase == AgentPhase::Idle && finished {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("idle provider run should settle within its injected deadline");

    let timeout_event = timeout(Duration::from_secs(5), async {
        loop {
            let frame = live.recv().await.unwrap();
            let event = &frame["payload"]["event"];
            if event["type"] == "turn_failed" {
                break event.clone();
            }
        }
    })
    .await
    .expect("daemon must publish a terminal event after provider idle timeout");
    assert_eq!(timeout_event["type"], "turn_failed");
    assert_eq!(timeout_event["code"], "WORKER_LIVENESS_TIMEOUT");
    let diagnostic: Value = serde_json::from_str(
        timeout_event["diagnostic"]
            .as_str()
            .expect("timeout must include its schema-supported diagnostic payload"),
    )
    .expect("timeout diagnostic must be JSON");
    assert_eq!(diagnostic["workerId"], fixture.agent, "{timeout_event}");
    assert_eq!(diagnostic["roundId"], timeout_event["turnId"]);
    assert!(diagnostic["lastActivityAtUnixMs"].as_u64().is_some());
    assert_eq!(diagnostic["waitingPhase"], "provider_event_stream");
    assert_eq!(diagnostic["reason"], "provider_idle_timeout");

    fixture.reaped().await;
    let recovered = fixture
        .runs
        .send(&json!({
            "type":"send_agent_message_request",
            "agentId":fixture.agent,
            "messageId":"after-timeout",
            "text":"round recovered"
        }))
        .await
        .unwrap();
    assert!(matches!(recovered, SendOutcome::Started { .. }));
    timeout(Duration::from_secs(8), async {
        loop {
            let phase = fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase;
            let finished = fixture
                .runs
                .inner
                .active
                .read(&fixture.agent, |active| {
                    active.is_none_or(|run| run.task.is_finished())
                })
                .await;
            if phase == AgentPhase::Idle && finished {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the next provider round must finish after timeout cleanup");

    let status = fixture
        .dispatcher
        .dispatch(json!({"type":"daemon.get_status.request","requestId":"after-idle-timeout"}))
        .await;
    assert_eq!(status["type"], "daemon.get_status.response", "{status}");
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_eof_wakes_worker_before_idle_deadline_and_allows_followup_round() {
    let fixture = Fixture::new_with_idle_timeout("", Duration::from_secs(10)).await;
    let mut live = fixture
        .runs
        .inner
        .timeline
        .subscribe(&fixture.agent, None)
        .await
        .unwrap();
    let started_at = tokio::time::Instant::now();
    let started = fixture
        .runs
        .send(&json!({
            "type":"send_agent_message_request",
            "agentId":fixture.agent,
            "messageId":"eof-round",
            "text":"eof"
        }))
        .await
        .unwrap();
    assert!(matches!(started, SendOutcome::Started { .. }));

    let failed = timeout(Duration::from_secs(5), async {
        loop {
            let frame = live.recv().await.unwrap();
            let event = frame["payload"]["event"].clone();
            if event["type"] == "turn_failed" {
                break event;
            }
        }
    })
    .await
    .expect("provider EOF must wake the worker event loop");
    assert_eq!(
        failed["code"], "PROVIDER_STREAM_CLOSED",
        "EOF should retain the provider's distinct process failure: {failed}"
    );
    assert!(
        started_at.elapsed() < Duration::from_secs(10),
        "EOF must fail before the provider idle deadline"
    );
    timeout(Duration::from_secs(8), async {
        loop {
            let phase = fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase;
            let finished = fixture
                .runs
                .inner
                .active
                .read(&fixture.agent, |active| {
                    active.is_none_or(|run| run.task.is_finished())
                })
                .await;
            if phase == AgentPhase::Idle && finished {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("EOF cleanup must settle the active worker before reuse");

    assert_eq!(fixture.logs("spawn").await.len(), 1);
    fixture.reaped().await;
    let recovered = fixture
        .runs
        .send(&json!({
            "type":"send_agent_message_request",
            "agentId":fixture.agent,
            "messageId":"after-eof",
            "text":"round recovered"
        }))
        .await
        .unwrap();
    assert!(matches!(recovered, SendOutcome::Started { .. }));
    timeout(Duration::from_secs(8), async {
        loop {
            let phase = fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase;
            let finished = fixture
                .runs
                .inner
                .active
                .read(&fixture.agent, |active| {
                    active.is_none_or(|run| run.task.is_finished())
                })
                .await;
            if phase == AgentPhase::Idle && finished {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the next worker round must run after EOF cleanup");
    let terminal = timeout(Duration::from_secs(5), async {
        loop {
            let frame = live.recv().await.unwrap();
            let event = frame["payload"]["event"].clone();
            if matches!(
                event["type"].as_str(),
                Some("turn_completed" | "turn_failed")
            ) {
                break event;
            }
        }
    })
    .await
    .expect("the follow-up round must publish a terminal event");
    assert_eq!(terminal["type"], "turn_completed", "{terminal}");
    assert_eq!(fixture.logs("spawn").await.len(), 2);
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn silent_provider_event_stream_fails_with_structured_idle_diagnostics() {
    assert!(PROVIDER_TOOL_IDLE_TIMEOUT < Duration::from_secs(480));
    // Keep this regression fast while preserving the production threshold's
    // ordering guarantee against the outer 480-second watchdog.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
    let event = next_event_before_tool_deadline(
        std::future::pending::<Result<Option<Value>>>(),
        deadline,
        "pi",
        "worker-123",
        "round-456",
        1_700_000_000_123,
    )
    .await
    .expect("an idle timeout is a terminal provider event")
    .expect("silent provider must yield a failure event");

    assert_eq!(event["type"], "turn_failed");
    assert_eq!(event["provider"], "pi");
    assert_eq!(event["turnId"], "round-456");
    assert_eq!(event["code"], "WORKER_LIVENESS_TIMEOUT");
    let diagnostic: Value =
        serde_json::from_str(event["diagnostic"].as_str().expect("diagnostic payload"))
            .expect("diagnostic JSON");
    assert_eq!(diagnostic["reason"], "provider_idle_timeout");
    assert_eq!(diagnostic["workerId"], "worker-123");
    assert_eq!(diagnostic["roundId"], "round-456");
    assert_eq!(diagnostic["lastActivityAtUnixMs"], 1_700_000_000_123_u64);
    assert_eq!(diagnostic["waitingPhase"], "provider_event_stream");
    assert!(
        event["error"]
            .as_str()
            .unwrap()
            .contains("WORKER_LIVENESS_TIMEOUT")
    );
    assert!(
        event["error"]
            .as_str()
            .unwrap()
            .contains("workerId=worker-123")
    );
}

#[test]
fn provider_timeline_activity_refreshes_idle_deadline() {
    let now = tokio::time::Instant::now();
    let initial_deadline = now + Duration::from_secs(10);
    let later = now + Duration::from_secs(3);

    let assistant_event = json!({
        "type":"timeline",
        "item":{"type":"assistant_message","text":"still working"}
    });
    let refreshed = idle_deadline_after_event(
        &assistant_event,
        later,
        initial_deadline,
        PROVIDER_TOOL_IDLE_TIMEOUT,
    );
    assert_eq!(refreshed, later + PROVIDER_TOOL_IDLE_TIMEOUT);
    assert!(refreshed > initial_deadline);

    let running_tool = json!({
        "type":"timeline",
        "item":{"type":"tool_call","status":"running"}
    });
    assert_eq!(
        idle_deadline_after_event(
            &running_tool,
            later,
            initial_deadline,
            PROVIDER_TOOL_IDLE_TIMEOUT,
        ),
        refreshed,
        "tool progress is activity too"
    );

    let completed_tool = json!({
        "type":"timeline",
        "item":{"type":"tool_call","status":"completed"}
    });
    assert_eq!(
        idle_deadline_after_event(
            &completed_tool,
            refreshed,
            refreshed,
            PROVIDER_TOOL_IDLE_TIMEOUT,
        ),
        refreshed + PROVIDER_TOOL_IDLE_TIMEOUT,
        "a delivered completion event is new provider activity"
    );

    for (kind, expected) in [
        ("permission_requested", refreshed),
        ("reasoning", refreshed),
        ("assistant_message", refreshed),
        ("heartbeat", initial_deadline),
    ] {
        assert_eq!(
            idle_deadline_after_event(
                &json!({"type":kind}),
                later,
                initial_deadline,
                PROVIDER_TOOL_IDLE_TIMEOUT
            ),
            expected,
            "{kind}"
        );
    }

    let completed_event = json!({
        "type":"turn_completed",
        "turnId":"round-456"
    });
    assert_eq!(
        idle_deadline_after_event(
            &completed_event,
            later + Duration::from_secs(1),
            refreshed,
            PROVIDER_TOOL_IDLE_TIMEOUT,
        ),
        refreshed,
        "terminal/non-activity events must not move the last activity deadline"
    );
}

/// Regression for bug-20261221-aeded5: a Pi session may stream assistant and
/// thinking progress for longer than the idle deadline without starting a new
/// tool call. Every progress event must renew the deadline, while a truly
/// silent stream still fails at the same deadline.
#[tokio::test(start_paused = true)]
async fn streaming_provider_progress_renews_the_idle_deadline_until_the_turn_completes() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let producer = tokio::spawn(async move {
        for index in 0..10 {
            sleep(Duration::from_secs(60)).await;
            let item = if index % 2 == 0 {
                json!({"type":"reasoning","text":format!("thinking step {index}")})
            } else {
                json!({"type":"assistant_message","text":format!("progress step {index}")})
            };
            tx.send(json!({
                "type":"timeline",
                "provider":"pi",
                "turnId":"turn-streaming",
                "item":item
            }))
            .unwrap();
        }
        sleep(Duration::from_secs(60)).await;
        tx.send(json!({
            "type":"turn_completed",
            "provider":"pi",
            "turnId":"turn-streaming"
        }))
        .unwrap();
    });

    let mut deadline = tokio::time::Instant::now() + PROVIDER_TOOL_IDLE_TIMEOUT;
    let mut terminal = None;
    for _ in 0..32 {
        let event = next_event_before_tool_deadline(
            async { Ok::<_, DispatchError>(rx.recv().await) },
            deadline,
            "pi",
            "worker-streaming",
            "turn-streaming",
            unix_time_millis(),
        )
        .await
        .expect("a live stream must end through its own terminal event")
        .expect("the producer sends an event");
        if matches!(
            event["type"].as_str(),
            Some("turn_completed" | "turn_failed" | "turn_canceled")
        ) {
            terminal = Some(event);
            break;
        }
        deadline = idle_deadline_after_event(
            &event,
            tokio::time::Instant::now(),
            deadline,
            PROVIDER_TOOL_IDLE_TIMEOUT,
        );
    }
    producer.await.unwrap();
    let terminal = terminal.expect("the turn reaches a terminal event");
    assert_eq!(
        terminal["type"], "turn_completed",
        "streaming provider progress must not be failed as an idle no-tool-call run: {terminal}"
    );
}

#[tokio::test(start_paused = true)]
async fn periodic_provider_activity_keeps_a_long_turn_alive() {
    let mut deadline = tokio::time::Instant::now() + PROVIDER_TOOL_IDLE_TIMEOUT;
    let activity = json!({"type":"timeline","item":{"type":"assistant_message","text":"progress"}});
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(400)).await;
        let now = tokio::time::Instant::now();
        deadline = idle_deadline_after_event(&activity, now, deadline, PROVIDER_TOOL_IDLE_TIMEOUT);
        assert!(
            deadline > now,
            "fresh provider progress must extend liveness"
        );
    }
    assert!(deadline > tokio::time::Instant::now());
}

/// The close deadline must stay under the 15s CLI watchdog even when a host
/// configures a long provider shutdown grace. Without the clamp, a slow host
/// setting reintroduces exactly the archive timeout this fix is for.
#[tokio::test]
async fn active_run_close_deadline_is_clamped_below_the_cli_budget() {
    let fixture = Fixture::new("").await;
    // The fixture's own grace must still fit comfortably inside the budget.
    let configured = fixture.runs.active_run_close_deadline();
    assert!(
        configured >= Duration::from_secs(3),
        "the deadline must still cover provider teardown and process reaping"
    );
    assert!(
        configured < Duration::from_secs(15),
        "the close deadline must stay inside the 15s CLI watchdog budget"
    );

    // A host that raises the grace above the budget is clamped, not extended.
    let mut slow = fixture.runs.inner.config.clone();
    slow.shutdown_timeout = Duration::from_secs(600);
    let slow_runs = ProviderRuns::new(
        fixture.dispatcher.storage().snapshot(),
        Arc::new(DurableTimeline::new(
            fixture.dispatcher.storage().snapshot(),
            fixture.dispatcher.manager().clone(),
        )),
        Arc::new(ResourceLocks::default()),
        slow,
        None,
    )
    .unwrap();
    assert_eq!(
        slow_runs.active_run_close_deadline(),
        MAX_ACTIVE_RUN_CLOSE,
        "an oversized shutdown grace must not postpone archive past the CLI budget"
    );
    assert!(MAX_ACTIVE_RUN_CLOSE < Duration::from_secs(15));
    fixture.dispatcher.shutdown().await;
}

/// Bulk shutdown reuses the same bounded close. A wedged driver must not delay
/// daemon shutdown for the whole provider grace, which would also stall the
/// archive-all path used by workspace teardown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_shutdown_does_not_wait_forever_for_stopped_provider_driver() {
    let fixture = Fixture::new("").await;
    let runs = fixture.dispatcher.provider_runs();
    // The fixture grace is 100ms, so this asserts the bound rather than a long
    // configured wait.
    let token = fixture
        .dispatcher
        .manager()
        .begin_run(&fixture.agent)
        .await
        .unwrap();
    let (stop, _stopped) = watch::channel(false);
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    struct CancelGuard(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for CancelGuard {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
        }
    }
    let guard = CancelGuard(cancelled.clone());
    let task = tokio::spawn(async move {
        let _guard = guard;
        std::future::pending::<Result<()>>().await
    });
    runs.inner
        .active
        .write(&fixture.agent, |active| {
            active.insert(
                fixture.agent.clone(),
                ActiveRun {
                    id: fixture.agent.clone(),
                    token,
                    provider_name: "claude".into(),
                    stop,
                    perm_tx: mpsc::channel(MAX_PENDING_PERMISSIONS).0,
                    pending_permissions: Arc::new(Mutex::new(BTreeMap::new())),
                    steer_tx: mpsc::channel(1).0,
                    task,
                    closed: None,
                },
            );
        })
        .await;

    let shutdown = timeout(Duration::from_secs(10), fixture.dispatcher.shutdown()).await;
    assert!(
        shutdown.is_ok(),
        "daemon shutdown must not block on a provider driver that never exits"
    );
    assert!(
        cancelled.load(std::sync::atomic::Ordering::Acquire),
        "bulk shutdown must abort a driver that ignores the stop signal"
    );
}

/// A saturated provider budget backpressures the next send instead of rejecting
/// it, and the permit ledger separates completed from cancelled slots.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admission_ledger_backpressures_saturated_sends_and_accounts_permit_release() {
    let fixture = Fixture::with_limit(1, "").await;
    let initial = fixture.runs.admission_snapshot();
    assert_eq!(initial["limit"], 1);
    assert_eq!(initial["inflight"], 0);
    assert_eq!(initial["queued"], 0);
    assert_eq!(initial["total_admitted"], 0);
    assert_eq!(initial["total_cancelled"], 0);

    let mut first = fixture.runs.acquire_process().await.unwrap();
    assert_eq!(fixture.runs.admission_snapshot()["inflight"], 1);

    let runs = fixture.runs.clone();
    let mut waiting = tokio::spawn(async move { runs.acquire_process().await });
    timeout(Duration::from_secs(2), async {
        while fixture.runs.admission_snapshot()["queued"] != 1 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the saturated send must be visible in the bounded admission queue");
    assert!(
        !waiting.is_finished(),
        "a saturated process budget must apply backpressure, not reject the send"
    );
    let waiting_snapshot = fixture.runs.admission_snapshot();
    assert_eq!(waiting_snapshot["inflight"], 1);
    assert_eq!(waiting_snapshot["total_admitted"], 1);

    // A completed run releases its slot without being accounted as cancelled.
    first.complete();
    drop(first);
    let second = timeout(Duration::from_secs(2), &mut waiting)
        .await
        .expect("the waiting send did not resume after capacity was released")
        .unwrap()
        .unwrap();
    let resumed = fixture.runs.admission_snapshot();
    assert_eq!(resumed["inflight"], 1);
    assert_eq!(resumed["queued"], 0);
    assert_eq!(resumed["total_admitted"], 2);
    assert_eq!(resumed["total_cancelled"], 0);

    // Dropping a permit before completion accounts for a cancelled run.
    drop(second);
    let drained = fixture.runs.admission_snapshot();
    assert_eq!(drained["inflight"], 0);
    assert_eq!(drained["total_cancelled"], 1);
    fixture.dispatcher.shutdown().await;
}

#[tokio::test]
async fn dropped_and_expired_waiters_release_queue_tickets_without_claiming_a_slot() {
    let fixture = Fixture::with_limit(1, "").await;
    let runs = &fixture.runs;
    let mut owner = runs.acquire_process().await.unwrap();
    tokio::time::pause();
    {
        let pending = runs.acquire_process();
        tokio::pin!(pending);
        assert!(timeout(Duration::from_secs(1), &mut pending).await.is_err());
        assert_eq!(runs.admission_snapshot()["queued"], 1);
    }
    assert_eq!(runs.admission_snapshot()["queued"], 0);

    let started = tokio::time::Instant::now();
    let error = runs
        .acquire_process()
        .await
        .err()
        .expect("admission must time out");
    assert!(started.elapsed() >= Duration::from_secs(30));
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(error.message, "Provider admission deadline expired; retry");
    let snapshot = runs.admission_snapshot();
    assert_eq!(snapshot["queued"], 0);
    assert_eq!(snapshot["inflight"], 1);
    assert_eq!(snapshot["total_admitted"], 1);
    assert_eq!(snapshot["total_cancelled"], 0);
    tokio::time::resume();
    owner.complete();
    drop(owner);
    assert_eq!(runs.inner.processes.available_permits(), 1);
    fixture.dispatcher.shutdown().await;
}

/// The admission queue is bounded: once it is full a further send fails with a
/// stable retryable conflict instead of growing latency and memory without limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_admission_queue_rejects_with_retryable_conflict_until_capacity_returns() {
    let fixture = Fixture::with_limit(1, "").await;
    let queue_limit = fixture.runs.admission_snapshot()["limit"]
        .as_u64()
        .expect("numeric limit") as usize;
    let queue_limit = queue_limit.saturating_mul(8).max(32);
    assert_eq!(queue_limit, 32);

    let mut first = fixture.runs.acquire_process().await.unwrap();
    let mut waiters = Vec::with_capacity(queue_limit);
    for _ in 0..queue_limit {
        let runs = fixture.runs.clone();
        waiters.push(tokio::spawn(
            async move { runs.acquire_process().await.is_ok() },
        ));
    }
    timeout(Duration::from_secs(5), async {
        while fixture.runs.admission_snapshot()["queued"] != queue_limit {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("every queued send must be counted until the bound is reached");

    let rejected = fixture
        .runs
        .acquire_process()
        .await
        .err()
        .expect("a full admission queue must reject instead of growing without bound");
    assert_eq!(rejected.code, "CONFLICT");
    assert_eq!(rejected.message, "Provider admission queue is full; retry");

    first.complete();
    drop(first);
    for waiter in waiters {
        let admitted = timeout(Duration::from_secs(10), waiter)
            .await
            .expect("queued admissions must drain once capacity returns")
            .unwrap();
        assert!(
            admitted,
            "a queued send must not fail after capacity returns"
        );
    }
    let drained = fixture.runs.admission_snapshot();
    assert_eq!(drained["inflight"], 0);
    assert_eq!(drained["queued"], 0);
    assert_eq!(drained["total_admitted"], queue_limit + 1);
    assert_eq!(drained["total_cancelled"], queue_limit);
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_codex_process_is_reused_across_turns_and_evicted_on_cancel() {
    let home = tempfile::tempdir().unwrap();
    let cwd = tempfile::tempdir().unwrap();
    let codex_bin = home.path().join("codex-peer");
    std::fs::write(
        &codex_bin,
        include_bytes!("../tests/fixtures/provider_peer.py"),
    )
    .unwrap();
    std::fs::set_permissions(&codex_bin, std::fs::Permissions::from_mode(0o700)).unwrap();
    let peer_log = home.path().join("peer.jsonl");
    let config = ProviderLaunchConfig {
        codex: codex_bin,
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_millis(200),
        env: [(
            "DAEMON_PEER_LOG".into(),
            peer_log.to_string_lossy().into_owned(),
        )]
        .into(),
        ..ProviderLaunchConfig::default()
    };
    let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
        .await
        .unwrap();
    let agent_id = uuid::Uuid::new_v4().to_string();
    let created = dispatcher
        .dispatch(json!({
            "type": "agent.create.request",
            "requestId": "create-codex",
            "agentId": agent_id,
            "config": {"provider": "codex", "cwd": cwd.path()}
        }))
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");

    let spawn_count = || -> usize {
        std::fs::read_to_string(&peer_log)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.contains("\"kind\": \"spawn\""))
            .count()
    };

    for idx in 1..=2 {
        let sent = dispatcher
            .dispatch(json!({
                "type": "send_agent_message_request",
                "requestId": format!("send-{idx}"),
                "agentId": agent_id,
                "messageId": format!("msg-{idx}"),
                "text": format!("turn {idx}")
            }))
            .await;
        assert_eq!(sent["payload"]["accepted"], true, "{sent}");
        timeout(Duration::from_secs(5), async {
            loop {
                let fetched = dispatcher
                    .dispatch(json!({
                        "type": "fetch_agent_request",
                        "requestId": "fetch",
                        "agentId": agent_id
                    }))
                    .await;
                if fetched["payload"]["agent"]["status"] == "idle" {
                    break;
                }
                sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("codex turn should settle to idle");
    }
    assert_eq!(
        spawn_count(),
        1,
        "second Codex turn must reuse the warm app-server process"
    );

    dispatcher.provider_runs().cancel(&agent_id).await.unwrap();
    let sent3 = dispatcher
        .dispatch(json!({
            "type": "send_agent_message_request",
            "requestId": "send-3",
            "agentId": agent_id,
            "messageId": "msg-3",
            "text": "turn 3 after cancel"
        }))
        .await;
    assert_eq!(sent3["payload"]["accepted"], true, "{sent3}");
    timeout(Duration::from_secs(5), async {
        loop {
            let fetched = dispatcher
                .dispatch(json!({
                    "type": "fetch_agent_request",
                    "requestId": "fetch",
                    "agentId": agent_id
                }))
                .await;
            if fetched["payload"]["agent"]["status"] == "idle" {
                break;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("codex turn after cancel should settle to idle");
    assert_eq!(
        spawn_count(),
        2,
        "cancel must evict the warm Codex process before the next turn"
    );

    dispatcher.shutdown().await;
}

#[cfg(test)]
#[path = "admission_boundary_tests.rs"]
mod admission_boundary_tests;

#[path = "send_ack_tests.rs"]
mod send_ack_tests;

#[cfg(test)]
#[path = "provider_input_boundary_tests.rs"]
mod provider_input_boundary_tests;

#[path = "question_boundary_tests.rs"]
mod question_boundary_tests;

#[path = "creation_recovery_boundary_tests.rs"]
mod creation_recovery_boundary_tests;

#[path = "codec_generation_tests.rs"]
mod codec_generation_tests;

#[cfg(target_os = "linux")]
#[path = "warm_codex_tests.rs"]
mod warm_codex;

#[path = "provider_cleanup_tests.rs"]
mod provider_cleanup_tests;
#[path = "resume_rejection_tests.rs"]
mod resume_rejection_tests;
