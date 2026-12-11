//! Offline native-session preparation boundaries required before provider switching.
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
        let home = tempfile::tempdir().unwrap();
        let cwd = tempfile::tempdir().unwrap();
        // Reuse the normal integration peer, adding faults only before the
        // target's handshake. The descendant ignores TERM to exercise reaping.
        let peer = include_str!("../tests/fixtures/provider_peer.py").replace(
            "turn = None",
            "if provider == 'codex' and os.environ.get('PREPARE_FAULT'):\n    descendant()\n    if os.environ['PREPARE_FAULT'] == 'reject':\n        emit({'invalid': 'handshake'})\n        sys.exit(2)\n    while True:\n        time.sleep(0.01)\nturn = None",
        );
        for provider in ["claude", "codex"] {
            let binary = home.path().join(format!("{provider}-peer"));
            tokio::fs::write(&binary, &peer).await.unwrap();
            tokio::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
                .await
                .unwrap();
        }
        let mut config = ProviderLaunchConfig {
            claude: home.path().join("claude-peer"),
            codex: home.path().join("codex-peer"),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(100),
            env: [(
                "DAEMON_PEER_LOG".into(),
                home.path()
                    .join("peer.jsonl")
                    .to_string_lossy()
                    .into_owned(),
            )]
            .into(),
            ..ProviderLaunchConfig::default()
        };
        if !handshake.is_empty() {
            config.env.insert("PREPARE_FAULT".into(), handshake.into());
        }
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
            .await
            .unwrap();
        let agent = uuid::Uuid::new_v4().to_string();
        let created = dispatcher
            .dispatch(
                json!({"type":"agent.create.request","requestId":"create","agentId":agent,
            "config":{"provider":"claude","cwd":cwd.path()}}),
            )
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let timeline = Arc::new(DurableTimeline::new(
            dispatcher.storage().clone(),
            dispatcher.manager().clone(),
        ));
        let runs = ProviderRuns::new(
            dispatcher.storage().clone(),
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
    assert_eq!(
        fixture.prepare("codex").await.err().unwrap().message,
        "Provider handshake failed"
    );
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
            || fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .extra
                .get("providerResume")
                .is_none()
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
