//! Daemon recovery boundaries exercised through real offline native processes.
use super::*;
use crate::provider_runs::ProviderLaunchConfig;
use paseo_storage::TimelineRewindCut;
use std::{os::unix::fs::PermissionsExt, time::Duration};
use tokio::time::{Instant, timeout};

const AGENT: &str = "00000000-0000-4000-8000-000000000778";
const OTHER: &str = "00000000-0000-4000-8000-000000000779";

struct Fixture {
    home: tempfile::TempDir,
    config: ProviderLaunchConfig,
}
impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let config = ProviderLaunchConfig {
            codex: home.path().join("codex-peer"),
            max_processes: 1,
            startup_timeout: Duration::from_secs(3),
            shutdown_timeout: Duration::from_millis(100),
            ..ProviderLaunchConfig::default()
        };
        Self { home, config }
    }

    fn peer(&self, scenario: &str, history: &[&str]) {
        let messages = history
            .iter()
            .map(|id| format!("('{id}', 't-{id}')"))
            .collect::<Vec<_>>()
            .join(",");
        let peer = include_str!("../../paseo-providers/tests/fixtures/history_codex.py")
            .replace(
                "scenario = os.environ['MOCK_SCENARIO']",
                &format!("scenario = '{scenario}'"),
            )
            .replace(
                "messages = [('m1', 't1'), ('m2', 't2'), ('m3', 't2'), ('m4', 't3')]",
                &format!("messages = [{messages}]"),
            );
        std::fs::write(&self.config.codex, peer).unwrap();
        std::fs::set_permissions(&self.config.codex, std::fs::Permissions::from_mode(0o700))
            .unwrap();
    }

    async fn open(&self) -> Arc<crate::dispatch::SessionDispatcher> {
        crate::dispatch::SessionDispatcher::open_with_providers(
            self.home.path(),
            self.config.clone(),
        )
        .await
        .unwrap()
    }

    async fn seed(&self, pending: bool) {
        let dispatcher = self.open().await;
        for agent in [AGENT, OTHER] {
            let response = dispatcher
                .dispatch(json!({"type":"agent.create.request","requestId":agent,
                "agentId":agent,"config":{"provider":"codex","cwd":self.home.path()}}))
                .await;
            assert_eq!(response["type"], "agent.create.response", "{response}");
            dispatcher
                .storage()
                .agents
                .update(agent, |record| {
                    record.extra.insert(
                        "providerResume".into(),
                        json!({"provider":"codex","native_id":"source","cwd":record.cwd}),
                    );
                    Ok(())
                })
                .await
                .unwrap();
        }
        let timeline = dispatcher.timeline_for_test();
        for id in ["a", "b", "c"] {
            timeline.publish(AGENT, json!({"type":"timeline","provider":"codex","turnId":id,
                "providerMessageId":format!("native-{id}"),
                "item":{"type":"user_message","messageId":id,"clientMessageId":format!("client-{id}"),"text":"offline"}})).await.unwrap();
        }
        if pending {
            timeline
                .storage
                .timelines
                .begin_rewind(AGENT, "pending", "c")
                .await
                .unwrap();
        }
        dispatcher.shutdown().await;
    }

    fn wire(&self) -> Vec<Value> {
        std::fs::read_to_string(self.home.path().join("wire.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn source(&self) -> Vec<u8> {
        std::fs::read(self.home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap()
    }

    fn reaped(&self) {
        let pid = std::fs::read_to_string(self.home.path().join("pid"))
            .unwrap()
            .parse::<i32>()
            .unwrap();
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            -1,
            "native process not reaped"
        );
    }
}

fn request(agent: &str, message: &str) -> Value {
    json!({"agentId":agent,"messageId":message,"text":"offline"})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_codex_rejects_incomplete_or_divergent_history_then_retries_without_a_new_receipt()
{
    for (scenario, history) in [
        ("metadata_error", vec!["native-a"]),
        ("page_error", vec!["native-a", "native-b", "native-c"]),
        ("repeat_cursor", vec!["native-a"]),
        ("malformed_page", vec!["native-a", "native-b", "native-c"]),
        ("legacy", vec![]),
        ("legacy", vec!["native-a", "native-b", "native-a"]),
        ("legacy", vec!["native-a", "foreign"]),
    ] {
        let f = Fixture::new();
        f.peer(scenario, &history);
        f.seed(true).await;
        let dispatcher = f.open().await;
        let timeline = dispatcher.timeline_for_test();
        let before = timeline.storage.timelines.control(AGENT).await.unwrap();
        let bytes = f.source();
        let error = dispatcher
            .provider_runs()
            .send(&request(AGENT, "new"))
            .await
            .unwrap_err();
        assert_eq!(error.code, "CONFLICT", "{scenario}");
        assert_eq!(error.message, "Agent history operation is pending");
        f.reaped();
        assert_eq!(
            timeline.storage.timelines.control(AGENT).await.unwrap(),
            before
        );
        assert_eq!(f.source(), bytes);
        let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert_eq!(snapshot.manifest.control, before);
        assert_eq!(snapshot.head, 3);
        assert!(f.wire().iter().all(|frame| !matches!(
            frame["method"].as_str(),
            Some("turn/start" | "thread/fork" | "thread/rollback")
        )));
        // Same home, receipt ID and one-slot process budget: fix only the native
        // history. The pending intent must settle before a real turn can begin.
        f.peer("legacy", &["native-a"]);
        dispatcher
            .provider_runs()
            .send(&request(AGENT, "new"))
            .await
            .unwrap();
        dispatcher.shutdown().await;
        f.reaped();
        let after = timeline.storage.timelines.control(AGENT).await.unwrap();
        assert!(after.rewind.is_none());
        assert_eq!(after.retirements.len(), 1);
        assert_eq!(after.retirements[0].retire_from_seq, 2);
        let wire = f.wire();
        assert_eq!(
            wire.iter()
                .filter(|frame| frame["method"] == "turn/start")
                .count(),
            1
        );
        assert!(
            wire.iter()
                .all(|frame| frame["method"] != "thread/fork"
                    && frame["method"] != "thread/rollback")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_codex_known_cut_skips_history_and_is_not_repeated_after_restart() {
    for (cut, boundary) in [
        (TimelineRewindCut::AtTarget {}, 3),
        (
            TimelineRewindCut::After {
                retained_message_id: Some("native-a".into()),
            },
            2,
        ),
        (
            TimelineRewindCut::After {
                retained_message_id: None,
            },
            1,
        ),
    ] {
        let f = Fixture::new();
        // If recovery accidentally re-reads history this peer rejects it.
        f.peer("metadata_error", &[]);
        f.seed(true).await;
        let dispatcher = f.open().await;
        let timeline = dispatcher.timeline_for_test();
        timeline
            .storage
            .timelines
            .record_rewind_cut(AGENT, "pending", cut)
            .await
            .unwrap();
        dispatcher
            .provider_runs()
            .send(&request(AGENT, "first"))
            .await
            .unwrap();
        dispatcher.shutdown().await;
        f.reaped();
        let first = timeline.storage.timelines.control(AGENT).await.unwrap();
        assert!(first.rewind.is_none());
        assert_eq!(first.retirements.len(), 1);
        assert_eq!(first.retirements[0].retire_from_seq, boundary);
        let restarted = f.open().await;
        restarted
            .provider_runs()
            .send(&request(AGENT, "second"))
            .await
            .unwrap();
        restarted.shutdown().await;
        f.reaped();
        let after = restarted.storage().timelines.control(AGENT).await.unwrap();
        assert_eq!(after, first);
        let wire = f.wire();
        assert_eq!(
            wire.iter()
                .filter(|frame| frame["method"] == "thread/resume")
                .count(),
            2
        );
        assert_eq!(
            wire.iter()
                .filter(|frame| frame["method"] == "turn/start")
                .count(),
            2
        );
        assert!(wire.iter().all(|frame| !matches!(
            frame["method"].as_str(),
            Some("thread/read" | "thread/items/list" | "thread/fork" | "thread/rollback")
        )));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_provider_waiting_for_history_does_not_block_another_send() {
    let mut f = Fixture::new();
    f.config.max_processes = 32;
    f.config.max_starting_processes = 1;
    f.peer("delayed_resume", &["native-a"]);
    f.seed(true).await;
    let dispatcher = f.open().await;
    let runs = dispatcher.provider_runs();
    let (_, processes, startups, _) = runs.catalog_launch();
    let recovery = request(AGENT, "recovery");
    let (recovered, independent) = timeout(Duration::from_secs(8), async {
        tokio::join!(runs.send(&recovery), async {
            while !f.home.path().join("pid").exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // The first peer must finish its handshake, but not its thread/read,
            // before the second peer can start. Only the latter can open the gate.
            let sent = runs.send(&request(OTHER, "independent")).await;
            assert!(f.home.path().join("history-stalled").exists());
            std::fs::write(f.home.path().join("release-history"), b"ready").unwrap();
            sent
        })
    })
    .await
    .unwrap();
    independent.expect("independent send blocked behind post-ready history");
    recovered.unwrap();
    dispatcher.shutdown().await;
    assert_eq!(startups.available_permits(), 1);
    assert_eq!(processes.available_permits(), 32);
    assert_eq!(
        f.wire()
            .iter()
            .filter(|m| m["method"] == "turn/start")
            .count(),
        2
    );
    f.reaped();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_codex_history_deadline_reaps_process_preserves_intent_and_releases_capacity() {
    let mut f = Fixture::new();
    // The first call still exercises the deadline, while later successful
    // launches share this budget under the full workspace test load.
    f.config.startup_timeout = Duration::from_secs(3);
    // Only the recovery under test should stall; the follow-up Agent proves
    // that the process permit is available again and must complete startup.
    f.peer("stall_once_read", &["native-a"]);
    f.seed(true).await;
    let dispatcher = f.open().await;
    let timeline = dispatcher.timeline_for_test();
    let before = timeline.storage.timelines.control(AGENT).await.unwrap();
    let source = f.source();
    let started = Instant::now();
    let error = timeout(
        Duration::from_secs(8),
        dispatcher.provider_runs().send(&request(AGENT, "new")),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(error.message, "Agent history operation is pending");
    assert!(started.elapsed() >= f.config.startup_timeout);
    assert!(f.home.path().join("history-stalled").exists());
    f.reaped();
    assert_eq!(f.source(), source);
    assert_eq!(
        timeline.storage.timelines.control(AGENT).await.unwrap(),
        before
    );
    // The stuck Agent cannot strand the only process permit. Another Agent
    // with no pending rewind must still run on the same Daemon immediately.
    dispatcher
        .provider_runs()
        .send(&request(OTHER, "other"))
        .await
        .unwrap();
    dispatcher.provider_runs().cancel(OTHER).await.unwrap();
    f.reaped();
    assert_eq!(
        timeline.storage.timelines.control(AGENT).await.unwrap(),
        before
    );
    f.peer("legacy", &["native-a"]);
    dispatcher
        .provider_runs()
        .send(&request(AGENT, "new"))
        .await
        .unwrap();
    dispatcher.shutdown().await;
    f.reaped();
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .rewind
            .is_none()
    );
    assert!(
        f.wire()
            .iter()
            .all(|frame| frame["method"] != "thread/fork" && frame["method"] != "thread/rollback")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resumed_codex_unknown_history_holds_queued_message_until_explicit_retry() {
    let f = Fixture::new();
    f.peer("page_error", &["native-a", "native-b", "native-c"]);
    f.seed(true).await;
    let dispatcher = f.open().await;
    let runs = dispatcher.provider_runs();
    let timeline = dispatcher.timeline_for_test();
    let source = f.source();
    let mut queued = request(AGENT, "queued");
    queued["activeTurnBehavior"] = json!("queue");
    assert_eq!(runs.send(&queued).await.unwrap_err().code, "CONFLICT");
    f.reaped();
    assert_eq!(f.source(), source);
    let items = runs.queue().list(AGENT).await.unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].message_id.as_deref(), Some("queued"));
    assert!(items[0].held && !items[0].dispatching);
    assert!(f.wire().iter().all(|frame| frame["method"] != "turn/start"));
    f.peer("legacy", &["native-a"]);
    let result = runs
        .promote_queue(
            &json!({"agentId":AGENT,"messageId":"queued","activeTurnBehavior":"interrupt"}),
        )
        .await
        .unwrap();
    assert_eq!(result["dispatchedIds"], json!(["queued"]));
    dispatcher.shutdown().await;
    f.reaped();
    assert!(runs.queue().list(AGENT).await.unwrap().is_empty());
    assert!(
        timeline
            .storage
            .timelines
            .control(AGENT)
            .await
            .unwrap()
            .rewind
            .is_none()
    );
    assert_eq!(
        f.wire()
            .iter()
            .filter(|frame| frame["method"] == "turn/start")
            .count(),
        1
    );
}
