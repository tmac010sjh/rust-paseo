//! Claude recovery admission, isolated homes and offline native processes (§50).
use super::*;
use crate::provider_runs::ProviderLaunchConfig;
use paseo_storage::TimelineRewindCut;
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    time::Duration,
};
use tokio::time::timeout;

const AGENT: &str = "00000000-0000-4000-8000-000000000780";
const OTHER: &str = "00000000-0000-4000-8000-000000000781";
const SOURCE: &str = "00000000-0000-4000-8000-000000000100";

struct Fixture {
    home: tempfile::TempDir,
    config: ProviderLaunchConfig,
}
impl Fixture {
    fn new() -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("claude-peer");
        fs::write(
            &binary,
            include_str!("../../paseo-providers/tests/fixtures/history_claude.py"),
        )
        .unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let config = ProviderLaunchConfig {
            claude: binary,
            max_processes: 1,
            // This peer starts a real Python interpreter on a shared build host.
            startup_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_millis(100),
            ..ProviderLaunchConfig::default()
        };
        Self { home, config }
    }
    async fn open(&self) -> Arc<crate::dispatch::SessionDispatcher> {
        crate::dispatch::SessionDispatcher::open_with_providers(
            self.home.path(),
            self.config.clone(),
        )
        .await
        .unwrap()
    }
    fn file(&self) -> PathBuf {
        let encoded: String = self
            .home
            .path()
            .to_str()
            .unwrap()
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect();
        self.home
            .path()
            .join("provider-home/.claude/projects")
            .join(encoded)
            .join(format!("{SOURCE}.jsonl"))
    }
    fn history(&self, entries: &[Value]) {
        let file = self.file();
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        // Repair only this isolated source, including an injected symlink.
        if fs::symlink_metadata(&file).is_ok() {
            fs::remove_file(&file).unwrap();
        }
        fs::write(
            file,
            entries
                .iter()
                .map(|row| format!("{row}\n"))
                .collect::<String>(),
        )
        .unwrap();
    }
    async fn seed(&self, handle: bool) {
        let dispatcher = self.open().await;
        for agent in [AGENT, OTHER] {
            let response = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":agent,"agentId":agent,"config":{"provider":"claude","cwd":self.home.path()}})).await;
            assert_eq!(response["type"], "agent.create.response", "{response}");
            if handle {
                dispatcher
                    .storage()
                    .agents
                    .update(agent, |record| {
                        record.extra.insert(
                            "providerResume".into(),
                            json!({"provider":"claude","native_id":SOURCE,"cwd":record.cwd}),
                        );
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
        }
        let timeline = dispatcher.timeline_for_test();
        for id in ["a", "b", "c"] {
            timeline.publish(AGENT, json!({"type":"timeline","provider":"claude","turnId":id,"providerMessageId":format!("native-{id}"),
                "item":{"type":"user_message","messageId":id,"clientMessageId":format!("client-{id}"),"text":"offline"}})).await.unwrap();
        }
        timeline
            .storage
            .timelines
            .begin_rewind(AGENT, "pending", "c")
            .await
            .unwrap();
        dispatcher.shutdown().await;
    }
    fn source(&self) -> Vec<u8> {
        fs::read(self.home.path().join(format!("timelines/{AGENT}.jsonl"))).unwrap()
    }
    fn wire(&self) -> Vec<Value> {
        fs::read_to_string(self.home.path().join("provider-home/wire.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn reaped(&self) {
        let pid: i32 = fs::read_to_string(self.home.path().join("provider-home/pid"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            unsafe { libc::kill(pid, 0) },
            -1,
            "native process must be joined"
        );
    }
    async fn settled(&self, dispatcher: &crate::dispatch::SessionDispatcher, agent: &str) {
        timeout(Duration::from_secs(15), async {
            while dispatcher.storage().agents.get(agent).unwrap().last_status == "running" {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("agent {agent} never settled out of running"));
        assert_eq!(
            dispatcher.storage().agents.get(agent).unwrap().last_status,
            "idle"
        );
    }
}
fn user(id: &str) -> Value {
    json!({"type":"user","uuid":format!("native-{id}"),"sessionId":SOURCE,"message":{"role":"user","content":"offline"}})
}
fn request(agent: &str) -> Value {
    json!({"agentId":agent,"messageId":"same-request","text":"offline"})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_complete_replay_judges_unchanged_or_earlier_prefix_before_a_new_receipt() {
    let mut sidechain = user("ignored");
    sidechain["isSidechain"] = json!(true);
    let mut synthetic = user("synthetic");
    synthetic["isSynthetic"] = json!(true);
    for (history, boundary) in [
        (vec![user("a"), user("b"), user("c")], None),
        (vec![user("a")], Some(2)),
        (vec![user("a"), user("b")], Some(3)),
        (
            vec![user("a"), user("a"), user("b"), user("b"), user("c")],
            None,
        ),
        (
            vec![sidechain, user("a"), synthetic, user("b"), user("c")],
            None,
        ),
    ] {
        let f = Fixture::new();
        f.seed(true).await;
        f.history(&history);
        let before = fs::read(f.file()).unwrap();
        let dispatcher = f.open().await;
        dispatcher
            .provider_runs()
            .send(&request(AGENT))
            .await
            .unwrap();
        f.settled(&dispatcher, AGENT).await;
        let control = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        assert!(control.rewind.is_none());
        assert_eq!(control.retirements.len(), usize::from(boundary.is_some()));
        if let Some(boundary) = boundary {
            assert_eq!(control.retirements[0].retire_from_seq, boundary);
        }
        let timeline = dispatcher.timeline_for_test();
        let snapshot = timeline.request(AGENT, Command::Snapshot).await.unwrap();
        assert_eq!(snapshot.manifest.control, control);
        assert!(
            fs::read(f.file()).unwrap().starts_with(&before),
            "only the admitted prompt may append native history"
        );
        let wire = f.wire();
        assert_eq!(wire.iter().filter(|row| row["type"] == "user").count(), 1);
        assert_eq!(
            wire.iter()
                .filter(|row| row["request"]["subtype"] == "initialize")
                .count(),
            1,
            "recovery and send reuse the same process"
        );
        dispatcher.shutdown().await;
        f.reaped();
        let restarted = f.open().await;
        assert_eq!(
            restarted.storage().timelines.control(AGENT).await.unwrap(),
            control
        );
        restarted.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_unknown_or_unreadable_history_keeps_source_and_request_retryable() {
    for scenario in [
        "empty",
        "foreign",
        "nonadjacent",
        "past-target",
        "invalid",
        "unsupported",
        "budget",
        "missing",
        "symlink",
    ] {
        let f = Fixture::new();
        f.seed(true).await;
        let entries = match scenario {
            "empty" => vec![],
            "foreign" => vec![user("a"), user("foreign")],
            "nonadjacent" => vec![user("a"), user("b"), user("a")],
            "past-target" => vec![user("a"), user("b"), user("c"), user("d")],
            "invalid" => vec![
                user("a"),
                json!({"type":"user","uuid":"bad","parentUuid":42,"sessionId":SOURCE}),
            ],
            "unsupported" => vec![
                user("a"),
                json!({"type":"user","uuid":"fold","fold":{"command":{"source_uuid":"native-a"}},"sessionId":SOURCE}),
            ],
            "budget" => vec![
                user("a"),
                json!({"type":"user","uuid":"oversize","message":{"content":"x".repeat(1024*1024)},"sessionId":SOURCE}),
            ],
            _ => vec![user("a")],
        };
        f.history(&entries);
        if scenario == "missing" {
            fs::remove_file(f.file()).unwrap();
        }
        if scenario == "symlink" {
            let outside = f.home.path().join("elsewhere.jsonl");
            fs::rename(f.file(), &outside).unwrap();
            symlink(outside, f.file()).unwrap();
        }
        let dispatcher = f.open().await;
        let before = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        let source = f.source();
        let error = dispatcher
            .provider_runs()
            .send(&request(AGENT))
            .await
            .unwrap_err();
        assert_eq!(error.code, "CONFLICT", "{scenario}: {error:?}");
        assert_eq!(error.message, "Agent history operation is pending");
        f.reaped();
        assert_eq!(
            dispatcher.storage().timelines.control(AGENT).await.unwrap(),
            before
        );
        assert_eq!(
            f.source(),
            source,
            "failed recovery must not spend a receipt: {scenario}"
        );
        let snapshot = dispatcher
            .timeline_for_test()
            .request(AGENT, Command::Snapshot)
            .await
            .unwrap();
        assert_eq!(snapshot.head, 3);
        assert_eq!(snapshot.manifest.control, before);
        assert!(f.wire().iter().all(|row| row["type"] != "user"));
        // Reuse the same one-process budget and same messageId after repair.
        f.history(&[user("a")]);
        dispatcher
            .provider_runs()
            .send(&request(AGENT))
            .await
            .unwrap();
        f.settled(&dispatcher, AGENT).await;
        let after = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        assert!(after.rewind.is_none());
        assert_eq!(after.retirements.len(), 1);
        assert_eq!(after.retirements[0].retire_from_seq, 2);
        assert_eq!(
            f.wire().iter().filter(|row| row["type"] == "user").count(),
            1
        );
        dispatcher.shutdown().await;
        f.reaped();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_recorded_cut_skips_missing_history_and_commits_retirement_only_once() {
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
        f.seed(true).await;
        let dispatcher = f.open().await;
        dispatcher
            .storage()
            .timelines
            .record_rewind_cut(AGENT, "pending", cut)
            .await
            .unwrap();
        assert!(
            !f.file().exists(),
            "known cut must not require a transcript read"
        );
        dispatcher
            .provider_runs()
            .send(&request(AGENT))
            .await
            .unwrap();
        f.settled(&dispatcher, AGENT).await;
        let after = dispatcher.storage().timelines.control(AGENT).await.unwrap();
        assert!(after.rewind.is_none());
        assert_eq!(after.retirements.len(), 1);
        assert_eq!(after.retirements[0].retire_from_seq, boundary);
        let source = f.source();
        dispatcher.shutdown().await;
        f.reaped();
        let dispatcher = f.open().await;
        dispatcher
            .provider_runs()
            .send(&request(AGENT))
            .await
            .unwrap();
        assert_eq!(
            f.source(),
            source,
            "duplicate receipt cannot trigger a second send"
        );
        assert_eq!(
            dispatcher.storage().timelines.control(AGENT).await.unwrap(),
            after
        );
        assert_eq!(
            f.wire().iter().filter(|row| row["type"] == "user").count(),
            1
        );
        dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_missing_trusted_resume_does_not_launch_or_bypass_pending_rewind() {
    let f = Fixture::new();
    f.seed(false).await;
    let dispatcher = f.open().await;
    let source = f.source();
    let control = dispatcher.storage().timelines.control(AGENT).await.unwrap();
    let error = dispatcher
        .provider_runs()
        .send(&request(AGENT))
        .await
        .unwrap_err();
    assert_eq!(error.code, "CONFLICT");
    assert_eq!(f.source(), source);
    assert_eq!(
        dispatcher.storage().timelines.control(AGENT).await.unwrap(),
        control
    );
    assert!(!f.home.path().join("provider-home/pid").exists());
    // A blocked Agent must not consume another Agent's only native process slot.
    dispatcher
        .provider_runs()
        .send(&request(OTHER))
        .await
        .unwrap();
    f.settled(&dispatcher, OTHER).await;
    dispatcher.shutdown().await;
    f.reaped();
}

#[path = "claude_identity_tests.rs"]
mod identity_tests;
