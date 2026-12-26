//! Deterministic resilience matrix through real child processes and stdio pipes.
//! These peers model the CLI contracts, not an HTTP/SSE implementation owned by Paseo.
//! All state is temporary, and no supplier API, credential, or production port is used.
#[path = "provider_resilience/process_faults.rs"]
mod process_faults;
#[path = "support/mod.rs"]
mod support;

use paseo_providers::{
    AgentProvider, CodecEvent, Command, PermissionDecision, PiMode, PiProvider, PiTurn,
    ProviderEvent, ProviderKind, ProviderLimits, SessionConfig, SessionHandle, TurnOutcome,
    TurnStatus,
};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use support::{Peer, next, ready};
use tokio::time::{sleep, timeout};

struct PiPeer {
    home: tempfile::TempDir,
    config: SessionConfig,
    limits: ProviderLimits,
}

impl PiPeer {
    fn new(scenario: &str) -> Self {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("pi-peer");
        fs::write(&binary, include_bytes!("fixtures/fake_pi.py")).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let mut config = SessionConfig::new(home.path(), home.path(), "offline");
        config.env.insert("FAKE_PI_CASE".into(), scenario.into());
        for (key, file) in [
            ("FAKE_PROMPT_LOG", "prompts.jsonl"),
            ("FAKE_SPAWN_LOG", "spawns.jsonl"),
        ] {
            config.env.insert(
                key.into(),
                home.path().join(file).to_string_lossy().into_owned(),
            );
        }
        Self {
            home,
            config,
            limits: ProviderLimits {
                request_timeout: Duration::from_secs(5),
                shutdown_grace: Duration::from_millis(80),
                ..ProviderLimits::default()
            },
        }
    }

    fn provider(&self) -> PiProvider {
        PiProvider::new(
            self.home.path().join("pi-peer"),
            self.config.clone(),
            self.limits.clone(),
        )
        .unwrap()
    }

    fn records(&self, file: &str) -> Vec<Value> {
        records(self.home.path().join(file))
    }
}

fn records(path: impl AsRef<std::path::Path>) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

async fn pi_turn(turn: &mut PiTurn) -> Vec<ProviderEvent> {
    timeout(Duration::from_secs(5), async {
        let mut events = vec![];
        while let Some(event) = turn.recv().await {
            events.push(event);
        }
        events
    })
    .await
    .expect("persistent Pi turn exceeded its bounded deadline")
}

fn pi_outcome(events: &[ProviderEvent], status: TurnStatus, error: Option<&str>) {
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, ProviderEvent::TurnEnd { .. }))
            .count(),
        1,
        "{events:?}"
    );
    assert_eq!(events.last(), Some(&ProviderEvent::TurnEnd { status }));
    let errors: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            ProviderEvent::Error { message } => Some(message.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(errors, error.into_iter().collect::<Vec<_>>(), "{events:?}");
}

async fn native_turn(session: &mut SessionHandle, kind: ProviderKind, id: &str) -> TurnOutcome {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: format!("offline {id}"),
        })
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            match next(session).await {
                CodecEvent::TurnFinished { turn_id, outcome } => {
                    assert_eq!(turn_id, id, "duplicate or cross-turn terminal");
                    return outcome;
                }
                CodecEvent::TextDelta { turn_id, .. }
                | CodecEvent::ThinkingDelta { turn_id, .. }
                | CodecEvent::ToolCall { turn_id, .. }
                | CodecEvent::ToolResult { turn_id, .. }
                | CodecEvent::ProviderSubagent { turn_id, .. } => assert_eq!(turn_id, id),
                CodecEvent::PermissionRequest { request_id, .. } => {
                    session
                        .send(Command::ReplyPermission {
                            request_id,
                            decision: PermissionDecision::Allow {
                                updated_input: (kind == ProviderKind::Claude)
                                    .then(|| json!({"command":"echo allowed"})),
                            },
                        })
                        .await
                        .unwrap();
                }
                event => panic!("unexpected {kind:?}/{id} event: {event:?}"),
            }
        }
    })
    .await
    .expect("native turn exceeded its bounded deadline")
}

fn native_prompt_count(peer: &Peer) -> usize {
    if peer.spec.provider == ProviderKind::Antigravity {
        records(peer.file("inputs.jsonl")).len()
    } else {
        records(peer.file("wire.jsonl"))
            .iter()
            .filter(|frame| frame["type"] == "user" || frame["method"] == "turn/start")
            .count()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_http_status_retry_matrix_through_json_rpc_and_persistent_pipes() {
    for status in [429, 502, 503] {
        for failed in [false, true] {
            let scenario = format!(
                "http_{status}_{}",
                if failed { "failed" } else { "success" }
            );
            let message = format!("HTTP {status}: offline upstream detail");
            let expected = if failed {
                TurnStatus::Failed
            } else {
                TurnStatus::Completed
            };
            let error = failed.then_some(message.as_str());
            for mode in [PiMode::Json, PiMode::Rpc] {
                let mut peer = PiPeer::new(&scenario);
                peer.config.mode = mode;
                let mut session = peer
                    .provider()
                    .start_session(peer.config.clone())
                    .await
                    .unwrap();
                let events = timeout(Duration::from_secs(5), async {
                    let mut events = vec![];
                    while let Some(event) = session.recv().await {
                        events.push(event);
                    }
                    events
                })
                .await
                .unwrap();
                pi_outcome(&events, expected, error);
                assert!(events.iter().any(
                    |event| matches!(event, ProviderEvent::Text { text, .. } if text == "partial")
                ));
                assert_eq!(session.wait().await.unwrap().status, expected);
                assert_eq!(
                    peer.records("prompts.jsonl").len(),
                    1,
                    "adapter replayed a prompt"
                );
                assert_eq!(
                    peer.records("spawns.jsonl").len(),
                    1,
                    "adapter respawned without caller admission"
                );
            }
            let peer = PiPeer::new(&scenario);
            let mut session = peer
                .provider()
                .open_session(peer.config.clone())
                .await
                .unwrap();
            let pid = session.pid();
            pi_outcome(
                &pi_turn(&mut session.send("offline").await.unwrap()).await,
                expected,
                error,
            );
            pi_outcome(
                &pi_turn(&mut session.send("recover").await.unwrap()).await,
                TurnStatus::Completed,
                None,
            );
            assert_eq!(
                session.pid(),
                pid,
                "a native turn error is not a connection failure"
            );
            session.close().await.unwrap();
            assert_eq!(
                peer.records("prompts.jsonl"),
                [json!("offline"), json!("recover")]
            );
            assert_eq!(peer.records("spawns.jsonl").len(), 1);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_http_errors_preserve_details_and_do_not_replay_or_poison_the_next_turn() {
    for kind in [
        ProviderKind::Claude,
        ProviderKind::Codex,
        ProviderKind::Antigravity,
    ] {
        for status in [429, 502, 503] {
            let peer = Peer::new(kind, &format!("http_{status}_failed"));
            let mut session = peer.spawn().await;
            ready(&mut session).await;
            assert_eq!(
                native_turn(&mut session, kind, "failure").await,
                TurnOutcome::Failed {
                    message: format!("HTTP {status}: offline upstream detail")
                },
                "{kind:?}/{status}"
            );
            assert_eq!(
                native_turn(&mut session, kind, "recovery").await,
                TurnOutcome::Completed
            );
            let report = session.close().await.unwrap();
            assert_eq!(report.pending_count, 0, "{kind:?}: {report:?}");
            assert!(report.error.is_none(), "{kind:?}: {report:?}");
            assert!(session.events.recv().await.is_none(), "duplicate terminal");
            assert_eq!(
                native_prompt_count(&peer),
                2,
                "{kind:?} retried a native prompt"
            );
        }
    }
    for status in [429, 502, 503] {
        let peer = Peer::new(ProviderKind::Codex, &format!("http_{status}_success"));
        let mut session = peer.spawn().await;
        ready(&mut session).await;
        assert_eq!(
            native_turn(&mut session, ProviderKind::Codex, "retry-success").await,
            TurnOutcome::Completed
        );
        let report = session.close().await.unwrap();
        assert!(report.error.is_none(), "{report:?}");
        assert_eq!(native_prompt_count(&peer), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn persistent_pi_idle_session_survives_but_silent_turn_requires_a_fresh_process() {
    let mut peer = PiPeer::new("multi");
    peer.limits.turn_idle_timeout = Duration::from_millis(350);
    let provider = peer.provider();
    let mut session = provider.open_session(peer.config.clone()).await.unwrap();
    let pid = session.pid();
    sleep(Duration::from_millis(800)).await;
    assert_eq!(
        unsafe { libc::kill(pid as i32, 0) },
        0,
        "idle session was killed"
    );
    let events = pi_turn(&mut session.send("hang").await.unwrap()).await;
    assert_eq!(
        events.last(),
        Some(&ProviderEvent::TurnEnd {
            status: TurnStatus::Failed
        })
    );
    assert!(events.iter().any(
        |event| matches!(event, ProviderEvent::Error { message } if message.contains("timed out"))
    ));
    assert_eq!(session.close().await.unwrap().status, TurnStatus::Failed);
    assert_eq!(
        unsafe { libc::kill(pid as i32, 0) },
        -1,
        "failed process survived"
    );
    assert!(session.send("must-not-replay").await.is_err());
    let mut replacement = provider.open_session(peer.config.clone()).await.unwrap();
    assert_ne!(replacement.pid(), pid);
    pi_outcome(
        &pi_turn(&mut replacement.send("recovered").await.unwrap()).await,
        TurnStatus::Completed,
        None,
    );
    replacement.close().await.unwrap();
    assert_eq!(
        peer.records("prompts.jsonl"),
        [json!("hang"), json!("recovered")]
    );
    assert_eq!(peer.records("spawns.jsonl").len(), 2);
}

#[test]
fn zero_idle_deadlines_are_rejected_before_spawning_any_process() {
    let mut peer = PiPeer::new("multi");
    peer.limits.turn_idle_timeout = Duration::ZERO;
    assert!(
        PiProvider::new(
            peer.home.path().join("pi-peer"),
            peer.config.clone(),
            peer.limits.clone()
        )
        .is_err()
    );
    assert!(!peer.home.path().join("spawns.jsonl").exists());
    for kind in [
        ProviderKind::Claude,
        ProviderKind::Codex,
        ProviderKind::Antigravity,
    ] {
        let mut peer = Peer::new(kind, "normal");
        peer.spec.turn_idle_timeout = Duration::ZERO;
        assert!(peer.spec.validate().is_err());
        assert!(!peer.file("pid").exists());
    }
}
