//! Keep healthy turns in flight while one or more offline peers fail and restart.
#![cfg(target_os = "linux")]

#[path = "coexistence_faults/group.rs"]
mod group;
#[path = "support/mod.rs"]
mod support;

use group::{Fault, Gate, prompts};
use paseo_providers::{
    AgentProvider, CodecError, CodecEvent, Command, PermissionDecision, PermissionMode, PiProvider,
    ProviderError, ProviderEvent, ProviderKind, ProviderLimits, SessionConfig, SessionHandle,
    TurnOutcome, TurnStatus, startup::StartupStage,
};
use std::{fs, time::Duration};
use support::{Peer, next, ready};
use tokio::{sync::Barrier, time::timeout};

// Execute the read-only gate directly. Only the fixture and its logs are per-home.
const GATE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/coexistence_faults/gate.py"
);

async fn pi(barrier: &Barrier, faults: &[Option<Fault>]) {
    let home = tempfile::tempdir().unwrap();
    let gate = Gate {
        home: home.path(),
        barrier,
        faults,
    };
    fs::write(
        gate.home.join("provider-mock"),
        include_bytes!("fixtures/fake_pi.py"),
    )
    .unwrap();
    let mut config = SessionConfig::new(gate.home, gate.home, "");
    gate.configure(&mut config.env, 1);
    config.env.insert("FAKE_PI_CASE".into(), "multi".into());
    config
        .env
        .insert("FAKE_PROMPT_LOG".into(), "prompts.jsonl".into());
    let provider = PiProvider::new(GATE, config.clone(), ProviderLimits::default()).unwrap();
    let mut session = provider.open_session(config.clone()).await.unwrap();
    let mut expected = Vec::new();
    for round in 1..=gate.final_round() {
        let group = gate.current(round);
        assert_eq!(session.pid() as i32, group.leader.as_raw_pid());
        let prompt = format!("pi-{round}");
        let mut turn = session.send(&prompt).await.unwrap();
        turn.wait_started().await.unwrap();
        assert_eq!(
            turn.recv().await,
            Some(ProviderEvent::Text {
                content_index: 0,
                text: prompt.clone()
            })
        );
        expected.push(prompt);
        assert_eq!(prompts(gate.home, "prompts.jsonl"), expected);
        let fault = gate.release(group, round).await;
        let status = if let Some(fault) = fault {
            let message = ProviderError::EarlyExit(Some(fault.code())).to_string();
            assert_eq!(turn.recv().await, Some(ProviderEvent::Error { message }));
            TurnStatus::Failed
        } else {
            TurnStatus::Completed
        };
        assert_eq!(turn.recv().await, Some(ProviderEvent::TurnEnd { status }));
        assert_eq!(turn.recv().await, None, "duplicate Pi terminal");
        if let Some(fault) = fault {
            let exit = session.close().await.unwrap();
            assert_eq!(exit.status, TurnStatus::Failed);
            assert_eq!(exit.exit_code, Some(fault.code()));
            let failure = session.startup_failure(&ProviderError::TaskStopped);
            assert_eq!(failure.category, fault.category());
            assert_eq!(failure.exit_code, exit.exit_code);
            assert!(matches!(
                session.send("stale").await,
                Err(ProviderError::TaskStopped)
            ));
            gate.after_failure(group).await;
            gate.configure(&mut config.env, round + 1);
            session = provider.open_session(config.clone()).await.unwrap();
        }
    }
    assert_eq!(session.close().await.unwrap().status, TurnStatus::Canceled);
    gate.current(gate.final_round()).reaped();
    assert_eq!(prompts(gate.home, "prompts.jsonl"), expected);
}

async fn open(peer: &Peer) -> SessionHandle {
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    assert_eq!(handle.provider, peer.spec.provider);
    assert_eq!(handle.cwd, peer.home.path());
    session
}

async fn check_failure(session: &mut SessionHandle, id: &str, fault: Fault) {
    let CodecEvent::SessionFailed { message } = next(session).await else {
        panic!("{id}: missing session failure");
    };
    let CodecEvent::TurnFinished {
        turn_id,
        outcome: TurnOutcome::Failed { message: reason },
    } = next(session).await
    else {
        panic!("{id}: missing failed turn")
    };
    assert_eq!(turn_id, id);
    assert!(
        reason.contains(&format!("Some({})", fault.code())),
        "{reason}"
    );
    assert!(
        session.events.recv().await.is_none(),
        "{id}: extra terminal"
    );
    let report = session.close().await.unwrap();
    assert_eq!(report.error, Some(message));
    assert_eq!(report.code, Some(fault.code()));
    assert!(report.processes_reaped);
    assert_eq!(report.pending_count, 0);
    let failure = report.startup_failure.unwrap();
    assert_eq!(failure.stage, StartupStage::FirstTurn);
    assert_eq!(failure.category, fault.category());
    assert_eq!(failure.exit_code, report.code);
    assert!(matches!(
        session
            .send(Command::Send {
                turn_id: "stale".into(),
                text: "stale".into()
            })
            .await,
        Err(CodecError::Closed)
    ));
}

async fn native(barrier: &Barrier, kind: ProviderKind, faults: &[Option<Fault>]) {
    let mut peer = Peer::new(kind, "normal");
    let (mode, log) = match kind {
        ProviderKind::Claude => (PermissionMode::AcceptEdits, "wire.jsonl"),
        ProviderKind::Codex => (PermissionMode::Plan, "wire.jsonl"),
        ProviderKind::Antigravity => (PermissionMode::Bypass, "inputs.jsonl"),
        ProviderKind::OpenCode => unreachable!(),
    };
    peer.mode(mode);
    let gate = Gate {
        home: peer.home.path(),
        barrier,
        faults,
    };
    peer.spec.binary = GATE.into();
    gate.configure(&mut peer.spec.env, 1);
    let mut session = open(&peer).await;
    let mut stale: Option<(SessionHandle, String)> = None;
    let mut expected = Vec::new();
    for round in 1..=gate.final_round() {
        let group = gate.current(round);
        let id = format!("{kind:?}-{round}");
        expected.push(id.clone());
        session
            .send(Command::Send {
                turn_id: id.clone(),
                text: id.clone(),
            })
            .await
            .unwrap();
        let mut text = String::new();
        let mut released = false;
        loop {
            let approval = match next(&mut session).await {
                CodecEvent::TextDelta {
                    turn_id,
                    text: delta,
                    ..
                } => {
                    assert_eq!(turn_id, id);
                    text.push_str(&delta);
                    if kind != ProviderKind::Antigravity || released {
                        continue;
                    }
                    assert_eq!(text, "Hello ");
                    None
                }
                CodecEvent::ThinkingDelta { turn_id, .. }
                | CodecEvent::ToolCall { turn_id, .. }
                | CodecEvent::ToolResult {
                    turn_id,
                    is_error: false,
                    ..
                }
                | CodecEvent::ProviderSubagent { turn_id, .. } => {
                    assert_eq!(turn_id, id);
                    continue;
                }
                CodecEvent::PermissionRequest {
                    turn_id,
                    request_id,
                    ..
                } => {
                    assert_eq!(turn_id.as_deref(), Some(id.as_str()));
                    assert_ne!(kind, ProviderKind::Antigravity);
                    assert!(text.starts_with("Hello "));
                    if let Some((old, old_id)) = stale.take() {
                        // The first request ID is reused on a fresh peer. A
                        // late reply must not consume the new pending approval.
                        if round == 2 {
                            assert_eq!(old_id, request_id);
                        }
                        let late = Command::ReplyPermission {
                            request_id: old_id,
                            decision: PermissionDecision::Cancel,
                        };
                        assert!(matches!(old.send(late).await, Err(CodecError::Closed)));
                    }
                    Some(request_id)
                }
                CodecEvent::TurnFinished { turn_id, outcome } => {
                    assert!(released, "{id}: premature terminal");
                    assert_eq!(turn_id, id);
                    assert_eq!(outcome, TurnOutcome::Completed);
                    assert_eq!(text, "Hello 🌏\u{2028}\n done");
                    break;
                }
                event => panic!("{id}: unexpected event {event:?}"),
            };
            assert!(!released, "{id}: duplicate checkpoint");
            assert_eq!(prompts(gate.home, log), expected);
            if let Some(fault) = gate.release(group, round).await {
                check_failure(&mut session, &id, fault).await;
                gate.after_failure(group).await;
                gate.configure(&mut peer.spec.env, round + 1);
                let old = std::mem::replace(&mut session, open(&peer).await);
                stale = approval.map(|request_id| (old, request_id));
                break;
            }
            released = true;
            if let Some(request_id) = approval {
                session
                    .send(Command::ReplyPermission {
                        request_id,
                        decision: PermissionDecision::Allow {
                            updated_input: (kind == ProviderKind::Claude)
                                .then(|| serde_json::json!({"command":"echo allowed"})),
                        },
                    })
                    .await
                    .unwrap();
            }
        }
    }
    assert!(stale.is_none(), "missing approval after {kind:?} recovery");
    let report = session.close().await.unwrap();
    assert!(report.processes_reaped);
    assert_eq!(report.pending_count, 0);
    assert_eq!(report.error, None);
    assert!(
        session.events.recv().await.is_none(),
        "extra {kind:?} terminal"
    );
    gate.current(gate.final_round()).reaped();
    assert_eq!(prompts(gate.home, log), expected);
}

#[derive(Clone, Copy, Debug, Default)]
struct Round {
    pi: Option<Fault>,
    claude: Option<Fault>,
    codex: Option<Fault>,
    antigravity: Option<Fault>,
}

// Each plan ends with an implicit all-healthy round, including replacements.
async fn coexist<const N: usize>(rounds: [Round; N]) {
    let barrier = Barrier::new(4);
    let claude = rounds.map(|r| r.claude);
    let codex = rounds.map(|r| r.codex);
    let agy = rounds.map(|r| r.antigravity);
    let pi_faults = rounds.map(|r| r.pi);
    timeout(Duration::from_secs(20), async {
        tokio::join!(
            native(&barrier, ProviderKind::Claude, &claude),
            native(&barrier, ProviderKind::Codex, &codex),
            native(&barrier, ProviderKind::Antigravity, &agy),
            pi(&barrier, &pi_faults),
        );
    })
    .await
    .unwrap_or_else(|_| panic!("coexistence timed out: {rounds:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_exit_during_stream() {
    coexist([Round {
        pi: Some(Fault::Exit),
        ..Round::default()
    }])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_exit_during_approval() {
    coexist([Round {
        claude: Some(Fault::Exit),
        ..Round::default()
    }])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_exit_during_approval() {
    coexist([Round {
        codex: Some(Fault::Exit),
        ..Round::default()
    }])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn antigravity_exit_during_stream() {
    coexist([Round {
        antigravity: Some(Fault::Exit),
        ..Round::default()
    }])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_peers_survive_the_other_pairs_failure() {
    coexist([
        Round {
            pi: Some(Fault::Kill),
            codex: Some(Fault::ZeroExit),
            ..Round::default()
        },
        Round {
            claude: Some(Fault::ZeroExit),
            antigravity: Some(Fault::Kill),
            ..Round::default()
        },
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_approval_losses_then_a_second_claude_exit() {
    coexist([
        Round {
            claude: Some(Fault::Kill),
            codex: Some(Fault::Kill),
            ..Round::default()
        },
        Round {
            claude: Some(Fault::Exit),
            ..Round::default()
        },
    ])
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_exit_after_a_successful_turn_still_fails_both_streams() {
    coexist([
        Round::default(),
        Round {
            pi: Some(Fault::ZeroExit),
            antigravity: Some(Fault::ZeroExit),
            ..Round::default()
        },
    ])
    .await;
}
