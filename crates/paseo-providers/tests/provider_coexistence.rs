//! Exercise both provider APIs and their process cleanup in a single daemon-like runtime.
#[path = "support/mod.rs"]
mod support;

use paseo_providers::{
    AgentProvider, CodecEvent, Command, PermissionDecision, PermissionMode, PiProvider, PiTurn,
    ProviderEvent, ProviderKind, ProviderLimits, SessionConfig, SessionHandle, TurnOutcome,
    TurnStatus,
};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use support::{Peer, next, ready};
use tokio::time::timeout;

async fn pi_text(mut turn: PiTurn) -> String {
    let mut text = String::new();
    let mut outcomes = Vec::new();
    while let Some(event) = turn.recv().await {
        match event {
            ProviderEvent::Text { text: delta, .. } => text.push_str(&delta),
            ProviderEvent::TurnEnd { status } => outcomes.push(status),
            event => panic!("unexpected Pi event: {event:?}"),
        }
    }
    assert_eq!(outcomes, [TurnStatus::Completed]);
    text
}

async fn codec_turn(session: &mut SessionHandle, kind: ProviderKind, id: &str) {
    session
        .send(Command::Send {
            turn_id: id.into(),
            text: "offline prompt".into(),
        })
        .await
        .unwrap();
    let mut text = String::new();
    let mut child_declarations = 0;
    loop {
        match next(session).await {
            CodecEvent::TextDelta {
                turn_id,
                text: delta,
                ..
            } => {
                assert_eq!(turn_id, id);
                text.push_str(&delta);
            }
            CodecEvent::ThinkingDelta { turn_id, .. } | CodecEvent::ToolCall { turn_id, .. } => {
                assert_eq!(turn_id, id)
            }
            CodecEvent::PermissionRequest {
                request_id,
                turn_id,
                ..
            } => {
                assert_eq!(turn_id.as_deref(), Some(id));
                session
                    .send(Command::ReplyPermission {
                        request_id,
                        decision: PermissionDecision::Allow {
                            updated_input: (kind != ProviderKind::Codex)
                                .then(|| serde_json::json!({"command":"echo allowed"})),
                        },
                    })
                    .await
                    .unwrap();
            }
            CodecEvent::PermissionDenied { .. } => {
                panic!("unexpected denial in coexistence fixture")
            }
            CodecEvent::ToolResult { turn_id, .. } => assert_eq!(turn_id, id),
            CodecEvent::ProviderSubagent { turn_id, event } => {
                assert_eq!(kind, ProviderKind::Claude);
                assert_eq!(turn_id, id);
                assert_eq!(
                    event,
                    serde_json::json!({"type":"upsert","id":"child-tool","title":"Claude subagent","description":null,"status":"running","toolCallId":"child-tool"})
                );
                child_declarations += 1;
            }
            CodecEvent::TurnFinished { turn_id, outcome } => {
                assert_eq!(turn_id, id);
                assert_eq!(outcome, TurnOutcome::Completed);
                break;
            }
            event => panic!("unexpected codec event: {event:?}"),
        }
    }
    assert_eq!(text, "Hello 🌏\u{2028}\n done");
    assert!(child_declarations <= 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn all_four_providers_coexist_and_close_without_cross_session_cleanup() {
    timeout(Duration::from_secs(45), async {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("fake-pi");
        fs::write(&binary, include_bytes!("fixtures/fake_pi.py")).unwrap();
        fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
        let pi_launch_log = home.path().join("pi-launch.jsonl");
        let mut config = SessionConfig::new(home.path(), home.path(), "");
        config.upstream_provider = Some("xc".into());
        config.model = Some("pi-isolated-model".into());
        config.env.insert("FAKE_PI_CASE".into(), "multi".into());
        config.env.insert(
            "FAKE_LAUNCH_LOG".into(),
            pi_launch_log.to_string_lossy().into_owned(),
        );
        let provider = PiProvider::new(binary, config.clone(), ProviderLimits::default()).unwrap();
        let mut claude_peer = Peer::new(ProviderKind::Claude, "normal");
        claude_peer.mode(PermissionMode::AcceptEdits);
        claude_peer.spec.model = Some("claude-isolated-model".into());
        claude_peer
            .spec
            .env
            .insert("MOCK_MODEL".into(), "claude-isolated-model".into());
        let mut codex_peer = Peer::new(ProviderKind::Codex, "normal");
        codex_peer.mode(PermissionMode::Plan);
        codex_peer.spec.model = Some("codex-isolated-model".into());
        codex_peer
            .spec
            .env
            .insert("MOCK_MODEL".into(), "codex-isolated-model".into());
        let mut agy_peer = Peer::new(ProviderKind::Antigravity, "normal");
        agy_peer.mode(PermissionMode::Bypass);
        agy_peer.spec.model = Some("agy-isolated-model".into());
        agy_peer
            .spec
            .env
            .insert("FAKE_AGY_MODEL".into(), "agy-isolated-model".into());
        let (pi, mut claude, mut codex, mut agy) = tokio::join!(
            provider.open_session(config),
            claude_peer.spawn(),
            codex_peer.spawn(),
            agy_peer.spawn(),
        );
        let mut pi = pi.unwrap();
        tokio::join!(ready(&mut claude), ready(&mut codex), ready(&mut agy));
        let pi_launch: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(&pi_launch_log).expect("fake Pi records its isolated launch"),
        )
        .unwrap();
        let pi_args = pi_launch["args"].as_array().unwrap();
        assert!(
            pi_args
                .windows(2)
                .any(|pair| pair[0] == "--provider" && pair[1] == "xc")
        );
        assert!(
            pi_args
                .windows(2)
                .any(|pair| pair[0] == "--model" && pair[1] == "pi-isolated-model")
        );
        assert_eq!(pi_launch["cwd"], home.path().to_string_lossy().as_ref());
        assert_eq!(claude_peer.spec.cwd, claude_peer.home.path());
        assert_eq!(codex_peer.spec.cwd, codex_peer.home.path());
        assert_eq!(agy_peer.spec.cwd, agy_peer.home.path());
        let pi_pid = pi.pid() as i32;
        let claude_pid: i32 = fs::read_to_string(claude_peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        let codex_pid: i32 = fs::read_to_string(codex_peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        assert_ne!(pi_pid, claude_pid);
        assert_ne!(pi_pid, codex_pid);
        assert_ne!(claude_pid, codex_pid);
        let (pi_text, (), (), ()) = tokio::join!(
            pi_text(pi.send("pi-first").await.unwrap()),
            codec_turn(&mut claude, ProviderKind::Claude, "claude-first"),
            codec_turn(&mut codex, ProviderKind::Codex, "codex-first"),
            codec_turn(&mut agy, ProviderKind::Antigravity, "agy-first"),
        );
        assert_eq!(pi_text, "pi-first");
        pi.close().await.unwrap();
        assert_eq!(
            unsafe { libc::kill(pi_pid, 0) },
            -1,
            "Pi leader survived close"
        );

        // W2.2 adopts descendants per process group. Ensure closing Pi neither
        // reaps nor kills its peers, and their native turn state remains usable.
        tokio::join!(
            codec_turn(&mut claude, ProviderKind::Claude, "claude-after-pi-close"),
            codec_turn(&mut codex, ProviderKind::Codex, "codex-after-pi-close"),
            codec_turn(&mut agy, ProviderKind::Antigravity, "agy-after-pi-close"),
        );
        let report = agy.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert!(report.error.is_none(), "{report:?}");
        tokio::join!(
            codec_turn(&mut claude, ProviderKind::Claude, "claude-after-agy-close"),
            codec_turn(&mut codex, ProviderKind::Codex, "codex-after-agy-close"),
        );
        let report = claude.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert!(report.error.is_none(), "{report:?}");
        assert_eq!(
            unsafe { libc::kill(claude_pid, 0) },
            -1,
            "Claude leader survived close"
        );
        codec_turn(&mut codex, ProviderKind::Codex, "codex-after-claude-close").await;
        let report = codex.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert!(report.error.is_none(), "{report:?}");
        assert_eq!(
            unsafe { libc::kill(codex_pid, 0) },
            -1,
            "Codex leader survived close"
        );
    })
    .await
    .expect("mixed provider test exceeded its bounded deadline");
}
