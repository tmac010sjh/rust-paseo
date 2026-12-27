#[path = "support/mod.rs"]
mod support;
#[path = "w22_claude/turn_control.rs"]
mod turn_control;
use paseo_providers::{ClaudeCodec, contract::*};
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_json_permissions_snapshots_and_resume() {
    for mode in [
        PermissionMode::Default,
        PermissionMode::AcceptEdits,
        PermissionMode::AutoReview,
        PermissionMode::Plan,
        PermissionMode::Bypass,
    ] {
        let mut peer = Peer::new(ProviderKind::Claude, "normal");
        peer.mode(mode);
        peer.spec.model = Some("mock-model".into());
        let handle = conversation(&peer, false).await;
        assert_eq!(handle.native_id, "claude-native");
        peer.spec.resume = Some(handle);
        // Exercise turns after resume, including permissions and delta deduplication.
        conversation(&peer, false).await;
        let argv: Vec<String> =
            serde_json::from_slice(&std::fs::read(peer.file("argv.json")).unwrap()).unwrap();
        assert!(argv.windows(2).any(|a| a == ["--resume", "claude-native"]));
        assert!(argv.windows(2).any(|a| a == ["--model", "mock-model"]));
    }
}

#[tokio::test]
async fn deny_permission() {
    conversation(&Peer::new(ProviderKind::Claude, "deny"), true).await;
}

#[tokio::test]
async fn interrupt_is_idempotent_and_session_reusable() {
    interrupted(&Peer::new(ProviderKind::Claude, "interrupt")).await;
}

#[test]
fn rejects_policy_overrides_and_invalid_resume() {
    let mut codec = ClaudeCodec::new();
    let mut peer = Peer::new(ProviderKind::Claude, "normal");
    for flag in [
        "--permission-mode=bypassPermissions",
        "--resume",
        "--dangerously-skip-permissions",
        "--output-format=text",
    ] {
        peer.spec.args = vec![flag.into()];
        assert!(codec.configure(&mut peer.spec).is_err());
    }
    peer.spec.args.clear();
    peer.spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Codex,
        native_id: "other".into(),
        cwd: peer.spec.cwd.clone(),
    });
    assert!(codec.start(&peer.spec).is_err());
}

#[test]
fn reserved_fresh_identity_is_exclusive_and_only_published_after_observation() {
    use serde_json::json;
    let mut peer = Peer::new(ProviderKind::Claude, "normal");
    let id = "00000000-0000-4000-8000-000000000001";
    peer.spec.fresh_session_id = Some(id.into());
    let mut codec = ClaudeCodec::new();
    let mut configured = peer.spec.clone();
    codec.configure(&mut configured).unwrap();
    assert!(
        configured
            .args
            .windows(2)
            .any(|a| a == ["--session-id", id])
    );
    assert!(!configured.args.iter().any(|a| a == "--resume"));
    let initial = codec.start(&peer.spec).unwrap();
    let Action::WriteJson(init) = &initial[0] else {
        panic!()
    };
    assert_eq!(initial.len(), 1, "reserved ID must not be published yet");
    assert_eq!(codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":init["request_id"]}})).unwrap(), vec![Action::Emit(ProviderEvent::Ready)]);
    let observed = codec
        .on_frame(json!({"type":"system","subtype":"init","session_id":id}))
        .unwrap();
    assert!(
        matches!(&observed[..], [Action::Emit(ProviderEvent::PersistenceUpdated(h))] if h.native_id == id)
    );
    assert!(
        codec
            .on_frame(json!({"type":"system","session_id":id}))
            .unwrap()
            .is_empty()
    );

    for invalid in [
        "",
        "not-a-uuid",
        "00000000000040008000000000000001",
        "00000000-0000-4000-8000-00000000000A",
    ] {
        let mut spec = peer.spec.clone();
        spec.fresh_session_id = Some(invalid.into());
        assert!(codec.configure(&mut spec).is_err());
    }
    for provider in [ProviderKind::Codex, ProviderKind::Antigravity] {
        let mut spec = peer.spec.clone();
        spec.provider = provider;
        assert!(spec.validate().is_err());
    }
    let mut both = peer.spec.clone();
    both.resume = Some(ResumeHandle {
        provider: ProviderKind::Claude,
        native_id: id.into(),
        cwd: both.cwd.clone(),
    });
    assert!(both.validate().is_err());
    for flag in ["--session-id", "--session-id=override"] {
        let mut spec = peer.spec.clone();
        spec.args.push(flag.into());
        assert!(codec.configure(&mut spec).is_err());
    }
}

#[test]
fn resumed_and_fresh_turns_require_the_observed_identity_before_output_admission() {
    use serde_json::json;
    let peer = Peer::new(ProviderKind::Claude, "normal");
    let id = "00000000-0000-4000-8000-000000000001";
    for fresh in [false, true] {
        let mut spec = peer.spec.clone();
        if fresh {
            spec.fresh_session_id = Some(id.into());
        } else {
            spec.resume = Some(ResumeHandle {
                provider: ProviderKind::Claude,
                native_id: id.into(),
                cwd: spec.cwd.clone(),
            });
        }
        for frame in [
            json!({"type":"result","subtype":"success","result":"synthetic"}),
            json!({"type":"stream_event","event":{"type":"message_start","message":{"id":"native"}}}),
            json!({"type":"assistant","message":{"id":"native","content":[]}}),
        ] {
            let mut codec = ClaudeCodec::new();
            let initial = codec.start(&spec).unwrap();
            let Action::WriteJson(init) = &initial[0] else {
                panic!()
            };
            codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":init["request_id"]}})).unwrap();
            codec
                .on_command(Command::Send {
                    turn_id: "local".into(),
                    text: "synthetic".into(),
                })
                .unwrap();
            assert!(
                codec
                    .on_frame(frame.clone())
                    .unwrap_err()
                    .to_string()
                    .contains("before expected session identity")
            );
            let mut wrong = frame.clone();
            wrong["session_id"] = json!("wrong-session");
            assert!(
                codec
                    .on_frame(wrong)
                    .unwrap_err()
                    .to_string()
                    .contains("expected session ID mismatch")
            );
            let actual = codec
                .on_frame(json!({"type":"system","subtype":"init","session_id":id}))
                .unwrap();
            assert!(
                matches!(&actual[..], [Action::Emit(ProviderEvent::PersistenceUpdated(h))] if h.native_id == id)
            );
            codec.on_frame(frame).unwrap();
        }
    }
}

#[tokio::test]
async fn fresh_identity_runtime_observes_binding_and_rejects_a_mismatch() {
    let id = "00000000-0000-4000-8000-000000000001";
    for scenario in ["normal", "fresh_mismatch"] {
        let mut peer = Peer::new(ProviderKind::Claude, scenario);
        peer.spec.fresh_session_id = Some(id.into());
        let mut session = peer.spawn().await;
        assert_eq!(next(&mut session).await, ProviderEvent::Ready);
        if scenario == "normal" {
            let ProviderEvent::PersistenceUpdated(handle) = next(&mut session).await else {
                panic!()
            };
            assert_eq!(handle.native_id, id);
            assert_eq!(session.latest_persistence(), Some(handle));
        } else {
            let ProviderEvent::SessionFailed { message } = next(&mut session).await else {
                panic!()
            };
            assert!(message.contains("expected session ID mismatch"));
            assert!(session.latest_persistence().is_none());
        }
        let report = session.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        assert_eq!(report.error.is_some(), scenario == "fresh_mismatch");
        let pid: i32 = std::fs::read_to_string(peer.file("pid"))
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1, "peer must be reaped");
    }
}

#[test]
fn permission_cancel_and_stale_control_response_do_not_settle_handshake() {
    use serde_json::json;
    let peer = Peer::new(ProviderKind::Claude, "normal");
    let mut codec = ClaudeCodec::new();
    let initial = codec.start(&peer.spec).unwrap();
    let Action::WriteJson(init) = &initial[0] else {
        panic!()
    };
    assert!(codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":"unknown"}})).unwrap().is_empty());
    assert_eq!(codec.pending_count(), 1);
    codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":init["request_id"]}})).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "one".into(),
            text: "hi".into(),
        })
        .unwrap();
    codec.on_frame(json!({"type":"control_request","request_id":"cancel-me","request":{"subtype":"can_use_tool","tool_name":"Bash","input":{}}})).unwrap();
    codec
        .on_frame(json!({"type":"control_cancel_request","request_id":"cancel-me"}))
        .unwrap();
    assert!(
        codec
            .on_command(Command::ReplyPermission {
                request_id: "cancel-me".into(),
                decision: PermissionDecision::Deny { message: None }
            })
            .is_err()
    );
    codec.on_command(Command::Close).unwrap();
    assert_eq!(codec.pending_count(), 0);
}

#[test]
fn repeated_small_deltas_cannot_grow_turn_state_without_limit() {
    use serde_json::json;
    let mut peer = Peer::new(ProviderKind::Claude, "normal");
    peer.spec.max_frame_bytes = 512;
    let mut codec = ClaudeCodec::new();
    let initial = codec.start(&peer.spec).unwrap();
    let Action::WriteJson(init) = &initial[0] else {
        panic!()
    };
    codec.on_frame(json!({"type":"control_response","response":{"subtype":"success","request_id":init["request_id"]}})).unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "local".into(),
            text: "hi".into(),
        })
        .unwrap();
    codec.on_frame(json!({"type":"stream_event","event":{"type":"message_start","message":{"id":"message"}}})).unwrap();
    for _ in 0..4 {
        codec.on_frame(json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"x".repeat(128)}}})).unwrap();
    }
    let error = codec.on_frame(json!({"type":"stream_event","event":{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"overflow"}}})).unwrap_err();
    assert!(error.to_string().contains("state limit"));
    codec.on_exit(Some(1)).unwrap();
    assert_eq!(codec.pending_count(), 0);
}
