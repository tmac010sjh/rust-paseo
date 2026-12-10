#[path = "support/mod.rs"]
mod support;
use paseo_providers::{ClaudeCodec, contract::*};
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_json_permissions_snapshots_and_resume() {
    for mode in [
        PermissionMode::Default,
        PermissionMode::AcceptEdits,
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
