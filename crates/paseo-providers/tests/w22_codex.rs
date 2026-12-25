#[path = "support/mod.rs"]
mod support;
use paseo_providers::{CodexCodec, CodexState, contract::*};
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_streaming_approval_typed_ids_and_resume_history() {
    for mode in [
        PermissionMode::Default,
        PermissionMode::AcceptEdits,
        PermissionMode::AutoReview,
        PermissionMode::Plan,
        PermissionMode::Bypass,
    ] {
        let mut peer = Peer::new(ProviderKind::Codex, "normal");
        peer.mode(mode);
        let handle = conversation(&peer, false).await;
        assert_eq!(handle.native_id, "codex-native");
        peer.spec.resume = Some(handle);
        conversation(&peer, false).await;
    }
    conversation(&Peer::new(ProviderKind::Codex, "numeric_id"), false).await;
}

#[tokio::test]
async fn notifications_with_optional_context_stream_after_start_and_resume() {
    for scenario in ["thread_only", "unscoped"] {
        let mut peer = Peer::new(ProviderKind::Codex, scenario);
        let handle = conversation(&peer, false).await;
        peer.spec.resume = Some(handle);
        conversation(&peer, false).await;
    }
}

#[test]
fn optional_turn_context_is_bounded_by_the_live_turn_and_explicit_ids() {
    use serde_json::json;
    let peer = Peer::new(ProviderKind::Codex, "normal");
    let mut codec = CodexCodec::new();
    codec.start(&peer.spec).unwrap();
    codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    codec
        .on_frame(json!({"id":2,"result":{"thread":{"id":"thread"}}}))
        .unwrap();
    let delta = json!({"method":"item/agentMessage/delta","params":{"threadId":"thread","itemId":"msg","delta":"root text"}});
    assert!(codec.on_frame(delta.clone()).unwrap().is_empty());
    codec
        .on_command(Command::Send {
            turn_id: "local".into(),
            text: "hi".into(),
        })
        .unwrap();
    // Thread-only events may arrive before the native turn response. Optional
    // extensions (even with turn fields) do not exhaust the pre-response budget.
    for _ in 0..128 {
        assert!(codec.on_frame(json!({"method":"future/optional","params":{"threadId":"thread","turnId":"turn"}})).unwrap().is_empty());
    }
    assert!(codec.on_frame(delta.clone()).unwrap().is_empty());
    let actions = codec
        .on_frame(json!({"id":3,"result":{"turn":{"id":"turn"}}}))
        .unwrap();
    assert!(
        matches!(actions.as_slice(), [Action::TurnStarted { turn_id: admitted }, Action::Emit(ProviderEvent::TextDelta { turn_id, text, .. })] if admitted == "local" && turn_id == "local" && text == "root text")
    );
    for params in [
        json!({"threadId":"other","itemId":"msg","delta":"foreign"}),
        json!({"threadId":"thread","turnId":"other","itemId":"msg","delta":"foreign"}),
        json!({"threadId":"thread","turnId":null,"itemId":"msg","delta":"invalid ID"}),
    ] {
        assert!(
            codec
                .on_frame(json!({"method":"item/agentMessage/delta","params":params}))
                .unwrap()
                .is_empty()
        );
    }
    let retry = codec.on_frame(json!({"method":"error","params":{"threadId":"thread","willRetry":true,"error":{"message":"retrying"}}})).unwrap();
    assert!(matches!(
        retry.as_slice(),
        [Action::Emit(ProviderEvent::ThinkingDelta { turn_id, text, .. })] if turn_id == "local" && text.contains("retrying")
    ));
    let actions = codec.on_frame(json!({"method":"error","params":{"threadId":"thread","willRetry":false,"error":{"message":"failed without turnId"}}})).unwrap();
    assert!(
        matches!(actions.as_slice(), [Action::Emit(ProviderEvent::TurnFinished { turn_id, outcome: TurnOutcome::Failed { message } })] if turn_id == "local" && message == "failed without turnId")
    );
    assert_eq!(codec.state(), CodexState::Ready);
    assert!(codec.on_frame(delta).unwrap().is_empty());
    assert_eq!(codec.pending_count(), 0);
}

#[tokio::test]
async fn decline_approval() {
    conversation(&Peer::new(ProviderKind::Codex, "deny"), true).await;
}

#[tokio::test]
async fn interrupt_is_idempotent_and_session_reusable() {
    interrupted(&Peer::new(ProviderKind::Codex, "interrupt")).await;
}

#[tokio::test]
async fn resume_errors_are_not_silently_replaced_with_new_threads() {
    for scenario in ["resume_error", "resume_mismatch"] {
        let mut peer = Peer::new(ProviderKind::Codex, scenario);
        peer.spec.resume = Some(ResumeHandle {
            provider: ProviderKind::Codex,
            native_id: "codex-native".into(),
            cwd: peer.spec.cwd.clone(),
        });
        let mut session = peer.spawn().await;
        assert!(matches!(
            next(&mut session).await,
            ProviderEvent::SessionFailed { .. }
        ));
        let report = session.close().await.unwrap();
        assert_eq!(report.pending_count, 0);
        let log = std::fs::read_to_string(peer.file("wire.jsonl")).unwrap();
        assert!(log.contains("thread/resume"));
        assert!(!log.contains("thread/start"));
    }
}

#[test]
fn unknown_server_requests_get_method_not_found_without_consuming_client_rpc() {
    use serde_json::json;
    let peer = Peer::new(ProviderKind::Codex, "normal");
    let mut codec = CodexCodec::new();
    codec.start(&peer.spec).unwrap();
    let actions = codec
        .on_frame(json!({"id":1,"method":"unknown/future","params":{}}))
        .unwrap();
    assert!(
        matches!(&actions[0], Action::WriteJson(v) if v["id"] == 1 && v["error"]["code"] == -32601)
    );
    assert_eq!(codec.pending_count(), 1);
    assert!(
        codec
            .on_frame(json!({"id":"1","result":{}}))
            .unwrap()
            .is_empty()
    );
    assert_eq!(codec.pending_count(), 1);
    let actions = codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    assert!(matches!(&actions[1], Action::WriteJson(v) if v["method"] == "thread/start"));
    codec.on_command(Command::Close).unwrap();
    assert_eq!(codec.pending_count(), 0);
}

#[tokio::test]
async fn completed_item_snapshots_emit_only_unseen_suffix() {
    conversation(&Peer::new(ProviderKind::Codex, "snapshot"), false).await;
}

#[tokio::test]
async fn large_native_resume_frame_is_accepted_without_replaying_history() {
    let mut peer = Peer::new(ProviderKind::Codex, "large_resume");
    peer.spec.resume = Some(ResumeHandle {
        provider: ProviderKind::Codex,
        native_id: "codex-native".into(),
        cwd: peer.spec.cwd.clone(),
    });
    conversation(&peer, false).await;
}

#[test]
fn pre_response_buffer_has_a_byte_budget() {
    use serde_json::json;
    let mut peer = Peer::new(ProviderKind::Codex, "normal");
    peer.spec.max_frame_bytes = 512;
    let mut codec = CodexCodec::new();
    codec.start(&peer.spec).unwrap();
    codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    codec
        .on_frame(json!({"id":2,"result":{"thread":{"id":"thread"}}}))
        .unwrap();
    codec
        .on_command(Command::Send {
            turn_id: "local".into(),
            text: "hi".into(),
        })
        .unwrap();
    for index in 0..10 {
        let actions = codec.on_frame(json!({"method":"item/agentMessage/delta","params":{"threadId":"thread","turnId":"turn","itemId":"msg","delta":"x".repeat(120)}})).unwrap();
        if actions.iter().any(|a| matches!(a, Action::Close)) {
            assert!(index < 5);
            assert_eq!(codec.pending_count(), 0);
            return;
        }
    }
    panic!("pre-response bytes were not bounded");
}
