#[path = "support/mod.rs"]
mod support;
use paseo_providers::*;
use support::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpc_streaming_approval_typed_ids_and_resume_history() {
    for mode in [PermissionMode::Default, PermissionMode::AcceptEdits, PermissionMode::Plan, PermissionMode::Bypass] {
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
async fn decline_approval() { conversation(&Peer::new(ProviderKind::Codex, "deny"), true).await; }

#[tokio::test]
async fn interrupt_is_idempotent_and_session_reusable() { interrupted(&Peer::new(ProviderKind::Codex, "interrupt")).await; }

#[tokio::test]
async fn resume_errors_are_not_silently_replaced_with_new_threads() {
    for scenario in ["resume_error", "resume_mismatch"] {
        let mut peer = Peer::new(ProviderKind::Codex, scenario);
        peer.spec.resume = Some(ResumeHandle { provider: ProviderKind::Codex, native_id: "codex-native".into(), cwd: peer.spec.cwd.clone() });
        let mut session = peer.spawn().await;
        assert!(matches!(next(&mut session).await, ProviderEvent::SessionFailed { .. }));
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
    let actions = codec.on_frame(json!({"id":1,"method":"unknown/future","params":{}})).unwrap();
    assert!(matches!(&actions[0], Action::WriteJson(v) if v["id"] == 1 && v["error"]["code"] == -32601));
    assert_eq!(codec.pending_count(), 1);
    assert!(codec.on_frame(json!({"id":"1","result":{}})).unwrap().is_empty());
    assert_eq!(codec.pending_count(), 1);
    let actions = codec.on_frame(json!({"id":1,"result":{}})).unwrap();
    assert!(matches!(&actions[1], Action::WriteJson(v) if v["method"] == "thread/start"));
    codec.on_command(Command::Close).unwrap();
    assert_eq!(codec.pending_count(), 0);
}
