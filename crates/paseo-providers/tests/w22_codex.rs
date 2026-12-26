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

fn profile(model: &str, fields: &str) -> String {
    format!(
        "model_provider = \"relay\"\nmodel = \"{model}\"\n{fields}\n[model_providers.relay]\nname = \"Relay\"\n"
    )
}

async fn load_request(peer: &Peer) -> (ResumeHandle, serde_json::Value) {
    let mut session = peer.spawn().await;
    let handle = ready(&mut session).await;
    assert_eq!(session.close().await.unwrap().pending_count, 0);
    let request = std::fs::read_to_string(peer.file("wire.jsonl"))
        .unwrap()
        .lines()
        .rev()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|req| {
            matches!(
                req["method"].as_str(),
                Some("thread/start" | "thread/resume")
            )
        })
        .unwrap();
    (handle, request)
}

#[tokio::test]
async fn codex_profile_windows_are_forwarded_on_start_and_resume() {
    use serde_json::{Value, json};
    let mut peer = Peer::new(ProviderKind::Codex, "normal");
    let fallback = peer.file(".codex");
    std::fs::create_dir(&fallback).unwrap();
    std::fs::write(
        fallback.join("relay.config.toml"),
        profile("model-a", "model_context_window = 42"),
    )
    .unwrap();
    std::fs::write(
        peer.file("relay.config.toml"),
        profile("model-a", "model_context_window = 500000 # tokens"),
    )
    .unwrap();
    peer.spec.model = Some("relay/model-a".into());
    let (handle, start) = load_request(&peer).await;
    assert_eq!(start["method"], "thread/start");
    assert_eq!(start["params"]["modelProvider"], "relay");
    assert_eq!(start["params"]["model"], "model-a");
    assert_eq!(
        start["params"]["config"],
        json!({"model_context_window": 500000})
    );

    std::fs::write(
        peer.file("relay--model-b.config.toml"),
        profile("model-b", "model_context_window = 1000000"),
    )
    .unwrap();
    peer.spec.resume = Some(handle);
    peer.spec.model = Some("relay/model-b".into());
    peer.spec.env.insert(
        "CODEX_THREAD_CONFIG_JSON".into(),
        json!({"model_auto_compact_token_limit": 850000}).to_string(),
    );
    let (_, resume) = load_request(&peer).await;
    assert_eq!(resume["method"], "thread/resume");
    assert_eq!(resume["params"]["modelProvider"], "relay");
    assert_eq!(resume["params"]["model"], "model-b");
    assert_eq!(
        resume["params"]["config"],
        json!({
            "model_context_window": 1000000,
            "model_auto_compact_token_limit": 850000,
        })
    );

    for explicit in [json!(750000), Value::Null] {
        let config =
            json!({"model_context_window": explicit, "model_auto_compact_token_limit": 650000});
        peer.spec
            .env
            .insert("CODEX_THREAD_CONFIG_JSON".into(), config.to_string());
        let (_, resume) = load_request(&peer).await;
        assert_eq!(resume["params"]["config"], config);
    }
}

#[tokio::test]
async fn codex_profile_windows_skip_ineligible_profiles_and_require_a_provider() {
    let mut peer = Peer::new(ProviderKind::Codex, "normal");
    let valid = profile("model-a", "model_context_window = 500000");
    std::fs::write(peer.file("config.toml"), &valid).unwrap();
    std::os::unix::fs::symlink(peer.file("config.toml"), peer.file("link.config.toml")).unwrap();
    std::fs::write(
        peer.file("oversized.config.toml"),
        format!("{valid}#{}", "x".repeat(32 * 1024)),
    )
    .unwrap();
    std::fs::create_dir(peer.file("directory.config.toml")).unwrap();
    std::fs::write(peer.file("relay.config.toml"), profile("model-a", "")).unwrap();
    std::fs::write(
        peer.file("invalid.config.toml"),
        profile("model-a", "model_context_window = -1"),
    )
    .unwrap();
    std::fs::write(
        peer.file("relay--model-b.config.toml"),
        profile("model-b", "model_context_window = 1000000"),
    )
    .unwrap();
    std::fs::write(
        peer.file("other.config.toml"),
        valid.replace("model_provider = \"relay\"", "model_provider = \"other\""),
    )
    .unwrap();
    peer.spec.model = Some("relay/model-a".into());
    let (_, start) = load_request(&peer).await;
    assert!(start["params"].get("config").is_none());

    std::fs::write(peer.file("relay.config.toml"), valid).unwrap();
    peer.spec.model = Some("model-a".into());
    let (_, start) = load_request(&peer).await;
    assert!(start["params"].get("modelProvider").is_none());
    assert!(start["params"].get("config").is_none());
}
