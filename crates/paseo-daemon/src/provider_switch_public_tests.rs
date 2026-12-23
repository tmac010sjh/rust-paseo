//! Public schema/dispatcher with real isolated process peers; no external model.
use super::*;

fn request(fixture: &Fixture, provider: &str, message: &str, text: &str) -> Value {
    json!({"type":"agent.provider.switch.request","requestId":message,"agentId":fixture.agent,
        "provider":provider,"messageId":message,"text":text,"modeId":"bypassPermissions"})
}
async fn fixture(fault: &str) -> Fixture {
    let mut fixture = Fixture::new(fault).await;
    fixture.runs = fixture.dispatcher.provider_runs();
    fixture
}
fn response(value: &Value, accepted: bool) {
    assert_eq!(value["type"], "agent.provider.switch.response", "{value}");
    assert_eq!(value["payload"]["accepted"], accepted, "{value}");
    serde_json::from_value::<paseo_protocol::DaemonSessionMessage>(value.clone()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_switch_round_trips_all_native_providers_and_receipts_deduplicate_concurrent_retries()
 {
    let fixture = fixture("").await;
    source_turn(&fixture).await;
    for (index, provider) in ["codex", "pi", "claude"].into_iter().enumerate() {
        let request = request(
            &fixture,
            provider,
            &format!("switch-{index}"),
            "target user text",
        );
        let (first, replay) = tokio::join!(
            fixture.dispatcher.dispatch(request.clone()),
            fixture.dispatcher.dispatch(request.clone())
        );
        response(&first, true);
        response(&replay, true);
        assert_eq!(first["payload"]["agent"]["provider"], provider);
        settled(&fixture).await;
        let history = rows(&fixture).await;
        assert_eq!(
            history
                .iter()
                .filter(|row| row.entry.item["type"] == "provider_switch")
                .count(),
            index + 1
        );
        assert_eq!(
            history
                .iter()
                .filter(|row| row.entry.item["clientMessageId"] == request["messageId"])
                .count(),
            1
        );
        let mut conflict = request.clone();
        conflict["text"] = json!("changed prompt must not run");
        response(&fixture.dispatcher.dispatch(conflict).await, false);
        assert_eq!(rows(&fixture).await, history);
        let mut same = request;
        same["messageId"] = json!(format!("new-same-{index}"));
        response(&fixture.dispatcher.dispatch(same).await, false);
        assert_eq!(rows(&fixture).await, history);
    }
    assert_eq!(fixture.logs("prompt").await.len(), 4);
    fixture.dispatcher.shutdown().await;
    fixture.reaped().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_pre_marker_failure_preserves_source_and_post_marker_failure_returns_target() {
    let before = fixture("reject").await;
    source_turn(&before).await;
    let record = before
        .dispatcher
        .storage()
        .agents
        .get(&before.agent)
        .unwrap();
    let history = rows(&before).await;
    let rejected = before
        .dispatcher
        .dispatch(request(&before, "codex", "pre-marker", "will not run"))
        .await;
    response(&rejected, false);
    assert!(rejected["payload"].get("agent").is_none());
    assert_eq!(
        before
            .dispatcher
            .storage()
            .agents
            .get(&before.agent)
            .unwrap()
            .as_ref(),
        record.as_ref()
    );
    assert_eq!(rows(&before).await, history);
    before.dispatcher.shutdown().await;
    before.reaped().await;
    for provider in ["codex", "pi", "claude"] {
        let fixture = fixture(&format!("turn-{provider}")).await;
        if provider == "claude" {
            response(
                &fixture
                    .dispatcher
                    .dispatch(request(
                        &fixture,
                        "codex",
                        "intermediate",
                        "source on codex",
                    ))
                    .await,
                true,
            );
            settled(&fixture).await;
        }
        let input = request(&fixture, provider, "post-marker", "first turn rejected");
        let rejected = fixture.dispatcher.dispatch(input.clone()).await;
        response(&rejected, false);
        assert_eq!(
            rejected["payload"]["agent"]["provider"], provider,
            "{rejected}"
        );
        assert_eq!(
            rejected["payload"]["agent"]["status"], "error",
            "{rejected}"
        );
        assert!(!rejected.to_string().contains("private fault detail"));
        let message = rejected["payload"]["error"].as_str().unwrap();
        let correlation = message
            .strip_prefix("Provider startup failed [exited; correlation_id=")
            .and_then(|s| s.strip_suffix(']'))
            .unwrap();
        uuid::Uuid::parse_str(correlation).unwrap();
        assert_eq!(rejected["payload"]["agent"]["lastError"], message);
        let history = rows(&fixture).await;
        let failure = history
            .iter()
            .rev()
            .find(|row| row.entry.item["type"] == "error")
            .unwrap();
        assert_eq!(failure.entry.item["message"], message);
        response(&fixture.dispatcher.dispatch(input).await, true);
        assert_eq!(rows(&fixture).await, history);
        fixture.dispatcher.shutdown().await;
        fixture.reaped().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_unsupported_options_reject_before_queue_admission_or_target_startup() {
    for busy in [false, true] {
        let fixture = fixture("").await;
        if busy {
            let started = fixture.dispatcher.dispatch(json!({"type":"send_agent_message_request","requestId":"hold","agentId":fixture.agent,"messageId":"hold","text":"hang"})).await;
            assert_eq!(started["payload"]["accepted"], true);
        }
        for queued in [false, true] {
            let mut input = request(&fixture, "codex", "unsupported-options", "must not run");
            input["providerOptions"] = json!({"unimplemented":true});
            if queued {
                input["activeTurnBehavior"] = json!("queue");
            }
            response(&fixture.dispatcher.dispatch(input).await, false);
            assert!(
                fixture
                    .runs
                    .inner
                    .queues
                    .list(&fixture.agent)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(
            !rows(&fixture)
                .await
                .iter()
                .any(|row| row.entry.item["type"] == "provider_switch")
        );
        assert_eq!(
            fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .provider,
            "claude"
        );
        assert!(
            !fixture
                .logs("spawn")
                .await
                .iter()
                .any(|row| row["provider"] == "codex")
        );
        fixture.dispatcher.shutdown().await;
        fixture.reaped().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_busy_direct_and_explicit_queue_preserve_source_until_promote_or_withdraw() {
    for explicit in [false, true] {
        let fixture = fixture("").await;
        let started = fixture.dispatcher.dispatch(json!({"type":"send_agent_message_request","requestId":"hold","agentId":fixture.agent,"messageId":"hold","text":"hang"})).await;
        assert_eq!(started["payload"]["accepted"], true);
        let mut input = request(&fixture, "codex", "queued-switch", "queued target");
        if explicit {
            input["activeTurnBehavior"] = json!("queue");
        }
        let result = fixture.dispatcher.dispatch(input.clone()).await;
        response(&result, true);
        assert_eq!(result["payload"]["deliveryStatus"], "queued");
        assert_eq!(result["payload"]["agent"]["provider"], "claude");
        response(&fixture.dispatcher.dispatch(input.clone()).await, true);
        assert_eq!(
            fixture
                .runs
                .inner
                .queues
                .list(&fixture.agent)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            !rows(&fixture)
                .await
                .iter()
                .any(|row| row.entry.item["type"] == "provider_switch")
        );
        let withdrawn = fixture.dispatcher.dispatch(json!({"type":"agent.queue.withdraw.request","requestId":"withdraw","agentId":fixture.agent,"messageId":"queued-switch"})).await;
        assert_eq!(withdrawn["payload"]["withdrawn"], true);
        response(&fixture.dispatcher.dispatch(input).await, true);
        let promoted = fixture.dispatcher.dispatch(json!({"type":"agent.queue.promote.request","requestId":"promote","agentId":fixture.agent,"messageId":"queued-switch","activeTurnBehavior":"interrupt"})).await;
        assert_eq!(promoted["payload"]["promoted"], true, "{promoted}");
        settled(&fixture).await;
        assert_eq!(
            fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .provider,
            "codex"
        );
        assert_eq!(
            rows(&fixture)
                .await
                .iter()
                .filter(|row| row.entry.item["type"] == "provider_switch")
                .count(),
            1
        );
        fixture.dispatcher.shutdown().await;
        fixture.reaped().await;
    }
}
