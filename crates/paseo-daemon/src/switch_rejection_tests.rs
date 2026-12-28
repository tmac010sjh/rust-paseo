//! Admission and replay use the same queue as ordinary sends.
use super::*;

fn request(f: &Fixture) -> Value {
    json!({"type":"agent.provider.switch.request","requestId":"switch","agentId":f.agent,
        "text":"next","messageId":"queued","provider":"codex","activeTurnBehavior":"queue"})
}

#[tokio::test]
async fn invalid_switch_fields_never_claim_capacity_or_create_receipts() {
    let f = Fixture::with_limit(1, "").await;
    let source = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let initial = f.runs.admission_snapshot();
    for (key, value, message) in [
        ("text", json!(""), "Invalid provider switch prompt"),
        (
            "text",
            json!("x".repeat(16385)),
            "Invalid provider switch prompt",
        ),
        ("messageId", json!(""), "Invalid provider switch prompt"),
        (
            "messageId",
            json!("x".repeat(513)),
            "Invalid provider switch prompt",
        ),
        (
            "provider",
            json!("antigravity"),
            "Unsupported switch provider",
        ),
        (
            "attachments",
            json!([{"type":"text"}]),
            "Switch attachments are not integrated yet",
        ),
    ] {
        let mut input = request(&f);
        input[key] = value;
        let Err(error) = f.runs.switch_provider(&input).await else {
            panic!("unexpected admission: {key}")
        };
        assert_eq!(error.message.as_ref(), message);
        assert_eq!(
            error.code,
            if message.starts_with("Invalid") {
                "INVALID_REQUEST"
            } else {
                "UNSUPPORTED_REQUEST"
            }
        );
    }
    for (text, message) in [
        ("".to_owned(), Some("m")),
        ("x".repeat(16385), Some("m")),
        ("ok".into(), None),
    ] {
        let mut queued = turn("codex", "bad", &text);
        queued.message_id = message.map(str::to_owned);
        let error = switch(&f, &queued).await.unwrap_err();
        assert_eq!(
            (error.code, error.message.as_ref()),
            ("INVALID_REQUEST", "Invalid provider switch prompt")
        );
    }
    let mut queued = turn("claude", "bad", "same provider");
    queued.provider_switch = Some(
        serde_json::from_value(json!({"provider":"claude","providerOptions":{"unsupported":true}}))
            .unwrap(),
    );
    let error = f
        .runs
        .run_queued_switch(&f.agent, &queued)
        .await
        .unwrap_err();
    assert_eq!(
        (error.code, error.message.as_ref()),
        (
            "UNSUPPORTED_REQUEST",
            "Provider options are not integrated yet"
        )
    );
    f.assert_source_unchanged(&source).await;
    assert!(f.runs.queue().list(&f.agent).await.unwrap().is_empty());
    assert_eq!(f.runs.admission_snapshot(), initial);
    assert!(f.logs("spawn").await.is_empty());
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
}

#[tokio::test]
async fn idle_queued_switch_keeps_one_receipt_after_failed_preparation_and_conflicting_retry() {
    let mut f = Fixture::new("reject").await;
    f.runs = f.dispatcher.provider_runs();
    let before = f.dispatcher.storage().agents.get(&f.agent).unwrap();
    let input = request(&f);
    let first = f.dispatcher.dispatch(input.clone()).await;
    assert_eq!(first["type"], "agent.provider.switch.response");
    assert_eq!(first["payload"]["accepted"], true, "{first}");
    assert_eq!(first["payload"]["deliveryStatus"], "queued");
    assert_eq!(first["payload"]["messageId"], "queued");
    let pending = f.runs.queue().list(&f.agent).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert!(pending[0].held && !pending[0].dispatching);
    let mut different = input.clone();
    different["text"] = json!("changed");
    let conflict = f.dispatcher.dispatch(different).await;
    assert_eq!(conflict["payload"]["accepted"], false);
    assert_eq!(
        conflict["payload"]["error"],
        "Message ID was used with different input"
    );
    let replay = f.dispatcher.dispatch(input).await;
    assert_eq!(replay["payload"]["accepted"], true);
    assert_eq!(replay["payload"]["deliveryStatus"], "queued");
    let after = f.runs.queue().list(&f.agent).await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].seq, pending[0].seq);
    assert_eq!(after[0].text, "next");
    assert!(after[0].held && !after[0].dispatching);
    assert_eq!(f.logs("spawn").await.len(), 1);
    assert!(f.logs("prompt").await.is_empty());
    assert_eq!(
        f.dispatcher
            .storage()
            .agents
            .get(&f.agent)
            .unwrap()
            .provider,
        before.provider
    );
    assert!(rows(&f).await.is_empty());
    f.dispatcher.shutdown().await;
    f.reaped().await;
}

#[tokio::test]
async fn same_provider_queue_applies_only_requested_settings_without_new_marker() {
    let f = Fixture::new("").await;
    for (id, settings) in [
        ("unchanged", json!({"provider":"claude"})),
        (
            "model",
            json!({"provider":"claude","model":"offline-model"}),
        ),
    ] {
        let mut item = turn("claude", id, id);
        item.provider_switch = Some(serde_json::from_value(settings).unwrap());
        {
            let _guard = f.runs.inner.agent_locks.lock(f.agent.clone()).await;
            f.runs.stop_active(&f.agent).await.unwrap();
            f.runs.run_queued_switch(&f.agent, &item).await.unwrap();
        }
        settled(&f).await;
        let agent = f.dispatcher.storage().agents.get(&f.agent).unwrap();
        assert_eq!(agent.provider, "claude");
        assert_eq!(
            agent.extra.get("model"),
            (id == "model").then_some(&json!("offline-model"))
        );
    }
    let history = rows(&f).await;
    assert!(
        !history
            .iter()
            .any(|row| row.entry.item["type"] == "provider_switch")
    );
    assert_eq!(
        history
            .iter()
            .filter_map(|row| row.entry.item["clientMessageId"].as_str())
            .collect::<Vec<_>>(),
        ["unchanged", "model"]
    );
    assert_eq!(f.logs("prompt").await.len(), 2);
    f.runs.shutdown().await;
    f.dispatcher.shutdown().await;
    f.reaped().await;
}
