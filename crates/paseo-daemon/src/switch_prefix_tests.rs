use super::*;

#[tokio::test]
async fn direct_switch_after_a_held_prefix_delivers_it_once_and_preserves_shared_settings() {
    let mut f = Fixture::with_limit(1, "").await;
    f.runs = f.dispatcher.provider_runs();
    let id = &f.agent;
    f.dispatcher
        .storage()
        .agents
        .update(id, |r| {
            r.extra.insert(
                "config".into(),
                json!({"provider":"claude","systemPrompt":"offline","model":"source-only"}),
            );
            Ok(())
        })
        .await
        .unwrap()
        .unwrap();
    let mut prefix = plain("earlier", "first message");
    prefix.held = true;
    enqueue(&f, vec![prefix]).await;
    let request = json!({"type":"agent.provider.switch.request","requestId":"change","agentId":id,
        "provider":"codex","messageId":"switch","text":"target prompt","modeId":"bypassPermissions"});
    let answer = f.dispatcher.dispatch(request.clone()).await;
    assert_eq!(answer["type"], "agent.provider.switch.response");
    assert_eq!(answer["payload"]["accepted"], true);
    assert_eq!(answer["payload"]["deliveryStatus"], "queued");
    drained(&f).await;
    let history = rows(&f).await;
    let events: Vec<_> = history
        .iter()
        .filter_map(|row| match row.entry.item["type"].as_str() {
            Some("user_message") => row.entry.item["clientMessageId"].as_str(),
            Some("provider_switch") => Some("marker"),
            _ => None,
        })
        .collect();
    assert_eq!(events, ["earlier", "marker", "switch"]);
    let record = f.dispatcher.storage().agents.get(id).unwrap();
    assert_eq!(record.provider, "codex");
    assert_eq!(record.extra["config"]["systemPrompt"], "offline");
    assert_ne!(record.extra["config"]["model"], "source-only");
    assert_eq!(
        f.dispatcher.dispatch(request).await["payload"]["accepted"],
        true
    );
    assert_eq!(rows(&f).await, history);
    assert_eq!(f.logs("prompt").await.len(), 2);
    assert_eq!(f.runs.inner.processes.available_permits(), 1);
    f.dispatcher.shutdown().await;
    f.reaped().await;
}
