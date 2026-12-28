//! A committed switch with no accepted prompt can resume its exact target once.
use super::*;

async fn commit_empty_segment(fixture: &Fixture, provider: &str) -> Value {
    let _guard = fixture
        .runs
        .inner
        .agent_locks
        .lock(fixture.agent.clone())
        .await;
    let source = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let prepared = if provider == "pi" {
        PreparedTarget::Pi(Box::new(fixture.prepare_pi().await.unwrap()))
    } else {
        PreparedTarget::Codec(fixture.prepare(provider).await.unwrap())
    };
    let persistence = prepared.persistence();
    let context = json!({"includedItems":2,"truncated":false,"charCount":100,"budgetChars":100000});
    let input = paseo_storage::ProviderSwitchInput {
        message_id: "interrupted-switch".into(),
        from_provider: source.provider.clone(),
        from_persistence: source.extra.get("providerResume").cloned(),
        from_model: None,
        to_provider: provider.into(),
        to_config: json!({"provider":provider,"cwd":source.cwd,"modeId":"bypassPermissions","model":"committed-model"}),
        target_persistence: persistence.clone(),
        context: context.clone(),
    };
    let intent = fixture
        .runs
        .inner
        .timeline
        .begin_provider_switch(&fixture.agent, input)
        .await
        .unwrap();
    fixture.runs.inner.timeline.commit_provider_switch(&fixture.agent, &intent.id,
        json!({"type":"timeline","provider":provider,"item":{"type":"provider_switch",
            "fromProvider":source.provider,"toProvider":provider,"fromModel":null,"toModel":"committed-model",
            "fromSessionId":null,"toSessionId":null,"context":context}}), persistence).await.unwrap();
    prepared.close().await;
    fixture.reaped().await;
    fixture
        .runs
        .inner
        .timeline
        .reconcile_provider_switch(&fixture.agent)
        .await
        .unwrap();
    fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap()
        .extra["providerResume"]
        .clone()
}

async fn reopen(fixture: &mut Fixture) {
    let config = fixture.runs.inner.config.clone();
    fixture.runs.shutdown().await;
    fixture.dispatcher.shutdown().await;
    fixture.dispatcher =
        SessionDispatcher::open_with_providers(fixture.home.path(), config.clone())
            .await
            .unwrap();
    fixture.runs = ProviderRuns::new(
        fixture.dispatcher.storage().snapshot(),
        Arc::new(DurableTimeline::new(
            fixture.dispatcher.storage().snapshot(),
            fixture.dispatcher.manager().clone(),
        )),
        Arc::new(ResourceLocks::default()),
        config,
        None,
    )
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_empty_segment_retries_after_restart_without_new_marker_or_identity() {
    for provider in ["codex", "pi"] {
        let mut fixture = Fixture::new("").await;
        source_turn(&fixture).await;
        let persistence = commit_empty_segment(&fixture, provider).await;
        let previous = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap()
            .extra["previousSessions"]
            .clone();
        assert_eq!(fixture.logs("prompt").await.len(), 1);
        reopen(&mut fixture).await;
        let mut input = turn(provider, "retry", "first accepted target text");
        input.provider_switch = Some(serde_json::from_value(json!({"provider":provider,"model":"must-not-replace-committed-model","modeId":"plan"})).unwrap());
        switch(&fixture, &input).await.unwrap();
        settled(&fixture).await;
        let target = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(target.provider, provider);
        assert_eq!(target.extra["providerResume"], persistence);
        assert_eq!(target.extra["previousSessions"], previous);
        assert_eq!(target.extra["model"], "committed-model");
        assert_eq!(target.extra["modeId"], "bypassPermissions");
        let prompt = fixture.logs("prompt").await[1]["text"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(prompt.starts_with("<chat-history-summary>"));
        assert!(prompt.contains("[User] source conversation"));
        assert!(prompt.contains("claude"));
        assert!(!prompt.contains("[Provider changed"));
        assert!(prompt.ends_with("</chat-history-summary>\n\nfirst accepted target text"));
        let history = rows(&fixture).await;
        assert_eq!(
            history
                .iter()
                .filter(|row| row.entry.item["type"] == "provider_switch")
                .count(),
            1
        );
        assert_eq!(
            history
                .iter()
                .filter(|row| row.entry.item["type"] == "user_message")
                .count(),
            2
        );
        assert!(
            switch(&fixture, &turn(provider, "another", "must reject"))
                .await
                .is_err()
        );
        assert_eq!(fixture.logs("prompt").await.len(), 2);
        if provider == "pi" {
            let spawns = fixture.logs("spawn").await;
            let files = spawns
                .iter()
                .filter(|row| row["provider"] == "pi")
                .map(|row| row["session_file"].clone())
                .collect::<Vec<_>>();
            assert_eq!(files, vec![persistence["nativeHandle"].clone(); 2]);
        }
        fixture.runs.shutdown().await;
        fixture.reaped().await;
        fixture.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn old_user_receipt_outside_the_memory_and_page_tail_still_rejects_empty_segment_retry() {
    let fixture = Fixture::new("").await;
    switch(&fixture, &turn("codex", "accepted", "already accepted"))
        .await
        .unwrap();
    settled(&fixture).await;
    // Evict the marker and receipt from the 512-row writer cache as well as
    // from the 80-entry handoff tail. They remain authoritative on disk.
    for index in 0..520 {
        fixture.runs.inner.timeline.publish(&fixture.agent,
            json!({"type":"timeline","provider":"codex","turnId":format!("filler-{index}"),"item":{"type":"reasoning","text":"offline filler"}})).await.unwrap();
    }
    let before = fixture.logs("spawn").await.len();
    assert!(
        switch(&fixture, &turn("codex", "not-empty", "must reject"))
            .await
            .is_err()
    );
    assert_eq!(
        fixture.logs("spawn").await.len(),
        before,
        "reject before preparing a new process"
    );
    assert!(
        fixture
            .runs
            .inner
            .timeline
            .empty_provider_switch_segment(&fixture.agent)
            .await
            .unwrap()
            .is_none()
    );
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_retry_of_an_empty_switch_preserves_committed_model_and_history() {
    let mut f = Fixture::with_limit(1, "").await;
    source_turn(&f).await;
    let handle = commit_empty_segment(&f, "codex").await;
    reopen(&mut f).await;
    let id = &f.agent;
    let mut item = turn("codex", "retry", "queued follow-up");
    item.provider_switch = Some(
        serde_json::from_value(json!({"provider":"codex","model":"must-not-overwrite"})).unwrap(),
    );
    f.runs.queue().enqueue(id, item).await.unwrap();
    let ack = f
        .runs
        .promote_queue(&json!({"agentId":id,"messageId":"retry","activeTurnBehavior":"interrupt"}))
        .await
        .unwrap();
    assert_eq!(ack["dispatchedIds"], json!(["retry"]));
    settled(&f).await;
    assert!(f.runs.queue().list(id).await.unwrap().is_empty());
    let record = f.dispatcher.storage().agents.get(id).unwrap();
    assert_eq!(record.extra["providerResume"], handle);
    assert_eq!(record.extra["model"], "committed-model");
    let prompts = f.logs("prompt").await;
    assert_eq!(prompts.len(), 2);
    let delivered = prompts[1]["text"].as_str().unwrap();
    assert!(delivered.contains("[User] source conversation"));
    assert!(delivered.ends_with("</chat-history-summary>\n\nqueued follow-up"));
    let history = rows(&f).await;
    assert_eq!(
        history
            .iter()
            .filter(|r| r.entry.item["type"] == "provider_switch")
            .count(),
        1
    );
    assert_eq!(
        history
            .iter()
            .filter(|r| r.entry.item["clientMessageId"] == "retry")
            .count(),
        1
    );
    f.runs.shutdown().await;
    f.reaped().await;
    f.dispatcher.shutdown().await;
}
