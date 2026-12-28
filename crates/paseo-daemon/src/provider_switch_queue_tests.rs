//! Switch queue grouping, actual process delivery and failure holding.
use super::*;

fn plain(message: &str, text: &str) -> QueuedTurn {
    let mut turn = turn("claude", message, text);
    turn.provider_switch = None;
    turn
}

async fn enqueue(fixture: &Fixture, turns: Vec<QueuedTurn>) {
    let _guard = fixture
        .runs
        .inner
        .agent_locks
        .lock(fixture.agent.clone())
        .await;
    for turn in turns {
        fixture
            .runs
            .queue()
            .enqueue(&fixture.agent, turn)
            .await
            .unwrap();
    }
}

async fn drained(fixture: &Fixture) {
    timeout(Duration::from_secs(15), async {
        loop {
            if fixture
                .runs
                .queue()
                .list(&fixture.agent)
                .await
                .unwrap()
                .is_empty()
            {
                settled(fixture).await;
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_delivers_source_prefix_switch_boundaries_and_target_suffixes() {
    let fixture = Fixture::new("").await;
    source_turn(&fixture).await;
    enqueue(
        &fixture,
        vec![
            plain("prefix", "source prefix"),
            turn("codex", "switch-1", "first target"),
            plain("suffix-1", "first suffix"),
            turn("pi", "switch-2", "second target"),
            plain("suffix-2", "second suffix"),
        ],
    )
    .await;
    {
        let _guard = fixture
            .runs
            .inner
            .agent_locks
            .lock(fixture.agent.clone())
            .await;
        let result = fixture.runs.promote_queue(&json!({"agentId":fixture.agent,"messageId":"prefix","activeTurnBehavior":"interrupt"})).await.unwrap();
        assert_eq!(result["dispatchedIds"], json!(["prefix"]));
    }
    drained(&fixture).await;
    let prompts = fixture.logs("prompt").await;
    assert_eq!(
        prompts
            .iter()
            .map(|row| row["provider"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["claude", "claude", "codex", "codex", "pi", "pi"]
    );
    assert_eq!(prompts[1]["text"], "source prefix");
    assert_eq!(prompts[3]["text"], "first suffix");
    assert_eq!(prompts[5]["text"], "second suffix");
    for (index, ending) in [(2, "first target"), (4, "second target")] {
        let text = prompts[index]["text"].as_str().unwrap();
        assert!(text.starts_with("<chat-history-summary>"));
        assert!(text.ends_with(ending));
    }
    let history = rows(&fixture).await;
    assert_eq!(
        history
            .iter()
            .filter(|row| row.entry.item["type"] == "provider_switch")
            .count(),
        2
    );
    let receipts = history
        .iter()
        .filter(|row| row.entry.item["type"] == "user_message")
        .map(|row| {
            (
                row.entry.item["clientMessageId"].as_str().unwrap(),
                row.entry.extra["provider"].as_str().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        receipts,
        [
            ("source", "claude"),
            ("prefix", "claude"),
            ("switch-1", "codex"),
            ("suffix-1", "codex"),
            ("switch-2", "pi"),
            ("suffix-2", "pi")
        ]
    );
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_same_provider_applies_settings_without_marker_or_repeated_handoff() {
    let fixture = Fixture::new("").await;
    source_turn(&fixture).await;
    switch(&fixture, &turn("codex", "switch", "first target"))
        .await
        .unwrap();
    settled(&fixture).await;
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let mut input = turn("codex", "same", "ordinary target text");
    input.provider_switch = Some(serde_json::from_value(json!({"provider":"codex","model":"offline-model","modeId":"bypassPermissions","thinkingOptionId":"high"})).unwrap());
    enqueue(&fixture, vec![input]).await;
    {
        let _guard = fixture
            .runs
            .inner
            .agent_locks
            .lock(fixture.agent.clone())
            .await;
        fixture.runs.promote_queue(&json!({"agentId":fixture.agent,"messageId":"same","activeTurnBehavior":"interrupt"})).await.unwrap();
    }
    drained(&fixture).await;
    let after = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert_eq!(after.provider, "codex");
    assert_eq!(after.extra["model"], "offline-model");
    assert_eq!(after.extra["thinkingOptionId"], "high");
    assert_eq!(after.extra["config"]["model"], "offline-model");
    assert_eq!(
        after.extra["providerResume"],
        before.extra["providerResume"]
    );
    assert_eq!(
        after.extra["previousSessions"],
        before.extra["previousSessions"]
    );
    assert_eq!(
        fixture.logs("prompt").await[2]["text"],
        "ordinary target text"
    );
    assert_eq!(
        rows(&fixture)
            .await
            .iter()
            .filter(|row| row.entry.item["type"] == "provider_switch")
            .count(),
        1
    );
    assert!(
        switch(&fixture, &turn("codex", "direct-same", "must reject"))
            .await
            .is_err()
    );
    assert_eq!(fixture.logs("prompt").await.len(), 3);
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_queued_switch_holds_suffix_and_can_be_withdrawn_without_source_delivery() {
    let fixture = Fixture::new("reject").await;
    source_turn(&fixture).await;
    enqueue(
        &fixture,
        vec![
            turn("codex", "reject", "never source prompt"),
            plain("suffix", "only after withdrawal"),
        ],
    )
    .await;
    {
        let _guard = fixture
            .runs
            .inner
            .agent_locks
            .lock(fixture.agent.clone())
            .await;
        assert!(fixture.runs.promote_queue(&json!({"agentId":fixture.agent,"messageId":"reject","activeTurnBehavior":"interrupt"})).await.is_err());
    }
    let queue = fixture.runs.queue().list(&fixture.agent).await.unwrap();
    assert_eq!(queue.len(), 2);
    assert!(queue.iter().all(|item| item.held && !item.dispatching));
    assert_eq!(
        queue[0].provider_switch.as_ref().unwrap().provider.as_str(),
        "codex"
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    assert!(
        !rows(&fixture)
            .await
            .iter()
            .any(|row| row.entry.item["type"] == "provider_switch")
    );
    {
        let _guard = fixture
            .runs
            .inner
            .agent_locks
            .lock(fixture.agent.clone())
            .await;
        assert_eq!(
            fixture
                .runs
                .withdraw_queue(&json!({"agentId":fixture.agent,"messageId":"reject"}))
                .await
                .unwrap()["withdrawn"],
            true
        );
        fixture.runs.promote_queue(&json!({"agentId":fixture.agent,"messageId":"suffix","activeTurnBehavior":"interrupt"})).await.unwrap();
    }
    drained(&fixture).await;
    let prompts = fixture.logs("prompt").await;
    assert_eq!(prompts.len(), 2);
    assert_eq!(prompts[1]["provider"], "claude");
    assert_eq!(prompts[1]["text"], "only after withdrawal");
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[path = "switch_prefix_tests.rs"]
mod switch_prefix_tests;
