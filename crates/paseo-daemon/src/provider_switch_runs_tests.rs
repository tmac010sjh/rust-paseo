//! Internal real-process lifecycle tests. Peers never read credentials or call models.
use super::*;

#[path = "provider_switch_fault_tests.rs"]
mod fault_tests;
#[path = "provider_switch_legacy_tests.rs"]
mod legacy_tests;
#[path = "provider_switch_public_tests.rs"]
mod public_tests;
#[path = "provider_switch_queue_tests.rs"]
mod queue_tests;
#[path = "provider_switch_retry_tests.rs"]
mod retry_tests;

fn turn(provider: &str, message: &str, text: &str) -> QueuedTurn {
    QueuedTurn {
        id: message.into(),
        seq: 0,
        enqueued_at: crate::dispatch::now(),
        text: text.into(),
        message_id: Some(message.into()),
        images: vec![],
        fingerprint: request_fingerprint(&json!({"provider":provider,"text":text})),
        sender: json!({"kind":"user"}),
        held: false,
        dispatching: false,
        urgent: false,
        provider_switch: Some(
            serde_json::from_value(json!({"provider":provider,"modeId":"bypassPermissions"}))
                .unwrap(),
        ),
        session_mode: None,
    }
}

async fn settled(fixture: &Fixture) {
    timeout(Duration::from_secs(10), async {
        loop {
            let phase = fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .phase;
            let finished = fixture
                .runs
                .inner
                .active
                .read(&fixture.agent, |run| {
                    run.is_none_or(|run| run.task.is_finished())
                })
                .await;
            if phase == AgentPhase::Idle && finished {
                return;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn source_turn(fixture: &Fixture) {
    fixture.runs.send(&json!({"type":"send_agent_message_request","agentId":fixture.agent,"messageId":"source","text":"source conversation"})).await.unwrap();
    settled(fixture).await;
}

async fn switch(fixture: &Fixture, turn: &QueuedTurn) -> Result<()> {
    let _guard = fixture
        .runs
        .inner
        .agent_locks
        .lock(fixture.agent.clone())
        .await;
    fixture.runs.switch_first_turn(&fixture.agent, turn).await
}

async fn rows(fixture: &Fixture) -> Vec<paseo_storage::TimelineRow> {
    fixture
        .dispatcher
        .storage()
        .timelines
        .tail(&fixture.agent, 100)
        .await
        .unwrap()
        .rows
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn committed_switch_reuses_prepared_target_and_separates_history_from_user_receipt() {
    for provider in ["codex", "pi"] {
        let fixture = Fixture::new("").await;
        source_turn(&fixture).await;
        let source = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        let from_id = source.extra["providerResume"]["native_id"].clone();
        fixture
            .dispatcher
            .storage()
            .agents
            .update(&fixture.agent, |record| {
                record
                    .extra
                    .insert("model".into(), json!("old-provider-model"));
                record
                    .extra
                    .insert("thinkingOptionId".into(), json!("old-thinking"));
                record
                    .extra
                    .insert("title".into(), json!("Same conversation"));
                Ok(())
            })
            .await
            .unwrap();
        let input = turn(provider, "switch", "  target user text  ");
        switch(&fixture, &input).await.unwrap();
        settled(&fixture).await;
        let target = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(target.provider, provider);
        assert_eq!(target.last_status, "idle");
        assert_eq!(target.extra["providerResume"]["provider"], provider);
        assert_eq!(target.extra["previousSessions"][0]["native_id"], from_id);
        assert!(!target.extra.contains_key("model"));
        assert!(!target.extra.contains_key("thinkingOptionId"));
        assert_eq!(target.extra["title"], "Same conversation");
        assert_eq!(
            fixture
                .dispatcher
                .manager()
                .get(&fixture.agent)
                .await
                .unwrap()
                .provider,
            provider
        );
        let prompts = fixture.logs("prompt").await;
        assert_eq!(prompts.len(), 2);
        assert_eq!(prompts[0]["provider"], "claude");
        assert_eq!(prompts[1]["provider"], provider);
        let actual = prompts[1]["text"].as_str().unwrap();
        assert!(actual.starts_with("<chat-history-summary>"), "{actual}");
        assert!(actual.contains("[User] source conversation"));
        assert!(actual.contains("[Assistant] source conversation"));
        assert!(actual.ends_with("</chat-history-summary>\n\n  target user text"));
        assert_eq!(
            fixture
                .logs("spawn")
                .await
                .iter()
                .filter(|log| log["provider"] == provider)
                .count(),
            1,
            "target must not restart between preparing and first turn"
        );
        let history = rows(&fixture).await;
        let markers = history
            .iter()
            .filter(|row| row.entry.item["type"] == "provider_switch")
            .collect::<Vec<_>>();
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0].entry.item["fromProvider"], "claude");
        assert_eq!(markers[0].entry.item["toProvider"], provider);
        assert_eq!(markers[0].entry.item["context"]["includedItems"], 2);
        assert_eq!(markers[0].entry.item["fromSessionId"], from_id);
        let receipt = history
            .iter()
            .find(|row| row.entry.item["clientMessageId"] == "switch")
            .unwrap();
        assert_eq!(receipt.entry.item["text"], "  target user text  ");
        assert_eq!(receipt.entry.extra["provider"], provider);
        assert!(receipt.seq > markers[0].seq);
        assert!(
            fixture
                .runs
                .inner
                .timeline
                .receipt(&fixture.agent, "switch", &input.fingerprint)
                .await
                .unwrap()
        );
        let control = fixture
            .dispatcher
            .storage()
            .timelines
            .control(&fixture.agent)
            .await
            .unwrap();
        assert!(control.provider_switch.is_none());
        assert_eq!(control.active_segment_start_seq, markers[0].seq);
        if provider == "pi" {
            let file = target.extra["providerResume"]["nativeHandle"].clone();
            assert_ne!(
                file,
                json!(crate::pi_sessions::default_file(
                    fixture.home.path(),
                    &fixture.agent
                ))
            );
            fixture
                .runs
                .send(&json!({"agentId":fixture.agent,"messageId":"next","text":"next turn"}))
                .await
                .unwrap();
            settled(&fixture).await;
            assert_eq!(fixture.logs("prompt").await[2]["session_file"], file);
            assert_eq!(
                fixture
                    .dispatcher
                    .storage()
                    .agents
                    .get(&fixture.agent)
                    .unwrap()
                    .extra["providerResume"]["nativeHandle"],
                file
            );
        }
        fixture.runs.shutdown().await;
        fixture.reaped().await;
        fixture.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_preparation_preserves_source_configuration_and_timeline() {
    let fixture = Fixture::new("reject").await;
    source_turn(&fixture).await;
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    let history = rows(&fixture).await;
    assert!(
        switch(&fixture, &turn("codex", "rejected", "target"))
            .await
            .is_err()
    );
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap()
            .as_ref(),
        before.as_ref()
    );
    assert_eq!(rows(&fixture).await, history);
    assert!(
        fixture
            .dispatcher
            .storage()
            .timelines
            .control(&fixture.agent)
            .await
            .unwrap()
            .provider_switch
            .is_none()
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    assert_eq!(
        fixture.runs.inner.processes.available_permits(),
        fixture.runs.inner.config.max_processes
    );
    fixture.reaped().await;
    fixture.runs.shutdown().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_source_cannot_be_committed_over_by_an_internal_switch() {
    let fixture = Fixture::new("").await;
    fixture
        .runs
        .send(&json!({"agentId":fixture.agent,"messageId":"running","text":"hang"}))
        .await
        .unwrap();
    timeout(Duration::from_secs(5), async {
        while fixture.logs("prompt").await.is_empty()
            || !fixture
                .dispatcher
                .storage()
                .agents
                .get(&fixture.agent)
                .unwrap()
                .extra
                .contains_key("providerResume")
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let before = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert!(
        switch(&fixture, &turn("codex", "busy", "target"))
            .await
            .is_err()
    );
    assert_eq!(
        fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap()
            .as_ref(),
        before.as_ref()
    );
    assert_eq!(
        fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .phase,
        AgentPhase::Running
    );
    assert!(
        !rows(&fixture)
            .await
            .iter()
            .any(|row| row.entry.item["type"] == "provider_switch")
    );
    assert_eq!(fixture.logs("prompt").await.len(), 1);
    fixture.runs.cancel(&fixture.agent).await.unwrap();
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_turn_failure_preserves_target_marker_receipt_and_native_identity() {
    for provider in ["pi", "codex", "claude"] {
        let fixture = Fixture::new(&format!("turn-{provider}")).await;
        // Claude source -> Codex -> Claude also verifies multiple segment boundaries.
        if provider == "claude" {
            switch(&fixture, &turn("codex", "intermediate", "intermediate"))
                .await
                .unwrap();
            settled(&fixture).await;
        }
        let message = turn(provider, "failed-first", "first turn");
        let _ = switch(&fixture, &message).await;
        settled(&fixture).await;
        assert!(fixture.home.path().join("provider-home").is_dir());
        let target = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(target.provider, provider);
        assert_eq!(target.last_status, "error");
        assert_eq!(target.extra["providerResume"]["provider"], provider);
        assert!(
            fixture
                .runs
                .inner
                .timeline
                .receipt(&fixture.agent, "failed-first", &message.fingerprint)
                .await
                .unwrap()
        );
        let history = rows(&fixture).await;
        assert!(
            history
                .iter()
                .any(|row| row.entry.item["type"] == "provider_switch"
                    && row.entry.item["toProvider"] == provider)
        );
        assert!(
            fixture
                .dispatcher
                .storage()
                .timelines
                .control(&fixture.agent)
                .await
                .unwrap()
                .provider_switch
                .is_none()
        );
        fixture.runs.shutdown().await;
        fixture.reaped().await;
        let reopened = paseo_storage::Storage::open(fixture.home.path())
            .await
            .unwrap();
        assert_eq!(
            reopened.agents.get(&fixture.agent).unwrap().provider,
            provider
        );
        assert_eq!(
            reopened.agents.get(&fixture.agent).unwrap().extra["providerResume"],
            target.extra["providerResume"]
        );
        fixture.dispatcher.shutdown().await;
    }
}

#[path = "provider_admission_tests.rs"]
mod provider_admission_tests;

#[path = "switch_rejection_tests.rs"]
mod rejection_tests;

#[path = "prepared_close_tests.rs"]
mod prepared_close_tests;
