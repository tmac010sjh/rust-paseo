//! PRD §5.4: exercise the native process -> ProviderRuns -> durable writer path.
use super::*;

async fn use_provider(fixture: &Fixture, provider: &'static str) {
    fixture
        .dispatcher
        .storage()
        .agents
        .update(&fixture.agent, move |record| {
            record.provider = provider.into();
            record.extra.remove("providerResume");
            Ok(())
        })
        .await
        .unwrap();
    fixture
        .dispatcher
        .manager()
        .restore_provider(&fixture.agent, provider)
        .await
        .unwrap();
}

async fn wait_idle(fixture: &Fixture) {
    timeout(Duration::from_secs(10), async {
        while fixture
            .dispatcher
            .manager()
            .get(&fixture.agent)
            .await
            .unwrap()
            .phase
            != AgentPhase::Idle
        {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_large_tool_output_does_not_abort_the_live_provider() {
    let fixture = Fixture::new("").await;
    use_provider(&fixture, "pi").await;
    for (index, (size, name)) in [
        (40 * 1024, "read"),
        (256 * 1024, "bash"),
        (512 * 1024, "codemode"),
        (1024 * 1024, "read"),
        (2 * 1024 * 1024, "read"),
        (2 * 1024 * 1024, "bash"),
        (2 * 1024 * 1024, "codemode"),
        (6 * 1024 * 1024, "codemode"),
    ]
    .into_iter()
    .enumerate()
    {
        let gate = fixture.home.path().join(format!("output-gate-{index}"));
        let mut live = fixture
            .runs
            .inner
            .timeline
            .subscribe(&fixture.agent, None)
            .await
            .unwrap();
        fixture.runs.send(&json!({"type":"send_agent_message_request","agentId":fixture.agent,
            "messageId":format!("large-{index}"),"text":format!("tool-output:{size}:{name}:{}", gate.display())})).await.unwrap();
        let item = timeout(Duration::from_secs(20), async {
            loop {
                let wire = live.recv().await.unwrap();
                let event = &wire["payload"]["event"];
                assert_ne!(
                    event["type"], "turn_failed",
                    "large tool output aborted the provider: {event}"
                );
                if event["item"]["type"] == "tool_call" && event["item"]["status"] == "completed" {
                    assert!(
                        serde_json::to_vec(wire.as_ref()).unwrap().len()
                            <= paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES
                    );
                    break event["item"].clone();
                }
            }
        })
        .await
        .unwrap();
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
        let record = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(record.last_status, "running");
        assert!(!record.extra.contains_key("lastError"));
        let detail = &item["detail"];
        let output = if name == "read" {
            &detail["content"]
        } else {
            &detail["output"]
        };
        if size >= 2 * 1024 * 1024 {
            let text = output
                .as_str()
                .expect("oversized result becomes marked text");
            assert!(text.ends_with("[tool output truncated: durable timeline event size limit]"));
            assert!(!text.contains('\u{fffd}'));
        } else {
            let text = output
                .as_str()
                .or_else(|| output["content"][0]["text"].as_str())
                .unwrap();
            assert_eq!(text.len(), size);
        }
        let rows = fixture
            .dispatcher
            .storage()
            .timelines
            .tail(&fixture.agent, 1)
            .await
            .unwrap()
            .rows;
        assert_eq!(rows[0].entry.item, item);
        tokio::fs::write(&gate, b"continue").await.unwrap();
        timeout(Duration::from_secs(10), async {
            let mut continued = false;
            loop {
                let wire = live.recv().await.unwrap();
                let event = &wire["payload"]["event"];
                continued |= event["item"]["text"] == "continued after large tool output";
                assert_ne!(event["type"], "turn_failed", "{event}");
                if event["type"] == "turn_completed" {
                    assert!(continued);
                    break;
                }
            }
        })
        .await
        .unwrap();
        wait_idle(&fixture).await;
        let record = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(record.last_status, "idle");
        assert_eq!(record.extra["attentionReason"], "finished");
        assert!(!record.extra.contains_key("lastError"));
    }
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_failure_details_survive_into_last_error() {
    for provider in ["pi", "claude", "codex"] {
        let fixture = Fixture::new("").await;
        use_provider(&fixture, provider).await;
        let mut live = fixture
            .runs
            .inner
            .timeline
            .subscribe(&fixture.agent, None)
            .await
            .unwrap();
        fixture
            .runs
            .send(
                &json!({"type":"send_agent_message_request","agentId":fixture.agent,
            "messageId":"failed-turn","text":"provider-failure"}),
            )
            .await
            .unwrap();
        let failure = timeout(Duration::from_secs(10), async {
            loop {
                let wire = live.recv().await.unwrap();
                let event = &wire["payload"]["event"];
                if event["type"] == "turn_failed" {
                    break event["error"].clone();
                }
            }
        })
        .await
        .unwrap();
        wait_idle(&fixture).await;
        assert!(
            failure
                .as_str()
                .unwrap()
                .contains(&format!("offline {provider} failure detail")),
            "{failure}"
        );
        let record = fixture
            .dispatcher
            .storage()
            .agents
            .get(&fixture.agent)
            .unwrap();
        assert_eq!(record.last_status, "error");
        assert_eq!(record.extra["lastError"], failure);
        assert_eq!(record.extra["attentionReason"], "error");
        let reopened = Storage::open(fixture.home.path()).await.unwrap();
        assert_eq!(
            reopened.agents.get(&fixture.agent).unwrap().extra["lastError"],
            failure
        );
        fixture.runs.shutdown().await;
        fixture.reaped().await;
        fixture.dispatcher.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timeline_validation_failure_keeps_the_specific_cause() {
    let fixture = Fixture::new("").await;
    use_provider(&fixture, "pi").await;
    let mut live = fixture
        .runs
        .inner
        .timeline
        .subscribe(&fixture.agent, None)
        .await
        .unwrap();
    fixture
        .runs
        .send(
            &json!({"type":"send_agent_message_request","agentId":fixture.agent,
        "messageId":"commit-failure","text":"oversized-stream"}),
        )
        .await
        .unwrap();
    let failure = timeout(Duration::from_secs(10), async {
        loop {
            let wire = live.recv().await.unwrap();
            let event = &wire["payload"]["event"];
            if event["type"] == "turn_failed" {
                break event["error"].clone();
            }
        }
    })
    .await
    .unwrap();
    wait_idle(&fixture).await;
    assert_eq!(
        failure,
        "Provider event could not be committed: Timeline event exceeds byte limit"
    );
    let record = fixture
        .dispatcher
        .storage()
        .agents
        .get(&fixture.agent)
        .unwrap();
    assert_eq!(record.last_status, "error");
    assert_eq!(record.extra["lastError"], failure);
    fixture.runs.shutdown().await;
    fixture.reaped().await;
    fixture.dispatcher.shutdown().await;
}
