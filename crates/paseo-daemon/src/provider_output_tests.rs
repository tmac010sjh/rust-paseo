//! Regression for PRD core §5.4: valid Pi tool output must not fail a turn at 32 KiB.
use super::*;
use crate::provider_runs::ProviderLaunchConfig;
use std::os::unix::fs::PermissionsExt;
use tokio::time::sleep;

fn tool_output(text: &str) -> Value {
    json!({"type":"timeline","provider":"pi","item":{
        "type":"tool_call","callId":"codemode/nested-read","name":"read",
        "status":"completed","error":null,
        "detail":{"type":"read","filePath":"status.json","content":text}
    }})
}

#[tokio::test]
async fn provider_output_admission_keeps_schema_size_and_run_fences() {
    let (_home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"large output"}}),
            "large-output".into(),
        )
        .await
        .unwrap();
    let output = tool_output(&"x".repeat(48 * 1024));
    let published = timeline
        .publish_run(AGENT, token, output.clone())
        .await
        .expect("provider frames above 32 KiB must fit the existing 2 MiB channel");
    assert_eq!(published["payload"]["event"], output);
    assert_eq!(
        timeline
            .publish(AGENT, output.clone())
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST",
        "unscoped injection must retain its smaller budget"
    );
    let before = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
    for invalid in [
        json!({"type":"fake"}),
        tool_output(&"x".repeat(paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)),
        // Fewer characters than the byte budget, but JSON escaping exceeds it.
        tool_output(&"\\".repeat(PROVIDER_EVENT_BYTES / 2)),
    ] {
        assert_eq!(
            timeline
                .publish_run(AGENT, token, invalid)
                .await
                .unwrap_err()
                .code,
            "INVALID_REQUEST"
        );
    }
    let after = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
    assert_eq!(before.rows, after.rows);
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_completed","provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(
        timeline
            .publish_run(AGENT, token, output)
            .await
            .unwrap_err()
            .code,
        "STALE_RUN"
    );
}

#[tokio::test]
async fn large_provider_events_page_in_full_from_hot_and_cold_history() {
    for bytes in [48 * 1024, PROVIDER_EVENT_BYTES] {
        let (home, timeline) = fixture().await;
        let token = timeline
            .begin_run(
                AGENT,
                json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"before"}}),
                "paging".into(),
            )
            .await
            .unwrap();
        let overhead = serde_json::to_vec(&tool_output("")).unwrap().len();
        let output = tool_output(&"x".repeat(bytes - overhead));
        assert_eq!(serde_json::to_vec(&output).unwrap().len(), bytes);
        let mut live = timeline.subscribe(AGENT, None).await.unwrap();
        timeline
            .publish_run(AGENT, token, output.clone())
            .await
            .unwrap();
        let capsule = live.recv_prepared().await.unwrap();
        let subscription = crate::stream_capsule::SubscriptionId::new("large-output");
        let wire: Value = serde_json::from_str(
            &capsule
                .render(&subscription, paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES)
                .expect("admitted provider events must fit their streamed envelope"),
        )
        .unwrap();
        assert_eq!(wire["message"]["payload"]["event"], output);
        if bytes == PROVIDER_EVENT_BYTES {
            let mut oversized = output.clone();
            let text = oversized["item"]["detail"]["content"].as_str().unwrap();
            oversized["item"]["detail"]["content"] = json!(format!("{text}x"));
            let before = timeline.storage.timelines.tail(AGENT, 10).await.unwrap();
            assert_eq!(
                timeline
                    .publish_run(AGENT, token, oversized)
                    .await
                    .unwrap_err()
                    .code,
                "INVALID_REQUEST",
                "one byte past the provider budget must be rejected"
            );
            assert_eq!(
                timeline
                    .storage
                    .timelines
                    .tail(AGENT, 10)
                    .await
                    .unwrap()
                    .rows,
                before.rows
            );
        }
        timeline
            .publish_run(AGENT, token, event("after"))
            .await
            .unwrap();
        timeline
            .finish_run(
                AGENT,
                token,
                json!({"type":"turn_completed","provider":"pi"}),
            )
            .await
            .unwrap();

        let cold = DurableTimeline::new(
            Storage::open(home.path()).await.unwrap(),
            timeline.manager.clone(),
        );
        for reader in [&timeline, &cold] {
            let tail = reader
                .fetch(
                    &json!({"agentId":AGENT,"projection":"canonical","limit":2}),
                    json!({"provider":"pi"}),
                )
                .await
                .unwrap();
            assert_eq!(tail["payload"]["entries"].as_array().unwrap().len(), 1);
            assert_eq!(tail["payload"]["entries"][0]["item"]["text"], "after");
            assert_eq!(tail["payload"]["hasOlder"], true);
            for (direction, cursor) in [("after", 1), ("before", 3)] {
                let page = reader
                    .fetch(
                        &json!({"agentId":AGENT,"projection":"canonical","direction":direction,
                        "limit":2,"cursor":{"epoch":tail["payload"]["epoch"],"seq":cursor}}),
                        json!({"provider":"pi"}),
                    )
                    .await
                    .unwrap();
                let entries = page["payload"]["entries"].as_array().unwrap();
                assert_eq!(entries.len(), 1, "large rows must have their own page");
                assert_eq!(entries[0]["item"], output["item"]);
                assert_eq!(entries[0]["seqStart"], 2);
                assert_eq!(page["payload"]["hasOlder"], true);
                assert_eq!(page["payload"]["hasNewer"], true);
                assert!(
                    serde_json::to_vec(&page).unwrap().len()
                        < paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_large_tool_output_completes_streams_persists_and_resumes() {
    let home = tempfile::tempdir().unwrap();
    let binary = home.path().join("pi-peer");
    tokio::fs::write(
        &binary,
        include_bytes!("../tests/fixtures/pi_large_output.py"),
    )
    .await
    .unwrap();
    tokio::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
        .await
        .unwrap();
    // The original read returned 41,530 characters. Escaping and multi-byte
    // content ensure the regression checks encoded bytes, not character counts.
    let output = "状态 🦀 \"quoted\" \\\n".repeat(3000);
    assert!(serde_json::to_vec(&output).unwrap().len() > 32 * 1024);
    let config = ProviderLaunchConfig {
        pi: binary,
        env: [("OFFLINE_TOOL_OUTPUT".into(), output.clone())].into(),
        max_processes: 2,
        startup_timeout: Duration::from_secs(5),
        shutdown_timeout: Duration::from_millis(50),
        ..Default::default()
    };
    let mut dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
        .await
        .unwrap();
    let created = dispatcher
        .dispatch(
            json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,
        "config":{"provider":"pi","cwd":home.path()}}),
        )
        .await;
    assert_eq!(created["type"], "agent.create.response", "{created}");
    let mut native_resume = None;
    for (i, tool) in ["read", "codemode", "bash", "read"].into_iter().enumerate() {
        if i == 3 {
            dispatcher.shutdown().await;
            drop(dispatcher);
            dispatcher = SessionDispatcher::open_with_providers(home.path(), config.clone())
                .await
                .unwrap();
        }
        let timeline = dispatcher.timeline_for_test();
        let mut live = timeline.subscribe(AGENT, None).await.unwrap();
        let response = dispatcher
            .dispatch(
                json!({"type":"send_agent_message_request","requestId":format!("send-{i}"),
            "agentId":AGENT,"messageId":format!("message-{i}"),"text":tool}),
            )
            .await;
        assert_eq!(response["payload"]["accepted"], true, "{response}");
        let streamed = timeout(Duration::from_secs(10), async {
            let mut streamed = Vec::new();
            loop {
                let wire = live.recv().await.unwrap();
                let event = wire["payload"]["event"].clone();
                let terminal = matches!(
                    event["type"].as_str(),
                    Some("turn_completed" | "turn_failed" | "turn_canceled")
                );
                streamed.push(event);
                if terminal {
                    break;
                }
            }
            streamed
        })
        .await
        .expect("Pi turn must terminate");
        assert_eq!(
            streamed.last().unwrap()["type"],
            "turn_completed",
            "{tool}: {:?}",
            streamed.last()
        );
        assert_eq!(
            streamed
                .iter()
                .filter(|e| e["type"] == "turn_started")
                .count(),
            1
        );
        let tools: Vec<_> = streamed
            .iter()
            .filter(|e| e["item"]["type"] == "tool_call")
            .collect();
        assert_eq!(tools.len(), 3, "start, partial, and final tool events");
        assert_eq!(tools[1]["item"]["status"], "running");
        assert_eq!(tools[2]["item"]["status"], "completed");
        let detail = &tools[2]["item"]["detail"];
        match tool {
            "read" => assert_eq!(detail["content"], output),
            "bash" => assert_eq!(detail["output"], output),
            _ => assert_eq!(detail["output"]["content"][0]["text"], output),
        }
        assert!(streamed.iter().any(|e| e["item"]["text"] == "after-tool"));
        let rows = timeline
            .storage
            .timelines
            .tail(AGENT, 64)
            .await
            .unwrap()
            .rows;
        let persisted = rows
            .iter()
            .rev()
            .find(|r| r.entry.item["type"] == "tool_call")
            .unwrap();
        assert_eq!(persisted.entry.item, tools[2]["item"]);
        let record = timeline.storage.agents.get(AGENT).unwrap();
        assert_eq!(record.last_status, "idle");
        let resume = record.extra["providerResume"].clone();
        assert!(resume["native_id"].is_string());
        assert_eq!(native_resume.get_or_insert_with(|| resume.clone()), &resume);
        // Wait for lifecycle completion before admitting the next prompt.
        // Shutdown below also verifies process cleanup.
        timeout(Duration::from_secs(5), async {
            while crate::manager::AgentPhase::Running
                == dispatcher.manager().get(AGENT).await.unwrap().phase
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }
    dispatcher.shutdown().await;
    let reopened = Storage::open(home.path()).await.unwrap();
    assert_eq!(reopened.agents.get(AGENT).unwrap().last_status, "idle");
    assert_eq!(
        reopened.agents.get(AGENT).unwrap().extra["providerResume"],
        native_resume.unwrap()
    );
    let rows = reopened.timelines.tail(AGENT, 64).await.unwrap().rows;
    assert_eq!(rows.len(), 20);
    assert_eq!(
        rows.iter()
            .filter(|r| r.entry.item["type"] == "user_message")
            .count(),
        4
    );
    assert_eq!(rows.iter().filter(|r| r.entry.item["type"] == "tool_call" && r.entry.item["status"] == "completed").count(), 4);
}
