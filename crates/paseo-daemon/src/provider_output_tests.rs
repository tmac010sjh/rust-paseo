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
async fn incomplete_tool_failure_persists_reconciliation_without_archiving_or_restarting() {
    let (home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({
                "type":"timeline",
                "provider":"pi",
                "turnId":"responses-turn",
                "item":{"type":"user_message","text":"write a file"}
            }),
            "responses-incomplete-tool".into(),
        )
        .await
        .unwrap();
    let recovery = json!({"phase":"execution_result","streamEnd":"eof","stopReason":"error"});
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_failed","provider":"pi","turnId":"responses-turn",
                "code":"INCOMPLETE_TOOL_CALL","error":paseo_providers::PiToolRecovery::MESSAGE,
                "diagnostic":recovery.to_string()}),
        )
        .await
        .unwrap();

    let record = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "error");
    assert!(
        record.archived_at.is_none(),
        "failed recovery must keep the agent resumable"
    );
    assert_eq!(
        record.metadata["paseo.lastFailure"]["code"],
        "INCOMPLETE_TOOL_CALL"
    );
    assert_eq!(record.metadata["paseo.lastFailure"]["recovery"], recovery);
    assert!(
        record.extra["lastError"]
            .as_str()
            .unwrap()
            .contains("INCOMPLETE_TOOL_CALL")
    );
    assert_eq!(
        record.extra["providerRecovery"]["kind"],
        "incomplete_tool_call"
    );
    assert_eq!(record.extra["providerRecovery"]["recoverable"], true);
    assert_eq!(record.extra["providerRecovery"]["provider"], "pi");
    assert_eq!(record.extra["providerRecovery"]["turnId"], "responses-turn");
    assert_eq!(
        record.extra["providerRecovery"]["executionResult"],
        "unconfirmed"
    );
    assert_eq!(
        record.extra["providerRecovery"]["retryPolicy"],
        "manual_reconcile"
    );

    let reopened = Storage::open(home.path()).await.unwrap();
    let durable = reopened.agents.get(AGENT).unwrap();
    assert_eq!(
        durable.extra["providerRecovery"],
        record.extra["providerRecovery"]
    );
    assert!(durable.archived_at.is_none());

    let manual_token = timeline
        .begin_run(
            AGENT,
            json!({
                "type":"timeline",
                "provider":"pi",
                "turnId":"manual-reconcile-turn",
                "item":{"type":"user_message","text":"reconcile the write result first"}
            }),
            "manual-reconcile-next-run".into(),
        )
        .await
        .unwrap();
    let after_new_run = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(
        after_new_run.extra["providerRecovery"], durable.extra["providerRecovery"],
        "starting another run must not discard an unconfirmed write outcome"
    );

    // A later non-tool provider failure is a different class and must not carry
    // the old manual reconciliation instruction forward.
    timeline
        .finish_run(
            AGENT,
            manual_token,
            json!({
                "type":"turn_failed",
                "provider":"pi",
                "error":"provider protocol rejected the next request; code=INCOMPLETE_TOOL_CALL; phase=execution_result; PRIVATE"
            }),
        )
        .await
        .unwrap();
    let ordinary = timeline.storage.agents.get(AGENT).unwrap();
    assert!(!ordinary.extra.contains_key("providerRecovery"));
    assert_eq!(
        ordinary.metadata["paseo.lastFailure"]["code"],
        "PROVIDER_PROTOCOL_ERROR"
    );
    assert!(!ordinary.extra["lastError"].to_string().contains("PRIVATE"));
}

/// Exercise actual subprocess EOF through provider runs, durable state and resume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pi_truncated_tool_eof_preserves_agent_and_resumes_without_write_replay() {
    for phase in ["arguments", "tool_call_completion", "execution_result"] {
        let home = tempfile::tempdir().unwrap();
        let binary = home.path().join("pi-incomplete-peer");
        tokio::fs::write(
            &binary,
            include_bytes!("../tests/fixtures/pi_incomplete_tool.py"),
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
            .await
            .unwrap();
        let marker = home.path().join("write-count");
        let config = ProviderLaunchConfig {
            pi: binary,
            env: [("OFFLINE_WRITE_MARKER".into(), marker.display().to_string())].into(),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_millis(50),
            ..Default::default()
        };
        let dispatcher = SessionDispatcher::open_with_providers(home.path(), config)
            .await
            .unwrap();
        let created = dispatcher
            .dispatch(json!({
                "type":"agent.create.request", "requestId":"create", "agentId":AGENT,
                "config":{"provider":"pi", "cwd":home.path()}
            }))
            .await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let timeline = dispatcher.timeline_for_test();
        let mut resume = None;
        for (index, prompt) in [phase, "reconciled"].into_iter().enumerate() {
            let mut live = timeline.subscribe(AGENT, None).await.unwrap();
            let response = dispatcher
                .dispatch(json!({
                    "type":"send_agent_message_request", "requestId":format!("send-{index}"),
                    "agentId":AGENT, "messageId":format!("message-{index}"), "text":prompt
                }))
                .await;
            assert_eq!(response["payload"]["accepted"], true, "{response}");
            let terminal = timeout(Duration::from_secs(15), async {
                loop {
                    let wire = live.recv().await.unwrap();
                    let event = wire["payload"]["event"].clone();
                    if matches!(
                        event["type"].as_str(),
                        Some("turn_failed" | "turn_completed" | "turn_canceled")
                    ) {
                        break event;
                    }
                }
            })
            .await
            .expect("EOF and explicit followup must both settle");
            let expected = if index == 0 {
                "turn_failed"
            } else {
                "turn_completed"
            };
            assert_eq!(terminal["type"], expected, "{phase}: {terminal}");
            timeout(Duration::from_secs(5), async {
                while dispatcher.manager().get(AGENT).await.unwrap().phase
                    == crate::manager::AgentPhase::Running
                {
                    sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            let record = timeline.storage.agents.get(AGENT).unwrap();
            assert!(record.archived_at.is_none());
            let native = record.extra["providerResume"].clone();
            assert!(native["native_id"].is_string(), "{record:?}");
            assert_eq!(resume.get_or_insert_with(|| native.clone()), &native);
            if index == 0 {
                let recovery = &record.extra["providerRecovery"];
                assert_eq!(recovery["phase"], phase, "{recovery}");
                assert_eq!(terminal["code"], "INCOMPLETE_TOOL_CALL");
                assert_eq!(recovery["streamEnd"], "eof");
                assert_eq!(recovery["turnId"], terminal["turnId"]);
                assert_eq!(
                    record.metadata["paseo.lastFailure"]["code"],
                    "INCOMPLETE_TOOL_CALL"
                );
                for diagnostic in [&terminal, recovery, &record.metadata["paseo.lastFailure"]] {
                    let serialized = diagnostic.to_string();
                    for forbidden in [
                        "call-write",
                        "out.txt",
                        "PRIVATE",
                        "Responses stream truncated",
                    ] {
                        assert!(!serialized.contains(forbidden));
                    }
                }
                assert_eq!(recovery["stopReason"], "error");
                assert_eq!(recovery["retryPolicy"], "manual_reconcile");
                assert_eq!(recovery["executionResult"], "unconfirmed");
                let reopened = Storage::open(home.path()).await.unwrap();
                assert_eq!(
                    reopened.agents.get(AGENT).unwrap().extra["providerRecovery"],
                    *recovery
                );
            } else {
                assert_eq!(record.last_status, "idle");
                assert!(!record.extra.contains_key("providerRecovery"));
            }
        }
        dispatcher.shutdown().await;
        let writes = tokio::fs::read_to_string(marker).await.unwrap_or_default();
        assert_eq!(
            writes.lines().count(),
            usize::from(phase == "execution_result"),
            "explicit reconciliation must not replay the uncertain write"
        );
        let reopened = Storage::open(home.path()).await.unwrap();
        let record = reopened.agents.get(AGENT).unwrap();
        assert_eq!(record.last_status, "idle");
        assert!(record.archived_at.is_none());
    }
}

#[tokio::test]
async fn provider_output_admission_keeps_schema_size_and_run_fences() {
    assert_admission_invariants().await;
}

/// Provider-scoped events keep the wider budget, but a single tool result that
/// still overruns it must be truncated and admitted instead of failing the turn
/// (PRD core §5.4 / bug-20261216-6fab6f acceptance 2).
#[tokio::test]
async fn extreme_provider_tool_output_is_truncated_and_admitted() {
    let (_home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({ "type":"timeline", "provider":"pi",
            "item":{"type":"user_message","text":"extreme output"} }),
            "extreme-output".into(),
        )
        .await
        .unwrap();
    for (label, text) in [
        // Far beyond the provider budget in raw bytes.
        ("8 MiB ascii", "x".repeat(8 * 1024 * 1024)),
        // Half the character count of the previous case, but every character
        // expands to two bytes once JSON-escaped.
        ("escaped", "\\".repeat(PROVIDER_EVENT_BYTES)),
        // Multi-byte content: the cut must land on a UTF-8 char boundary.
        ("multibyte", "界🙂\"\\\n".repeat(400_000)),
    ] {
        let published = timeline
            .publish_run(AGENT, token, tool_output(&text))
            .await
            .unwrap_or_else(|error| panic!("{label}: {}", error.message));
        let event = &published["payload"]["event"];
        assert_eq!(event["item"]["status"], "completed");
        let content = event["item"]["detail"]["content"]
            .as_str()
            .expect("oversized tool result stays a string");
        assert!(
            serde_json::to_vec(event).unwrap().len() <= PROVIDER_EVENT_BYTES,
            "{label}: admitted event must fit the provider budget"
        );
        assert!(content.len() < text.len(), "{label}: must be shortened");
        assert!(
            content.ends_with("[truncated by rust-paseo]"),
            "{label}: truncation must be visible"
        );
        let prefix = content
            .strip_suffix("\n...[truncated by rust-paseo]")
            .expect("marker");
        assert!(text.starts_with(prefix), "{label}: prefix must be intact");
        assert!(
            !prefix.contains('\u{fffd}'),
            "{label}: no replacement chars"
        );
    }
    // The run survives every oversized result and still accepts the next prompt.
    assert_eq!(
        timeline
            .publish_run(AGENT, token, event("after extreme output"))
            .await
            .unwrap()["payload"]["event"]["item"]["text"],
        "after extreme output"
    );
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_completed","provider":"pi"}),
        )
        .await
        .unwrap();
    let record = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "idle");
    assert!(!record.extra.contains_key("lastError"));
}

async fn assert_admission_invariants() {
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
    // Only genuinely invalid events are refused now: over-budget tool results
    // are truncated and admitted, so they must not appear here.
    assert_eq!(
        timeline
            .publish_run(AGENT, token, json!({"type":"fake"}))
            .await
            .unwrap_err()
            .code,
        "INVALID_REQUEST"
    );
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
            // One byte past the budget: the next event must fit by truncating
            // rather than rejecting, and the neighboring rows stay untouched.
            let mut oversized = output.clone();
            let text = oversized["item"]["detail"]["content"].as_str().unwrap();
            oversized["item"]["detail"]["content"] = json!(format!("{text}x"));
            let admitted = timeline
                .publish_run(AGENT, token, oversized)
                .await
                .expect("over-budget provider tool result is truncated, not refused");
            let admitted = &admitted["payload"]["event"];
            assert!(serde_json::to_vec(admitted).unwrap().len() <= PROVIDER_EVENT_BYTES);
            assert!(
                admitted["item"]["detail"]["content"]
                    .as_str()
                    .unwrap()
                    .ends_with("\n...[truncated by rust-paseo]")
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

#[tokio::test]
async fn canonical_after_stops_at_first_nonfitting_row_even_on_cold_replay() {
    async fn check_pages(timeline: &DurableTimeline) {
        let epoch = timeline.subscribe(AGENT, None).await.unwrap().epoch.clone();
        let mut cursor = json!({"epoch":epoch,"seq":0});
        for expected in [&[1_u64][..], &[2, 3]] {
            let page = timeline
                .fetch(
                    &json!({"agentId":AGENT,"projection":"canonical","direction":"after",
                        "cursor":cursor,"limit":10}),
                    json!({"provider":"pi"}),
                )
                .await
                .unwrap();
            let payload = &page["payload"];
            let sequences: Vec<_> = payload["entries"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["seqStart"].as_u64().unwrap())
                .collect();
            assert_eq!(sequences, expected);
            cursor = payload["endCursor"].clone();
            assert_eq!(cursor["seq"], *expected.last().unwrap());
        }
    }

    let (home, timeline) = fixture().await;
    // Two 24 KiB rows cannot share the 40 KiB page. The third row would
    // fit next to the first, but its cursor would skip the second row.
    let large = event(&"x".repeat(24 * 1024));
    for row in [large.clone(), large.clone(), event("small")] {
        timeline.publish(AGENT, row).await.unwrap();
    }
    check_pages(&timeline).await;
    for _ in 0..=HISTORY_BYTES / (24 * 1024) {
        timeline.publish(AGENT, large.clone()).await.unwrap();
    }
    check_pages(&timeline).await;
    let reopened = DurableTimeline::new(
        Storage::open(home.path()).await.unwrap(),
        timeline.manager.clone(),
    );
    check_pages(&reopened).await;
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

/// Acceptance 3: the reported sizes from the incident (40 KB / 256 KB / 2 MB)
/// must all be admitted, and the run must survive every one of them.
#[tokio::test]
async fn tool_output_at_incident_sizes_keeps_the_run_alive() {
    for (label, bytes, verbatim) in [
        ("40 KB", 40 * 1024, true),
        ("256 KB", 256 * 1024, true),
        ("512 KB", 512 * 1024, true),
        ("1 MiB", 1024 * 1024, true),
        ("2 MB", 2 * 1024 * 1024, false),
    ] {
        let (_home, timeline) = fixture().await;
        let token = timeline
            .begin_run(
                AGENT,
                json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"sized"}}),
                format!("sized-{label}"),
            )
            .await
            .unwrap();
        let text = "a".repeat(bytes);
        let published = timeline
            .publish_run(AGENT, token, tool_output(&text))
            .await
            .unwrap_or_else(|error| panic!("{label}: {}", error.message));
        let admitted = &published["payload"]["event"];
        assert!(
            DurableTimeline::encoded_len(admitted) <= PROVIDER_EVENT_BYTES,
            "{label}"
        );
        let content = admitted["item"]["detail"]["content"].as_str().unwrap();
        if verbatim {
            assert_eq!(content, text, "{label}: fits the channel untouched");
        } else {
            assert!(content.len() < text.len(), "{label}: shortened");
            assert!(
                content.ends_with("[truncated by rust-paseo]"),
                "{label}: marker"
            );
        }
        // The turn still accepts the next event and finishes cleanly.
        timeline
            .publish_run(AGENT, token, event("still running"))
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
        let record = timeline.storage.agents.get(AGENT).unwrap();
        assert_eq!(record.last_status, "idle", "{label}");
        assert!(!record.extra.contains_key("lastError"), "{label}");
    }
}

/// A codemode (`unknown`) detail carries an arbitrary nested JSON payload, so a
/// fixed key list can never bound it. It must be truncated, not refused.
#[tokio::test]
async fn unknown_detail_payload_is_truncated_instead_of_refused() {
    let (_home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"codemode"}}),
            "codemode".into(),
        )
        .await
        .unwrap();
    for (label, payload) in [
        (
            "nested text",
            json!({"content":[{"type":"text","text":"界🙂".repeat(400_000)}]}),
        ),
        (
            "wide array",
            json!({"files":(0..120_000).map(|i| json!({"i":i,"path":"p"})).collect::<Vec<_>>()}),
        ),
    ] {
        let advertised = json!({"type":"timeline","provider":"pi","item":{
            "type":"tool_call","callId":"codemode/run","name":"codemode",
            "status":"completed","error":null,
            "detail":{"type":"unknown","input":{"code":"run()"},"output":payload}
        }});
        assert!(
            DurableTimeline::encoded_len(&advertised) > PROVIDER_EVENT_BYTES,
            "{label}: fixture must exercise truncation"
        );
        let published = timeline
            .publish_run(AGENT, token, advertised)
            .await
            .unwrap_or_else(|error| panic!("{label}: {}", error.message));
        let admitted = &published["payload"]["event"];
        assert_eq!(admitted["item"]["status"], "completed", "{label}");
        assert!(
            DurableTimeline::encoded_len(admitted) <= PROVIDER_EVENT_BYTES,
            "{label}: admitted event must fit the provider budget"
        );
        assert!(
            !admitted["item"]["detail"]["output"].is_null(),
            "{label}: detail survives in some form"
        );
        match label {
            "nested text" => assert!(
                admitted["item"]["detail"]["output"]["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .ends_with("[truncated by rust-paseo]"),
                "UTF-8 output keeps its truncation marker"
            ),
            "wide array" => assert_eq!(
                admitted["item"]["metadata"]["rustPaseoTruncationMarker"],
                "...[truncated by rust-paseo]",
                "structural output keeps a truncation marker"
            ),
            _ => unreachable!(),
        }
    }
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_completed","provider":"pi"}),
        )
        .await
        .unwrap();
    assert_eq!(
        timeline.storage.agents.get(AGENT).unwrap().last_status,
        "idle"
    );
}

/// A structured error can be huge even when every individual value is small.
/// Keep its object shape and a visible marker instead of allowing it to fail the
/// provider turn after the detail fallback has already run.
#[tokio::test]
async fn oversized_structured_tool_error_is_truncated_and_admitted() {
    let (_home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"structured error"}}),
            "structured-error".into(),
        )
        .await
        .unwrap();
    let error: serde_json::Map<String, Value> = (0..120_000)
        .map(|index| (format!("field-{index}"), json!(index)))
        .collect();
    let oversized_event = json!({"type":"timeline","provider":"pi","item":{
        "type":"tool_call","callId":"structured-error","name":"codemode",
        "status":"failed","detail":{"type":"unknown","input":{},"output":{}},
        "error":error
    }});
    assert!(DurableTimeline::encoded_len(&oversized_event) > PROVIDER_EVENT_BYTES);
    let admitted = timeline
        .publish_run(AGENT, token, oversized_event)
        .await
        .expect("structured tool error must be admitted");
    let admitted = &admitted["payload"]["event"];
    assert!(DurableTimeline::encoded_len(admitted) <= PROVIDER_EVENT_BYTES);
    assert_eq!(
        admitted["item"]["error"]["message"],
        TRUNC_SUFFIX.trim_start()
    );
    timeline
        .publish_run(AGENT, token, event("after structured error"))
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
}

/// Acceptance 3: `lastError` must carry the provider's real cause, even when the
/// provider writes an oversized error string. Retain its exit code, not
/// the provider's arbitrary text or a generic fallback.
#[tokio::test]
async fn oversized_turn_error_keeps_the_real_cause() {
    let (_home, timeline) = fixture().await;
    let token = timeline
        .begin_run(
            AGENT,
            json!({"type":"timeline","provider":"pi","item":{"type":"user_message","text":"boom"}}),
            "boom".into(),
        )
        .await
        .unwrap();
    let cause = format!(
        "pi exited 137 while running read: {}",
        "d".repeat(80 * 1024)
    );
    timeline
        .finish_run(
            AGENT,
            token,
            json!({"type":"turn_failed","provider":"pi","error":cause}),
        )
        .await
        .expect("an oversized error string must not fail the finish");
    let record = timeline.storage.agents.get(AGENT).unwrap();
    assert_eq!(record.last_status, "error");
    let last_error = record.extra["lastError"].as_str().unwrap();
    assert_ne!(last_error, "Provider turn failed");
    assert!(last_error.contains("PROVIDER_EXITED"));
    assert!(last_error.contains("exit code 137"));
    assert_eq!(record.metadata["paseo.lastFailure"]["exitCode"], 137);
    assert!(!last_error.contains("while running read"));
}
