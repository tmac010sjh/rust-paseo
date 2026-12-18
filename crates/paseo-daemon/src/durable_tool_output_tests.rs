//! PRD §5.4: large results must survive commit, live delivery and cold replay.
use super::*;

fn tool_event(detail: Value) -> Value {
    json!({"type":"timeline","provider":"pi","turnId":"large-output","item":{
        "type":"tool_call","callId":"large-call","name":"offline-tool",
        "status":"completed","detail":detail,"error":null
    }})
}

#[tokio::test]
async fn large_tool_outputs_commit_fanout_and_replay_without_failing_the_run() {
    for kind in ["unknown", "shell", "read"] {
        for size in [
            40 * 1024,
            256 * 1024,
            512 * 1024,
            1024 * 1024,
            2 * 1024 * 1024,
        ] {
            let (home, timeline) = fixture().await;
            let token = timeline
                .begin_run(
                    AGENT,
                    json!({"type":"timeline","provider":"pi",
                "turnId":"large-output","item":{"type":"user_message","text":"read fixture"}}),
                    "large-output".into(),
                )
                .await
                .unwrap();
            let mut live = timeline.subscribe(AGENT, None).await.unwrap();
            // Include escapes, BMP and astral characters: raw UTF-8 length alone
            // cannot determine the durable JSON budget or a safe cut position.
            let pattern = "界🙂x\n\"\\\u{01}";
            let text = pattern.repeat(size / pattern.len()) + &"x".repeat(size % pattern.len());
            assert_eq!(text.len(), size);
            let field = if kind == "read" { "content" } else { "output" };
            let mut detail = match kind {
                "shell" => json!({"type":"shell","command":"offline"}),
                "read" => json!({"type":"read","filePath":"/offline-fixture"}),
                _ => json!({"type":"unknown","input":null,"output":null}),
            };
            detail[field] = json!(text);
            let event = tool_event(detail);
            let serialized_bytes = serde_json::to_vec(&event).unwrap().len();
            assert!(
                serialized_bytes > 32 * 1024,
                "fixture must cross the former 32 KiB hard limit"
            );
            let oversized = serialized_bytes > EVENT_BYTES;
            let wire = timeline.publish_run(AGENT, token, event).await.unwrap();
            assert_eq!(*live.recv().await.unwrap(), wire);
            assert!(
                serde_json::to_vec(&wire).unwrap().len()
                    <= paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES
            );
            let item = &wire["payload"]["event"]["item"];
            let output = item["detail"][field].as_str().unwrap();
            if oversized {
                let prefix = output
                    .strip_suffix(TOOL_OUTPUT_TRUNCATION_MARKER)
                    .expect("explicit truncation marker");
                assert!(text.starts_with(prefix));
                assert!(prefix.len() < text.len());
                assert!(!prefix.contains('\u{fffd}'));
            } else {
                assert_eq!(output, text);
            }
            let rows = timeline
                .storage
                .timelines
                .tail(AGENT, 1)
                .await
                .unwrap()
                .rows;
            assert_eq!(
                rows[0].entry.item, *item,
                "persisted output must match live output"
            );
            assert_eq!(
                timeline.manager.get(AGENT).await.unwrap().phase,
                AgentPhase::Running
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
            assert_eq!(record.extra["attentionReason"], "finished");

            let reopened = DurableTimeline::new(
                Storage::open(home.path()).await.unwrap(),
                timeline.manager.clone(),
            );
            // A fresh subscription forces a full cold replay before paging.
            let cold = reopened.subscribe(AGENT, None).await.unwrap();
            for (reader, epoch) in [(&timeline, &live.epoch), (&reopened, &cold.epoch)] {
                for direction in ["tail", "before", "after"] {
                    let cursor = match direction {
                        "before" => json!({"epoch":epoch,"seq":3}),
                        "after" => json!({"epoch":epoch,"seq":1}),
                        _ => Value::Null,
                    };
                    let mut request = json!({"agentId":AGENT,"projection":"canonical","direction":direction,"limit":1});
                    if !cursor.is_null() {
                        request["cursor"] = cursor;
                    }
                    let page = reader.fetch(&request, json!({})).await.unwrap();
                    assert_eq!(page["payload"]["entries"][0]["item"], *item);
                }
                let projected = reader
                    .fetch(&json!({"agentId":AGENT,"limit":1}), json!({}))
                    .await
                    .unwrap();
                assert_eq!(
                    projected["payload"]["entries"][0]["item"]["callId"],
                    "large-call"
                );
            }
        }
    }
}

#[test]
fn oversized_typed_and_structured_tool_results_fit_the_serialized_budget() {
    let text = "界🙂\n\"\\\u{00}\u{08}\u{0c}\r\t".repeat(300_000);
    let structured = json!({"content":[{"type":"text","text":text}]});
    let cases = [
        (
            json!({"type":"unknown","input":{"path":"fixture"},"output":structured}),
            "output",
            serde_json::to_string(&structured).unwrap(),
        ),
        (
            json!({"type":"search","query":"fixture","content":text}),
            "content",
            text.clone(),
        ),
        (
            json!({"type":"edit","filePath":"fixture","unifiedDiff":text}),
            "unifiedDiff",
            text.clone(),
        ),
        (
            json!({"type":"fetch","url":"https://offline.invalid","result":text}),
            "result",
            text.clone(),
        ),
        (json!({"type":"sub_agent","log":text}), "log", text.clone()),
        (
            json!({"type":"plain_text","text":text}),
            "text",
            text.clone(),
        ),
        (json!({"type":"plan","text":text}), "text", text.clone()),
    ];
    for (detail, field, original) in cases {
        let mut event = tool_event(detail);
        event["item"]["status"] = json!("failed");
        event["item"]["error"] = json!({"message":text});
        let bounded = DurableTimeline::validate_event(event).unwrap();
        assert!(serde_json::to_vec(&bounded).unwrap().len() <= EVENT_BYTES);
        for (value, source) in [
            (&bounded["item"]["detail"][field], &original),
            (&bounded["item"]["error"]["message"], &text),
        ] {
            let prefix = value
                .as_str()
                .unwrap()
                .strip_suffix(TOOL_OUTPUT_TRUNCATION_MARKER)
                .unwrap();
            assert!(source.starts_with(prefix));
            assert!(!prefix.contains('\u{fffd}'));
        }
        // Truncation must remain schema valid and idempotent.
        assert_eq!(
            DurableTimeline::validate_event(bounded.clone()).unwrap(),
            bounded
        );
    }
}

#[test]
fn nested_and_unlisted_detail_payloads_still_fit_the_budget() {
    let text = "界🙂\n\"\\".repeat(200_000);
    // worktree_setup has no single documented result field: its log and the
    // per-command logs are all large, and neither is on the typed hot path.
    let mut setup = tool_event(json!({
        "type":"worktree_setup","worktreePath":"/offline","branchName":"b",
        "log":text,"commands":[]
    }));
    setup["item"]["detail"]["commands"] = json!([
        {"index":1,"command":"cargo test","cwd":"/offline","log":text,"status":"completed","exitCode":0},
    ]);
    let bounded = DurableTimeline::validate_event(setup)
        .unwrap_or_else(|error| panic!("worktree_setup detail budget: {} {}", error.code, error.message));
    assert!(serde_json::to_vec(&bounded).unwrap().len() <= EVENT_BYTES);
    assert!(
        bounded["item"]["detail"]["log"]
            .as_str()
            .unwrap()
            .len()
            < text.len()
    );
    assert!(
        bounded["item"]["detail"]["commands"][0]["log"]
            .as_str()
            .unwrap()
            .len()
            < text.len()
    );
    // The surviving prefix must stay schema-valid and idempotent.
    assert_eq!(
        DurableTimeline::validate_event(bounded.clone()).unwrap(),
        bounded
    );

    // sub_agent actions carry summarised child output outside `log`.
    let mut sub_agent = tool_event(json!({
        "type":"sub_agent","log":"short","actions":[]
    }));
    sub_agent["item"]["detail"]["actions"] = json!((0..8)
        .map(|index| json!({"index":index + 1,"toolName":"read","summary":text}))
        .collect::<Vec<_>>());
    let bounded = DurableTimeline::validate_event(sub_agent)
        .unwrap_or_else(|error| panic!("sub_agent detail budget: {} {}", error.code, error.message));
    assert!(serde_json::to_vec(&bounded).unwrap().len() <= EVENT_BYTES);
    assert_eq!(
        bounded["item"]["detail"]["log"],
        json!("short"),
        "small sibling fields must survive an oversized neighbour"
    );
    assert_eq!(bounded["item"]["detail"]["actions"].as_array().unwrap().len(), 8);
    assert_eq!(
        DurableTimeline::validate_event(bounded.clone()).unwrap(),
        bounded
    );
}

#[test]
fn oversized_string_errors_are_truncated_without_changing_small_structured_outputs() {
    let output = json!({"content":[{"type":"text","text":"small result"}],"exitCode":0});
    let mut event = tool_event(json!({"type":"unknown","input":null,"output":output}));
    event["item"]["status"] = json!("failed");
    event["item"]["error"] = json!("failure detail ".repeat(300_000));

    let bounded = DurableTimeline::validate_event(event).unwrap();
    assert!(serde_json::to_vec(&bounded).unwrap().len() <= EVENT_BYTES);
    assert_eq!(
        bounded["item"]["detail"]["output"],
        json!({"content":[{"type":"text","text":"small result"}],"exitCode":0})
    );
    let error = bounded["item"]["error"].as_str().unwrap();
    assert!(error.ends_with(TOOL_OUTPUT_TRUNCATION_MARKER));
    assert!(error.starts_with("failure detail "));
    assert_eq!(
        DurableTimeline::validate_event(bounded.clone()).unwrap(),
        bounded
    );
}

#[tokio::test]
async fn large_streaming_text_remains_readable_after_restart() {
    let (home, timeline) = fixture().await;
    let text = "x".repeat(1024 * 1024);
    timeline.publish(AGENT, event(&text)).await.unwrap();
    let reopened = DurableTimeline::new(
        Storage::open(home.path()).await.unwrap(),
        timeline.manager.clone(),
    );
    reopened.subscribe(AGENT, None).await.unwrap();
    let page = reopened
        .fetch(
            &json!({"agentId":AGENT,"projection":"canonical","limit":1}),
            json!({}),
        )
        .await
        .unwrap();
    assert_eq!(page["payload"]["entries"][0]["item"]["text"], text);
    reopened
        .publish(AGENT, event("still writable"))
        .await
        .unwrap();
}

