use super::*;
use std::fs;
use tokio::sync::broadcast::error::TryRecvError;

fn prompt(key: &str) -> Value {
    json!({"type":"timeline","provider":"pi","turnId":key,"item":{
        "type":"user_message","text":key,"clientMessageId":key}})
}

#[tokio::test]
async fn failed_admission_only_receipts_rows_committed_before_registry_failure() {
    timeout(Duration::from_secs(15), async {
        for fail_registry in [false, true] {
            let (home, timeline) = fixture().await;
            timeline.publish(AGENT, event("prefix")).await.unwrap();
            let mut live = timeline.subscribe(AGENT, None).await.unwrap();
            let before = timeline.manager.get(AGENT).await.unwrap();
            let record = timeline.storage.agents.get(AGENT).unwrap();
            let (path, message) = if fail_registry {
                (
                    home.path()
                        .join("agents")
                        .join(paseo_storage::AgentRecord::project_directory(&record.cwd))
                        .join(format!("{AGENT}.json")),
                    "Persistent storage operation failed",
                )
            } else {
                (
                    home.path().join("timelines").join(format!("{AGENT}.jsonl")),
                    "Timeline persistence failed",
                )
            };
            let saved = path.with_extension("saved");
            fs::rename(&path, &saved).unwrap();
            fs::create_dir(&path).unwrap();
            let error = timeline
                .begin_run(AGENT, prompt("old"), "fp".into())
                .await
                .unwrap_err();
            assert_eq!(
                (error.code, error.message.as_ref()),
                ("INTERNAL_ERROR", message)
            );
            let idle = timeline.manager.get(AGENT).await.unwrap();
            assert_eq!(idle.phase, AgentPhase::Idle);
            assert_eq!(idle.revision, before.revision + 2);
            assert_eq!(timeline.storage.agents.get(AGENT).unwrap(), record);
            if fail_registry {
                let wire = live.recv().await.unwrap();
                assert_eq!(wire["payload"]["seq"], 2);
                assert_eq!(wire["payload"]["event"]["item"]["clientMessageId"], "old");
            }
            // No turn_started or terminal should be published for an unstarted run.
            assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
            fs::remove_dir(&path).unwrap();
            fs::rename(&saved, &path).unwrap();
            timeline.cancel_run(AGENT).await.unwrap();
            assert_eq!(timeline.manager.get(AGENT).await.unwrap(), idle);
            assert_eq!(
                timeline.receipt(AGENT, "old", "fp").await.unwrap(),
                fail_registry
            );
            if fail_registry {
                assert_eq!(
                    timeline
                        .receipt(AGENT, "old", "different")
                        .await
                        .unwrap_err()
                        .code,
                    "CONFLICT"
                );
            }
            let next = if fail_registry { "next" } else { "old" };
            let token = timeline
                .begin_run(AGENT, prompt(next), "fp".into())
                .await
                .unwrap();
            let row = live.recv().await.unwrap();
            assert_eq!(row["payload"]["seq"], if fail_registry { 3 } else { 2 });
            assert_eq!(row["payload"]["event"]["item"]["clientMessageId"], next);
            assert_eq!(
                live.recv().await.unwrap()["payload"]["event"]["type"],
                "turn_started"
            );
            timeline.cancel_run(AGENT).await.unwrap();
            let terminal = live.recv().await.unwrap();
            assert_eq!(terminal["payload"]["event"]["type"], "turn_canceled");
            assert_eq!(terminal["payload"]["event"]["turnId"], next);
            assert_eq!(
                timeline
                    .publish_run(AGENT, token, event("late"))
                    .await
                    .unwrap_err()
                    .code,
                "STALE_RUN"
            );
            assert!(matches!(live.receiver.try_recv(), Err(TryRecvError::Empty)));
            timeline.retire(AGENT).await;
            let reopened = Storage::open(home.path()).await.unwrap();
            assert_eq!(reopened.agents.get(AGENT).unwrap().last_status, "idle");
            let rows = reopened.timelines.tail(AGENT, 8).await.unwrap().rows;
            assert_eq!(rows.len(), if fail_registry { 3 } else { 2 });
            assert_eq!(
                rows.iter()
                    .filter(|r| r.entry.item["clientMessageId"] == "old")
                    .count(),
                1
            );
        }
    })
    .await
    .expect("failed admission did not release the writer");
}

#[tokio::test]
async fn title_derivation_ignores_non_prompts_and_preserves_missing_config() {
    for has_prompt in [false, true] {
        let (_home, timeline) = fixture().await;
        timeline
            .storage
            .agents
            .update(AGENT, |r| {
                r.extra.remove("config");
                r.extra.remove("title");
                Ok(())
            })
            .await
            .unwrap();
        let mut context = event("context");
        context["turnId"] = json!("new");
        let mut batch = vec![(context, "context".into())];
        if has_prompt {
            batch.push((prompt("new"), "fp".into()));
        }
        timeline.begin_batch(AGENT, batch).await.unwrap();
        let record = timeline.storage.agents.get(AGENT).unwrap();
        assert_eq!(
            record.extra.get("title").and_then(Value::as_str),
            has_prompt.then_some("new")
        );
        assert!(!record.extra.contains_key("config"));
        timeline.cancel_run(AGENT).await.unwrap();
        assert_eq!(
            timeline.manager.get(AGENT).await.unwrap().phase,
            AgentPhase::Idle
        );
        timeline.retire(AGENT).await;
    }
}

#[test]
fn truncation_keeps_utf8_and_error_shape_without_fabricating_metadata() {
    assert_eq!(DurableTimeline::truncate_utf8("🦀", 4), "🦀");
    assert_eq!(
        DurableTimeline::truncate_utf8(&"🦀".repeat(50), TRUNC_SUFFIX.len() + 3),
        TRUNC_SUFFIX
    );
    for error in [json!({}), json!(["short"]), json!("short"), Value::Null] {
        let mut item = json!({"item":{"error":error}});
        DurableTimeline::collapse_tool_error(&mut item);
        assert_eq!(item["item"]["error"], error);
    }
    for mut value in [
        json!({"type":"turn_started"}),
        json!({"item":{"metadata":null}}),
    ] {
        let original = value.clone();
        DurableTimeline::collapse_tool_detail(&mut value, 8192);
        DurableTimeline::collapse_tool_error(&mut value);
        DurableTimeline::mark_structural_truncation(&mut value);
        assert_eq!(value, original);
    }
    let mut text = json!({"item":{"error":"🦀".repeat(3000)}});
    DurableTimeline::collapse_tool_error(&mut text);
    let message = text["item"]["error"].as_str().unwrap();
    assert!(message.ends_with(TRUNC_SUFFIX));
    assert!(message.len() <= 8192);
    let mut array = json!({"item":{"error":["x".repeat(8192)]}});
    DurableTimeline::collapse_tool_error(&mut array);
    assert_eq!(array["item"]["error"], json!([TRUNC_SUFFIX.trim_start()]));
}
