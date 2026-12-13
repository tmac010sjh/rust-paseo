//! Actual prepared Claude file mappings consumed by the durable storage API.
//! SDK differential coverage for these same fork primitives lives beside this
//! test; no query, network, model or production home is used here.
use paseo_providers::{
    claude_transcript::{ClaudeTranscriptStore, TranscriptLimits},
    contract::ConversationRewindCut,
};
use paseo_storage::{
    TimelineClaudeRewindInput, TimelineClaudeSession, TimelineEntry, TimelineRewindCut,
    TimelineStore,
};
use serde_json::{Value, json};

const SOURCE: &str = "00000000-0000-4000-8000-000000000100";
fn id(n: usize) -> String {
    format!("00000000-0000-4000-8000-{n:012}")
}
fn row(n: usize, kind: &str, parent: Option<usize>) -> Value {
    json!({"type":kind,"uuid":id(n),"sessionId":SOURCE,"parentUuid":parent.map(id),"message":{"role":kind,"content":"offline"}})
}
fn receipt(client: &str, turn: &str) -> TimelineEntry {
    serde_json::from_value(json!({"timestamp":"offline","provider":"claude","turnId":turn,"item":{"type":"user_message","messageId":client,"clientMessageId":client,"text":"offline"}})).unwrap()
}
fn session(native_id: &str, cwd: &str) -> TimelineClaudeSession {
    TimelineClaudeSession {
        provider: "claude".into(),
        native_id: native_id.into(),
        cwd: cwd.into(),
    }
}

#[tokio::test]
async fn prepared_file_to_control_redo_to_retirement_preserves_native_identity_across_two_forks() {
    for (queued, batch, fresh) in [
        (false, false, false),
        (true, false, false),
        (true, true, false),
        (false, true, true),
    ] {
        let home = tempfile::tempdir().unwrap();
        let native = home.path().join("native");
        std::fs::create_dir(&native).unwrap();
        let mut source_rows = vec![row(1, "user", None), row(2, "assistant", Some(1))];
        if queued {
            source_rows.push(json!({"type":"attachment","uuid":id(3),"sessionId":SOURCE,"parentUuid":id(2),"attachment":{"type":"queued_command","commandMode":"prompt","source_uuid":id(99),"prompt":"offline"}}));
            source_rows.push(row(4, "assistant", Some(3)));
        }
        source_rows.extend([
            row(5, "user", Some(if queued { 4 } else { 2 })),
            row(6, "assistant", Some(5)),
        ]);
        let bytes = source_rows
            .iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>();
        std::fs::write(native.join(format!("{SOURCE}.jsonl")), &bytes).unwrap();
        let transcript = ClaudeTranscriptStore::open(
            native.clone(),
            home.path().to_owned(),
            TranscriptLimits::default(),
        )
        .await
        .unwrap();
        let timelines = TimelineStore::new(home.path().join("timelines"));
        timelines
            .append("agent", receipt("first", "turn-a"))
            .await
            .unwrap();
        if batch {
            timelines
                .append("agent", receipt("second", "turn-a"))
                .await
                .unwrap();
        }
        if queued {
            timelines.append("agent",serde_json::from_value(json!({"timestamp":"offline","provider":"claude","item":{"type":"user_message","messageId":id(99),"text":"offline"}})).unwrap()).await.unwrap();
        }
        timelines
            .append("agent", receipt("last", "turn-b"))
            .await
            .unwrap();
        let head = timelines.snapshot("agent").await.unwrap().head;
        for (turn, native) in [("turn-a", id(1)), ("turn-b", id(5))] {
            timelines
                .confirm_submitted_prompt("agent", turn, &native, head)
                .await
                .unwrap();
        }
        let original = timelines.snapshot("agent").await.unwrap();
        let native_target = if fresh { id(1) } else { id(5) };
        let (prepared, cut) = transcript
            .read(SOURCE.into())
            .await
            .unwrap()
            .rewind(native_target)
            .await
            .unwrap();
        let target = prepared.persistence().native_id.clone();
        let replay = prepared.prompt_rebind().replay_prompt_ids().to_vec();
        let from_cut = |cut| match cut {
            ConversationRewindCut::AtTarget {} => TimelineRewindCut::AtTarget {},
            ConversationRewindCut::After {
                retained_message_id,
            } => TimelineRewindCut::After {
                retained_message_id,
            },
        };
        timelines
            .begin_rewind("agent", "first", if fresh { "first" } else { "last" })
            .await
            .unwrap();
        let generation = timelines.control("agent").await.unwrap().generation;
        let cwd = home.path().to_str().unwrap();
        let request = TimelineClaudeRewindInput {
            source: session(SOURCE, cwd),
            target: session(&target, cwd),
            fresh: prepared.is_fresh(),
            cut: from_cut(cut),
            prompt_id_map: prepared.prompt_rebind().prompt_id_map().clone(),
            replay_prompt_ids: replay.clone(),
        };
        timelines
            .commit_claude_rewind("agent", "first", head, generation, request)
            .await
            .unwrap();
        prepared.commit();
        timelines.complete_rewind("agent", "first").await.unwrap();
        let snapshot = timelines.snapshot("agent").await.unwrap();
        assert_eq!(
            snapshot
                .replay("claude".into())
                .unwrap()
                .rows()
                .unwrap()
                .len(),
            if fresh {
                0
            } else {
                usize::from(batch) + 1 + usize::from(queued)
            }
        );
        assert_eq!(
            original
                .replay("claude".into())
                .unwrap()
                .rows()
                .unwrap()
                .len(),
            head as usize
        );
        if fresh {
            assert!(replay.is_empty());
            continue;
        }
        assert_eq!(
            transcript
                .read(target.clone())
                .await
                .unwrap()
                .provider_prompt_ids(),
            replay
        );
        // Append one real native prompt to the committed fork and bind its new
        // receipt via the active immutable generation. Then rewind that prompt.
        let file = native.join(format!("{target}.jsonl"));
        let mut fork_bytes = std::fs::read_to_string(&file).unwrap();
        let last: Value = serde_json::from_str(fork_bytes.lines().last().unwrap()).unwrap();
        for (n, kind, parent) in [
            (20, "user", last["uuid"].as_str().unwrap().to_string()),
            (21, "assistant", id(20)),
        ] {
            let mut entry = row(n, kind, None);
            entry["sessionId"] = json!(target);
            entry["parentUuid"] = json!(parent);
            fork_bytes.push_str(&format!("{entry}\n"));
        }
        std::fs::write(&file, &fork_bytes).unwrap();
        timelines
            .append("agent", receipt("next", "turn-next"))
            .await
            .unwrap();
        let head = timelines.snapshot("agent").await.unwrap().head;
        timelines
            .confirm_submitted_prompt("agent", "turn-next", &id(20), head)
            .await
            .unwrap();
        let (second, cut) = transcript
            .read(target.clone())
            .await
            .unwrap()
            .rewind(id(20))
            .await
            .unwrap();
        let second_id = second.persistence().native_id.clone();
        let second_replay = second.prompt_rebind().replay_prompt_ids().to_vec();
        timelines
            .begin_rewind("agent", "second", "next")
            .await
            .unwrap();
        let generation = timelines.control("agent").await.unwrap().generation;
        timelines
            .commit_claude_rewind(
                "agent",
                "second",
                head,
                generation,
                TimelineClaudeRewindInput {
                    source: session(&target, cwd),
                    target: session(&second_id, cwd),
                    fresh: second.is_fresh(),
                    cut: from_cut(cut),
                    prompt_id_map: second.prompt_rebind().prompt_id_map().clone(),
                    replay_prompt_ids: second_replay.clone(),
                },
            )
            .await
            .unwrap();
        second.commit();
        let reopened = TimelineStore::new(home.path().join("timelines"));
        reopened.complete_rewind("agent", "second").await.unwrap();
        let final_snapshot = reopened.snapshot("agent").await.unwrap();
        let visible = final_snapshot
            .replay("claude".into())
            .unwrap()
            .rows()
            .unwrap();
        assert_eq!(visible.len(), usize::from(batch) + 1 + usize::from(queued));
        let mut retained_ids = Vec::new();
        final_snapshot
            .scan(|row| {
                if visible
                    .iter()
                    .any(|entry| entry["item"]["messageId"] == row.entry.item["messageId"])
                {
                    let id = row.entry.extra["providerMessageId"]
                        .as_str()
                        .unwrap()
                        .to_string();
                    if retained_ids.last() != Some(&id) {
                        retained_ids.push(id);
                    }
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(retained_ids, second_replay);
        assert_eq!(
            transcript
                .read(second_id)
                .await
                .unwrap()
                .provider_prompt_ids(),
            retained_ids
        );
        assert_eq!(std::fs::read_to_string(file).unwrap(), fork_bytes);
        assert_eq!(
            std::fs::read_to_string(native.join(format!("{SOURCE}.jsonl"))).unwrap(),
            bytes
        );
    }
}
