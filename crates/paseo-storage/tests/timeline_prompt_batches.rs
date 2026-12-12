//! Proven bundled native prompts, compat PRD §52. All homes are isolated.
use paseo_storage::{TimelineEntry, TimelineRewindCut, TimelineStore};
use serde_json::{Value, json};
use std::fs;

const AGENT: &str = "offline-batch";
fn entry(turn: &str, id: &str) -> TimelineEntry {
    serde_json::from_value(
        json!({"provider":"claude","turnId":turn,"timestamp":"offline",
        "item":{"type":"user_message","messageId":id,"clientMessageId":id,"text":"offline"}}),
    )
    .unwrap()
}
fn sidecar(home: &std::path::Path) -> std::path::PathBuf {
    home.join(format!("{AGENT}.prompts.json"))
}

#[tokio::test]
async fn released_batch_enrichment_recovery_and_normalized_native_cuts_match() {
    let oracle: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/prompt-batch-oracle.json"
    ))
    .unwrap();
    for case in oracle["cases"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for row in case["entries"].as_array().unwrap() {
            store
                .append(AGENT, serde_json::from_value(row.clone()).unwrap())
                .await
                .unwrap();
        }
        let head = case["entries"].as_array().unwrap().len() as u64;
        let before = store.snapshot(AGENT).await.unwrap();
        let source = fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap();
        for group in case["groups"].as_array().unwrap() {
            for _ in 0..2 {
                assert!(
                    store
                        .confirm_submitted_prompt(
                            AGENT,
                            group["turnId"].as_str().unwrap(),
                            group["providerMessageId"].as_str().unwrap(),
                            head
                        )
                        .await
                        .unwrap()
                );
            }
        }
        let confirmed = fs::read(sidecar(home.path())).unwrap();
        assert_eq!(
            fs::read(home.path().join(format!("{AGENT}.jsonl"))).unwrap(),
            source
        );
        before
            .scan(|row| {
                assert!(!row.entry.extra.contains_key("providerMessageId"));
                Ok(())
            })
            .unwrap();
        let reopened = TimelineStore::new(home.path());
        for step in case["judgments"].as_array().unwrap() {
            let target = step["target"].as_str().unwrap();
            let intent = reopened.begin_rewind(AGENT, "test", target).await.unwrap();
            let group = case["groups"]
                .as_array()
                .unwrap()
                .iter()
                .find(|group| {
                    group["members"]
                        .as_array()
                        .unwrap()
                        .contains(&json!(target))
                })
                .unwrap();
            assert_eq!(intent.target_seq, group["startSeq"].as_u64().unwrap());
            let history = serde_json::from_value(step["history"].clone()).unwrap();
            assert_eq!(
                serde_json::to_value(reopened.judge_rewind(AGENT, "test", history).await.unwrap())
                    .unwrap(),
                step["value"],
                "{step}"
            );
            reopened.abandon_rewind(AGENT, "test").await.unwrap();
        }
        for step in case["boundaries"].as_array().unwrap() {
            reopened
                .begin_rewind(AGENT, "test", step["target"].as_str().unwrap())
                .await
                .unwrap();
            reopened
                .record_rewind_cut(
                    AGENT,
                    "test",
                    serde_json::from_value(step["cut"].clone()).unwrap(),
                )
                .await
                .unwrap();
            let result = reopened.rewind_retire_from_seq(AGENT, "test").await;
            if step.get("error").is_some() {
                assert!(result.is_err(), "{step}");
            } else {
                assert_eq!(result.unwrap().unwrap(), step["retireFromSeq"], "{step}");
            }
            reopened.abandon_rewind(AGENT, "test").await.unwrap();
        }
        assert_eq!(fs::read(sidecar(home.path())).unwrap(), confirmed);
    }
}

#[tokio::test]
async fn retaining_a_native_batch_keeps_every_member_and_targeting_a_member_retires_the_whole_batch()
 {
    for cut in [
        TimelineRewindCut::After {
            retained_message_id: Some("native-batch".into()),
        },
        TimelineRewindCut::AtTarget {},
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for (turn, id) in [
            ("first", "a"),
            ("batch", "b"),
            ("batch", "c"),
            ("last", "d"),
        ] {
            store.append(AGENT, entry(turn, id)).await.unwrap();
        }
        for turn in ["first", "batch", "last"] {
            store
                .confirm_submitted_prompt(AGENT, turn, &format!("native-{turn}"), 4)
                .await
                .unwrap();
        }
        let target = if matches!(cut, TimelineRewindCut::AtTarget {}) {
            "c"
        } else {
            "d"
        };
        let intent = store.begin_rewind(AGENT, "test", target).await.unwrap();
        assert_eq!(intent.target_seq, if target == "c" { 2 } else { 4 });
        store.record_rewind_cut(AGENT, "test", cut).await.unwrap();
        let retirement = store.complete_rewind(AGENT, "test").await.unwrap().unwrap();
        assert_eq!(
            retirement.retire_from_seq,
            if target == "c" { 2 } else { 4 }
        );
        let reopened = TimelineStore::new(home.path());
        let rows = reopened
            .snapshot(AGENT)
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .rows()
            .unwrap();
        let ids: Vec<_> = rows
            .iter()
            .map(|row| row["item"]["messageId"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            if target == "c" {
                vec!["a"]
            } else {
                vec!["a", "b", "c"]
            }
        );
        // An unchanged retained batch is still usable as one native prompt.
        if target == "d" {
            reopened.begin_rewind(AGENT, "second", "c").await.unwrap();
            assert_eq!(
                serde_json::to_value(
                    reopened
                        .judge_rewind(
                            AGENT,
                            "second",
                            vec!["native-first".into(), "native-batch".into()]
                        )
                        .await
                        .unwrap()
                )
                .unwrap(),
                json!({"kind":"unchanged"})
            );
        }
    }
}

#[tokio::test]
async fn invalid_batches_and_uuid_reuse_never_partially_confirm_receipts() {
    for scenario in [
        "duplicate-client",
        "duplicate-message",
        "different-provider",
        "noncontiguous",
        "missing-client",
        "partial-binding",
        "other-turn-uuid",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        let first = entry("batch", "a");
        let mut second = entry("batch", "b");
        match scenario {
            "duplicate-client" => second.item["clientMessageId"] = json!("a"),
            "duplicate-message" => second.item["messageId"] = json!("a"),
            "different-provider" => {
                second.extra.insert("provider".into(), json!("codex"));
            }
            "missing-client" => {
                second
                    .item
                    .as_object_mut()
                    .unwrap()
                    .remove("clientMessageId");
            }
            "partial-binding" => {
                second
                    .extra
                    .insert("providerMessageId".into(), json!("native-batch"));
            }
            _ => {}
        }
        store.append(AGENT, first).await.unwrap();
        if scenario == "noncontiguous" {
            store.append(AGENT, entry("other", "gap")).await.unwrap();
        }
        store.append(AGENT, second).await.unwrap();
        if scenario == "other-turn-uuid" {
            store.append(AGENT, entry("other", "z")).await.unwrap();
            store
                .confirm_submitted_prompt(AGENT, "other", "native-batch", 3)
                .await
                .unwrap();
        }
        let head = store.snapshot(AGENT).await.unwrap().head;
        let before = fs::read(sidecar(home.path())).ok();
        assert!(
            store
                .confirm_submitted_prompt(AGENT, "batch", "native-batch", head)
                .await
                .is_err(),
            "{scenario}"
        );
        assert_eq!(fs::read(sidecar(home.path())).ok(), before, "{scenario}");
    }
}

#[tokio::test]
async fn malformed_or_partial_batch_sidecars_cannot_supply_complete_recovery_evidence() {
    for scenario in [
        "unmarked",
        "short",
        "wrong-start",
        "wrong-native",
        "wrong-turn",
        "gap",
        "missing-member",
        "different-provider",
        "duplicate-client",
        "forged-source",
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for id in ["a", "b", "c"] {
            store.append(AGENT, entry("batch", id)).await.unwrap();
        }
        store
            .confirm_submitted_prompt(AGENT, "batch", "native", 3)
            .await
            .unwrap();
        let pinned = store.snapshot(AGENT).await.unwrap();
        let path = sidecar(home.path());
        let mut bindings: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        match scenario {
            "unmarked" => {
                for binding in bindings.as_object_mut().unwrap().values_mut() {
                    binding.as_object_mut().unwrap().remove("batchStartSeq");
                }
            }
            "short" => {
                bindings.as_object_mut().unwrap().remove("2");
                bindings.as_object_mut().unwrap().remove("3");
            }
            "wrong-start" => bindings["2"]["batchStartSeq"] = json!(2),
            "wrong-native" => bindings["2"]["providerMessageId"] = json!("foreign"),
            "wrong-turn" => bindings["2"]["turnId"] = json!("foreign"),
            "gap" | "missing-member" => {
                bindings
                    .as_object_mut()
                    .unwrap()
                    .remove(if scenario == "gap" { "2" } else { "3" });
            }
            _ => {
                let source_path = home.path().join(format!("{AGENT}.jsonl"));
                let mut source: Vec<Value> = fs::read_to_string(&source_path)
                    .unwrap()
                    .lines()
                    .map(|s| serde_json::from_str(s).unwrap())
                    .collect();
                match scenario {
                    "different-provider" => source[1]["provider"] = json!("codex"),
                    "duplicate-client" => source[1]["item"]["clientMessageId"] = json!("a"),
                    "forged-source" => source[1]["providerPromptBatchStartSeq"] = json!(1),
                    _ => unreachable!(),
                }
                // Even an internally consistent hash cannot certify an invalid batch.
                bindings["2"]["sourceFingerprint"] =
                    json!(paseo_storage::request_fingerprint(&source[1]));
                fs::write(
                    source_path,
                    source.iter().map(|r| format!("{r}\n")).collect::<String>(),
                )
                .unwrap();
            }
        }
        fs::write(path, serde_json::to_vec(&bindings).unwrap()).unwrap();
        if let Ok(snapshot) = store.snapshot(AGENT).await {
            assert!(snapshot.replay("claude".into()).is_err(), "{scenario}");
        }
        if !matches!(
            scenario,
            "different-provider" | "duplicate-client" | "forged-source"
        ) {
            assert!(pinned.replay("claude".into()).is_ok(), "{scenario}");
        }
    }
}

#[tokio::test]
async fn unproven_adjacent_and_nonadjacent_duplicate_provider_ids_are_never_folded_into_a_batch() {
    for ids in [
        ["native-a", "native-a", "native-c"],
        ["native-a", "native-b", "native-a"],
    ] {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        for (index, id) in ids.iter().enumerate() {
            let mut row = entry(&format!("turn-{index}"), &format!("client-{index}"));
            row.extra.insert("providerMessageId".into(), json!(id));
            store.append(AGENT, row).await.unwrap();
        }
        store.begin_rewind(AGENT, "test", "client-2").await.unwrap();
        let history = if ids[0] == ids[1] {
            vec!["native-a".into(), "native-c".into()]
        } else {
            vec!["native-a".into(), "native-b".into()]
        };
        let verdict =
            serde_json::to_value(store.judge_rewind(AGENT, "test", history).await.unwrap())
                .unwrap();
        if ids[0] == ids[1] {
            assert_eq!(verdict["kind"], "unknown");
        } else {
            assert_eq!(verdict["kind"], "applied");
        }
    }
}

#[tokio::test]
async fn concurrent_batch_confirmations_preserve_both_groups_under_the_shared_transaction_lock() {
    let home = tempfile::tempdir().unwrap();
    let left = TimelineStore::new(home.path());
    let right = TimelineStore::new(home.path());
    for (turn, id) in [("a", "a1"), ("a", "a2"), ("b", "b1"), ("b", "b2")] {
        left.append(AGENT, entry(turn, id)).await.unwrap();
    }
    let (a, b) = tokio::join!(
        left.confirm_submitted_prompt(AGENT, "a", "native-a", 4),
        right.confirm_submitted_prompt(AGENT, "b", "native-b", 4)
    );
    assert!(a.unwrap() && b.unwrap());
    let snapshot = left.snapshot(AGENT).await.unwrap();
    let mut ids = vec![];
    snapshot
        .scan(|row| {
            ids.push(row.entry.extra["providerMessageId"].clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(
        ids,
        json!(["native-a", "native-a", "native-b", "native-b"])
            .as_array()
            .unwrap()
            .clone()
    );
}
