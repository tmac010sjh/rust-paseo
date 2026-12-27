use paseo_storage::{
    ProviderSwitchInput, TimelineEntry, TimelineRewindCut, TimelineRow, TimelineStore,
    timeline_reduce::Projection,
};
use serde_json::{Value, json};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/rp-3h-v021/retirement-oracle.json"
    ))
    .unwrap()
}
fn entry(value: &Value) -> TimelineEntry {
    serde_json::from_value(value.clone()).unwrap()
}
fn input() -> ProviderSwitchInput {
    serde_json::from_value(json!({"messageId":"switch","fromProvider":"claude","fromPersistence":null,"fromModel":null,"toProvider":"codex","toConfig":{"provider":"codex","cwd":"/offline"},"targetPersistence":null,"context":{}})).unwrap()
}
fn marker() -> TimelineEntry {
    entry(
        &json!({"timestamp":"2026-01-01T00:00:00.000Z","provider":"codex","item":{"type":"provider_switch","fromProvider":"claude","toProvider":"codex","fromModel":null,"toModel":null,"fromSessionId":null,"toSessionId":null,"context":{"includedItems":0,"truncated":false,"charCount":0,"budgetChars":18000}}}),
    )
}
fn prompt(id: &str) -> TimelineEntry {
    entry(
        &json!({"timestamp":"2026-01-01T00:00:00.000Z","provider":"claude","turnId":id,"providerMessageId":format!("provider-{id}"),"item":{"type":"user_message","messageId":id,"clientMessageId":format!("client-{id}"),"text":id}}),
    )
}

fn pages(view: &Projection, state: &Value, name: &Value) -> usize {
    assert_eq!(
        json!(view.rows().unwrap()),
        state["rows"],
        "rows {name} {}",
        state["action"]
    );
    assert_eq!(
        json!({"seq":view.head(),"size":view.size(),"retirementCount":view.retirement_count(),"activeSegmentStartSeq":view.active_segment_start_seq()}),
        state["head"],
        "head {name}"
    );
    for page in state["pages"].as_array().unwrap() {
        let options = &page["options"];
        let actual = view
            .select(
                options["direction"].as_str().unwrap(),
                options["cursor"]["seq"].as_u64(),
                options["limit"].as_u64().unwrap() as usize,
                options["wholeTurns"] == true,
                view.head(),
                4 * 1024 * 1024,
            )
            .unwrap();
        let actual = json!({"anchors":actual.entries.iter().map(|row|row["seqStart"].clone()).collect::<Vec<_>>(),"start":actual.start,"end":actual.end,"hasOlder":actual.has_older,"hasNewer":actual.has_newer,"retirements":actual.retirements,"reset":false,"staleCursor":false,"gap":false});
        assert_eq!(
            actual, page["result"],
            "page {name} {} {options}",
            state["action"]
        );
    }
    state["pages"].as_array().unwrap().len()
}

#[tokio::test]
async fn released_node_10_scenarios_39_states_2874_pages_cold_online_and_fixed_snapshot() {
    let fixture = fixture();
    let mut state_count = 0;
    let mut page_count = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let home = tempfile::tempdir().unwrap();
        let store = TimelineStore::new(home.path());
        let mut online = Projection::new("claude".into());
        let mut retired = Vec::new();
        for value in case["seed"].as_array().unwrap() {
            let row = store.append("agent", entry(value)).await.unwrap();
            online.append(&row).unwrap();
        }
        for (index, state) in case["states"].as_array().unwrap().iter().enumerate() {
            let action = &state["action"];
            match action["kind"].as_str().unwrap() {
                "seed" => {}
                "ingest" => {
                    let next = TimelineRow {
                        seq: online.head() + 1,
                        entry: entry(&action["entry"]),
                    };
                    let dropped = online.is_retired(&next);
                    assert_eq!(
                        if dropped { "dropped" } else { "recorded" },
                        action["result"].as_str().unwrap(),
                        "admission {}",
                        case["name"]
                    );
                    if !dropped {
                        let row = store.append("agent", next.entry).await.unwrap();
                        online.append(&row).unwrap();
                    }
                }
                "rewind" => {
                    let id = format!("intent-{index}");
                    store
                        .begin_rewind("agent", &id, action["target"].as_str().unwrap())
                        .await
                        .unwrap();
                    store
                        .record_rewind_cut("agent", &id, TimelineRewindCut::AtTarget {})
                        .await
                        .unwrap();
                    let fact = store.complete_rewind("agent", &id).await.unwrap().unwrap();
                    assert_eq!(
                        json!({"seq":fact.seq,"retireFromSeq":fact.retire_from_seq}),
                        action["retirement"]
                    );
                    retired.extend(online.retire(&fact).unwrap());
                    assert!(store.complete_rewind("agent", &id).await.unwrap().is_none());
                    assert!(
                        store
                            .begin_rewind("agent", "stale", action["target"].as_str().unwrap())
                            .await
                            .is_err()
                    );
                }
                "switch" => {
                    store
                        .begin_provider_switch("agent", "switch", input())
                        .await
                        .unwrap();
                    let row = store
                        .commit_provider_switch("agent", "switch", marker(), None)
                        .await
                        .unwrap()
                        .unwrap();
                    online.append(&row).unwrap();
                    store
                        .complete_provider_switch("agent", "switch")
                        .await
                        .unwrap();
                }
                kind => panic!("unexpected {kind}"),
            }
            assert_eq!(json!(retired), state["retiredSeqs"]);
            pages(&online, state, &case["name"]);
            let frozen = store.snapshot("agent").await.unwrap();
            let cold = frozen.replay("claude".into()).unwrap();
            page_count += pages(&cold, state, &case["name"]);
            state_count += 1;
            // Hold the inode/manifest boundary while a new complete suffix is
            // appended. The pinned snapshot must remain byte-for-byte identical.
            if index + 1 == case["states"].as_array().unwrap().len() {
                store
                    .append("agent", prompt("snapshot-only"))
                    .await
                    .unwrap();
                let old = frozen.replay("claude".into()).unwrap();
                assert_eq!(old.rows().unwrap(), cold.rows().unwrap());
                assert_eq!(old.head(), cold.head());
                pages(&old, state, &case["name"]);
            }
        }
    }
    assert_eq!((state_count, page_count), (39, 2874));
}

#[tokio::test]
async fn two_retirements_at_same_physical_tail_restart_append_and_marker_do_not_reuse_seq() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("a", prompt("a")).await.unwrap();
    store.append("a", prompt("b")).await.unwrap();
    for (id, target, seq) in [("one", "b", 3), ("two", "a", 4)] {
        store.begin_rewind("a", id, target).await.unwrap();
        store
            .record_rewind_cut("a", id, TimelineRewindCut::AtTarget {})
            .await
            .unwrap();
        let fact = store.complete_rewind("a", id).await.unwrap().unwrap();
        assert_eq!((fact.seq, fact.applied_after_seq), (seq, 2));
    }
    let reopened = TimelineStore::new(home.path());
    assert_eq!(
        reopened
            .snapshot("a")
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .head(),
        4
    );
    assert!(reopened.begin_rewind("a", "dead", "a").await.is_err());
    assert_eq!(reopened.append("a", prompt("new")).await.unwrap().seq, 5);
    reopened
        .begin_provider_switch("a", "switch", input())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .commit_provider_switch("a", "switch", marker(), None)
            .await
            .unwrap()
            .unwrap()
            .seq,
        6
    );
    reopened
        .complete_provider_switch("a", "switch")
        .await
        .unwrap();
    assert_eq!(
        TimelineStore::new(home.path())
            .snapshot("a")
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .head(),
        6
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn independent_stores_compare_logical_head_before_any_append_or_partial_tail_repair() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("a", prompt("a")).await.unwrap();
    store.begin_rewind("a", "cut", "a").await.unwrap();
    store
        .record_rewind_cut("a", "cut", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind("a", "cut").await.unwrap();
    let path = home.path().join("a.jsonl");
    use std::io::Write;
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"partial")
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        store.append_if_head("a", prompt("stale"), 1).await,
        Err(paseo_storage::StorageError::Invalid(
            "timeline head changed before append"
        ))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let other = TimelineStore::new(home.path());
    let (a, b) = tokio::join!(
        store.append_if_head("a", prompt("b"), 2),
        other.append_if_head("a", prompt("c"), 2)
    );
    let results = [a, b];
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    let winner = results
        .iter()
        .find_map(|result| result.as_ref().ok())
        .unwrap();
    assert_eq!(winner.seq, 3);
    assert_eq!(
        store
            .snapshot("a")
            .await
            .unwrap()
            .replay("claude".into())
            .unwrap()
            .head(),
        3
    );
    assert_eq!(
        store
            .append_if_head("a", prompt("next"), 3)
            .await
            .unwrap()
            .seq,
        4
    );
}

#[tokio::test]
async fn accepted_cut_can_spend_completion_reserve_and_next_begin_refuses_without_mutation() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("a", prompt("a")).await.unwrap();
    store.begin_rewind("a", "one", "a").await.unwrap();
    store
        .record_rewind_cut("a", "one", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind("a", "one").await.unwrap();
    store.append("a", prompt("b")).await.unwrap();
    store.begin_rewind("a", "two", "b").await.unwrap();
    store
        .record_rewind_cut("a", "two", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    let path = home.path().join("a.control.json");
    let history = std::fs::read(home.path().join("a.jsonl")).unwrap();
    let mut control: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    // Keep exactly the advertised 8 KiB reserve with a valid historical fact.
    // No huge online loop or arbitrary early refusal counts as capacity proof.
    control["retirements"][0]["intentId"] = json!("");
    let padding = 256 * 1024 - 8192 - serde_json::to_vec_pretty(&control).unwrap().len();
    control["retirements"][0]["intentId"] = json!("x".repeat(padding));
    std::fs::write(&path, serde_json::to_vec_pretty(&control).unwrap()).unwrap();
    let reopened = TimelineStore::new(home.path());
    let fact = reopened.complete_rewind("a", "two").await.unwrap().unwrap();
    assert_eq!((fact.seq, fact.retire_from_seq), (4, 3));
    assert!(
        reopened
            .complete_rewind("a", "two")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(std::fs::read(home.path().join("a.jsonl")).unwrap(), history);
    assert!(std::fs::metadata(&path).unwrap().len() <= 256 * 1024);
    reopened.append("a", prompt("c")).await.unwrap();
    let committed = std::fs::read(&path).unwrap();
    assert!(matches!(
        reopened.begin_rewind("a", "three", "c").await,
        Err(paseo_storage::StorageError::Invalid(
            "timeline control completion reserve exhausted"
        ))
    ));
    assert_eq!(std::fs::read(&path).unwrap(), committed);
    let snapshot = reopened.snapshot("a").await.unwrap();
    assert_eq!(snapshot.control.retirements.len(), 2);
    assert!(snapshot.control.rewind.is_none());
    assert_eq!(snapshot.replay("claude".into()).unwrap().head(), 5);
}

#[tokio::test]
async fn missing_gap_witness_and_forged_physical_frontier_are_rejected() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    store.append("a", prompt("a")).await.unwrap();
    store.begin_rewind("a", "one", "a").await.unwrap();
    store
        .record_rewind_cut("a", "one", TimelineRewindCut::AtTarget {})
        .await
        .unwrap();
    store.complete_rewind("a", "one").await.unwrap();
    store.append("a", prompt("b")).await.unwrap();
    let path = home.path().join("a.control.json");
    let original = std::fs::read(&path).unwrap();
    let mut control: Value = serde_json::from_slice(&original).unwrap();
    control["retirements"] = json!([]);
    std::fs::write(&path, serde_json::to_vec(&control).unwrap()).unwrap();
    assert!(
        store
            .snapshot("a")
            .await
            .unwrap()
            .replay("claude".into())
            .is_err()
    );
    control = serde_json::from_slice(&original).unwrap();
    control["retirements"][0]["appliedAfterSeq"] = json!(0);
    std::fs::write(&path, serde_json::to_vec(&control).unwrap()).unwrap();
    assert!(
        store
            .snapshot("a")
            .await
            .unwrap()
            .replay("claude".into())
            .is_err()
    );
}

#[path = "timeline_retirement/replay_page.rs"]
mod replay_page;
