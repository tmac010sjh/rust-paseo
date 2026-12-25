use paseo_daemon::dispatch::SessionDispatcher;
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};

const AGENT: &str = "00000000-0000-4000-8000-000000000456";
const TIMESTAMP: &str = "2026-12-09T00:00:00Z";

struct Fixture {
    home: tempfile::TempDir,
    dispatcher: Arc<SessionDispatcher>,
}
impl Fixture {
    async fn seed(rows: &[Value]) -> Self {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = SessionDispatcher::open(home.path()).await.unwrap();
        let created = dispatcher.dispatch(json!({"type":"agent.create.request","requestId":"create","agentId":AGENT,"config":{"provider":"pi","cwd":home.path()}})).await;
        assert_eq!(created["type"], "agent.create.response", "{created}");
        let mut data = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            // Validate fixture items at the real protocol boundary before they
            // are placed on disk. Extra fields model persisted provider history.
            serde_json::from_value::<paseo_protocol::AgentTimelineItem>(row["item"].clone())
                .unwrap();
            let mut row = row.clone();
            row["seq"] = json!(index + 1);
            row["timestamp"] = json!(TIMESTAMP);
            if row.get("provider").is_none() {
                row["provider"] = json!("pi");
            }
            data.extend(serde_json::to_vec(&row).unwrap());
            data.push(b'\n');
        }
        tokio::fs::create_dir_all(home.path().join("timelines"))
            .await
            .unwrap();
        tokio::fs::write(
            home.path().join("timelines").join(format!("{AGENT}.jsonl")),
            data,
        )
        .await
        .unwrap();
        Self { home, dispatcher }
    }
    async fn fetch(&self, options: Value) -> Value {
        let mut request =
            json!({"type":"fetch_agent_timeline_request","requestId":"fetch","agentId":AGENT});
        request
            .as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        self.dispatcher.dispatch(request).await
    }
    async fn page(&self, options: Value) -> Value {
        let response = self.fetch(options).await;
        assert_eq!(
            response["type"], "fetch_agent_timeline_response",
            "{response}"
        );
        response["payload"].clone()
    }
}
fn cases() -> Vec<Value> {
    serde_json::from_str(include_str!("../fixtures/projection-cases.json")).unwrap()
}
fn starts(page: &Value) -> Vec<u64> {
    page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["seqStart"].as_u64().unwrap())
        .collect()
}
fn source_seqs(page: &Value) -> BTreeSet<u64> {
    page["entries"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| {
            entry["sourceSeqRanges"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|range| {
                    range["startSeq"].as_u64().unwrap()..=range["endSeq"].as_u64().unwrap()
                })
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_assistant_tail_crosses_hot_eviction_and_keeps_cursor_and_fallback_semantics() {
    let mut rows: Vec<_> = (1..=650).map(|seq| json!({
        "item":{"type":"assistant_message","messageId":format!("m-{seq}"),"text":format!("piece-{seq}")},
        "turnId":"one-active-turn"
    })).collect();
    let fixture = Fixture::seed(&rows).await;
    for limit in [1, 20, 50] {
        let page = fixture
            .page(json!({"direction":"tail","limit":limit}))
            .await;
        assert_eq!(starts(&page), (651 - limit..=650).collect::<Vec<_>>());
        assert_eq!(page["entries"][0]["collapsed"], json!([]));
        assert_eq!(page["hasOlder"], true);
        assert_eq!(page["hasNewer"], false);
        assert_eq!(page["startCursor"]["seq"], 651 - limit);
        assert_eq!(page["endCursor"]["seq"], 650);
        let prior = fixture
            .page(json!({"direction":"before","limit":limit,
            "cursor":{"epoch":page["epoch"],"seq":630}}))
            .await;
        assert_eq!(starts(&prior), (630 - limit..630).collect::<Vec<_>>());
    }
    let whole = fixture.page(json!({"limit":20,"wholeTurns":true})).await;
    assert_eq!(starts(&whole), (1..=650).collect::<Vec<_>>());
    assert_eq!(whole["startCursor"]["seq"], 1);
    assert_eq!(whole["endCursor"]["seq"], 650);
    rows[649]["item"]["messageId"] = json!("m-649");
    let merged_fixture = Fixture::seed(&rows).await;
    let merged = merged_fixture.page(json!({"limit":20})).await;
    assert_eq!(starts(&merged), (630..=649).collect::<Vec<_>>());
    assert_eq!(merged["entries"][19]["item"]["text"], "piece-649piece-650");
    assert_eq!(merged["entries"][19]["seqEnd"], 650);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incremental_identity_projection_preserves_interleaving_and_never_skips_sources() {
    let rows = cases()[0]["rows"].as_array().unwrap().clone();
    let fixture = Fixture::seed(&rows).await;
    let page = fixture.page(json!({"limit":500})).await;
    assert_eq!(page["projection"], "projected");
    assert_eq!(starts(&page), vec![1, 2, 3, 4, 8]);
    let a = &page["entries"][1];
    assert_eq!(a["seqEnd"], 7);
    assert_eq!(
        a["sourceSeqRanges"],
        json!([{"startSeq":2,"endSeq":2},{"startSeq":5,"endSeq":5},{"startSeq":7,"endSeq":7}])
    );
    assert_eq!(a["item"]["detail"]["type"], "shell");
    assert_eq!(a["item"]["metadata"], json!({"original":1,"shared":"new"}));
    assert_eq!(a["item"]["error"], Value::Null);
    assert_eq!(a["collapsed"], json!(["tool_lifecycle"]));
    assert_eq!(page["entries"][4]["item"]["text"], "done!");
    assert_eq!(page["entries"][4]["turnMetrics"], json!([]));
    let epoch = page["epoch"].clone();
    for limit in 1..=4 {
        let mut cursor = 0;
        let mut seen = BTreeSet::new();
        // With limit 1 an updated anchor can appear again. Only the source
        // coverage, rather than that anchor's seqEnd, may advance the cursor.
        for _ in 0..=rows.len() {
            let page = fixture
                .page(json!({"cursor":{"epoch":epoch,"seq":cursor},"limit":limit}))
                .await;
            seen.extend(source_seqs(&page));
            if page["entries"].as_array().unwrap().is_empty() {
                break;
            }
            let next = page["endCursor"]["seq"].as_u64().unwrap();
            assert!(next > cursor);
            assert!((cursor + 1..=next).all(|seq| seen.contains(&seq)));
            cursor = next;
        }
        assert_eq!(cursor, 9);
        assert_eq!(seen, (1..=9).collect());
    }
    let after_a = fixture
        .page(json!({"cursor":{"epoch":epoch,"seq":1},"limit":1}))
        .await;
    assert_eq!(starts(&after_a), vec![2]);
    assert_eq!(after_a["endCursor"]["seq"], 2); // not 7
    let tail = fixture.page(json!({"limit":2})).await;
    assert_eq!(starts(&tail), vec![2, 3, 4, 8]); // coverage expands beyond limit
    assert_eq!(tail["endCursor"]["seq"], 9);
}

#[tokio::test]
async fn assistant_ids_control_steer_merges_and_reasoning_stays_within_turn() {
    let fixture = Fixture::seed(cases()[1]["rows"].as_array().unwrap()).await;
    let page = fixture.page(json!({})).await;
    assert_eq!(starts(&page), vec![1, 2, 3, 5, 7, 8, 9, 10, 11, 13, 14]);
    assert_eq!(page["entries"][1]["item"]["text"], "Hello world");
    assert_eq!(
        page["entries"][1]["sourceSeqRanges"],
        json!([{"startSeq":2,"endSeq":2},{"startSeq":4,"endSeq":4}])
    );
    assert_eq!(page["entries"][3]["item"]["text"], "onetwo");
    assert_eq!(page["entries"][8]["item"]["text"], "C!");
    assert_eq!(page["entries"][10]["item"]["text"], "after tool");
}

#[tokio::test]
async fn whole_turn_windows_use_ids_triggers_and_both_before_edges() {
    let fixture = Fixture::seed(cases()[2]["rows"].as_array().unwrap()).await;
    let page = fixture
        .page(json!({"limit":1,"wholeTurns":true,"mergeWindow":true}))
        .await;
    assert_eq!(starts(&page), vec![9, 10]);
    assert_eq!(page["mergeWindow"], true);
    let epoch = page["epoch"].clone();
    let before = fixture.page(json!({"direction":"before","cursor":{"epoch":epoch,"seq":4},"limit":1,"wholeTurns":true})).await;
    assert_eq!(starts(&before), vec![1, 2, 3, 4, 5]);
    assert_eq!(before["startCursor"]["seq"], 1);
    assert_eq!(before["endCursor"]["seq"], 5);
    assert_eq!(before["hasOlder"], false);
    assert_eq!(before["hasNewer"], true);
    // Call IDs reused in a different turn remain distinct projected rows.
    let full = fixture.page(json!({})).await;
    assert!(starts(&full).contains(&2));
    assert!(starts(&full).contains(&7));
    let inferred = Fixture::seed(cases()[3]["rows"].as_array().unwrap()).await;
    let last = inferred.page(json!({"limit":1,"wholeTurns":true})).await;
    assert_eq!(starts(&last), vec![9, 10]);
    let prior = inferred.page(json!({"direction":"before","cursor":{"epoch":last["epoch"],"seq":9},"limit":1,"wholeTurns":true})).await;
    assert_eq!(starts(&prior), vec![7, 8]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_projection_merges_across_hot_eviction_and_restart_resets_epoch() {
    let mut rows = vec![
        json!({"item":{"type":"plugin","pluginId":"p","id":"anchor","kind":"test","version":1,"data":0}}),
    ];
    for _ in 2..=530 {
        rows.push(json!({"item":{"type":"reasoning","text":"r"}}));
    }
    rows.push(json!({"item":{"type":"plugin","pluginId":"p","id":"anchor","kind":"test","version":2,"data":531}}));
    let fixture = Fixture::seed(&rows).await;
    let page = fixture.page(json!({"direction":"after","limit":1})).await;
    assert_eq!(starts(&page), vec![1]);
    assert_eq!(page["entries"][0]["seqEnd"], 531);
    assert_eq!(page["endCursor"]["seq"], 1);
    let cursor = page["endCursor"].clone();
    let restarted = Fixture {
        dispatcher: SessionDispatcher::open(fixture.home.path()).await.unwrap(),
        home: fixture.home,
    };
    let reset = restarted.page(json!({"cursor":cursor,"limit":1})).await;
    assert_eq!(reset["reset"], true);
    assert_eq!(reset["staleCursor"], true);
    assert_ne!(reset["epoch"], page["epoch"]);
    assert_eq!(reset["entries"].as_array().unwrap().len(), 2);
    assert_eq!(source_seqs(&reset), (1..=531).collect());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_whole_turn_fails_without_truncating_or_poisoning_other_reads() {
    let rows = (1..=135).map(|n| json!({"item":{"type":"assistant_message","messageId":format!("m-{n}"),"text":"x".repeat(16000)},"turnId":"huge"})).collect::<Vec<_>>();
    let fixture = Fixture::seed(&rows).await;
    let response = fixture.fetch(json!({"limit":1,"wholeTurns":true})).await;
    assert_eq!(response["payload"]["code"], "INTERNAL_ERROR");
    assert_eq!(
        response["payload"]["error"],
        "Projected timeline page exceeds response budget"
    );
    let small = fixture.page(json!({"limit":1})).await;
    assert_eq!(starts(&small), vec![135]);
    let canonical = fixture
        .page(json!({"projection":"canonical","direction":"after","limit":1}))
        .await;
    assert_eq!(starts(&canonical), vec![1]);
    let projects = fixture
        .dispatcher
        .dispatch(json!({"type":"project.list.request","requestId":"unaffected"}))
        .await;
    assert_eq!(projects["type"], "project.list.response");
}

#[tokio::test]
async fn projected_and_canonical_retain_source_provider_with_agent_fallback() {
    let rows = vec![
        json!({"provider":"plugin","item":{"type":"plugin","pluginId":"p","id":"x","kind":"test","version":1,"data":0}}),
        json!({"provider":"codex","item":{"type":"assistant_message","text":"imported"}}),
    ];
    let fixture = Fixture::seed(&rows).await;
    // Seed normally fills in "pi". Append through storage to exercise a truly
    // missing source, rather than an invalid explicit null provider on wire.
    fixture
        .dispatcher
        .storage()
        .timelines
        .append(
            AGENT,
            paseo_storage::TimelineEntry {
                timestamp: TIMESTAMP.into(),
                item: json!({"type":"user_message","text":"source unspecified"}),
                extra: Default::default(),
            },
        )
        .await
        .unwrap();
    let projected = fixture.page(json!({})).await;
    assert_eq!(projected["entries"][0]["provider"], "plugin");
    assert_eq!(projected["entries"][1]["provider"], "codex");
    assert_eq!(projected["entries"][2]["provider"], "pi");
    let canonical = fixture.page(json!({"projection":"canonical"})).await;
    assert_eq!(canonical["entries"][0]["provider"], "plugin");
    assert_eq!(canonical["entries"][1]["provider"], "codex");
    assert_eq!(canonical["entries"][2]["provider"], "unknown");
}

#[tokio::test]
async fn plugin_updates_preserve_anchors_but_do_not_cross_tool_identity_collisions() {
    let fixture = Fixture::seed(cases()[4]["rows"].as_array().unwrap()).await;
    let page = fixture.page(json!({})).await;
    assert_eq!(starts(&page), vec![1, 2, 3, 5, 6, 7]);
    assert_eq!(page["entries"][0]["seqEnd"], 4);
    assert_eq!(page["entries"][0]["turnId"], "second");
    assert_eq!(page["entries"][0]["item"]["data"], json!({"v":3}));
    assert_eq!(page["entries"][0]["collapsed"], json!(["identity"]));
    assert_eq!(
        page["entries"][0]["sourceSeqRanges"],
        json!([{"startSeq":1,"endSeq":1},{"startSeq":4,"endSeq":4}])
    );
    assert_eq!(page["entries"][3]["item"]["type"], "tool_call");
    assert_eq!(page["entries"][4]["item"]["data"], json!({"v":4}));
    assert_eq!(page["entries"][5]["item"]["version"].as_f64(), Some(2.0));
    assert_eq!(
        page["entries"][5]["sourceSeqRanges"],
        json!([{"startSeq":7,"endSeq":8}])
    );
}

#[tokio::test]
async fn empty_turn_ids_are_absent_and_mixed_ids_use_visible_trigger_boundaries() {
    let fixture = Fixture::seed(cases()[5]["rows"].as_array().unwrap()).await;
    let page = fixture.page(json!({})).await;
    assert_eq!(starts(&page), vec![1, 2, 4, 6, 7, 8, 9]);
    assert!(page["entries"][0].get("turnId").is_none());
    assert_eq!(page["entries"][1]["item"]["text"], "onetwo");
    assert_eq!(page["entries"][2]["item"]["text"], "AB");
    assert!(page["entries"][2]["item"].get("messageId").is_none());
    let tail = fixture.page(json!({"wholeTurns":true,"limit":1})).await;
    assert_eq!(starts(&tail), vec![8, 9]);
    let canonical = fixture.page(json!({"projection":"canonical"})).await;
    assert!(canonical["entries"][0].get("turnId").is_none());
    assert!(canonical["entries"][2].get("turnId").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folded_cursor_pages_join_at_first_resident_row_in_both_directions() {
    let rows = (1..=16_385)
        .map(|n| json!({"item":{"type":"notification","level":"info","message":n.to_string()}}))
        .collect::<Vec<_>>();
    let fixture = Fixture::seed(&rows).await;
    drop(rows);
    let path = fixture.home.path().join(format!("timelines/{AGENT}.jsonl"));
    let folded = tokio::task::spawn_blocking(move || {
        paseo_storage::TimelineSnapshot::open(&path)
            .unwrap()
            .replay("pi".into())
            .unwrap()
            .folded_through()
    })
    .await
    .unwrap();
    assert!(folded > 10);
    let tail = fixture.page(json!({"limit":1})).await;
    let epoch = &tail["epoch"];
    assert_eq!(starts(&tail), vec![16_385]);
    let first = fixture
        .page(json!({"direction":"before", "cursor":{"epoch":epoch,"seq":folded+2}, "limit":1}))
        .await;
    assert_eq!(starts(&first), vec![folded + 1]);
    assert_eq!(first["hasOlder"], true);
    let older = fixture
        .page(json!({"direction":"before", "cursor":first["startCursor"], "limit":5}))
        .await;
    assert_eq!(starts(&older), (folded - 4..=folded).collect::<Vec<_>>());
    let forward = fixture
        .page(json!({"direction":"after", "cursor":{"epoch":epoch,"seq":folded-5}, "limit":5}))
        .await;
    assert_eq!(forward["entries"], older["entries"]);
    assert_eq!(forward["hasNewer"], true);
    assert_eq!(forward["window"]["maxSeq"], 16_385);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projection_row_metadata_limit_keeps_canonical_history_readable() {
    let rows = (0..8193)
        .map(|n| json!({"item":{"type":"notification","level":"info","message":n.to_string()}}))
        .collect::<Vec<_>>();
    let fixture = Fixture::seed(&rows).await;
    let history = fixture.home.path().join(format!("timelines/{AGENT}.jsonl"));
    let before = tokio::fs::read(&history).await.unwrap();
    // A cold canonical read must not allocate the over-budget projection.
    let canonical = fixture
        .page(json!({"projection":"canonical","limit":1}))
        .await;
    assert_eq!(starts(&canonical), vec![8193]);
    assert_eq!(canonical["window"]["maxSeq"], 8193);
    let response = fixture.fetch(json!({"limit":1,"wholeTurns":true})).await;
    assert_eq!(
        response["type"], "fetch_agent_timeline_response",
        "{response}"
    );
    assert_eq!(starts(&response["payload"]), (1..=8193).collect::<Vec<_>>());
    assert_eq!(source_seqs(&response["payload"]), (1..=8193).collect());
    assert_eq!(response["payload"]["window"]["maxSeq"], 8193);
    // Failure or a shorter page cannot replace pinned raw history.
    let after = fixture
        .page(json!({"projection":"canonical","limit":1}))
        .await;
    assert_eq!(after, canonical);
    assert_eq!(tokio::fs::read(&history).await.unwrap(), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spilled_body_history_keeps_full_tail_and_distinct_page_budget_errors() {
    let rows = (0..270)
        .map(|n| json!({"item":{"type":"assistant_message","messageId":format!("m-{n}"),"text":"x".repeat(16000)}}))
        .collect::<Vec<_>>();
    let fixture = Fixture::seed(&rows).await;
    // Total body history exceeds 4 MiB, but immutable cold bodies are not
    // resident metadata. A huge turn fails only at the served page budget.
    let response = fixture.fetch(json!({"limit":1,"wholeTurns":true})).await;
    assert_eq!(response["payload"]["code"], "INTERNAL_ERROR", "{response}");
    assert_eq!(
        response["payload"]["error"],
        "Projected timeline page exceeds response budget"
    );
    let tail = fixture.page(json!({"limit":1})).await;
    assert_eq!(starts(&tail), vec![270]);
    assert_eq!(tail["entries"][0]["item"], rows.last().unwrap()["item"]);
    let first = fixture.page(json!({"direction":"after","limit":1})).await;
    assert_eq!(starts(&first), vec![1]);
    assert_eq!(first["entries"][0]["item"], rows[0]["item"]);
    let canonical = fixture
        .page(json!({"projection":"canonical","limit":1}))
        .await;
    assert_eq!(starts(&canonical), vec![270]);
    assert_eq!(
        canonical["entries"][0]["item"],
        rows.last().unwrap()["item"]
    );
    assert_eq!(canonical["window"]["maxSeq"], 270);
}

#[tokio::test]
async fn empty_projection_flags_match_node_with_and_without_cursors() {
    let fixture = Fixture::seed(&[]).await;
    let tail = fixture.page(json!({})).await;
    assert_eq!(tail["hasOlder"], false);
    assert_eq!(tail["hasNewer"], false);
    let after = fixture.page(json!({"direction":"after"})).await;
    assert_eq!(after["hasOlder"], false);
    // Node uses minSeq - 1 (-1) as the absent after cursor on empty history.
    assert_eq!(after["hasNewer"], true);
    let after_zero = fixture
        .page(json!({"direction":"after","cursor":{"epoch":tail["epoch"],"seq":0}}))
        .await;
    assert_eq!(after_zero["hasOlder"], true);
    assert_eq!(after_zero["hasNewer"], false);
    let before = fixture.page(json!({"direction":"before"})).await;
    assert_eq!(before["hasOlder"], true);
    assert_eq!(before["hasNewer"], false);
    for page in [tail, after, after_zero, before] {
        assert_eq!(page["entries"], json!([]));
        assert_eq!(page["startCursor"], Value::Null);
        assert_eq!(page["endCursor"], Value::Null);
    }
}

#[tokio::test]
async fn zero_limit_reads_all_matches_and_keeps_directional_coverage() {
    let fixture = Fixture::seed(cases()[0]["rows"].as_array().unwrap()).await;
    let full = fixture.page(json!({"limit":0})).await;
    assert_eq!(starts(&full), vec![1, 2, 3, 4, 8]);
    assert_eq!(source_seqs(&full), (1..=9).collect());
    let epoch = full["epoch"].clone();
    let after = fixture
        .page(json!({"cursor":{"epoch":epoch,"seq":2},"limit":0}))
        .await;
    assert_eq!(starts(&after), vec![2, 3, 4, 8]);
    assert_eq!(after["startCursor"]["seq"], 3);
    assert_eq!(after["endCursor"]["seq"], 9);
    assert_eq!(after["hasOlder"], true);
    assert_eq!(after["hasNewer"], false);
    let before = fixture
        .page(json!({"direction":"before","cursor":{"epoch":epoch,"seq":4},"limit":0}))
        .await;
    assert_eq!(starts(&before), vec![1, 2, 3]);
    assert_eq!(before["endCursor"]["seq"], 3);
    assert_eq!(before["hasOlder"], false);
    assert_eq!(before["hasNewer"], true);
    let whole = fixture.page(json!({"limit":0,"wholeTurns":true})).await;
    assert_eq!(whole["entries"], full["entries"]);
}

#[tokio::test]
async fn unlimited_and_large_pages_use_served_bytes_and_never_silently_shrink() {
    let rows = (0..600)
        .map(|n| json!({"item":{"type":"notification","level":"info","message":n.to_string()}}))
        .collect::<Vec<_>>();
    let fixture = Fixture::seed(&rows).await;
    // Above the old 40 KiB limit: these windows now fit the independent
    // projected response budget and must not be rejected by a row-count cap.
    for limit in [0, 501, 1000] {
        let page = fixture.page(json!({"limit":limit})).await;
        let expected = if limit == 501 { 501 } else { 600 };
        assert_eq!(page["entries"].as_array().unwrap().len(), expected);
        assert_eq!(page["endCursor"]["seq"], 600);
    }
    let oversized = Fixture::seed(
        &(0..600)
            .map(|n| json!({"item":{"type":"assistant_message","messageId":format!("m-{n}"),"text":"x".repeat(5000)}}))
            .collect::<Vec<_>>(),
    ).await;
    for limit in [0, 501, 1000] {
        let response = oversized.fetch(json!({"limit":limit})).await;
        assert_eq!(response["payload"]["code"], "INTERNAL_ERROR", "{response}");
        assert_eq!(
            response["payload"]["error"],
            "Projected timeline page exceeds response budget"
        );
    }
    assert_eq!(starts(&fixture.page(json!({"limit":1})).await), vec![600]);
}

#[tokio::test]
async fn invalid_future_cursor_resets_and_before_start_is_empty() {
    let fixture = Fixture::seed(cases()[2]["rows"].as_array().unwrap()).await;
    let full = fixture.page(json!({})).await;
    let empty = fixture
        .page(json!({"direction":"before","cursor":{"epoch":full["epoch"],"seq":0}}))
        .await;
    assert_eq!(starts(&empty), Vec::<u64>::new());
    assert_eq!(empty["startCursor"], Value::Null);
    assert_eq!(empty["hasNewer"], true);
    let reset = fixture
        .page(json!({"cursor":{"epoch":full["epoch"],"seq":20},"limit":1}))
        .await;
    assert_eq!(reset["reset"], true);
    assert_eq!(reset["gap"], true);
    assert_eq!(reset["staleCursor"], false);
    assert_eq!(starts(&reset), vec![10]);
}
