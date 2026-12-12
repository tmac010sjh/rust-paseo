//! Long projected bodies must not turn the resident cache bound into a history cap.
use paseo_storage::{
    TimelineEntry, TimelineRetirement, TimelineRow, TimelineStore, timeline_reduce::Projection,
};
use serde_json::{Value, json};

const BUDGET: usize = 4 * 1024 * 1024;
fn row(seq: u64, item: Value) -> TimelineRow {
    serde_json::from_value(json!({"seq":seq,"timestamp":"offline","provider":"pi","turnId":format!("t-{seq}"),"item":item})).unwrap()
}
fn assistant(seq: u64) -> TimelineRow {
    row(
        seq,
        json!({"type":"assistant_message","messageId":format!("m-{seq}"),"text":"中🦀".repeat(3400)}),
    )
}
fn tool(seq: u64, status: &str) -> TimelineRow {
    let mut row = row(
        seq,
        json!({"type":"tool_call","callId":"stable-call","name":"offline-shell","status":status,"error":null,"detail":{"type":"unknown","input":{"text":"x".repeat(24000)},"output":null}}),
    );
    row.entry.extra.insert("turnId".into(), json!("tool-turn"));
    row
}

#[tokio::test]
async fn long_history_spills_without_truncation_and_fixed_prefix_survives_retirement_and_restart() {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    let mut view = Projection::new("pi".into());
    let mut expected = Vec::new();
    for seq in 1..=230 {
        let source = assistant(seq);
        let entry: TimelineEntry = source.entry.clone();
        store.append("agent", entry).await.unwrap();
        view.append(&source).unwrap();
        expected.push(source);
        assert!(view.bytes() <= BUDGET);
    }
    assert_eq!(view.size(), 230);
    assert_eq!(view.head(), 230);
    let frozen = store.snapshot("agent").await.unwrap();
    let old = view.clone();
    let first = old
        .select("after", Some(0), 1, false, 230, 40 * 1024)
        .unwrap();
    assert_eq!(first.entries[0]["item"], expected[0].entry.item);
    assert_eq!(
        (first.start, first.end, first.has_newer),
        (Some(1), Some(1), true)
    );
    // Wire budgets still apply to full payloads, including cold bodies.
    assert!(old.select("after", Some(0), 1, false, 230, 1024).is_err());
    assert!(old.select("tail", None, 0, false, 230, 40 * 1024).is_err());
    assert_eq!(
        frozen.replay("pi".into()).unwrap().rows().unwrap(),
        old.rows().unwrap()
    );

    view.retire(&TimelineRetirement {
        seq: 231,
        retire_from_seq: 100,
        applied_after_seq: 230,
        intent_id: "cut".into(),
    })
    .unwrap();
    view.append(&assistant(232)).unwrap();
    // A later candidate can reuse the arena, but never replace a pinned range.
    for seq in 233..=420 {
        view.append(&assistant(seq)).unwrap();
    }
    assert!(view.bytes() <= BUDGET);
    assert_eq!(old.size(), 230);
    assert_eq!(
        old.rows().unwrap(),
        frozen.replay("pi".into()).unwrap().rows().unwrap()
    );
    let cold = view
        .select("after", Some(0), 1, false, 420, 40 * 1024)
        .unwrap();
    assert_eq!(cold.entries[0]["item"], expected[0].entry.item);
    drop(view);
    // The anonymous file is pinned independently by the old read version.
    assert_eq!(
        old.select("after", Some(0), 1, false, 230, 40 * 1024)
            .unwrap()
            .entries,
        first.entries
    );
    let reopened = TimelineStore::new(home.path())
        .snapshot("agent")
        .await
        .unwrap()
        .replay("pi".into())
        .unwrap();
    assert!(reopened.bytes() <= BUDGET);
    assert_eq!(reopened.rows().unwrap(), old.rows().unwrap());
}

#[test]
fn cold_identity_updates_and_large_merged_assistant_keep_full_bodies_and_old_snapshot() {
    let mut view = Projection::new("pi".into());
    view.append(&tool(1, "running")).unwrap();
    for seq in 2..=240 {
        view.append(&assistant(seq)).unwrap();
    }
    let old = view.clone();
    view.append(&tool(241, "completed")).unwrap();
    let old_tool = &old
        .select("after", Some(0), 1, false, 240, 40 * 1024)
        .unwrap()
        .entries[0];
    let new_tool = &view
        .select("after", Some(0), 1, false, 241, 40 * 1024)
        .unwrap()
        .entries[0];
    assert_eq!(old_tool["item"]["status"], "running");
    assert_eq!(new_tool["item"]["status"], "completed");
    assert_eq!(new_tool["item"]["detail"], old_tool["item"]["detail"]);
    assert_eq!(
        new_tool["sourceSeqRanges"],
        json!([{"startSeq":1,"endSeq":1},{"startSeq":241,"endSeq":241}])
    );

    let mut merged = Projection::new("pi".into());
    for seq in 1..=180 {
        let mut source = row(
            seq,
            json!({"type":"assistant_message","messageId":"same","text":"x".repeat(32768)}),
        );
        source
            .entry
            .extra
            .insert("turnId".into(), json!("same-turn"));
        merged.append(&source).unwrap();
        assert!(merged.bytes() <= BUDGET);
    }
    assert_eq!(merged.size(), 1);
    let body = merged
        .select("tail", None, 1, false, 180, 8 * 1024 * 1024)
        .unwrap();
    assert_eq!(
        merged.rows().unwrap()[0]["item"]["text"]
            .as_str()
            .unwrap()
            .len(),
        180 * 32768
    );
    assert_eq!(
        body.entries[0]["sourceSeqRanges"],
        json!([{"startSeq":1,"endSeq":180}])
    );
    assert!(
        body.entries[0]["item"]["text"]
            .as_str()
            .unwrap()
            .contains("…[truncated")
    );
    assert!(
        merged
            .select(
                "tail",
                None,
                1,
                false,
                180,
                paseo_storage::PROJECTED_TIMELINE_PAGE_BYTES
            )
            .is_ok()
    );
    assert!(
        merged
            .select("tail", None, 1, false, 180, 40 * 1024)
            .is_err()
    );
}
