//! Bounded page rebuilds for folded windows; offline temp-home only.
use super::*;
use serde_json::json;
use std::io::{BufWriter, Write};

const AGENT: &str = "page-agent";
const TIME: &str = "2026-12-09T00:00:00.000Z";

async fn seed(rows: u64) -> (tempfile::TempDir, TimelineStore) {
    let home = tempfile::tempdir().unwrap();
    let store = TimelineStore::new(home.path());
    for seq in 1..=rows {
        store
            .append(
                AGENT,
                serde_json::from_value(json!({
                    "timestamp":TIME,
                    "provider":"pi",
                    "item":{"type":"assistant_message",
                            "messageId":format!("m-{seq}"),
                            "text":format!("body-{seq}")}
                }))
                .unwrap(),
            )
            .await
            .unwrap();
    }
    (home, store)
}

fn seq_ranges(selection: &Selection) -> Vec<(u64, u64)> {
    selection
        .entries
        .iter()
        .filter_map(|entry| Some((entry["seqStart"].as_u64()?, entry["seqEnd"].as_u64()?)))
        .collect()
}

fn same_page(actual: &Selection, expected: &Selection, case: &str) {
    assert!(
        actual.entries == expected.entries,
        "{case}: page entries differ; actual ranges {:?}, expected ranges {:?}",
        seq_ranges(actual),
        seq_ranges(expected)
    );
    assert_eq!(
        (actual.start, actual.end, actual.has_older, actual.has_newer),
        (
            expected.start,
            expected.end,
            expected.has_older,
            expected.has_newer
        ),
        "{case}: page coverage differs"
    );
}

#[tokio::test]
async fn replay_page_matches_full_projection_for_every_direction() {
    let (home, store) = seed(300).await;
    let snapshot = store.snapshot(AGENT).await.unwrap();
    let full = snapshot.replay("pi".into()).unwrap();
    for (direction, cursor, limit, whole_turns) in [
        ("tail", None, 20, false),
        ("tail", None, 1, false),
        ("before", Some(200u64), 20, false),
        ("after", Some(10u64), 20, false),
        ("after", Some(250u64), 0, false),
        ("tail", None, 20, true),
    ] {
        let expected = full
            .select(
                direction,
                cursor,
                limit,
                whole_turns,
                300,
                crate::PROJECTED_TIMELINE_PAGE_BYTES,
            )
            .unwrap();
        let actual = snapshot
            .replay_page(
                "pi".into(),
                direction,
                cursor,
                limit,
                whole_turns,
                crate::PROJECTED_TIMELINE_PAGE_BYTES,
            )
            .unwrap();
        same_page(
            &actual,
            &expected,
            &format!("{direction} cursor={cursor:?} limit={limit} wholeTurns={whole_turns}"),
        );
    }
    drop(home);
}

#[tokio::test]
async fn bounded_replay_keeps_only_the_window_plus_merge_context() {
    let (_home, store) = seed(400).await;
    let snapshot = store.snapshot(AGENT).await.unwrap();
    let full = snapshot.replay("pi".into()).unwrap();
    assert_eq!(full.size(), 400);
    // Tail replay discards old rows as it advances while preserving the
    // requested window and context; before/after replay keeps the cursor window.
    let page = snapshot
        .replay_page(
            "pi".into(),
            "tail",
            None,
            20,
            false,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!(page.entries.len(), 20);
    assert_eq!(page.end, Some(400));
    assert_eq!(page.start, Some(381));
    assert!(page.has_older);
}

#[tokio::test]
async fn replay_page_recovers_a_historical_window_before_large_independent_suffix() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = BufWriter::new(file);
    for seq in 1..=66_000u64 {
        serde_json::to_writer(
            &mut writer,
            &json!({
                "seq":seq,
                "timestamp":TIME,
                "provider":"pi",
                "item": if seq == 65_900 {
                    json!({"type":"assistant_message","messageId":"independent-after-cursor","text":"independent"})
                } else {
                    json!({"type":"notification","level":"info","message":seq.to_string()})
                }
            }),
        )
        .unwrap();
        writer.write_all(b"\n").unwrap();
    }
    writer.flush().unwrap();
    let snapshot = TimelineSnapshot::open(&path).unwrap();
    let page = snapshot
        .replay_page(
            "pi".into(),
            "before",
            Some(100),
            20,
            false,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!(page.entries.len(), 20);
    assert_eq!(
        seq_ranges(&page),
        (80..=99).map(|seq| (seq, seq)).collect::<Vec<_>>()
    );
    assert_eq!((page.start, page.end), (Some(80), Some(99)));
    let forward = snapshot
        .replay_page(
            "pi".into(),
            "after",
            Some(79),
            20,
            false,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    same_page(&forward, &page, "forward through folded prefix");
    assert!(page.has_older);
    assert!(page.has_newer);

    let page = snapshot
        .replay_page(
            "pi".into(),
            "before",
            Some(65_900),
            20,
            false,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!(page.entries.len(), 20);
    assert_eq!(
        seq_ranges(&page),
        (65_880..=65_899).map(|seq| (seq, seq)).collect::<Vec<_>>()
    );
    assert_eq!((page.start, page.end), (Some(65_880), Some(65_899)));
    assert!(page.has_older);
    assert!(page.has_newer);
}

#[tokio::test]
async fn replay_page_rejects_suffix_that_can_mutate_the_captured_window() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join(format!("{AGENT}.jsonl"));
    let rows = [
        json!({"seq":1,"timestamp":TIME,"provider":"pi","turnId":"tool-turn","item":{"type":"tool_call","callId":"tool","name":"x","status":"running","detail":{"type":"unknown","input":null,"output":null},"error":null}}),
        json!({"seq":2,"timestamp":TIME,"provider":"pi","item":{"type":"user_message","text":"next"}}),
        json!({"seq":3,"timestamp":TIME,"provider":"pi","turnId":"tool-turn","item":{"type":"tool_call","callId":"tool","name":"x","status":"completed","detail":{"type":"unknown","input":null,"output":null},"error":null}}),
    ];
    std::fs::write(
        &path,
        rows.iter()
            .map(|row| format!("{}\n", row))
            .collect::<String>(),
    )
    .unwrap();
    let snapshot = TimelineSnapshot::open(&path).unwrap();
    let result = snapshot.replay_page(
        "pi".into(),
        "before",
        Some(3),
        20,
        false,
        crate::PROJECTED_TIMELINE_PAGE_BYTES,
    );
    assert!(
        matches!(
            result,
            Err(StorageError::Invalid(
                "timeline page requires post-cursor merge replay"
            ))
        ),
        "unexpected replay result: is_ok={} error={:?}",
        result.is_ok(),
        result.as_ref().err()
    );
}

#[tokio::test]
async fn discard_oldest_keeps_coverage_and_leaves_one_row_readable() {
    let (home, store) = seed(120).await;
    let snapshot = store.snapshot(AGENT).await.unwrap();
    let mut projection = snapshot.replay("pi".into()).unwrap();
    projection.discard_oldest(100);
    assert_eq!(projection.size(), 20);
    assert_eq!(projection.folded_through(), 100);
    assert!(projection.needs_replay("before", Some(101), 1));
    assert!(projection.needs_replay("before", Some(102), 2));
    assert!(!projection.needs_replay("before", Some(102), 1));
    assert!(
        projection
            .select("tail", None, 0, false, 120, usize::MAX)
            .is_err()
    );
    let boundary = projection
        .select("tail", None, 20, false, 120, usize::MAX)
        .unwrap();
    assert_eq!(boundary.start, Some(101));
    assert!(boundary.has_older);
    let before = snapshot
        .replay_page(
            "pi".into(),
            "before",
            boundary.start,
            5,
            false,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!((before.start, before.end), (Some(96), Some(100)));
    let tail = projection
        .select(
            "tail",
            None,
            5,
            false,
            120,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!(tail.end, Some(120));
    // Coverage still spans the whole history even though the rows are gone:
    // the oldest surviving page still reports `hasOlder` rather than a gap.
    let oldest = projection
        .select(
            "tail",
            None,
            1,
            false,
            120,
            crate::PROJECTED_TIMELINE_PAGE_BYTES,
        )
        .unwrap();
    assert!(oldest.has_older);
    assert_eq!(oldest.start, Some(120));
    // Never discards the final row: at least one readable row must survive.
    projection.discard_oldest(usize::MAX);
    assert_eq!(projection.size(), 1);
    drop(home);
}
