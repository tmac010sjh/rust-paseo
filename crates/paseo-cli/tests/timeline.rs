use paseo_cli::timeline::*;
use serde_json::{Value, json};

fn page(start: u64, end: u64, has_older: bool) -> Page {
    Page {
        epoch: "epoch-fixture".into(),
        entries: (start..=end)
            .map(|seq| Entry {
                seq_start: seq,
                seq_end: None,
                timestamp: "2026-12-08T00:00:00Z".into(),
                item: json!({"type":"assistant_message","text":seq.to_string()}),
            })
            .collect(),
        has_older,
        start_cursor: Some(Cursor {
            epoch: "epoch-fixture".into(),
            seq: start,
        }),
        reset: false,
        stale_cursor: false,
        gap: false,
    }
}

#[test]
fn tail_zero_makes_no_history_request() {
    let reader = HistoryReader::new(Some(0), None);
    assert!(reader.request().is_none());
    assert_eq!(reader.finish().unwrap(), Vec::<Value>::new());
}

#[test]
fn history_pages_are_reversed_by_page_without_reversing_each_page() {
    let mut reader = HistoryReader::new(None, None);
    assert_eq!(reader.request().unwrap().limit, 200);
    assert!(reader.request().unwrap().before.is_none());
    reader.accept_page(page(5, 7, true)).unwrap();
    assert_eq!(reader.request().unwrap().before.unwrap().seq, 5);
    reader.accept_page(page(3, 4, true)).unwrap();
    reader.accept_page(page(1, 2, false)).unwrap();
    let texts: Vec<_> = reader
        .finish()
        .unwrap()
        .into_iter()
        .map(|v| v["text"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(texts, ["1", "2", "3", "4", "5", "6", "7"]);
}

#[test]
fn tail_reduces_the_last_request_and_stops_at_budget() {
    let mut reader = HistoryReader::new(Some(205), None);
    reader.accept_page(page(6, 205, true)).unwrap();
    assert_eq!(reader.request().unwrap().limit, 5);
    reader.accept_page(page(1, 5, true)).unwrap();
    assert!(reader.request().is_none());
    assert_eq!(reader.finish().unwrap().len(), 205);
}

#[test]
fn too_large_retries_same_cursor_and_halves_limit_including_tail_budget() {
    let mut reader = HistoryReader::new(Some(5), None);
    assert_eq!(reader.request().unwrap().limit, 5);
    reader.message_too_large().unwrap();
    assert_eq!(reader.request().unwrap().limit, 2);
    reader.accept_page(page(4, 5, true)).unwrap();
    let cursor = reader.request().unwrap().before;
    reader.message_too_large().unwrap();
    assert_eq!(reader.request().unwrap().limit, 1);
    assert_eq!(reader.request().unwrap().before, cursor);
    assert_eq!(
        reader.message_too_large().unwrap_err().code,
        "TIMELINE_ITEM_TOO_LARGE"
    );
}

#[test]
fn epoch_changes_and_history_reset_flags_reject_partial_output() {
    for field in ["epoch", "reset", "staleCursor", "gap"] {
        let mut reader = HistoryReader::new(None, None);
        reader.accept_page(page(3, 4, true)).unwrap();
        let mut next = page(1, 2, false);
        match field {
            "epoch" => next.epoch = "replaced".into(),
            "reset" => next.reset = true,
            "staleCursor" => next.stale_cursor = true,
            _ => next.gap = true,
        }
        assert_eq!(
            reader.accept_page(next).unwrap_err().code,
            "TIMELINE_CHANGED"
        );
        assert_eq!(reader.finish().unwrap_err().code, "TIMELINE_INCOMPLETE");
    }
}

#[test]
fn missing_zero_future_wrong_epoch_or_unsafe_cursors_fail_closed() {
    for kind in ["missing", "zero", "future", "wrong_epoch", "unsafe"] {
        let mut reader = HistoryReader::new(None, None);
        let mut next = page(3, 4, true);
        match kind {
            "missing" => next.start_cursor = None,
            "zero" => next.start_cursor.as_mut().unwrap().seq = 0,
            "future" => next.start_cursor.as_mut().unwrap().seq = 4,
            "wrong_epoch" => next.start_cursor.as_mut().unwrap().epoch = "other".into(),
            _ => next.start_cursor.as_mut().unwrap().seq = 9_007_199_254_740_992,
        }
        assert_eq!(
            reader.accept_page(next).unwrap_err().code,
            "TIMELINE_INVALID_CURSOR",
            "{kind}"
        );
    }
}

#[test]
fn repeated_cursor_cannot_loop_forever() {
    let mut reader = HistoryReader::new(None, None);
    reader.accept_page(page(3, 4, true)).unwrap();
    assert_eq!(
        reader.accept_page(page(3, 4, true)).unwrap_err().code,
        "TIMELINE_INVALID_CURSOR"
    );
}

#[test]
fn empty_older_pages_require_a_monotonically_decreasing_cursor() {
    let mut reader = HistoryReader::new(None, None);
    let mut empty = page(3, 4, true);
    empty.entries.clear();
    reader.accept_page(empty.clone()).unwrap();
    assert_eq!(
        reader.accept_page(empty).unwrap_err().code,
        "TIMELINE_INVALID_CURSOR"
    );
}

#[test]
fn final_empty_page_can_omit_cursor() {
    let mut reader = HistoryReader::new(None, None);
    let mut empty = page(1, 1, false);
    empty.entries.clear();
    empty.start_cursor = None;
    reader.accept_page(empty).unwrap();
    assert!(reader.finish().unwrap().is_empty());
}

#[test]
fn incomplete_and_oversized_pages_never_report_success() {
    assert_eq!(
        HistoryReader::new(None, None).finish().unwrap_err().code,
        "TIMELINE_INCOMPLETE"
    );
    let mut reader = HistoryReader::new(Some(1), None);
    assert_eq!(
        reader.accept_page(page(1, 2, false)).unwrap_err().code,
        "TIMELINE_INVALID_PAGE"
    );
}

#[test]
fn since_filter_precedes_tail_accounting() {
    let since = paseo_cli::model::timestamp_ms("2026-12-08T00:00:00Z").unwrap();
    let mut reader = HistoryReader::new(Some(2), Some(since));
    let mut latest = page(3, 4, true);
    latest.entries[0].timestamp = "2026-12-07T23:59:59Z".into();
    reader.accept_page(latest).unwrap();
    assert_eq!(reader.request().unwrap().limit, 1);
    reader.accept_page(page(2, 2, false)).unwrap();
    let items = reader.finish().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["text"], "2");
    assert_eq!(items[1]["text"], "4");
}

#[test]
fn snapshot_filtering_precedes_display_tail_and_zero_returns_empty_array() {
    let items = vec![
        json!({"type":"assistant_message","text":"one"}),
        json!({"type":"error"}),
        json!({"type":"assistant_message","text":"two"}),
        json!({"type":"tool_call"}),
    ];
    assert_eq!(
        logs_snapshot("id", &items, Some("text"), Some(1)),
        json!({"agentId":"id","items":[{"type":"assistant_message","text":"two"}]})
    );
    assert_eq!(
        logs_snapshot("id", &items, None, Some(0)),
        json!({"agentId":"id","items":[]})
    );
    assert_eq!(
        logs_snapshot("id", &[], None, None),
        json!({"agentId":"id","items":[]})
    );
}

#[test]
fn follow_is_ndjson_of_items_without_snapshot_envelopes() {
    let item = json!({"type":"assistant_message","text":"line one\nline two"});
    let line = follow_json_item(&item, Some("TEXT")).unwrap();
    assert_eq!(line.lines().count(), 1);
    assert!(line.ends_with('\n'));
    assert_eq!(serde_json::from_str::<Value>(&line).unwrap(), item);
    assert!(follow_json_item(&item, Some("errors")).is_none());
    assert!(matches_filter(
        &json!({"type":"permission_requested"}),
        Some("permissions")
    ));
}
