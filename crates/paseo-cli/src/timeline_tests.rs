//! Regression for bug-20261216-a3a006: projected tail windows expand for source coverage.
use super::*;

fn page(start: u64, count: usize, has_older: bool) -> Page {
    serde_json::from_value(json!({
        "epoch":"fixture", "hasOlder":has_older,
        "startCursor":{"epoch":"fixture","seq":start},
        "entries":(start..start + count as u64).map(|seq| json!({
            "seqStart":seq,"seqEnd":seq,"timestamp":"2026-12-16T00:00:00Z",
            "item":{"type":"assistant_message","text":seq.to_string()}
        })).collect::<Vec<_>>()
    }))
    .unwrap()
}

fn expanded_page(start: u64, count: usize, has_older: bool) -> Page {
    let mut value = serde_json::to_value(page(start, count, has_older)).unwrap();
    // A tool starts before the nominal tail, completes after the interleaved
    // messages, and remains anchored at its start in the projected timeline.
    value["entries"][0]["seqEnd"] = json!(start + count as u64);
    value["entries"][0]["item"] = json!({"type":"tool_call","callId":"fixture-tool",
        "name":"shell","status":"completed","detail":{"type":"unknown","input":null,"output":null},"error":null});
    serde_json::from_value(value).unwrap()
}

#[test]
fn tail_18_accepts_coverage_expansion_and_displays_latest_items() {
    let mut reader = HistoryReader::new(Some(18), None);
    assert_eq!(reader.request().unwrap().limit, 18);
    reader.accept_page(expanded_page(10, 22, true)).unwrap();
    assert!(reader.request().is_none());
    let snapshot = logs_snapshot("fixture", &reader.finish().unwrap(), None, Some(18));
    let texts: Vec<_> = snapshot["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["text"].as_str().unwrap().parse::<u64>().unwrap())
        .collect();
    assert_eq!(texts, (14..=31).collect::<Vec<_>>());
}

#[test]
fn tails_below_equal_and_above_18_keep_the_same_display_unit() {
    for count in [0, 1, 17, 18, 19, 40] {
        let mut reader = HistoryReader::new(Some(18), None);
        let next = if count > 18 {
            expanded_page(1, count, false)
        } else {
            page(1, count, false)
        };
        reader.accept_page(next).unwrap();
        let snapshot = logs_snapshot("fixture", &reader.finish().unwrap(), None, Some(18));
        assert_eq!(snapshot["items"].as_array().unwrap().len(), count.min(18));
        if count > 0 {
            assert_eq!(
                snapshot["items"][count.min(18) - 1]["text"],
                count.to_string()
            );
        }
    }
}

#[test]
fn tail_counts_projected_items_instead_of_text_lines_or_source_sequences() {
    let mut latest = expanded_page(1000, 22, false);
    latest.entries.last_mut().unwrap().item["text"] = json!("first line\nsecond line\nthird line");
    let mut reader = HistoryReader::new(Some(18), None);
    reader.accept_page(latest).unwrap();
    let snapshot = logs_snapshot("fixture", &reader.finish().unwrap(), None, Some(18));
    let items = snapshot["items"].as_array().unwrap();
    assert_eq!(items.len(), 18);
    assert_eq!(items[0]["text"], "1004");
    assert_eq!(items[17]["text"], "first line\nsecond line\nthird line");
}

#[test]
fn expansion_must_cross_the_nominal_start_without_an_unrelated_prefix() {
    for invalid in [
        "no_span",
        "unrelated_prefix",
        "ends_before_start",
        "missing_end",
    ] {
        let mut value = serde_json::to_value(expanded_page(10, 22, true)).unwrap();
        match invalid {
            "no_span" => value["entries"][0]["seqEnd"] = json!(10),
            "unrelated_prefix" => {
                value["entries"][0]["seqEnd"] = json!(10);
                value["entries"][1]["seqEnd"] = json!(32);
            }
            "ends_before_start" => value["entries"][0]["seqEnd"] = json!(13),
            _ => {
                value["entries"][0]
                    .as_object_mut()
                    .unwrap()
                    .remove("seqEnd");
            }
        }
        let mut reader = HistoryReader::new(Some(18), None);
        let error = reader
            .accept_page(serde_json::from_value(value).unwrap())
            .unwrap_err();
        assert_eq!(error.code, "TIMELINE_INVALID_PAGE", "{invalid}");
        assert!(error.message.contains("limit=18"), "{}", error.message);
        assert!(error.message.contains("entries=22"), "{}", error.message);
        assert_eq!(reader.finish().unwrap_err().code, "TIMELINE_INCOMPLETE");
    }
}

#[test]
fn transitive_spans_allow_expansion_and_endpoint_is_inclusive() {
    let mut value = serde_json::to_value(page(1, 22, false)).unwrap();
    value["entries"][0]["seqEnd"] = json!(3);
    value["entries"][2]["seqEnd"] = json!(5);
    let mut reader = HistoryReader::new(Some(18), None);
    reader
        .accept_page(serde_json::from_value(value).unwrap())
        .unwrap();
    assert_eq!(reader.finish().unwrap().len(), 22);
}

#[test]
fn before_pages_still_reject_excess_even_with_overlapping_spans() {
    let mut reader = HistoryReader::new(Some(218), None);
    reader.accept_page(page(100, 200, true)).unwrap();
    assert_eq!(reader.request().unwrap().limit, 18);
    let error = reader.accept_page(expanded_page(70, 22, true)).unwrap_err();
    assert_eq!(error.code, "TIMELINE_INVALID_PAGE");
    assert!(error.message.contains("direction=before"));
    assert!(error.message.contains("limit=18"));
    assert!(error.message.contains("entries=22"));
}

#[test]
fn stable_anchors_cross_page_boundaries_despite_later_lifecycle_updates() {
    let mut reader = HistoryReader::new(Some(405), None);
    reader.accept_page(expanded_page(205, 220, true)).unwrap();
    assert_eq!(reader.request().unwrap().limit, 185);
    // Updates to older tools may extend past the cursor, but their anchors
    // stay strictly before it. Appended new anchors belong to a later snapshot.
    reader.accept_page(expanded_page(20, 185, true)).unwrap();
    assert!(reader.request().is_none());
    let items = reader.finish().unwrap();
    assert_eq!(items.len(), 405);
    let texts: Vec<_> = items
        .iter()
        .filter_map(|item| item["text"].as_str())
        .collect();
    assert_eq!(texts.len(), 403);
    assert_eq!(texts.first(), Some(&"21"));
    assert_eq!(texts.last(), Some(&"424"));
}

#[test]
fn projected_response_budget_error_retries_same_cursor_with_smaller_tail_pages() {
    let mut reader = HistoryReader::new(Some(80), None);
    let initial = reader.request().unwrap();
    assert_eq!(initial.limit, 80);
    assert_eq!(initial.before, None);

    // This is the exact application-level error emitted by the daemon when
    // all projected rows in the requested page exceed its 2 MiB response cap.
    let error = CliError::new(
        "INTERNAL_ERROR",
        "Projected timeline page exceeds response budget",
    );
    assert!(reader.retry_after_page_size_error(&error).unwrap());
    let retry = reader.request().unwrap();
    assert_eq!(retry.limit, 40);
    assert_eq!(retry.before, initial.before);

    reader.accept_page(page(41, 40, true)).unwrap();
    let next = reader.request().unwrap();
    assert_eq!(next.limit, 40);
    assert_eq!(next.before.as_ref().map(|cursor| cursor.seq), Some(41));
    reader.accept_page(page(1, 40, false)).unwrap();
    let items = reader.finish().unwrap();
    assert_eq!(items.len(), 80);
    assert_eq!(items.first().unwrap()["text"], "1");
    assert_eq!(items.last().unwrap()["text"], "80");
}

#[test]
fn unrelated_timeline_rpc_error_is_not_retried_as_a_page_size_error() {
    let mut reader = HistoryReader::new(Some(80), None);
    let request = reader.request().unwrap();
    let error = CliError::new("INTERNAL_ERROR", "Storage is unavailable");
    assert!(!reader.retry_after_page_size_error(&error).unwrap());
    assert_eq!(reader.request().unwrap(), request);
}

#[test]
fn shrink_retry_accepts_expanded_tail_without_changing_display_tail() {
    let mut reader = HistoryReader::new(Some(18), None);
    reader.message_too_large().unwrap();
    assert_eq!(reader.request().unwrap().limit, 9);
    reader.accept_page(expanded_page(10, 22, true)).unwrap();
    let snapshot = logs_snapshot("fixture", &reader.finish().unwrap(), None, Some(18));
    assert_eq!(snapshot["items"].as_array().unwrap().len(), 18);
    assert_eq!(snapshot["items"][0]["text"], "14");
}

#[test]
fn expanded_tail_applies_since_before_requesting_the_remaining_items() {
    let since = timestamp_ms("2026-12-16T00:00:00Z").unwrap();
    let mut latest = expanded_page(100, 22, true);
    for entry in &mut latest.entries[1..17] {
        entry.timestamp = "2026-12-15T23:59:59Z".into();
    }
    let mut reader = HistoryReader::new(Some(18), Some(since));
    reader.accept_page(latest).unwrap();
    assert_eq!(reader.request().unwrap().limit, 12);
    reader.accept_page(page(88, 12, true)).unwrap();
    assert!(reader.request().is_none());
    let items = reader.finish().unwrap();
    assert_eq!(items.len(), 18);
    assert_eq!(items[0]["text"], "88");
    assert_eq!(items[12]["type"], "tool_call");
    assert_eq!(items.last().unwrap()["text"], "121");
}

#[test]
fn invalid_order_ranges_and_cross_page_anchors_fail_closed() {
    for invalid in ["duplicate", "reverse", "zero", "unsafe", "range"] {
        let mut value = serde_json::to_value(page(1, 3, false)).unwrap();
        match invalid {
            "duplicate" => value["entries"][1]["seqStart"] = json!(1),
            "reverse" => value["entries"].as_array_mut().unwrap().swap(1, 2),
            "zero" => value["entries"][0]["seqStart"] = json!(0),
            "unsafe" => value["entries"][2]["seqEnd"] = json!(MAX_SAFE_SEQ + 1),
            _ => value["entries"][2]["seqEnd"] = json!(2),
        }
        let mut reader = HistoryReader::new(None, None);
        assert_eq!(
            reader
                .accept_page(serde_json::from_value(value).unwrap())
                .unwrap_err()
                .code,
            "TIMELINE_INVALID_PAGE",
            "{invalid}"
        );
    }
    let mut reader = HistoryReader::new(None, None);
    reader.accept_page(page(10, 2, true)).unwrap();
    // A decreasing cursor alone cannot detect this duplicate from a new append.
    assert_eq!(
        reader.accept_page(page(9, 2, true)).unwrap_err().code,
        "TIMELINE_INVALID_PAGE"
    );
}

#[test]
fn history_reader_covers_finished_large_page_and_change_states() {
    let mut finished = HistoryReader::new(Some(0), None);
    assert_eq!(
        finished.message_too_large().unwrap_err().code,
        "TIMELINE_FINISHED"
    );
    let mut finished = HistoryReader::new(Some(0), None);
    assert_eq!(
        finished.accept_page(page(1, 1, false)).unwrap_err().code,
        "TIMELINE_FINISHED"
    );

    let mut single = HistoryReader::new(Some(1), None);
    assert_eq!(
        single.message_too_large().unwrap_err().code,
        "TIMELINE_ITEM_TOO_LARGE"
    );
    let mut large = HistoryReader::new(None, None);
    large.message_too_large().unwrap();
    assert_eq!(large.request().unwrap().limit, 100);

    for mutate in [
        (|v: &mut Value| v["reset"] = json!(true)) as fn(&mut Value),
        |v| v["staleCursor"] = json!(true),
        |v| v["gap"] = json!(true),
    ] {
        let mut value = serde_json::to_value(page(1, 1, false)).unwrap();
        mutate(&mut value);
        let page: Page = serde_json::from_value(value).unwrap();
        let mut reader = HistoryReader::new(None, None);
        assert_eq!(
            reader.accept_page(page).unwrap_err().code,
            "TIMELINE_CHANGED"
        );
    }
    let mut reader = HistoryReader::new(None, None);
    reader.accept_page(page(1, 1, true)).unwrap();
    let mut other = serde_json::to_value(page(2, 1, false)).unwrap();
    other["epoch"] = json!("other");
    other["startCursor"] = json!({"epoch":"other","seq":2});
    let other: Page = serde_json::from_value(other).unwrap();
    assert_eq!(
        reader.accept_page(other).unwrap_err().code,
        "TIMELINE_CHANGED"
    );
}

#[test]
fn history_reader_rejects_every_invalid_cursor_shape() {
    let mut value = serde_json::to_value(page(1, 1, true)).unwrap();
    value["startCursor"] = Value::Null;
    let missing: Page = serde_json::from_value(value).unwrap();
    let mut reader = HistoryReader::new(None, None);
    assert_eq!(
        reader.accept_page(missing).unwrap_err().code,
        "TIMELINE_INVALID_CURSOR"
    );

    for cursor in [
        json!({"epoch":"wrong","seq":1}),
        json!({"epoch":"fixture","seq":0}),
        json!({"epoch":"fixture","seq":9_007_199_254_740_992_u64}),
    ] {
        let mut value = serde_json::to_value(page(1, 1, false)).unwrap();
        value["startCursor"] = cursor;
        let page: Page = serde_json::from_value(value).unwrap();
        let mut reader = HistoryReader::new(None, None);
        assert_eq!(
            reader.accept_page(page).unwrap_err().code,
            "TIMELINE_INVALID_CURSOR"
        );
    }

    let mut reader = HistoryReader::new(None, None);
    reader.accept_page(page(5, 1, true)).unwrap();
    let mut non_decreasing = serde_json::to_value(page(3, 1, false)).unwrap();
    non_decreasing["startCursor"] = json!({"epoch":"fixture","seq":5});
    let non_decreasing: Page = serde_json::from_value(non_decreasing).unwrap();
    assert_eq!(
        reader.accept_page(non_decreasing).unwrap_err().code,
        "TIMELINE_INVALID_CURSOR"
    );

    let mut value = serde_json::to_value(page(5, 1, false)).unwrap();
    value["startCursor"] = json!({"epoch":"fixture","seq":6});
    let cursor_after: Page = serde_json::from_value(value).unwrap();
    let mut reader = HistoryReader::new(None, None);
    assert_eq!(
        reader.accept_page(cursor_after).unwrap_err().code,
        "TIMELINE_INVALID_CURSOR"
    );
}

#[test]
fn filters_and_follow_json_items_cover_named_kinds() {
    assert!(matches_filter(&json!({"type":"tool_call"}), Some("tools")));
    assert!(!matches_filter(&json!({"type":"error"}), Some("tools")));
    assert!(matches_filter(&json!({"type":"error"}), Some("errors")));
    assert!(matches_filter(
        &json!({"type":"permission_request"}),
        Some("permissions")
    ));
    assert!(!matches_filter(
        &json!({"type":"assistant_message"}),
        Some("errors")
    ));
    let item = json!({"type":"assistant_message","text":"hi"});
    assert_eq!(
        follow_json_item(&item, Some("text")),
        Some(format!("{item}\n"))
    );
    assert_eq!(follow_json_item(&item, Some("errors")), None);
}
