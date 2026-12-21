//! f1e487: exercise the real storage projection -> CLI contract in lib gates.
//! Source events, projected response entries and displayed items are different units.
use super::*;
use paseo_storage::timeline_reduce::Projection;
use std::collections::BTreeSet;

const TIMESTAMP: &str = "2026-12-16T00:00:00Z";

fn message(index: usize) -> Value {
    json!({"type":"assistant_message","messageId":format!("m-{index}"),"text":format!("log-{index}")})
}

fn tool(id: &str, status: &str) -> Value {
    json!({"type":"tool_call","callId":id,"name":"shell",
        "detail":{"type":"shell","command":"true"},"status":status,"error":null})
}

fn append(projection: &mut Projection, item: Value) {
    let row = serde_json::from_value(json!({"seq":projection.head()+1,
        "provider":"pi","timestamp":TIMESTAMP,"item":item}))
    .unwrap();
    projection.append(&row).unwrap();
}

fn fetch(projection: &Projection, request: &HistoryRequest) -> Page {
    let selection = projection
        .select(
            if request.before.is_some() {
                "before"
            } else {
                "tail"
            },
            request.before.as_ref().map(|cursor| cursor.seq),
            request.limit,
            false,
            projection.head(),
            usize::MAX,
        )
        .unwrap();
    serde_json::from_value(json!({"epoch":"f1e487","entries":selection.entries,
        "hasOlder":selection.has_older,
        "startCursor":selection.start.map(|seq| json!({"epoch":"f1e487","seq":seq}))}))
    .unwrap()
}

/// A starts, B starts before A completes, then B completes after A.
/// Expected display anchors are independent of the source completion order.
fn overlapping_tools(prefix: usize, width: usize) -> (Projection, Vec<Value>) {
    let mut projection = Projection::new("pi".into());
    let mut expected: Vec<_> = (1..=prefix).map(message).collect();
    for item in &expected {
        append(&mut projection, item.clone());
    }
    append(&mut projection, tool("a", "running"));
    for index in prefix + 1..=prefix + width {
        append(&mut projection, message(index));
    }
    append(&mut projection, tool("b", "running"));
    for index in prefix + width + 1..=prefix + 2 * width {
        append(&mut projection, message(index));
    }
    append(&mut projection, tool("a", "completed"));
    for index in prefix + 2 * width + 1..=prefix + 3 * width {
        append(&mut projection, message(index));
    }
    append(&mut projection, tool("b", "completed"));
    expected.push(tool("a", "completed"));
    expected.extend((prefix + 1..=prefix + width).map(message));
    expected.push(tool("b", "completed"));
    expected.extend((prefix + width + 1..=prefix + 3 * width).map(message));
    (projection, expected)
}

#[test]
fn f1e487_tail_18_counts_real_projected_items_for_empty_small_and_large_histories() {
    for count in [0_usize, 1, 17, 18, 19, 401] {
        let mut projection = Projection::new("pi".into());
        let expected: Vec<_> = (1..=count).map(message).collect();
        for item in &expected {
            append(&mut projection, item.clone());
        }
        let mut reader = HistoryReader::new(Some(18), None);
        let page = fetch(&projection, &reader.request().unwrap());
        assert_eq!(projection.head(), count as u64);
        assert_eq!(page.entries.len(), count.min(18));
        reader.accept_page(page).unwrap();
        assert!(reader.request().is_none());
        let snapshot = logs_snapshot("f1e487", &reader.finish().unwrap(), None, Some(18));
        assert_eq!(
            snapshot["items"],
            json!(expected[count.saturating_sub(18)..])
        );
    }
}

#[test]
fn tail_18_expands_only_while_a_late_tool_update_covers_the_window_start() {
    let mut projection = Projection::new("pi".into());
    append(&mut projection, message(0));
    append(&mut projection, tool("late", "running"));
    for index in 1..=18 {
        append(&mut projection, message(index));
    }
    append(&mut projection, tool("late", "completed"));

    // The old tool spans seq 2..21. With 17 newer messages the nominal
    // start is still inside it (seq 20); one more moves it outside (seq 22).
    for newer in 0..=18 {
        if newer > 0 {
            append(&mut projection, message(18 + newer));
        }
        let mut reader = HistoryReader::new(Some(18), None);
        let page = fetch(&projection, &reader.request().unwrap());
        let (start, count) = if newer < 18 {
            (2, 19 + newer)
        } else {
            (22, 18)
        };
        assert_eq!(page.start_cursor.as_ref().unwrap().seq, start);
        assert_eq!(page.entries.len(), count);
        reader.accept_page(page).unwrap();
        let snapshot = logs_snapshot("96a3c4", &reader.finish().unwrap(), None, Some(18));
        let expected: Vec<_> = (newer + 1..=newer + 18).map(message).collect();
        assert_eq!(snapshot["items"], json!(expected));
    }
}

#[test]
fn f1e487_tail_18_accepts_transitive_tool_coverage_but_displays_only_latest_18() {
    let (projection, expected) = overlapping_tools(7, 7);
    let mut reader = HistoryReader::new(Some(18), None);
    let page = fetch(&projection, &reader.request().unwrap());
    // 32 source events collapse into 30 projected entries; tail expands to
    // 23 entries because A's coverage overlaps B's beyond the nominal start.
    assert_eq!(projection.head(), 32);
    assert_eq!(expected.len(), 30);
    assert_eq!(page.entries.len(), 23);
    assert_eq!(page.start_cursor.as_ref().unwrap().seq, 8);
    assert!(page.has_older);
    assert_eq!(page.entries[0].seq_end, Some(24));
    assert_eq!(page.entries[8].seq_start, 16);
    assert_eq!(page.entries[8].seq_end, Some(32));
    reader.accept_page(page).unwrap();
    let snapshot = logs_snapshot("f1e487", &reader.finish().unwrap(), None, Some(18));
    assert_eq!(snapshot["items"], json!(expected[12..]));
    assert_eq!(snapshot["items"][3]["callId"], "b");
    assert_eq!(snapshot["items"][3]["status"], "completed");
}

#[test]
fn f1e487_tail_18_requires_transitive_coverage_past_the_first_tools_end() {
    let (projection, expected) = overlapping_tools(7, 20);
    let mut reader = HistoryReader::new(Some(18), None);
    let page = fetch(&projection, &reader.request().unwrap());
    // A spans 8..50 and B spans 29..71. The nominal tail starts at 53,
    // beyond A's end; B must bridge that start back through A's coverage.
    assert_eq!(projection.head(), 71);
    assert_eq!(expected.len(), 69);
    assert_eq!(page.entries.len(), 62);
    assert_eq!(page.start_cursor.as_ref().unwrap().seq, 8);
    assert_eq!(page.entries[0].seq_end, Some(50));
    assert_eq!(page.entries[21].seq_start, 29);
    assert_eq!(page.entries[21].seq_end, Some(71));
    assert_eq!(page.entries[page.entries.len() - 18].seq_start, 53);
    reader.accept_page(page).unwrap();
    let snapshot = logs_snapshot("f1e487", &reader.finish().unwrap(), None, Some(18));
    assert_eq!(snapshot["items"], json!(expected[51..]));
}

#[test]
fn f1e487_real_projection_pagination_excludes_new_anchors_without_losing_boundaries() {
    let (mut projection, expected) = overlapping_tools(430, 110);
    let mut reader = HistoryReader::new(None, None);
    let first = fetch(&projection, &reader.request().unwrap());
    assert_eq!(projection.head(), 764);
    assert_eq!(first.entries.len(), 332);
    assert_eq!(first.start_cursor.as_ref().unwrap().seq, 431);
    reader.accept_page(first).unwrap();
    let mut pages = 1;
    while let Some(request) = reader.request() {
        assert!(pages < 5);
        let before = request.before.as_ref().unwrap().seq;
        // New source anchors arrive between page reads, as in the real
        // concurrent SessionDispatcher integration test. They belong to a
        // fresh tail, not any before page in this in-progress snapshot.
        append(&mut projection, message(10_000 + pages));
        let page = fetch(&projection, &request);
        assert!(page.entries.len() <= request.limit);
        assert!(page.entries.iter().all(|entry| entry.seq_start < before));
        assert!(page.start_cursor.as_ref().unwrap().seq < before);
        reader.accept_page(page).unwrap();
        pages += 1;
    }
    assert_eq!(pages, 4);
    let items = reader.finish().unwrap();
    assert_eq!(items, expected);
    let ids: BTreeSet<_> = items
        .iter()
        .map(|item| {
            item["messageId"]
                .as_str()
                .or_else(|| item["callId"].as_str())
                .unwrap()
        })
        .collect();
    assert_eq!(ids.len(), items.len());
    let mut latest = HistoryReader::new(Some(18), None);
    latest
        .accept_page(fetch(&projection, &latest.request().unwrap()))
        .unwrap();
    let snapshot = logs_snapshot("f1e487", &latest.finish().unwrap(), None, Some(18));
    let mut fresh = expected;
    fresh.extend((1..pages).map(|index| message(10_000 + index)));
    assert_eq!(snapshot["items"], json!(fresh[fresh.len() - 18..]));
}
