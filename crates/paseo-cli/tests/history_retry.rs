use paseo_cli::{
    CliError,
    timeline::{Cursor, Entry, HistoryReader, HistoryRequest, Page},
};
use serde_json::json;

const EPOCH: &str = "history-retry";
const SINCE_MS: i64 = 1_767_225_600_000;
const OLD: &str = "2025-12-31T23:59:59.999Z";
const AT_SINCE: &str = "2026-01-01T00:00:00.000Z";
const NEW: &str = "2026-01-01T00:00:00.001Z";

fn size_errors() -> [CliError; 2] {
    [
        CliError::new("DAEMON_REQUEST_FAILED", "Logical message too large"),
        CliError::new(
            "INTERNAL_ERROR",
            "Projected timeline page exceeds response budget",
        ),
    ]
}

fn cursor(seq: u64) -> Cursor {
    Cursor {
        epoch: EPOCH.into(),
        seq,
    }
}

fn page(seqs: &[u64], timestamp: &str) -> Page {
    Page {
        epoch: EPOCH.into(),
        start_cursor: Some(cursor(seqs[0])),
        entries: seqs
            .iter()
            .map(|&seq| Entry {
                seq_start: seq,
                seq_end: None,
                timestamp: timestamp.into(),
                item: json!({"type": "assistant_message", "text": seq.to_string()}),
            })
            .collect(),
        has_older: true,
        reset: false,
        stale_cursor: false,
        gap: false,
    }
}

#[track_caller]
fn assert_request(reader: &HistoryReader, before: Option<u64>, limit: usize) {
    assert_eq!(
        reader.request(),
        Some(HistoryRequest {
            before: before.map(cursor),
            limit,
        })
    );
}

#[test]
fn retries_preserve_the_cursor_and_count_only_items_kept_since_the_cutoff() {
    let [logical, projected] = size_errors();
    let mut reader = HistoryReader::new(Some(7), Some(SINCE_MS));
    assert_request(&reader, None, 7);
    reader.accept_page(page(&[10, 11], NEW)).unwrap();
    assert_request(&reader, Some(10), 5);

    assert_eq!(reader.retry_after_page_size_error(&logical), Ok(true));
    assert_request(&reader, Some(10), 2);
    reader.accept_page(page(&[8, 9], AT_SINCE)).unwrap();
    assert_request(&reader, Some(8), 2);

    // The old page advances the cursor but leaves three matching items to find.
    reader.accept_page(page(&[6, 7], OLD)).unwrap();
    assert_request(&reader, Some(6), 2);
    assert_eq!(reader.retry_after_page_size_error(&projected), Ok(true));
    assert_request(&reader, Some(6), 1);

    reader.accept_page(page(&[5], NEW)).unwrap();
    assert_request(&reader, Some(5), 1);
    reader.accept_page(page(&[4], AT_SINCE)).unwrap();
    assert_request(&reader, Some(4), 1);
    reader.accept_page(page(&[3], NEW)).unwrap();
    assert_eq!(reader.request(), None);

    let items = reader.finish().unwrap();
    let texts: Vec<_> = items
        .iter()
        .map(|item| item["text"].as_str().unwrap())
        .collect();
    assert_eq!(texts, ["3", "4", "5", "8", "9", "10", "11"]);
}

#[test]
fn either_size_error_at_limit_one_rejects_partial_history() {
    for error in size_errors() {
        let mut reader = HistoryReader::new(Some(4), Some(SINCE_MS));
        assert_request(&reader, None, 4);
        assert_eq!(reader.retry_after_page_size_error(&error), Ok(true));
        assert_request(&reader, None, 2);
        reader.accept_page(page(&[8, 9], NEW)).unwrap();
        assert_request(&reader, Some(8), 2);
        assert_eq!(reader.retry_after_page_size_error(&error), Ok(true));
        assert_request(&reader, Some(8), 1);

        let failure = reader.retry_after_page_size_error(&error).unwrap_err();
        assert_eq!(failure.code, "TIMELINE_ITEM_TOO_LARGE");
        assert!(failure.message.contains("limit 1"));
        assert_request(&reader, Some(8), 1);
        assert_eq!(reader.finish().unwrap_err().code, "TIMELINE_INCOMPLETE");
    }
}

#[test]
fn unrelated_error_leaves_the_pending_request_unchanged() {
    let mut reader = HistoryReader::new(Some(6), Some(SINCE_MS));
    assert_request(&reader, None, 6);
    reader.accept_page(page(&[8, 9], NEW)).unwrap();
    assert_request(&reader, Some(8), 4);

    let error = CliError::new("INTERNAL_ERROR", "Storage is unavailable");
    assert_eq!(reader.retry_after_page_size_error(&error), Ok(false));
    assert_request(&reader, Some(8), 4);
    assert_eq!(reader.finish().unwrap_err().code, "TIMELINE_INCOMPLETE");
}
