//! Transport-independent timeline pagination state machine.
//! The future async adapter drives request -> accept_page without blocking I/O here.
use crate::{CliError, model::timestamp_ms};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

const MAX_SAFE_SEQ: u64 = 9_007_199_254_740_991;

#[cfg(test)]
#[path = "timeline_projection_tests.rs"]
mod projection_tests;
#[cfg(test)]
#[path = "timeline_tests.rs"]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cursor {
    pub epoch: String,
    pub seq: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Entry {
    pub seq_start: u64,
    /// Source coverage may overlap later anchors after lifecycle updates.
    /// Older offline fixtures omit this field and represent a single source.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq_end: Option<u64>,
    pub timestamp: String,
    pub item: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Page {
    pub epoch: String,
    pub entries: Vec<Entry>,
    pub has_older: bool,
    pub start_cursor: Option<Cursor>,
    #[serde(default)]
    pub reset: bool,
    #[serde(default)]
    pub stale_cursor: bool,
    #[serde(default)]
    pub gap: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryRequest {
    /// None means tail; Some means before this cursor. Projection is always projected.
    pub before: Option<Cursor>,
    pub limit: usize,
}

pub struct HistoryReader {
    cursor: Option<Cursor>,
    epoch: Option<String>,
    tail: Option<usize>,
    since_ms: Option<i64>,
    page_limit: usize,
    kept: usize,
    chunks: Vec<Vec<Value>>,
    finished: bool,
}

impl HistoryReader {
    /// tail counts projected items kept after the timestamp filter, not source
    /// events or text lines. A coverage-expanded tail page may exceed this
    /// budget; logs_snapshot applies the final display tail after item filtering.
    /// When filtering by item type, pass None here, then filter and apply display tail.
    pub fn new(tail: Option<usize>, since_ms: Option<i64>) -> Self {
        Self {
            cursor: None,
            epoch: None,
            tail,
            since_ms,
            page_limit: 200,
            kept: 0,
            chunks: Vec::new(),
            finished: tail == Some(0),
        }
    }

    pub fn request(&self) -> Option<HistoryRequest> {
        if self.finished {
            return None;
        }
        Some(HistoryRequest {
            before: self.cursor.clone(),
            limit: self.tail.map_or(self.page_limit, |tail| {
                self.page_limit.min(tail.saturating_sub(self.kept))
            }),
        })
    }

    /// Retry the same cursor with a smaller page after either a transport or
    /// projected-response budget error.
    pub fn retry_after_page_size_error(&mut self, error: &CliError) -> Result<bool, CliError> {
        if error.message != "Logical message too large"
            && error.message != "Projected timeline page exceeds response budget"
        {
            return Ok(false);
        }
        self.message_too_large()?;
        Ok(true)
    }

    /// Halve the page after a size error, preserving the cursor for a retry.
    pub fn message_too_large(&mut self) -> Result<(), CliError> {
        let request = self
            .request()
            .ok_or_else(|| CliError::new("TIMELINE_FINISHED", "Timeline is already complete"))?;
        if request.limit <= 1 {
            return Err(CliError::new(
                "TIMELINE_ITEM_TOO_LARGE",
                "A timeline entry exceeds the response size limit even at limit 1.",
            ));
        }
        self.page_limit = (request.limit / 2).max(1);
        Ok(())
    }

    pub fn accept_page(&mut self, page: Page) -> Result<(), CliError> {
        let request = self
            .request()
            .ok_or_else(|| CliError::new("TIMELINE_FINISHED", "Timeline is already complete"))?;
        if page.reset
            || page.stale_cursor
            || page.gap
            || self.epoch.as_ref().is_some_and(|e| e != &page.epoch)
        {
            return Err(CliError::new(
                "TIMELINE_CHANGED",
                "Timeline changed while reading history; retry the command.",
            ));
        }
        if page.has_older && page.start_cursor.is_none() {
            return Err(invalid_cursor());
        }
        if let Some(cursor) = &page.start_cursor
            && (cursor.epoch != page.epoch
                || cursor.seq == 0
                || cursor.seq > MAX_SAFE_SEQ
                || self
                    .cursor
                    .as_ref()
                    .is_some_and(|previous| cursor.seq >= previous.seq))
        {
            return Err(invalid_cursor());
        }
        if !valid_anchors(&page.entries, request.before.as_ref()) {
            return Err(invalid_page(
                "Timeline entries have invalid or overlapping page anchors",
                &request,
                page.entries.len(),
            ));
        }
        if let Some(cursor) = &page.start_cursor
            && page
                .entries
                .first()
                .is_some_and(|entry| cursor.seq > entry.seq_start)
        {
            return Err(invalid_cursor());
        }
        if page.entries.len() > request.limit
            && (request.before.is_some() || !valid_tail_expansion(&page.entries, request.limit))
        {
            return Err(invalid_page(
                "Timeline returned more entries than requested without valid tail coverage",
                &request,
                page.entries.len(),
            ));
        }
        self.epoch = Some(page.epoch);
        let items: Vec<_> = page
            .entries
            .into_iter()
            .filter(|entry| {
                self.since_ms.is_none_or(|since| {
                    timestamp_ms(&entry.timestamp).is_some_and(|time| time >= since)
                })
            })
            .map(|entry| entry.item)
            .collect();
        self.kept += items.len();
        self.chunks.push(items);
        self.finished = !page.has_older || self.tail.is_some_and(|tail| self.kept >= tail);
        self.cursor = page.start_cursor;
        Ok(())
    }

    /// Partial history is never presented as a successful complete snapshot.
    pub fn finish(self) -> Result<Vec<Value>, CliError> {
        if !self.finished {
            return Err(CliError::new(
                "TIMELINE_INCOMPLETE",
                "Timeline history has not finished loading",
            ));
        }
        Ok(self.chunks.into_iter().rev().flatten().collect())
    }
}

/// Anchors determine display order and before-page membership. seqEnd may
/// cross the previous cursor when a tool is updated during pagination.
fn valid_anchors(entries: &[Entry], before: Option<&Cursor>) -> bool {
    let mut previous = 0;
    for entry in entries {
        let end = entry.seq_end.unwrap_or(entry.seq_start);
        if entry.seq_start <= previous
            || end < entry.seq_start
            || end > MAX_SAFE_SEQ
            || before.is_some_and(|cursor| entry.seq_start >= cursor.seq)
        {
            return false;
        }
        previous = entry.seq_start;
    }
    true
}

/// v0.21.0 projected tail selects the last `limit` entries, then moves the
/// start left to the beginning of its source-coverage span. Reconstruct that
/// span up to the nominal start: every extra prefix entry must belong to it.
/// Missing seqEnd can represent a single-source entry but cannot prove overlap.
fn valid_tail_expansion(entries: &[Entry], limit: usize) -> bool {
    let nominal_start = entries.len() - limit;
    let spans = paseo_storage::timeline_reduce::coverage_spans(entries.iter().enumerate().map(
        |(index, entry)| {
            (
                index,
                entry.seq_start,
                entry.seq_end.unwrap_or(entry.seq_start),
            )
        },
    ));
    paseo_storage::timeline_reduce::covered_start(&spans, nominal_start) == 0
}

fn invalid_page(reason: &str, request: &HistoryRequest, actual: usize) -> CliError {
    let direction = if request.before.is_some() {
        "before"
    } else {
        "tail"
    };
    CliError::new(
        "TIMELINE_INVALID_PAGE",
        format!(
            "{reason} (direction={direction}, limit={}, entries={actual})",
            request.limit
        ),
    )
}

fn invalid_cursor() -> CliError {
    CliError::new(
        "TIMELINE_INVALID_CURSOR",
        "Invalid timeline cursor while reading history.",
    )
}

pub fn matches_filter(item: &Value, filter: Option<&str>) -> bool {
    let Some(filter) = filter.filter(|s| !s.is_empty()) else {
        return true;
    };
    let filter = filter.to_lowercase();
    let kind = item
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_lowercase();
    match filter.as_str() {
        "tools" => kind == "tool_call",
        "text" => ["user_message", "assistant_message", "reasoning"].contains(&kind.as_str()),
        "errors" => kind == "error",
        "permissions" => kind.contains("permission"),
        other => kind.contains(other),
    }
}

pub fn logs_snapshot(
    agent_id: &str,
    items: &[Value],
    filter: Option<&str>,
    tail: Option<usize>,
) -> Value {
    let items: Vec<_> = items
        .iter()
        .filter(|item| matches_filter(item, filter))
        .collect();
    let start = tail.map_or(0, |tail| items.len().saturating_sub(tail));
    json!({"agentId": agent_id, "items": &items[start..]})
}

pub fn follow_json_item(item: &Value, filter: Option<&str>) -> Option<String> {
    matches_filter(item, filter).then(|| format!("{item}\n"))
}
