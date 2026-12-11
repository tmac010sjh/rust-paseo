//! Unread attention is an edge, independent of the current lifecycle level.
//! These helpers run inside an Agent's existing durable update transaction.
use paseo_storage::AgentRecord;
use serde_json::{Value, json};

use crate::dispatch::{DispatchError, Result};

#[derive(Clone, Copy)]
pub(crate) enum Mutation {
    Clear,
    MarkUnread,
}

fn unread(record: &AgentRecord) -> bool {
    record.extra.get("requiresAttention") == Some(&Value::Bool(true))
}
fn reason(record: &AgentRecord) -> Option<&str> {
    record.extra.get("attentionReason").and_then(Value::as_str)
}
fn raises_attention(record: &AgentRecord) -> bool {
    record.extra.get("internal") != Some(&Value::Bool(true))
        && record.extra.get("background") != Some(&Value::Bool(true))
}
fn set(record: &mut AgentRecord, reason: Option<&str>, at: &str) {
    record
        .extra
        .insert("requiresAttention".into(), json!(reason.is_some()));
    record.extra.insert("attentionReason".into(), json!(reason));
    record.extra.insert(
        "attentionTimestamp".into(),
        reason.map_or(Value::Null, |_| json!(at)),
    );
}

/// Returns the attention edge to notify, if any. Repeated snapshots must not
/// re-raise an already-read finish/error. An unread finish can be notified again
/// without changing its original timestamp.
pub(crate) fn on_status(
    record: &mut AgentRecord,
    previous: Option<&str>,
    at: &str,
) -> Option<&'static str> {
    if !raises_attention(record) {
        return None;
    }
    if previous != Some("error") && record.last_status == "error" {
        return raise_error(record, at);
    }
    if previous == Some("running") && record.last_status == "idle" {
        if unread(record) {
            return (reason(record) == Some("finished")).then_some("finished");
        }
        set(record, Some("finished"), at);
        return Some("finished");
    }
    None
}

fn raise_error(record: &mut AgentRecord, at: &str) -> Option<&'static str> {
    if !raises_attention(record) || (unread(record) && reason(record) != Some("finished")) {
        return None;
    }
    set(record, Some("error"), at);
    Some("error")
}

/// Every accepted foreground prompt is an explicit read. Autonomous turns have
/// a different upstream rule and must not be routed through this helper.
pub(crate) fn foreground_start(record: &mut AgentRecord) {
    set(record, None, "");
}

/// Published archive helper: clear attention regardless of visibility, preserve
/// an already-newer update, and retain the last settled lifecycle for restore.
pub(crate) fn archive(record: &mut AgentRecord, at: &str) {
    record.archived_at = Some(at.to_owned());
    if chrono::DateTime::parse_from_rfc3339(at)
        .ok()
        .zip(chrono::DateTime::parse_from_rfc3339(&record.updated_at).ok())
        .is_some_and(|(archived, current)| archived > current)
    {
        record.updated_at = at.to_owned();
    }
    if matches!(record.last_status.as_str(), "running" | "initializing") {
        record.last_status = "idle".into();
    }
    set(record, None, "");
}

pub(crate) fn clear(record: &mut AgentRecord) -> bool {
    if record.archived_at.is_some()
        || record.extra.get("internal") == Some(&Value::Bool(true))
        || !unread(record)
    {
        return false;
    }
    set(record, None, "");
    true
}

pub(crate) fn mark_unread(record: &mut AgentRecord, at: &str) -> Result<()> {
    let reason = match record.last_status.as_str() {
        "idle" | "closed" => "finished",
        "error" => "error",
        _ => {
            return Err(DispatchError::conflict(
                "Agent is no longer settled and read",
            ));
        }
    };
    if record.archived_at.is_some()
        || record.extra.get("internal") == Some(&Value::Bool(true))
        || unread(record)
    {
        return Err(DispatchError::conflict(
            "Agent is no longer settled and read",
        ));
    }
    set(record, Some(reason), at);
    Ok(())
}

/// Caller is the timeline writer, so finish/start/clear cannot overwrite one
/// another's attention. Storage's keyed transaction also preserves metadata.
pub(crate) async fn mutate(
    storage: &paseo_storage::Storage,
    id: &str,
    operation: Mutation,
) -> Result<bool> {
    let Some(current) = storage.agents.get(id) else {
        return match operation {
            Mutation::Clear => Ok(false),
            Mutation::MarkUnread => Err(DispatchError::not_found("Agent not found")),
        };
    };
    let mut preview = (*current).clone();
    let now = crate::dispatch::now();
    let at = chrono::DateTime::parse_from_rfc3339(&current.updated_at)
        .ok()
        .and_then(|previous| previous.checked_add_signed(chrono::Duration::milliseconds(1)))
        .zip(chrono::DateTime::parse_from_rfc3339(&now).ok())
        .map_or(now, |(minimum, now)| {
            now.max(minimum)
                .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        });
    let changed = match operation {
        Mutation::Clear => clear(&mut preview),
        Mutation::MarkUnread => {
            mark_unread(&mut preview, &at)?;
            true
        }
    };
    if !changed {
        return Ok(false);
    }
    storage
        .agents
        .update(id, move |record| {
            match operation {
                Mutation::Clear => {
                    if !clear(record) {
                        return Ok(());
                    }
                }
                Mutation::MarkUnread => mark_unread(record, &at)
                    .map_err(|_| paseo_storage::StorageError::RequestConflict)?,
            }
            record.updated_at = at;
            Ok(())
        })
        .await?
        .ok_or_else(|| DispatchError::not_found("Agent not found"))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    const OLD: &str = "2026-01-01T00:00:00.000Z";
    const NEW: &str = "2026-01-02T00:00:00.000Z";
    fn record(case: &Value) -> AgentRecord {
        let mut record: AgentRecord = serde_json::from_value(json!({
            "id":"offline-agent", "provider":"pi", "cwd":"/offline", "createdAt":OLD, "updatedAt":OLD,
            "lastStatus":case["current"].as_str().or_else(||case["status"].as_str()).unwrap_or("idle"),
            "internal":case["visibility"] == "internal", "background":case["visibility"] == "background",
            "requiresAttention":case["reason"].is_string(), "attentionReason":case["reason"],
            "attentionTimestamp":if case["reason"].is_string(){json!(OLD)}else{Value::Null}
        })).unwrap();
        if case["visibility"] == "archived" {
            record.archived_at = Some(OLD.into());
        }
        record
    }
    fn normalized(record: &AgentRecord) -> Value {
        json!({"requiresAttention":unread(record),
            "attentionReason":if unread(record){record.extra.get("attentionReason").cloned().unwrap_or(Value::Null)}else{Value::Null},
            "timestamp":if unread(record){json!(if record.extra.get("attentionTimestamp").and_then(Value::as_str) == Some(OLD){"existing"}else{"new"})}else{Value::Null}})
    }
    #[test]
    fn released_node_attention_edges_and_stored_mutations_match() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/rp-3h-v021/attention-oracle.json"
        ))
        .unwrap();
        for case in fixture["edges"].as_array().unwrap() {
            let mut record = record(case);
            let notification = on_status(&mut record, case["previous"].as_str(), NEW);
            assert_eq!(normalized(&record), case["output"], "{case}");
            assert_eq!(
                json!(notification.into_iter().collect::<Vec<_>>()),
                case["notifications"],
                "{case}"
            );
        }
        for case in fixture["errors"].as_array().unwrap() {
            let mut record = record(case);
            let notification = raise_error(&mut record, NEW);
            assert_eq!(normalized(&record), case["output"], "{case}");
            assert_eq!(
                json!(notification.into_iter().collect::<Vec<_>>()),
                case["notifications"],
                "{case}"
            );
        }
        for case in fixture["archives"].as_array().unwrap() {
            let mut record = record(case);
            archive(&mut record, case["archiveAt"].as_str().unwrap());
            let mut output = normalized(&record);
            output["lastStatus"] = json!(record.last_status);
            output["updatedAt"] = json!(record.updated_at);
            output["archivedAt"] = json!(record.archived_at);
            assert_eq!(output, case["output"], "{case}");
        }
        for case in fixture["stored"].as_array().unwrap() {
            if case["visibility"] == "missing" {
                // Storage missing-record handling is tested at the writer/RPC boundary.
                continue;
            }
            let mut record = record(case);
            let before = record.clone();
            let result = if case["operation"] == "clear" {
                Ok(clear(&mut record))
            } else {
                mark_unread(&mut record, NEW).map(|()| true)
            };
            if result.as_ref().is_ok_and(|changed| *changed) {
                record.updated_at = NEW.into();
            }
            assert_eq!(result.is_err(), case["error"] == true, "{case}");
            assert_eq!(record != before, case["changed"] == true, "{case}");
            assert_eq!(normalized(&record), case["output"], "{case}");
        }
    }
}
