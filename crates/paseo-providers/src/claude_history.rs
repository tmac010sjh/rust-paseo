//! Released Claude history -> user_message IDs (compat PRD §47).
//!
//! Fork anchors and replay IDs are different contracts. Observe the complete
//! main-file order, never select a native branch or globally deduplicate IDs.
use serde_json::Value;

use crate::claude_transcript::{TranscriptError, TranscriptLimits};

#[derive(Default)]
pub(crate) struct PromptIndex {
    ids: Vec<String>,
    bytes: usize,
}
impl PromptIndex {
    pub(crate) fn observe(&mut self, entry: &Value) -> Result<(), TranscriptError> {
        if truthy(&entry["isSidechain"]) || truthy(&entry["isCompactSummary"]) {
            return Ok(());
        }
        let id = match entry["type"].as_str() {
            Some("user") => {
                let content = &entry["message"]["content"];
                let tool_result = content.as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| block["type"] == "tool_result")
                });
                let synthetic = entry["isSynthetic"] == true
                    || entry["isMeta"] == true
                    || entry["noCommandRan"] == true
                    || truthy(&entry["toolUseResult"]);
                if synthetic && !tool_result || task_notification(content) || !has_text(content) {
                    return Ok(());
                }
                entry["uuid"].as_str().filter(|id| !id.is_empty())
            }
            Some("attachment") => {
                let attachment = &entry["attachment"];
                if attachment["type"] != "queued_command"
                    || attachment["commandMode"] != "prompt"
                    || !has_text(&attachment["prompt"])
                {
                    return Ok(());
                }
                attachment["source_uuid"]
                    .as_str()
                    .map(js_trim)
                    .filter(|id| !id.is_empty())
            }
            _ => None,
        };
        if let Some(id) = id
            && self.ids.last().is_none_or(|previous| previous != id)
        {
            let bytes = self
                .bytes
                .checked_add(id.len())
                .ok_or(TranscriptError::Budget)?;
            if self.ids.len() >= TranscriptLimits::default().entries || bytes > 4 * 1024 * 1024 {
                return Err(TranscriptError::Budget);
            }
            self.bytes = bytes;
            self.ids.push(id.to_owned());
        }
        Ok(())
    }
    pub(crate) fn finish(self) -> Vec<String> {
        self.ids
    }
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|n| n != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

// ECMAScript trim differs from Rust's Unicode White_Space at FEFF/NEL.
fn js_trim(text: &str) -> &str {
    text.trim_matches(|c| matches!(c, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'))
}
fn part(block: &Value) -> Option<&str> {
    block["text"]
        .as_str()
        .map(js_trim)
        .filter(|text| !text.is_empty())
        .or_else(|| {
            block["input"]
                .as_str()
                .map(js_trim)
                .filter(|text| !text.is_empty())
        })
}
fn has_text(content: &Value) -> bool {
    match content {
        Value::String(text) => prompt_text(text),
        Value::Array(blocks) => blocks.iter().filter_map(part).any(prompt_text),
        _ => false,
    }
}
fn prompt_text(text: &str) -> bool {
    let text = js_trim(text);
    if text.is_empty()
        || text == "No response requested."
        || text
            .strip_prefix("[Request interrupted by user")
            .is_some_and(|rest| {
                rest.strip_suffix(']')
                    .is_some_and(|rest| !rest.contains(']'))
            })
        || text.starts_with("<local-command-stdout>") && text.ends_with("</local-command-stdout>")
    {
        return false;
    }
    let Some(message) = tag(text, "command-message") else {
        return true;
    };
    tag(text, "command-name").is_some_and(|name| !js_trim(name).is_empty())
        || !js_trim(message).is_empty()
}
fn tag<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let start = text.find(&format!("<{name}>"))? + name.len() + 2;
    let end = text[start..].find(&format!("</{name}>"))?;
    Some(&text[start..start + end])
}
fn task_notification(content: &Value) -> bool {
    match content {
        Value::String(text) => text.contains("<task-notification>"),
        Value::Array(blocks) => {
            // The published notification mapper validates all blocks before
            // inspecting text/input; a malformed block makes it ordinary text.
            blocks.iter().all(|block| {
                block.is_object()
                    && ["text", "input"]
                        .iter()
                        .all(|key| block.get(key).is_none_or(Value::is_string))
            }) && blocks.iter().any(|block| {
                ["text", "input"].iter().any(|key| {
                    block[*key]
                        .as_str()
                        .is_some_and(|text| text.contains("<task-notification>"))
                })
            })
        }
        _ => false,
    }
}
