//! Bounded Claude task protocol vocabulary. Full sidechain projection is a separate contract.
use crate::contract::{ProviderError, Result};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct Tasks {
    tasks: BTreeMap<String, String>,
    statuses: BTreeMap<String, String>,
    titles: BTreeMap<String, String>,
    subtitles: BTreeMap<String, String>,
}

pub(super) fn trim(value: &str) -> &str {
    // ECMAScript String.trim / /\s/: BOM is whitespace, U+0085 is not.
    value.trim_matches(is_space)
}
pub(super) fn is_space(ch: char) -> bool {
    matches!(ch, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}')
}
pub(super) fn text(value: &Value) -> Option<&str> {
    value.as_str().map(trim).filter(|s| !s.is_empty())
}
fn status(value: &Value) -> Option<&'static str> {
    match value.as_str()? {
        "running" | "pending" | "paused" => Some("running"),
        "completed" => Some("completed"),
        "failed" => Some("failed"),
        "stopped" | "killed" => Some("canceled"),
        _ => None,
    }
}
impl Tasks {
    pub(super) fn accepts_start(frame: &Value) -> bool {
        let has_type = frame["task_type"].as_str().is_some_and(|s| !s.is_empty());
        text(&frame["tool_use_id"]).is_some()
            && frame["skip_transcript"] != true
            && if has_type {
                matches!(
                    frame["task_type"].as_str(),
                    Some("local_agent" | "local_workflow")
                )
            } else {
                text(&frame["subagent_type"]).is_some()
            }
    }
    pub(super) fn id(&self, task: &str) -> Option<&str> {
        self.tasks.get(task).map(String::as_str)
    }
    pub(super) fn observe(&mut self, frame: &Value, byte_limit: usize) -> Result<Vec<Value>> {
        self.observe_with_context(frame, byte_limit, None, None)
    }
    pub(super) fn observe_with_context(
        &mut self,
        frame: &Value,
        byte_limit: usize,
        name: Option<&str>,
        parent: Option<&str>,
    ) -> Result<Vec<Value>> {
        if frame["type"] != "system" {
            return Ok(vec![]);
        }
        let mut candidate = self.clone();
        let events = candidate.apply(frame, name, parent);
        if candidate.tasks.len() > 1024
            || candidate.statuses.len() > 1024
            || candidate
                .tasks
                .iter()
                .chain(&candidate.statuses)
                .chain(&candidate.titles)
                .chain(&candidate.subtitles)
                .any(|(id, value)| id.len() > 1024 || value.len() > 1024)
            || candidate
                .tasks
                .iter()
                .chain(&candidate.statuses)
                .chain(&candidate.titles)
                .chain(&candidate.subtitles)
                .map(|(id, value)| id.len() + value.len())
                .sum::<usize>()
                > byte_limit
            || serde_json::to_vec(&events).expect("JSON events").len() > byte_limit
        {
            return Err(ProviderError::Protocol(
                "Claude child task state exceeds limit".into(),
            ));
        }
        *self = candidate;
        Ok(events)
    }
    fn apply(&mut self, frame: &Value, name: Option<&str>, parent: Option<&str>) -> Vec<Value> {
        let Some(task) = frame["task_id"].as_str() else {
            return vec![];
        };
        if frame["subtype"] == "task_started" {
            let Some(tool) = text(&frame["tool_use_id"]) else {
                return vec![];
            };
            let workflow = frame["task_type"] == "local_workflow";
            if !Self::accepts_start(frame) {
                return vec![];
            }
            let existing = self.tasks.get(task).cloned();
            let id = existing.as_deref().unwrap_or(tool);
            let mut events = vec![];
            if existing.is_none() {
                let mut declared =
                    json!({"type":"upsert","id":id,"status":"running","toolCallId":id});
                if let Some(title) = if workflow {
                    Some("Workflow")
                } else {
                    name.or_else(|| text(&frame["subagent_type"]))
                } {
                    declared["title"] = json!(title);
                    self.titles.insert(id.into(), title.into());
                    self.subtitles.insert(id.into(), title.into());
                }
                if let Some(description) = text(&frame["description"]) {
                    declared["description"] = json!(description);
                }
                if let Some(parent) = parent {
                    declared["parentSubagentId"] = json!(parent);
                }
                events.push(declared);
            } else if self.statuses.get(id).map(String::as_str) != Some("running") {
                events.push(json!({"type":"upsert","id":id,"status":"running"}));
            }
            self.statuses.insert(id.into(), "running".into());
            if let Some(prompt) = text(&frame[if workflow { "description" } else { "prompt" }]) {
                events.push(
                    json!({"type":"timeline","id":id,"item":{"type":"user_message","text":prompt}}),
                );
            }
            self.tasks.insert(task.into(), id.into());
            return events;
        }
        let mut events = if matches!(
            frame["subtype"].as_str(),
            Some("task_progress" | "task_notification")
        ) {
            self.usage(task, &frame["usage"])
        } else {
            vec![]
        };
        let raw = match frame["subtype"].as_str() {
            Some("task_updated") => &frame["patch"]["status"],
            Some("task_notification") => &frame["status"],
            _ => return events,
        };
        let Some(status) = status(raw) else {
            return events;
        };
        let Some(id) = self.tasks.get(task) else {
            return events;
        };
        if self.statuses.get(id).map(String::as_str) == Some(status) {
            return events;
        }
        self.statuses.insert(id.clone(), status.into());
        events.push(json!({"type":"upsert","id":id,"status":status}));
        events
    }
    fn usage(&mut self, task: &str, usage: &Value) -> Vec<Value> {
        let Some(id) = self.tasks.get(task) else {
            return vec![];
        };
        let Some(total) = usage["total_tokens"].as_f64() else {
            return vec![];
        };
        let mut subtitle = self.titles.get(id).cloned().unwrap_or_default();
        if total > 0.0 {
            let mut number = ryu_js::Buffer::new();
            let tokens = if total < 1000.0 {
                format!("{} tokens", number.format(total.round()))
            } else {
                format!("{}k tokens", number.format((total / 100.0).round() / 10.0))
            };
            if !subtitle.is_empty() {
                subtitle.push_str(" · ");
            }
            subtitle.push_str(&tokens);
        }
        if subtitle.is_empty() || self.subtitles.get(id) == Some(&subtitle) {
            return vec![];
        }
        self.subtitles.insert(id.clone(), subtitle.clone());
        vec![json!({"type":"upsert","id":id,"subtitle":subtitle})]
    }
}
