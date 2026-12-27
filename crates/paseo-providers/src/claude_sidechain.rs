//! Bounded Claude task routing and child-only sidechain reduction (compat PRD §64).
use crate::{
    claude_child_tools,
    claude_children::{Tasks, is_space, text, trim},
    contract::{ProviderError, Result},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

const ENTRIES: usize = 1024;
#[derive(Clone, Debug, Default, Serialize)]
struct Call {
    name: String,
    input: Value,
}
#[derive(Clone, Debug, Default, Serialize)]
struct Chain {
    name: Option<String>,
    kind: Option<String>,
    description: Option<String>,
    running: BTreeMap<String, Call>,
    completed: BTreeSet<String>,
}
#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct Children {
    tasks: Tasks,
    aliases: BTreeMap<String, String>,
    owners: BTreeMap<String, String>,
    inputs: BTreeMap<String, Value>,
    chains: BTreeMap<String, Chain>,
    announces_tasks: bool,
    active: bool,
}
fn fail() -> ProviderError {
    ProviderError::Protocol("Claude child sidechain state exceeds limit".into())
}
fn valid_id(id: &str) -> bool {
    id.len() <= ENTRIES
}
fn summary(value: &Value) -> Result<Option<String>> {
    let Some(value) = text(value) else {
        return Ok(None);
    };
    let value = value
        .split(is_space)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let units: Vec<_> = value.encode_utf16().collect();
    Ok(Some(if units.len() <= 160 {
        value
    } else {
        // JSON/Rust strings cannot represent a lone surrogate produced by JS slice.
        // Refuse this edge instead of silently changing the released display text.
        format!(
            "{}...",
            String::from_utf16(&units[..160]).map_err(|_| ProviderError::Protocol(
                "Claude child summary splits a Unicode scalar".into()
            ))?
        )
    }))
}
fn content(frame: &Value) -> &[Value] {
    frame["message"]["content"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
}
fn timeline(id: &str, item: Value) -> Value {
    json!({"type":"timeline","id":id,"item":item})
}
fn candidates(frame: &Value) -> Vec<(String, Call)> {
    let mut candidates = vec![];
    let mut add = |block: &Value, streamed: bool| {
        if !matches!(
            block["type"].as_str(),
            Some("tool_use" | "mcp_tool_use" | "server_tool_use")
        ) {
            return;
        }
        let Some(name) = block["name"].as_str() else {
            return;
        };
        let id = text(&block["id"]).map(str::to_owned).unwrap_or_else(|| {
            if streamed {
                format!(
                    "stream:{name}:{}",
                    frame["event"]["index"]
                        .as_f64()
                        .map(|n| ryu_js::Buffer::new().format(n).to_owned())
                        .unwrap_or_else(|| "0".into())
                )
            } else {
                format!("assistant:{name}:{}", candidates.len())
            }
        });
        let mut input = block["input"].clone();
        if streamed
            && !input.as_object().is_some_and(|o| !o.is_empty())
            && !input.as_array().is_some_and(|a| !a.is_empty())
        {
            input = Value::Null;
        }
        candidates.push((
            id,
            Call {
                name: name.into(),
                input,
            },
        ));
    };
    match frame["type"].as_str() {
        Some("assistant") => {
            for block in content(frame) {
                add(block, false);
            }
        }
        Some("stream_event") if frame["event"]["type"] == "content_block_start" => {
            add(&frame["event"]["content_block"], true)
        }
        Some("tool_progress") => {
            if let Some(name) = text(&frame["tool_name"]) {
                candidates.push((
                    text(&frame["tool_use_id"])
                        .map(str::to_owned)
                        .unwrap_or_else(|| format!("progress:{name}")),
                    Call {
                        name: name.into(),
                        input: Value::Null,
                    },
                ));
            }
        }
        _ => {}
    }
    candidates
        .into_iter()
        .filter(|(_, call)| call.name != "SubagentHandback")
        .collect()
}
impl Children {
    pub(super) fn observe(&mut self, frame: &Value, byte_limit: usize) -> Result<Vec<Value>> {
        let mut candidate = self.clone();
        let events = candidate.apply(frame, byte_limit)?;
        if candidate.aliases.len() > ENTRIES
            || candidate.owners.len() > ENTRIES
            || candidate.inputs.len() > ENTRIES
            || candidate.chains.len() > ENTRIES
            || candidate
                .aliases
                .iter()
                .chain(&candidate.owners)
                .any(|(id, value)| !valid_id(id) || !valid_id(value))
            || candidate.inputs.keys().any(|id| !valid_id(id))
            || candidate.chains.iter().any(|(id, chain)| {
                !valid_id(id)
                    || chain.running.len() > ENTRIES
                    || chain.completed.len() > ENTRIES
                    || chain
                        .running
                        .keys()
                        .chain(&chain.completed)
                        .any(|id| !valid_id(id))
                    || chain.running.values().any(|call| !valid_id(&call.name))
            })
            || serde_json::to_vec(&candidate).expect("JSON state").len() > byte_limit
            || events.iter().any(|event| {
                ["id", "toolCallId", "parentSubagentId"]
                    .iter()
                    .any(|key| event[key].as_str().is_some_and(|id| !valid_id(id)))
                    || ["messageId", "callId"]
                        .iter()
                        .any(|key| event["item"][key].as_str().is_some_and(|id| !valid_id(id)))
            })
            || serde_json::to_vec(&events).expect("JSON events").len() > byte_limit
        {
            return Err(fail());
        }
        *self = candidate;
        Ok(events)
    }
    fn apply(&mut self, frame: &Value, byte_limit: usize) -> Result<Vec<Value>> {
        if frame["type"] == "tool_progress" && frame["heartbeat"] == true {
            return Ok(vec![]);
        }
        if let Some(parent) = frame["parent_tool_use_id"]
            .as_str()
            .filter(|s| !s.is_empty())
        {
            let canonical = self.aliases.get(parent).cloned();
            if self.announces_tasks && canonical.is_none() {
                return Ok(vec![]);
            }
            let id = canonical.as_deref().unwrap_or(parent);
            if frame["type"] == "assistant" && canonical.is_some() {
                for block in content(frame) {
                    if block["type"] == "tool_use"
                        && let Some(tool) = block["id"].as_str()
                    {
                        self.owners.insert(tool.into(), id.into());
                    }
                }
            }
            return self.sidechain(frame, id);
        }
        let tool = text(&frame["tool_use_id"]);
        let name = tool
            .and_then(|id| self.inputs.get(id))
            .and_then(|input| text(&input["name"]));
        let parent = tool.and_then(|id| self.owners.get(id));
        if frame["type"] == "system" && frame["subtype"] == "task_started" {
            self.announces_tasks = true;
        }
        let events = if name.is_none() && parent.is_none() {
            self.tasks.observe(frame, byte_limit)?
        } else {
            self.tasks
                .observe_with_context(frame, byte_limit, name, parent.map(String::as_str))?
        };
        if frame["type"] == "system"
            && frame["subtype"] == "task_started"
            && Tasks::accepts_start(frame)
            && let Some(task) = frame["task_id"].as_str()
            && let Some(id) = self.tasks.id(task)
            && let Some(tool) = tool
        {
            self.aliases.insert(tool.into(), id.into());
            self.active = true;
        }
        for event in &events {
            if event["type"] == "upsert"
                && event.get("status").is_some_and(|v| v != "running")
                && let Some(id) = event["id"].as_str()
            {
                self.chains.remove(id);
            }
        }
        self.capture_inputs(frame);
        Ok(events)
    }
    fn capture_inputs(&mut self, frame: &Value) {
        if frame["type"] == "assistant" {
            for block in content(frame) {
                if block["type"] == "tool_use"
                    && block["name"].is_string()
                    && let Some(id) = block["id"].as_str()
                {
                    self.inputs.insert(id.into(), block["input"].clone());
                }
            }
        }
    }
    fn sidechain(&mut self, frame: &Value, id: &str) -> Result<Vec<Value>> {
        let first = !self.chains.contains_key(id);
        let chain = self.chains.entry(id.into()).or_default();
        let input = self.inputs.get(id).unwrap_or(&Value::Null);
        let mut card_updated = first;
        for (old, field) in [
            (&mut chain.name, "name"),
            (&mut chain.kind, "subagent_type"),
            (&mut chain.description, "description"),
        ] {
            if let Some(next) = summary(&input[field])?
                && old.as_ref() != Some(&next)
            {
                *old = Some(next);
                card_updated = true;
            }
        }
        let mut items = vec![];
        if frame["type"] == "assistant" {
            let message_id = text(&frame["message"]["id"]);
            for block in content(frame) {
                let (kind, value) = match block["type"].as_str() {
                    Some("text") => ("assistant_message", text(&block["text"])),
                    Some("thinking") => ("reasoning", text(&block["thinking"])),
                    Some("tool_use") if block["name"] == "SubagentHandback" => {
                        if let Some(call) = block["id"].as_str().filter(|s| !s.is_empty()) {
                            chain.completed.insert(call.into());
                            (
                                "assistant_message",
                                text(&block["input"]["message"])
                                    .and_then(|_| block["input"]["message"].as_str()),
                            )
                        } else {
                            continue;
                        }
                    }
                    _ => continue,
                };
                if let Some(value) = value {
                    let mut item = json!({"type":kind,"text":value});
                    if kind == "assistant_message"
                        && let Some(message_id) = message_id
                    {
                        item["messageId"] = json!(message_id);
                    }
                    items.push(item);
                }
            }
        }
        for block in content(frame) {
            if !block["type"]
                .as_str()
                .is_some_and(|s| s.ends_with("tool_result"))
            {
                continue;
            }
            let Some(call_id) = text(&block["tool_use_id"]) else {
                continue;
            };
            if chain.completed.contains(call_id) {
                continue;
            }
            let action = chain.running.get(call_id);
            let Some(name) = action
                .map(|a| a.name.as_str())
                .or_else(|| text(&block["tool_name"]))
            else {
                continue;
            };
            let error = truthy(&block["is_error"]);
            let mut item = claude_child_tools::map(
                name,
                call_id,
                action.map(|a| &a.input).unwrap_or(&Value::Null),
                &block["content"],
                error.then_some(block),
            )?;
            item["status"] = json!(if error { "failed" } else { "completed" });
            items.push(item);
            chain.running.remove(call_id);
            chain.completed.insert(call_id.into());
        }
        for (key, mut call) in candidates(frame) {
            if chain.completed.contains(&key) {
                continue;
            }
            let name = trim(&call.name).to_owned();
            if name.is_empty() {
                continue;
            }
            if chain
                .running
                .get(&key)
                .is_some_and(|old| !old.input.is_null() || call.input.is_null())
            {
                continue;
            }
            call.name = name;
            items.push(claude_child_tools::map(
                &call.name,
                &key,
                &call.input,
                &Value::Null,
                None,
            )?);
            chain.running.insert(key, call);
        }
        if !card_updated && items.is_empty() {
            return Ok(vec![]);
        }
        let mut events = vec![];
        if !self.active {
            events.push(json!({"type":"upsert","id":id,"title":chain.name.as_ref().or(chain.kind.as_ref()).map(String::as_str).unwrap_or("Claude subagent"),"description":chain.description,"status":"running","toolCallId":id}));
        }
        events.extend(items.into_iter().map(|item| timeline(id, item)));
        Ok(events)
    }
}
fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(v) => *v,
        Value::Number(v) => v.as_f64().is_some_and(|n| n != 0.0),
        Value::String(v) => !v.is_empty(),
        _ => true,
    }
}

#[cfg(test)]
#[path = "claude_sidechain_limits_tests.rs"]
mod boundary_tests;
