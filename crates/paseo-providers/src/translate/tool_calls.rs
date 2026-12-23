//! Attempt-local Pi arguments, plus execution evidence that must survive a retry.
use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};

use crate::{PiToolPhase, PiToolRecovery, ProviderEvent};

// A fragmented argument stream may span arbitrarily many individually valid frames.
// Stop retaining fragments at this per-turn budget. A later authoritative Pi event
// can still supply the complete arguments; never publish the prefix as a call.
const MAX_FRAGMENTS: usize = 1024 * 1024;

#[derive(Default)]
pub(super) struct ToolCalls {
    fragments: HashMap<String, (String, String)>,
    fragment_bytes: usize,
    declared: HashSet<String>,
    executing: HashMap<String, String>,
    finished: HashSet<String>,
}

impl ToolCalls {
    pub fn retry(&mut self) {
        self.fragments.clear();
        self.fragment_bytes = 0;
        self.declared.clear();
    }

    pub fn update(&mut self, event: &Value, out: &mut Vec<ProviderEvent>) {
        let kind = event["type"].as_str().unwrap_or_default();
        if !matches!(kind, "toolcall_start" | "toolcall_delta" | "toolcall_end") {
            return;
        }
        // v0.21.0 PiAssistantMessageEvent only guarantees an optional contentIndex.
        // It is NOT a call ID. For these frames wait for message_end or execution.
        let call = event.get("toolCall").unwrap_or(event);
        let Some(id) = call["id"]
            .as_str()
            .or_else(|| call["toolCallId"].as_str())
            .filter(|id| !id.is_empty())
        else {
            return;
        };
        if self.has_call(id) || self.finished.contains(id) {
            return;
        }
        let args = call.get("arguments").or_else(|| event.get("delta"));
        let name = call["name"]
            .as_str()
            .or_else(|| call["toolName"].as_str())
            .filter(|s| !s.is_empty());
        if !self.fragments.contains_key(id) {
            let Some(name) = name else { return };
            self.fragments
                .insert(id.into(), (name.into(), String::new()));
        }
        let (name, buffer) = self.fragments.get_mut(id).expect("call inserted");
        match args {
            Some(Value::String(part)) => {
                let part = if kind == "toolcall_delta" {
                    part.as_str()
                } else {
                    part.strip_prefix(buffer.as_str()).unwrap_or(part)
                };
                if self.fragment_bytes.saturating_add(part.len()) > MAX_FRAGMENTS {
                    self.fragment_bytes = MAX_FRAGMENTS;
                    return;
                }
                self.fragment_bytes += part.len();
                buffer.push_str(part);
                if !buffer.trim_end().ends_with('}') {
                    return;
                }
                let Ok(value @ Value::Object(_)) = serde_json::from_str(buffer) else {
                    return;
                };
                let name = name.clone();
                self.declare(id, &name, &value, out);
            }
            Some(value @ Value::Object(_)) => {
                let name = name.clone();
                self.declare(id, &name, value, out);
            }
            _ => {}
        }
    }

    pub fn message_call(
        &mut self,
        id: &str,
        name: &str,
        args: Option<&Value>,
        out: &mut Vec<ProviderEvent>,
    ) {
        if self.finished.contains(id) || self.has_call(id) {
            return;
        }
        // Pi arguments are opaque. Only interpret strings that look like JSON
        // containers; never publish a truncated prefix as a complete tool call.
        if let Some(value) = args
            && !value.as_str().is_some_and(|s| {
                s.trim_start().starts_with(['{', '[']) && serde_json::from_str::<Value>(s).is_err()
            })
        {
            self.declare(id, name, value, out);
        } else {
            self.fragments
                .entry(id.into())
                .or_insert_with(|| (name.into(), String::new()));
        }
    }

    pub fn message_result(&mut self, message: &Value, out: &mut Vec<ProviderEvent>) {
        // agent_end may include history, or repeat an already delivered result.
        if message["role"] == "toolResult"
            && let (Some(id), Some(name), Some(content)) = (
                message["toolCallId"].as_str(),
                message["toolName"].as_str(),
                message.get("content"),
            )
            && self.has_call(id)
            && self.finish(id)
        {
            out.push(ProviderEvent::ToolResult {
                call_id: id.into(),
                name: name.into(),
                result: json!({"content": content}),
                is_error: message["isError"].as_bool().unwrap_or(false),
            });
        }
    }

    fn declare(&mut self, id: &str, name: &str, args: &Value, out: &mut Vec<ProviderEvent>) {
        if self.finished.contains(id) || self.has_call(id) {
            return;
        }
        self.fragments.remove(id);
        self.declared.insert(id.into());
        out.push(ProviderEvent::ToolCall {
            call_id: id.into(),
            name: name.into(),
            arguments: args.clone(),
        });
    }

    pub fn start(&mut self, id: &str, name: &str, args: &Value, out: &mut Vec<ProviderEvent>) {
        if self.finished.contains(id) {
            return;
        }
        self.declare(id, name, args, out);
        self.declared.remove(id);
        self.executing.insert(id.into(), name.into());
    }

    pub fn has_call(&self, id: &str) -> bool {
        self.declared.contains(id) || self.executing.contains_key(id)
    }

    pub fn finish(&mut self, id: &str) -> bool {
        self.fragments.remove(id);
        self.declared.remove(id);
        self.executing.remove(id);
        self.finished.insert(id.into())
    }

    pub fn phase(&self, message: &str) -> Option<PiToolPhase> {
        // Prioritize a possible side effect, not arbitrary HashMap iteration order.
        if !self.executing.is_empty() {
            Some(PiToolPhase::ExecutionResult)
        } else if !self.fragments.is_empty() {
            Some(PiToolPhase::Arguments)
        } else if !self.declared.is_empty() || self.adapter_rejected(message) {
            Some(PiToolPhase::ToolCallCompletion)
        } else {
            None
        }
    }

    fn adapter_rejected(&self, message: &str) -> bool {
        // Pi can reject a call before emitting any tool events. Do not search
        // arbitrary partial text, JSON or user-controlled formatted metadata.
        let Some((name, tail)) = message
            .strip_prefix("OpenAI Responses stream completed with an unfinished tool call: ")
            .and_then(|s| s.split_once(" ("))
        else {
            return false;
        };
        let Some((id, suffix)) = tail.split_once(')') else {
            return false;
        };
        !name.is_empty()
            && !id.is_empty()
            && !self.finished.contains(id)
            && (suffix.is_empty() || suffix.starts_with(" (stopReason="))
    }

    pub fn drain_executing(&mut self) -> Vec<ProviderEvent> {
        self.executing.drain().map(|(call_id, name)| ProviderEvent::ToolResult {
            call_id, name, is_error: true,
            result: json!({"error":PiToolRecovery::MESSAGE,"executionResult":"unconfirmed","retryPolicy":"manual_reconcile"}),
        }).collect()
    }
}
