//! Stateful normalization shared by JSON print mode and RPC mode.
use std::collections::HashMap;

mod tool_calls;

use serde_json::Value;

use crate::{PiStopReason, PiStreamEnd, PiToolRecovery, ProviderEvent, TurnStatus};

#[cfg(test)]
#[path = "pi_upstream_error_tests.rs"]
mod upstream_error_tests;

#[derive(Default)]
pub struct PiEventTranslator {
    emitted_bytes: HashMap<(usize, bool), usize>,
    tools: tool_calls::ToolCalls,
    stop_reason: PiStopReason,
    pending_error: Option<String>,
    pending_canceled: bool,
    terminal: Option<TurnStatus>,
    message_id: Option<String>,
}

impl PiEventTranslator {
    pub fn status(&self) -> Option<TurnStatus> {
        self.terminal
    }

    pub fn translate(&mut self, frame: &Value) -> Vec<ProviderEvent> {
        if self.terminal.is_some() {
            return vec![];
        }
        let mut out = vec![];
        match frame.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" if frame["message"]["role"] == "assistant" => {
                self.emitted_bytes.clear();
                let message_id = frame["message"]["responseId"]
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .map(str::to_owned);
                if message_id.is_some() || self.message_id.is_some() {
                    self.message_id = message_id.clone();
                    out.push(ProviderEvent::MessageStart { message_id });
                }
            }
            "message_update" => {
                if frame
                    .get("message")
                    .is_some_and(|m| m["role"] != "assistant")
                {
                    return out;
                }
                let event = &frame["assistantMessageEvent"];
                self.tools.update(event, &mut out);
                let thinking = event["type"] == "thinking_delta";
                if (thinking || event["type"] == "text_delta")
                    && let Some(delta) = event["delta"].as_str().filter(|d| !d.is_empty())
                {
                    let index = event["contentIndex"].as_u64().unwrap_or(0) as usize;
                    *self.emitted_bytes.entry((index, thinking)).or_default() += delta.len();
                    out.push(content_event(index, thinking, delta));
                }
            }
            "message_end" if frame["message"]["role"] == "assistant" => {
                let message = &frame["message"];
                if let Some(content) = message["content"].as_array() {
                    for (index, part) in content.iter().enumerate() {
                        let thinking = part["type"] == "thinking";
                        if thinking || part["type"] == "text" {
                            let text = part[if thinking { "thinking" } else { "text" }]
                                .as_str()
                                .unwrap_or("");
                            let received = self.emitted_bytes.entry((index, thinking)).or_default();
                            if let Some(tail) = text.get(*received..).filter(|t| !t.is_empty()) {
                                out.push(content_event(index, thinking, tail));
                                *received = text.len();
                            }
                        } else if part["type"] == "toolCall"
                            && let (Some(id), Some(name)) =
                                (part["id"].as_str(), part["name"].as_str())
                        {
                            self.tools
                                .message_call(id, name, part.get("arguments"), &mut out);
                        }
                    }
                }
                self.observe_terminal_message(message);
            }
            "message_end" => self.tools.message_result(&frame["message"], &mut out),
            "tool_execution_start" => {
                if let (Some(id), Some(name)) =
                    (frame["toolCallId"].as_str(), frame["toolName"].as_str())
                {
                    self.tools.start(id, name, &frame["args"], &mut out);
                }
            }
            "tool_execution_update" => {
                if let Some(id) = frame["toolCallId"].as_str()
                    && self.tools.has_call(id)
                {
                    out.push(ProviderEvent::ToolUpdate {
                        call_id: id.into(),
                        result: frame["partialResult"].clone(),
                    });
                }
            }
            "tool_execution_end" => {
                if let (Some(id), Some(name)) =
                    (frame["toolCallId"].as_str(), frame["toolName"].as_str())
                    && frame.get("result").is_some()
                    && self.tools.finish(id)
                {
                    out.push(ProviderEvent::ToolResult {
                        call_id: id.into(),
                        name: name.into(),
                        result: frame["result"].clone(),
                        is_error: frame["isError"].as_bool().unwrap_or(false),
                    });
                }
            }
            "agent_end" => {
                // New Pi emits agent_end per attempt. Keep a settled retry error
                // until the turn settles; discard attempt-local errors only when
                // Pi says it will retry.
                if frame["willRetry"] == true {
                    self.pending_error = None;
                    self.pending_canceled = false;
                }
                if let Some(messages) = frame["messages"].as_array() {
                    for message in messages {
                        self.tools.message_result(message, &mut out);
                    }
                    if let Some(message) = messages.iter().rev().find(|m| m["role"] == "assistant")
                    {
                        self.observe_terminal_message(message);
                    }
                }
                if frame.get("willRetry").is_none() {
                    out.extend(self.complete());
                }
            }
            "agent_settled" => out.extend(self.complete()),
            "auto_retry_start" => {
                // A retry can discard incomplete arguments, not side-effect evidence.
                self.stop_reason = PiStopReason::Unknown;
                self.tools.retry();
                self.pending_error = None;
                self.pending_canceled = false;
            }
            "auto_retry_end" if frame["success"] == false => {
                self.pending_error = frame["finalError"].as_str().map(str::to_owned);
            }
            "error" => out.extend(
                self.fail(
                    frame["message"]
                        .as_str()
                        .or_else(|| frame["error"].as_str())
                        .unwrap_or("Pi runtime error"),
                ),
            ),
            // Pi turn_end is an internal tool-loop boundary, not the Paseo prompt boundary.
            _ => {}
        }
        out
    }

    pub fn fail(&mut self, message: impl Into<String>) -> Vec<ProviderEvent> {
        self.fail_with_stream_end(PiStreamEnd::ProviderError, message)
    }

    pub fn fail_with_stream_end(
        &mut self,
        stream_end: PiStreamEnd,
        message: impl Into<String>,
    ) -> Vec<ProviderEvent> {
        if self.terminal.is_some() {
            return vec![];
        }
        self.terminal = Some(TurnStatus::Failed);
        let message = message.into();
        let headline = self.pending_error.as_deref().unwrap_or(&message);
        let mut out = vec![];
        if let Some(phase) = self.tools.phase(headline) {
            let stop_reason = if self.stop_reason == PiStopReason::Unknown
                && (headline.ends_with(" (stopReason=erro)")
                    || headline.ends_with(" (stopReason=error)"))
            {
                PiStopReason::Error
            } else {
                self.stop_reason
            };
            out = self.tools.drain_executing();
            out.push(ProviderEvent::IncompleteToolCall {
                recovery: PiToolRecovery {
                    phase,
                    stream_end,
                    stop_reason,
                },
            });
        } else {
            out.push(ProviderEvent::Error { message });
        }
        out.push(ProviderEvent::TurnEnd {
            status: TurnStatus::Failed,
        });
        out
    }

    pub fn cancel(&mut self) -> Vec<ProviderEvent> {
        if self.terminal.is_some() {
            return vec![];
        }
        self.terminal = Some(TurnStatus::Canceled);
        vec![ProviderEvent::TurnEnd {
            status: TurnStatus::Canceled,
        }]
    }

    fn complete(&mut self) -> Vec<ProviderEvent> {
        if self.pending_canceled {
            return self.cancel();
        }
        if let Some(error) = self.pending_error.take() {
            return self.fail_with_stream_end(PiStreamEnd::TerminalEvent, error);
        }
        if self.tools.phase("").is_some() {
            return self.fail_with_stream_end(PiStreamEnd::TerminalEvent, "");
        }
        self.terminal = Some(TurnStatus::Completed);
        vec![ProviderEvent::TurnEnd {
            status: TurnStatus::Completed,
        }]
    }

    fn observe_terminal_message(&mut self, message: &Value) {
        self.stop_reason = match message["stopReason"].as_str() {
            Some("erro" | "error") => PiStopReason::Error,
            Some("toolUse") => PiStopReason::ToolUse,
            Some("stop") => PiStopReason::Stop,
            Some("length") => PiStopReason::Length,
            _ => PiStopReason::Unknown,
        };
        self.pending_canceled = message["stopReason"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("aborted"));
        if message["errorMessage"]
            .as_str()
            .is_some_and(|error| !error.trim().is_empty())
        {
            self.pending_error = Some(format_pi_error(message));
        }
    }
}

fn format_pi_error(message: &Value) -> String {
    let headline = message["errorMessage"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Pi turn failed");
    let mut details = vec![];
    if let Some(reason) = message["stopReason"].as_str().filter(|s| !s.is_empty()) {
        details.push(format!("stopReason={reason}"));
    }
    if let (Some(provider), Some(model)) = (message["provider"].as_str(), message["model"].as_str())
        && !provider.is_empty()
        && !model.is_empty()
    {
        details.push(format!("model={provider}/{model}"));
    }
    for key in ["responseModel", "responseId"] {
        if let Some(value) = message[key].as_str().filter(|s| !s.is_empty()) {
            details.push(format!("{key}={value}"));
        }
    }
    if let Some(content) = message["content"].as_array() {
        let text = content
            .iter()
            .filter_map(|part| match part["type"].as_str() {
                Some("text") => part["text"].as_str(),
                Some("thinking") => part["thinking"].as_str(),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        if !text.trim().is_empty() {
            // JS slices UTF-16 code units and JSON.stringify preserves a split surrogate.
            let mut partial: Vec<u16> = text.trim().encode_utf16().take(500).collect();
            let split_surrogate = partial
                .last()
                .copied()
                .filter(|u| (0xD800..=0xDBFF).contains(u));
            if split_surrogate.is_some() {
                partial.pop();
            }
            let mut encoded = serde_json::to_string(&String::from_utf16_lossy(&partial)).unwrap();
            if let Some(unit) = split_surrogate {
                encoded.pop();
                encoded.push_str(&format!("\\u{unit:04x}\""));
            }
            details.push(format!("partial={encoded}"));
        }
    }
    if details.is_empty() {
        headline.into()
    } else {
        format!("{headline} ({})", details.join(", "))
    }
}

fn content_event(index: usize, thinking: bool, text: &str) -> ProviderEvent {
    if thinking {
        ProviderEvent::Thinking {
            content_index: index,
            text: text.into(),
        }
    } else {
        ProviderEvent::Text {
            content_index: index,
            text: text.into(),
        }
    }
}

#[cfg(test)]
#[path = "pi_fragment_tests.rs"]
mod boundary_tests;
