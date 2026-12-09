//! Antigravity print-mode NDJSON state machine (core PRD §5.2).
//!
//! CLI flags are checked against `agy --help`. Frame shapes are an offline
//! compatibility profile, not a claim of a captured live agy protocol trace.
use crate::contract::*;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
};

fn protocol(message: impl Into<String>) -> ProviderError {
    ProviderError::Protocol(format!("Antigravity: {}", message.into()))
}
fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| protocol(format!("{key} must be a string")))
}
fn identifier<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    let id = string(value, key)?;
    check_id(id)?;
    Ok(id)
}
fn check_id(id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 1024 {
        return Err(protocol("IDs must be nonempty and at most 1024 bytes"));
    }
    Ok(())
}

/// Convert the public permission policy to agy's CLI mode and bypass switch.
pub fn permission_to_mode(mode: PermissionMode) -> (&'static str, bool) {
    match mode {
        PermissionMode::Default => ("auto", false),
        PermissionMode::AcceptEdits => ("accept-edits", false),
        PermissionMode::Plan => ("plan", false),
        PermissionMode::Bypass => ("auto", true),
    }
}
/// Decode agy's mode and its separate skip-permissions switch.
pub fn permission_from_mode(mode: &str, bypass: bool) -> Result<PermissionMode> {
    let policy = match mode {
        "auto" => PermissionMode::Default,
        "accept-edits" => PermissionMode::AcceptEdits,
        "plan" => PermissionMode::Plan,
        _ => return Err(protocol("unknown execution mode")),
    };
    Ok(if bypass {
        PermissionMode::Bypass
    } else {
        policy
    })
}

#[derive(Debug, Default)]
struct Block {
    text: String,
    thinking: String,
    tool: Option<(String, String, String, Value)>,
}
#[derive(Debug)]
struct Turn {
    id: String,
    message: String,
    blocks: BTreeMap<(String, u64), Block>,
    tools: BTreeMap<String, (String, Value)>,
    results: BTreeSet<String>,
    interrupted: bool,
    bytes: usize,
    limit: usize,
}
impl Turn {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes > self.limit {
            return Err(protocol("turn exceeds state limit"));
        }
        Ok(())
    }
    fn block(&mut self, message: &str, index: u64) -> Result<&mut Block> {
        let key = (message.into(), index);
        if !self.blocks.contains_key(&key) {
            if self.blocks.len() >= 1024 {
                return Err(protocol("too many content blocks"));
            }
            self.charge(message.len())?;
        }
        Ok(self.blocks.entry(key).or_default())
    }
    fn text(
        &mut self,
        message: &str,
        index: u64,
        thinking: bool,
        text: &str,
        snapshot: bool,
        actions: &mut Vec<Action>,
    ) -> Result<()> {
        let block = self.block(message, index)?;
        let previous = if thinking {
            &mut block.thinking
        } else {
            &mut block.text
        };
        let delta = if snapshot {
            if let Some(suffix) = text.strip_prefix(previous.as_str()) {
                suffix
            } else if previous.starts_with(text) {
                return Ok(());
            } else {
                return Err(protocol("snapshot conflicts with streamed content"));
            }
        } else {
            text
        };
        let delta = delta.to_owned();
        // Charge before retaining or emitting the new bytes.
        self.charge(delta.len())?;
        let block = self.block(message, index)?;
        let previous = if thinking {
            &mut block.thinking
        } else {
            &mut block.text
        };
        previous.push_str(&delta);
        if !delta.is_empty() {
            actions.push(Action::Emit(if thinking {
                ProviderEvent::ThinkingDelta {
                    turn_id: self.id.clone(),
                    message_id: Some(message.into()),
                    text: delta,
                }
            } else {
                ProviderEvent::TextDelta {
                    turn_id: self.id.clone(),
                    message_id: Some(message.into()),
                    text: delta,
                }
            }));
        }
        Ok(())
    }
    fn tool(
        &mut self,
        id: &str,
        name: &str,
        input: Value,
        actions: &mut Vec<Action>,
    ) -> Result<()> {
        check_id(id)?;
        check_id(name)?;
        if !input.is_object() {
            return Err(protocol("tool input must be an object"));
        }
        if let Some(previous) = self.tools.get(id) {
            if previous != &(name.into(), input) {
                return Err(protocol("conflicting tool call ID"));
            }
            return Ok(());
        }
        if self.tools.len() >= 1024 {
            return Err(protocol("too many tool calls"));
        }
        self.charge(id.len() + name.len() + input.to_string().len())?;
        self.tools.insert(id.into(), (name.into(), input.clone()));
        actions.push(Action::Emit(ProviderEvent::ToolCall {
            turn_id: self.id.clone(),
            tool_id: id.into(),
            name: name.into(),
            input,
        }));
        Ok(())
    }
    fn tool_result(&mut self, frame: &Value, actions: &mut Vec<Action>) -> Result<()> {
        let id = frame["tool_use_id"]
            .as_str()
            .or_else(|| frame["tool_call_id"].as_str())
            .or_else(|| frame["id"].as_str())
            .ok_or_else(|| protocol("tool result requires a tool ID"))?;
        check_id(id)?;
        if self.results.contains(id) {
            return Ok(());
        }
        if !self.tools.contains_key(id) {
            return Err(protocol("tool result references an unknown call"));
        }
        self.charge(id.len())?;
        self.results.insert(id.into());
        let result = frame
            .get("result")
            .or_else(|| frame.get("content"))
            .or_else(|| frame.get("output"))
            .cloned()
            .unwrap_or(Value::Null);
        actions.push(Action::Emit(ProviderEvent::ToolResult {
            turn_id: self.id.clone(),
            tool_id: id.into(),
            result,
            is_error: frame["is_error"].as_bool().unwrap_or(false),
        }));
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Permission {
    input: Value,
    tool_id: Option<String>,
    name: String,
    control: bool,
}

#[derive(Debug, Default)]
pub struct AntigravityCodec {
    started: bool,
    closed: bool,
    cwd: PathBuf,
    native_id: Option<String>,
    turn: Option<Turn>,
    permissions: BTreeMap<String, Permission>,
    completed: VecDeque<String>,
    sequence: u64,
    interrupt_id: Option<String>,
    state_limit: usize,
    queue_limit: usize,
}
impl AntigravityCodec {
    pub fn new() -> Self {
        Self::default()
    }

    fn session(&mut self, frame: &Value, actions: &mut Vec<Action>) -> Result<()> {
        let id = frame
            .get("conversation_id")
            .or_else(|| frame.get("session_id"))
            .or_else(|| frame.get("conversation").and_then(|c| c.get("id")));
        let Some(id) = id else {
            return Ok(());
        };
        let id = id
            .as_str()
            .ok_or_else(|| protocol("conversation ID must be a string"))?;
        check_id(id)?;
        if let Some(previous) = &self.native_id {
            if previous != id {
                return Err(protocol("conversation ID changed or resume mismatch"));
            }
        } else {
            self.native_id = Some(id.into());
            actions.push(Action::Emit(ProviderEvent::PersistenceUpdated(
                ResumeHandle {
                    provider: ProviderKind::Antigravity,
                    native_id: id.into(),
                    cwd: self.cwd.clone(),
                },
            )));
        }
        Ok(())
    }
    fn finish(&mut self, outcome: TurnOutcome, actions: &mut Vec<Action>) {
        if let Some(turn) = self.turn.take() {
            actions.push(Action::Emit(ProviderEvent::TurnFinished {
                turn_id: turn.id,
                outcome,
            }));
        }
        self.permissions.clear();
        self.interrupt_id = None;
    }
    fn permission(&mut self, frame: &Value, control: bool) -> Result<Vec<Action>> {
        if self.turn.is_none() {
            return Err(protocol("permission request outside a turn"));
        }
        let id = identifier(frame, "request_id")?;
        let request = if control { &frame["request"] } else { frame };
        if control && request["subtype"] != "can_use_tool" {
            return Ok(vec![Action::WriteJson(
                json!({"type":"control_response", "response":{
                    "subtype":"error", "request_id":id, "error":"Unsupported control request"
                }}),
            )]);
        }
        let name = identifier(request, "tool_name")?;
        let input = request
            .get("input")
            .filter(|v| v.is_object())
            .ok_or_else(|| protocol("permission input must be an object"))?
            .clone();
        let tool_id = request
            .get("tool_use_id")
            .or_else(|| request.get("tool_call_id"))
            .map(|v| {
                v.as_str()
                    .ok_or_else(|| protocol("invalid permission tool ID"))
            })
            .transpose()?
            .map(str::to_owned);
        if let Some(id) = &tool_id {
            check_id(id)?;
        }
        let pending = Permission {
            input: input.clone(),
            tool_id,
            name: name.into(),
            control,
        };
        if let Some(previous) = self.permissions.get(id) {
            if previous != &pending {
                return Err(protocol("conflicting permission request ID"));
            }
            return Ok(vec![]);
        }
        let size = |id: &str, p: &Permission| {
            id.len()
                + p.name.len()
                + p.input.to_string().len()
                + p.tool_id.as_ref().map_or(0, String::len)
        };
        if self.permissions.len() >= self.queue_limit
            || self
                .permissions
                .iter()
                .map(|(id, p)| size(id, p))
                .sum::<usize>()
                .saturating_add(size(id, &pending))
                > self.state_limit
        {
            return Err(protocol("pending permissions exceed state limit"));
        }
        self.permissions.insert(id.into(), pending);
        Ok(vec![Action::Emit(ProviderEvent::PermissionRequest {
            request_id: id.into(),
            turn_id: self.turn.as_ref().map(|t| t.id.clone()),
            tool_name: name.into(),
            input,
        })])
    }
    fn stream(&mut self, event: &Value) -> Result<Vec<Action>> {
        let Some(turn) = self.turn.as_mut() else {
            return Ok(vec![]);
        };
        let mut actions = vec![];
        match string(event, "type")? {
            "message_start" => {
                turn.message = identifier(&event["message"], "id")?.into();
            }
            "content_block_start" | "content_block_delta" | "content_block_stop" => {
                let index = event["index"]
                    .as_u64()
                    .ok_or_else(|| protocol("missing block index"))?;
                let message = turn.message.clone();
                match event["type"].as_str().unwrap() {
                    "content_block_start" => {
                        let block = &event["content_block"];
                        match string(block, "type")? {
                            "text" => turn.text(
                                &message,
                                index,
                                false,
                                string(block, "text")?,
                                true,
                                &mut actions,
                            )?,
                            "thinking" => turn.text(
                                &message,
                                index,
                                true,
                                string(block, "thinking")?,
                                true,
                                &mut actions,
                            )?,
                            "tool_use" => {
                                let id = identifier(block, "id")?.to_owned();
                                let name = identifier(block, "name")?.to_owned();
                                let input = block.get("input").cloned().unwrap_or(json!({}));
                                turn.charge(id.len() + name.len() + input.to_string().len())?;
                                let target = turn.block(&message, index)?;
                                if target.tool.is_some() {
                                    return Err(protocol("duplicate tool block start"));
                                }
                                target.tool = Some((id, name, String::new(), input));
                            }
                            _ => {}
                        }
                    }
                    "content_block_delta" => {
                        let delta = &event["delta"];
                        match string(delta, "type")? {
                            "text_delta" => turn.text(
                                &message,
                                index,
                                false,
                                string(delta, "text")?,
                                false,
                                &mut actions,
                            )?,
                            "thinking_delta" => turn.text(
                                &message,
                                index,
                                true,
                                string(delta, "thinking")?,
                                false,
                                &mut actions,
                            )?,
                            "input_json_delta" => {
                                let partial = string(delta, "partial_json")?;
                                turn.charge(partial.len())?;
                                let tool = turn.block(&message, index)?.tool.as_mut().ok_or_else(
                                    || protocol("tool input delta before tool block"),
                                )?;
                                tool.2.push_str(partial);
                            }
                            _ => {}
                        }
                    }
                    _ => {
                        if let Some((id, name, partial, initial)) =
                            turn.block(&message, index)?.tool.take()
                        {
                            let input = if partial.is_empty() {
                                initial
                            } else {
                                serde_json::from_str(&partial)
                                    .map_err(|_| protocol("invalid streamed tool JSON"))?
                            };
                            turn.tool(&id, &name, input, &mut actions)?;
                        }
                    }
                }
            }
            // message_stop is not a turn boundary; a tool may cause another message.
            _ => {}
        }
        Ok(actions)
    }
    fn assistant(&mut self, frame: &Value) -> Result<Vec<Action>> {
        let Some(turn) = self.turn.as_mut() else {
            return Ok(vec![]);
        };
        let msg = frame.get("message").unwrap_or(frame);
        let message = msg
            .get("id")
            .or_else(|| frame.get("message_id"))
            .map(|v| v.as_str().ok_or_else(|| protocol("invalid message ID")))
            .transpose()?
            .unwrap_or(&turn.message)
            .to_owned();
        check_id(&message)?;
        let mut actions = vec![];
        let content = msg
            .get("content")
            .or_else(|| msg.get("text"))
            .ok_or_else(|| protocol("assistant requires content"))?;
        if let Some(text) = content.as_str() {
            turn.text(&message, 0, false, text, true, &mut actions)?;
        } else {
            for (index, block) in content
                .as_array()
                .ok_or_else(|| protocol("invalid assistant content"))?
                .iter()
                .enumerate()
            {
                match string(block, "type")? {
                    "text" => turn.text(
                        &message,
                        index as u64,
                        false,
                        string(block, "text")?,
                        true,
                        &mut actions,
                    )?,
                    "thinking" => turn.text(
                        &message,
                        index as u64,
                        true,
                        string(block, "thinking")?,
                        true,
                        &mut actions,
                    )?,
                    "tool_use" | "tool_call" => turn.tool(
                        identifier(block, "id")?,
                        identifier(block, "name")?,
                        block["input"].clone(),
                        &mut actions,
                    )?,
                    _ => {}
                }
            }
        }
        turn.message = message;
        Ok(actions)
    }
    fn terminal(&mut self, frame: &Value, result: bool) -> Result<Vec<Action>> {
        let identity = frame.get("uuid").or_else(|| frame.get("result_id"));
        if let Some(id) = identity {
            let id = id.as_str().ok_or_else(|| protocol("invalid result ID"))?;
            check_id(id)?;
            if self.completed.iter().any(|s| s == id) {
                return Ok(vec![]);
            }
        }
        let Some(turn) = self.turn.as_mut() else {
            return Ok(vec![]);
        };
        let status = frame
            .get("status")
            .or_else(|| frame.get("subtype"))
            .and_then(Value::as_str);
        let failed = frame["is_error"].as_bool().unwrap_or(false)
            || matches!(status, Some("error" | "failed"))
            || status.is_some_and(|s| s.starts_with("error_"));
        if !failed
            && !matches!(
                status,
                Some("success" | "completed" | "interrupted" | "cancelled" | "canceled") | None
            )
        {
            return Err(protocol("unknown turn outcome"));
        }
        let mut actions = vec![];
        if result
            && !failed
            && !turn.interrupted
            && let Some(text) = frame["result"].as_str()
        {
            let previous: String = turn
                .blocks
                .iter()
                .filter(|((id, _), _)| id == &turn.message)
                .map(|(_, b)| b.text.as_str())
                .collect();
            if let Some(suffix) = text.strip_prefix(&previous) {
                turn.charge(suffix.len())?;
                if !suffix.is_empty() {
                    actions.push(Action::Emit(ProviderEvent::TextDelta {
                        turn_id: turn.id.clone(),
                        message_id: Some(turn.message.clone()),
                        text: suffix.into(),
                    }));
                }
            } else {
                return Err(protocol("result conflicts with streamed text"));
            }
        }
        let outcome = if turn.interrupted
            || matches!(status, Some("interrupted" | "cancelled" | "canceled"))
        {
            TurnOutcome::Interrupted
        } else if failed {
            TurnOutcome::Failed {
                message: frame
                    .get("message")
                    .or_else(|| frame.get("error"))
                    .or_else(|| frame.get("result"))
                    .and_then(Value::as_str)
                    .unwrap_or("Antigravity turn failed")
                    .into(),
            }
        } else {
            TurnOutcome::Completed
        };
        if let Some(id) = identity.and_then(Value::as_str) {
            self.completed.push_back(id.into());
            if self.completed.len() > 256 {
                self.completed.pop_front();
            }
        }
        self.finish(outcome, &mut actions);
        Ok(actions)
    }
}

impl Codec for AntigravityCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        spec.validate()?;
        if spec.provider != ProviderKind::Antigravity {
            return Err(protocol("wrong provider kind"));
        }
        for arg in &spec.args {
            let flag = arg.split('=').next().unwrap_or(arg);
            // Explicit wrapper arguments are allowed, but agy must receive exactly
            // one policy, identity and framing configuration, with no short aliases.
            if matches!(
                flag,
                "--" | "-p"
                    | "-i"
                    | "-c"
                    | "-r"
                    | "--print"
                    | "--prompt"
                    | "--prompt-interactive"
                    | "--input-format"
                    | "--output-format"
                    | "--model"
                    | "--effort"
                    | "--mode"
                    | "--dangerously-skip-permissions"
                    | "--conversation"
                    | "--resume"
                    | "--continue"
                    | "--add-dir"
                    | "--settings"
                    | "--remote-agent"
                    | "--remote-control"
                    | "--agent"
                    | "--project"
            ) {
                return Err(protocol("extra arguments override a managed option"));
            }
        }
        if let Some(effort) = &spec.effort
            && !matches!(effort.as_str(), "low" | "medium" | "high" | "xhigh" | "max")
        {
            return Err(protocol(
                "invalid effort (expected low|medium|high|xhigh|max)",
            ));
        }
        if spec
            .model
            .as_ref()
            .is_some_and(|m| m.is_empty() || m.contains('\0'))
        {
            return Err(protocol("model must be nonempty and contain no NUL"));
        }
        if spec
            .add_dirs
            .iter()
            .any(|p| p.as_os_str().is_empty() || p.to_str().is_none_or(|s| s.contains('\0')))
        {
            return Err(protocol(
                "workspace paths must be nonempty UTF-8 without NUL",
            ));
        }
        spec.args.extend(
            [
                "--print",
                "--input-format",
                "stream-json",
                "--output-format",
                "stream-json",
                "--mode",
            ]
            .map(str::to_owned),
        );
        let (mode, bypass) = permission_to_mode(spec.permission_mode);
        spec.args.push(mode.into());
        if bypass {
            spec.args.push("--dangerously-skip-permissions".into());
        }
        if let Some(model) = &spec.model {
            spec.args.extend(["--model".into(), model.clone()]);
        }
        if let Some(effort) = &spec.effort {
            spec.args.extend(["--effort".into(), effort.clone()]);
        }
        if let Some(handle) = &spec.resume {
            spec.args
                .extend(["--conversation".into(), handle.native_id.clone()]);
        }
        for path in &spec.add_dirs {
            spec.args
                .extend(["--add-dir".into(), path.to_str().unwrap().into()]);
        }
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if spec.provider != ProviderKind::Antigravity || self.started || self.closed {
            return Err(protocol("invalid codec start"));
        }
        self.started = true;
        self.cwd = spec.cwd.clone();
        self.native_id = spec.resume.as_ref().map(|h| h.native_id.clone());
        self.state_limit = spec.max_frame_bytes;
        self.queue_limit = spec.queue_capacity;
        // Print mode has no documented initialization RPC. Ready means the local
        // transport is ready to accept its first user frame, not remote auth success.
        Ok(vec![Action::Emit(ProviderEvent::Ready)])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        if !self.started {
            return Err(protocol("command before start"));
        }
        if self.closed {
            return Err(ProviderError::Closed);
        }
        match command {
            Command::Send { turn_id, text } => {
                if self.turn.is_some() {
                    return Err(ProviderError::Backpressure("Antigravity turn"));
                }
                check_id(&turn_id)?;
                self.turn = Some(Turn {
                    message: "assistant".into(),
                    id: turn_id.clone(),
                    blocks: BTreeMap::new(),
                    tools: BTreeMap::new(),
                    results: BTreeSet::new(),
                    interrupted: false,
                    bytes: 0,
                    limit: self.state_limit,
                });
                Ok(vec![Action::WriteJson(
                    json!({"type":"user", "uuid":turn_id,
                    "session_id":self.native_id.as_deref().unwrap_or(""), "parent_tool_use_id":null,
                    "message":{"role":"user", "content":text}}),
                )])
            }
            Command::ReplyPermission {
                request_id,
                decision,
            } => {
                let pending = self
                    .permissions
                    .get(&request_id)
                    .ok_or_else(|| protocol("unknown permission request ID"))?;
                let mut answer = match decision {
                    PermissionDecision::Allow { updated_input } => {
                        let input = updated_input.unwrap_or_else(|| pending.input.clone());
                        if !input.is_object() {
                            return Err(protocol("updatedInput must be an object"));
                        }
                        json!({"behavior":"allow", "updatedInput":input})
                    }
                    PermissionDecision::Deny { message } => {
                        json!({"behavior":"deny", "message":message.unwrap_or_else(|| "Permission denied".into())})
                    }
                };
                if let Some(id) = &pending.tool_id {
                    answer["toolUseID"] = json!(id);
                }
                let frame = if pending.control {
                    json!({"type":"control_response", "response":{"subtype":"success", "request_id":request_id, "response":answer}})
                } else {
                    json!({"type":"permission_response", "request_id":request_id, "response":answer})
                };
                self.permissions.remove(&request_id);
                Ok(vec![Action::WriteJson(frame)])
            }
            Command::Interrupt => {
                let Some(turn) = self.turn.as_mut() else {
                    return Ok(vec![]);
                };
                if turn.interrupted {
                    return Ok(vec![]);
                }
                turn.interrupted = true;
                self.sequence = self.sequence.wrapping_add(1);
                let id = format!("agy-interrupt-{}", self.sequence);
                self.interrupt_id = Some(id.clone());
                Ok(vec![Action::WriteJson(
                    json!({"type":"control_request", "request_id":id, "request":{"subtype":"interrupt"}}),
                )])
            }
            Command::Close => {
                let mut actions = vec![];
                self.finish(TurnOutcome::Interrupted, &mut actions);
                self.closed = true;
                actions.push(Action::Close);
                Ok(actions)
            }
        }
    }
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>> {
        if self.closed {
            return Ok(vec![]);
        }
        if !self.started {
            return Err(protocol("frame before start"));
        }
        let kind = string(&frame, "type")?;
        // Child-agent and explicitly foreign turn frames never enter the root transcript.
        if frame
            .get("parent_tool_use_id")
            .is_some_and(|id| !id.is_null())
        {
            return Ok(vec![]);
        }
        if let Some(id) = frame.get("turn_id") {
            let id = id.as_str().ok_or_else(|| protocol("invalid turn ID"))?;
            if self.turn.as_ref().is_none_or(|turn| turn.id != id) {
                return Ok(vec![]);
            }
        }
        let mut actions = vec![];
        self.session(&frame, &mut actions)?;
        actions.extend(match kind {
            "stream_event" => self.stream(&frame["event"])?,
            "assistant" => self.assistant(&frame)?,
            "text_delta" | "thinking_delta" => {
                let mut emitted = vec![];
                if let Some(turn) = self.turn.as_mut() {
                    let message = frame
                        .get("message_id")
                        .map(|v| v.as_str().ok_or_else(|| protocol("invalid message ID")))
                        .transpose()?
                        .unwrap_or(&turn.message)
                        .to_owned();
                    check_id(&message)?;
                    let index = frame
                        .get("index")
                        .map(|i| i.as_u64().ok_or_else(|| protocol("invalid content index")))
                        .transpose()?
                        .unwrap_or(0);
                    let text = frame
                        .get("text")
                        .or_else(|| frame.get("delta"))
                        .and_then(Value::as_str)
                        .ok_or_else(|| protocol("delta requires text"))?;
                    turn.text(
                        &message,
                        index,
                        kind == "thinking_delta",
                        text,
                        false,
                        &mut emitted,
                    )?;
                    turn.message = message;
                }
                emitted
            }
            "tool_call" => {
                let mut emitted = vec![];
                if let Some(turn) = self.turn.as_mut() {
                    turn.tool(
                        identifier(&frame, "id")?,
                        identifier(&frame, "name")?,
                        frame
                            .get("input")
                            .or_else(|| frame.get("arguments"))
                            .cloned()
                            .unwrap_or(json!({})),
                        &mut emitted,
                    )?;
                }
                emitted
            }
            "tool_result" => {
                let mut emitted = vec![];
                if let Some(turn) = self.turn.as_mut() {
                    turn.tool_result(&frame, &mut emitted)?;
                }
                emitted
            }
            "user" => {
                let mut emitted = vec![];
                if let Some(turn) = self.turn.as_mut()
                    && let Some(content) = frame["message"]["content"].as_array()
                {
                    for block in content.iter().filter(|b| b["type"] == "tool_result") {
                        turn.tool_result(block, &mut emitted)?;
                    }
                }
                emitted
            }
            "control_request" => self.permission(&frame, true)?,
            "permission_request" => self.permission(&frame, false)?,
            "control_cancel_request" | "permission_cancel" => {
                self.permissions.remove(identifier(&frame, "request_id")?);
                vec![]
            }
            "control_response" => {
                let response = &frame["response"];
                if self.interrupt_id.as_deref() == response["request_id"].as_str()
                    && self.interrupt_id.is_some()
                {
                    if response["subtype"] == "error" {
                        return Err(protocol("interrupt rejected"));
                    }
                    self.interrupt_id = None;
                }
                vec![]
            }
            "result" => self.terminal(&frame, true)?,
            "turn_end" => self.terminal(&frame, false)?,
            "error" => {
                let message = string(&frame, "message")?.to_owned();
                let mut emitted = vec![];
                self.finish(
                    TurnOutcome::Failed {
                        message: message.clone(),
                    },
                    &mut emitted,
                );
                if frame["fatal"].as_bool().unwrap_or(false) {
                    self.closed = true;
                    emitted.push(Action::Emit(ProviderEvent::SessionFailed { message }));
                    emitted.push(Action::Close);
                }
                emitted
            }
            // system/init, progress and optional extension notifications are not turns.
            _ => vec![],
        });
        Ok(actions)
    }
    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>> {
        if self.closed {
            return Ok(vec![]);
        }
        let mut actions = vec![];
        let message = format!("Antigravity process exited ({code:?})");
        let interrupted = self.turn.as_ref().is_some_and(|t| t.interrupted);
        self.finish(
            if interrupted {
                TurnOutcome::Interrupted
            } else {
                TurnOutcome::Failed {
                    message: message.clone(),
                }
            },
            &mut actions,
        );
        actions.push(Action::Emit(ProviderEvent::SessionFailed { message }));
        self.closed = true;
        Ok(actions)
    }
    fn pending_count(&self) -> usize {
        usize::from(self.turn.is_some())
            + self.permissions.len()
            + usize::from(self.interrupt_id.is_some())
    }
}
