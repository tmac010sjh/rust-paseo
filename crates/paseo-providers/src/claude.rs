//! Claude stream-json adapter (core PRD §2.1).
//!
//! Wire reference: the installed @anthropic-ai/claude-agent-sdk's
//! ProcessTransport argv, Query.request/handleControlRequest/processControlRequest,
//! and SDK{UserMessage,PartialAssistantMessage,AssistantMessage,ResultMessage}.
//! The SDK callback's return value is only the *inner* control response payload.
use crate::contract::{
    Action, Codec, Command, PermissionDecision, PermissionMode, ProviderError, ProviderEvent,
    ProviderKind, Result, ResumeHandle, SessionSpec, TurnOutcome,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::PathBuf,
};

#[derive(Debug, Default)]
struct Block {
    text: String,
    thinking: String,
}

#[derive(Debug)]
struct Turn {
    id: String,
    message: Option<String>,
    blocks: BTreeMap<(String, u64), Block>,
    tools: BTreeSet<String>,
    interrupted: bool,
    bytes: usize,
    limit: usize,
}

#[derive(Debug, Clone, PartialEq)]
struct Permission {
    question: bool,
    input: Value,
    tool_id: Option<String>,
}

fn claude_question_answer(original: &Value, updated: Option<&Value>) -> Result<Value> {
    let mut input = original.clone();
    let mut answers = serde_json::Map::new();
    for question in input["questions"].as_array_mut().unwrap() {
        let text = required_str(question, "question")?;
        let answer = updated
            .and_then(|v| {
                let answers = v["answers"].as_object()?;
                answers.get(text).or_else(|| {
                    question["header"]
                        .as_str()
                        .and_then(|header| answers.get(header))
                })
            })
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| protocol("Missing question answer"))?;
        answers.insert(text.into(), json!(answer));
        if let Some(item) = question.as_object_mut() {
            item.remove("allowOther");
        }
    }
    input["answers"] = Value::Object(answers);
    Ok(input)
}

#[derive(Debug, Clone, Copy)]
enum Control {
    Initialize,
    Interrupt,
}

/// Synchronous state machine. All pipe I/O and deadlines belong to the runtime.
#[derive(Debug, Default)]
pub struct ClaudeCodec {
    started: bool,
    ready: bool,
    closed: bool,
    cwd: PathBuf,
    native_id: Option<String>,
    expected_session_id: Option<String>,
    controls: BTreeMap<String, Control>,
    permissions: BTreeMap<String, Permission>,
    turn: Option<Turn>,
    sequence: u64,
    results: VecDeque<String>,
    state_limit: usize,
    queue_limit: usize,
    children: crate::claude_sidechain::Children,
}

impl ClaudeCodec {
    pub fn new() -> Self {
        Self::default()
    }

    fn control(&mut self, kind: Control, request: Value) -> Action {
        self.sequence += 1;
        let id = format!("claude-control-{}", self.sequence);
        self.controls.insert(id.clone(), kind);
        Action::WriteJson(json!({"type":"control_request", "request_id":id, "request":request}))
    }

    fn session(&mut self, frame: &Value, actions: &mut Vec<Action>) -> Result<()> {
        let Some(id) = frame
            .get("session_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        else {
            return Ok(());
        };
        if id.len() > 1024 {
            return Err(protocol("Claude native session ID exceeds limit"));
        }
        if self
            .expected_session_id
            .as_deref()
            .is_some_and(|expected| expected != id)
        {
            return Err(protocol("Claude expected session ID mismatch"));
        }
        if let Some(previous) = &self.native_id {
            if previous != id {
                return Err(protocol(
                    "Claude native session ID changed (including resume mismatch)",
                ));
            }
        } else {
            self.native_id = Some(id.into());
            actions.push(Action::Emit(ProviderEvent::PersistenceUpdated(
                ResumeHandle {
                    provider: ProviderKind::Claude,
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
        self.controls
            .retain(|_, kind| matches!(kind, Control::Initialize));
    }

    fn permission(&mut self, frame: &Value) -> Result<Vec<Action>> {
        let id = required_str(frame, "request_id")?.to_owned();
        let request = &frame["request"];
        if request["subtype"] != "can_use_tool" {
            return Ok(vec![Action::WriteJson(
                json!({"type":"control_response", "response":{
                    "subtype":"error", "request_id":id, "error":"Unsupported control request subtype"
                }}),
            )]);
        }
        let name = required_str(request, "tool_name")?.to_owned();
        let input = request
            .get("input")
            .filter(|v| v.is_object())
            .ok_or_else(|| protocol("can_use_tool requires an input object"))?
            .clone();
        let question = name == "AskUserQuestion"
            && input["questions"]
                .as_array()
                .is_some_and(|items| !items.is_empty());
        let pending = Permission {
            question,
            input: input.clone(),
            tool_id: request["tool_use_id"].as_str().map(str::to_owned),
        };
        if let Some(previous) = self.permissions.get(&id) {
            if previous != &pending {
                return Err(protocol("conflicting permission request ID"));
            }
            return Ok(vec![]);
        }
        if self.permissions.len() >= self.queue_limit
            || self
                .permissions
                .values()
                .map(|p| p.input.to_string().len())
                .sum::<usize>()
                .saturating_add(input.to_string().len())
                > self.state_limit
        {
            return Err(protocol("Claude pending permission state overflow"));
        }
        self.permissions.insert(id.clone(), pending);
        if question && let Some(turn) = &self.turn {
            let mut input = input;
            for item in input["questions"].as_array_mut().unwrap() {
                if item.is_object() {
                    item["allowOther"] = json!(true);
                }
            }
            return Ok(vec![Action::Emit(ProviderEvent::InteractiveRequest {
                turn_id: turn.id.clone(),
                request: json!({"id":id,"provider":"claude","name":name,"title":"Question","kind":"question","input":input}),
            })]);
        }
        Ok(vec![Action::Emit(ProviderEvent::PermissionRequest {
            request_id: id,
            turn_id: self.turn.as_ref().map(|t| t.id.clone()),
            tool_name: name,
            input,
        })])
    }

    fn response(&mut self, frame: &Value) -> Result<Vec<Action>> {
        let response = &frame["response"];
        let id = required_str(response, "request_id")?;
        // A stale or unrelated response must not consume the current handshake/interrupt.
        let Some(kind) = self.controls.get(id).copied() else {
            return Ok(vec![]);
        };
        let subtype = required_str(response, "subtype")?;
        if subtype != "success" && subtype != "error" {
            return Err(protocol("invalid control response subtype"));
        }
        self.controls.remove(id);
        if subtype == "error" {
            let message = response["error"]
                .as_str()
                .unwrap_or("Claude control request failed")
                .to_owned();
            if matches!(kind, Control::Initialize) {
                self.closed = true;
                self.controls.clear();
                self.permissions.clear();
                return Ok(vec![
                    Action::Emit(ProviderEvent::SessionFailed { message }),
                    Action::Close,
                ]);
            }
            return Err(protocol(&message));
        }
        let mut actions = vec![];
        if matches!(kind, Control::Initialize) {
            self.ready = true;
            actions.push(Action::Emit(ProviderEvent::Ready));
            // Newer CLIs redeliver outstanding native-session permission prompts here.
            if let Some(requests) = response["pending_permission_requests"].as_array() {
                for request in requests {
                    actions.extend(self.permission(request)?);
                }
            }
        }
        Ok(actions)
    }

    fn stream(&mut self, frame: &Value) -> Result<Vec<Action>> {
        let Some(turn) = self.turn.as_mut() else {
            return Ok(vec![]);
        };
        let event = &frame["event"];
        let mut actions = vec![];
        match event["type"].as_str() {
            Some("message_start") => {
                turn.message = Some(required_str(&event["message"], "id")?.to_owned());
                actions.push(Action::TurnStarted {
                    turn_id: turn.id.clone(),
                });
            }
            Some("content_block_start") | Some("content_block_delta") => {
                let message = turn
                    .message
                    .clone()
                    .ok_or_else(|| protocol("content block before message_start"))?;
                let index = event["index"]
                    .as_u64()
                    .ok_or_else(|| protocol("content block requires an index"))?;
                if event["type"] == "content_block_start" {
                    let block = &event["content_block"];
                    match block["type"].as_str() {
                        Some("text") => snapshot(
                            turn,
                            &message,
                            index,
                            false,
                            block["text"].as_str().unwrap_or(""),
                            &mut actions,
                        )?,
                        Some("thinking") => snapshot(
                            turn,
                            &message,
                            index,
                            true,
                            block["thinking"].as_str().unwrap_or(""),
                            &mut actions,
                        )?,
                        _ => {}
                    }
                } else {
                    let delta = &event["delta"];
                    let (thinking, text) = match delta["type"].as_str() {
                        Some("text_delta") => (false, required_str_allow_empty(delta, "text")?),
                        Some("thinking_delta") => {
                            (true, required_str_allow_empty(delta, "thinking")?)
                        }
                        // input_json_delta/signature_delta are not user-visible text.
                        _ => return Ok(vec![]),
                    };
                    if turn.blocks.len() >= 1024
                        && !turn.blocks.contains_key(&(message.clone(), index))
                    {
                        return Err(protocol("Claude content block state overflow"));
                    }
                    turn.bytes = turn.bytes.saturating_add(text.len());
                    if turn.bytes > turn.limit {
                        return Err(protocol("Claude turn content exceeds state limit"));
                    }
                    let block = turn.blocks.entry((message.clone(), index)).or_default();
                    if thinking {
                        block.thinking.push_str(text);
                    } else {
                        block.text.push_str(text);
                    }
                    emit_delta(&turn.id, Some(message), thinking, text, &mut actions);
                }
            }
            // message_stop is not a turn boundary: tools may lead to another message.
            _ => {}
        }
        Ok(actions)
    }

    fn assistant(&mut self, frame: &Value) -> Result<Vec<Action>> {
        let Some(turn) = self.turn.as_mut() else {
            return Ok(vec![]);
        };
        let msg = &frame["message"];
        let id = required_str(msg, "id")?.to_owned();
        let content = msg["content"]
            .as_array()
            .ok_or_else(|| protocol("assistant content must be an array"))?;
        let mut actions = vec![Action::TurnStarted {
            turn_id: turn.id.clone(),
        }];
        for (index, block) in content.iter().enumerate() {
            match block["type"].as_str() {
                Some("text") => snapshot(
                    turn,
                    &id,
                    index as u64,
                    false,
                    required_str_allow_empty(block, "text")?,
                    &mut actions,
                )?,
                Some("thinking") => snapshot(
                    turn,
                    &id,
                    index as u64,
                    true,
                    required_str_allow_empty(block, "thinking")?,
                    &mut actions,
                )?,
                Some("tool_use") => {
                    let tool_id = required_str(block, "id")?.to_owned();
                    let name = required_str(block, "name")?.to_owned();
                    if turn.tools.insert(tool_id.clone()) {
                        turn.bytes = turn.bytes.saturating_add(tool_id.len());
                        if turn.bytes > turn.limit || turn.tools.len() > 1024 {
                            return Err(protocol("Claude tool state overflow"));
                        }
                        actions.push(Action::Emit(ProviderEvent::ToolCall {
                            turn_id: turn.id.clone(),
                            tool_id,
                            name,
                            input: block["input"].clone(),
                        }));
                    }
                }
                _ => {}
            }
        }
        turn.message = Some(id);
        Ok(actions)
    }

    fn result(&mut self, frame: &Value) -> Result<Vec<Action>> {
        if let Some(uuid) = frame["uuid"].as_str() {
            if uuid.len() > 1024 {
                return Err(protocol("Claude result UUID exceeds limit"));
            }
            if self.results.iter().any(|id| id == uuid) {
                return Ok(vec![]);
            }
        }
        let Some(turn) = self.turn.as_ref() else {
            return Ok(vec![]);
        };
        let mut actions = vec![];
        let failed = frame["is_error"].as_bool().unwrap_or(false) || frame["subtype"] != "success";
        if !failed && !turn.interrupted {
            actions.push(Action::TurnStarted {
                turn_id: turn.id.clone(),
            });
        }
        // result.result is a last-message snapshot, not an additional text delta.
        if !failed
            && !turn.interrupted
            && let Some(text) = frame["result"].as_str()
        {
            let previous: String = turn
                .blocks
                .iter()
                .filter(|((id, _), _)| Some(id) == turn.message.as_ref())
                .map(|(_, b)| b.text.as_str())
                .collect();
            if let Some(suffix) = text.strip_prefix(&previous) {
                emit_delta(&turn.id, turn.message.clone(), false, suffix, &mut actions);
            }
        }
        let outcome = if turn.interrupted {
            TurnOutcome::Interrupted
        } else if failed {
            let message = frame["errors"]
                .as_array()
                .map(|a| {
                    a.iter()
                        .filter_map(Value::as_str)
                        .collect::<Vec<_>>()
                        .join("; ")
                })
                .filter(|s| !s.is_empty())
                .or_else(|| frame["result"].as_str().map(str::to_owned))
                .unwrap_or_else(|| format!("Claude result: {}", frame["subtype"]));
            TurnOutcome::Failed { message }
        } else {
            TurnOutcome::Completed
        };
        if let Some(uuid) = frame["uuid"].as_str() {
            self.results.push_back(uuid.into());
            if self.results.len() > 256 {
                self.results.pop_front();
            }
        }
        self.finish(outcome, &mut actions);
        Ok(actions)
    }
}

impl Codec for ClaudeCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        spec.validate()?;
        if spec.provider != ProviderKind::Claude {
            return Err(protocol("Claude codec requires Claude provider"));
        }
        // Extra argv may select a wrapper executable/script, but must not override
        // the explicit permission policy, framing, or native-session identity.
        for arg in &spec.args {
            let flag = arg.split('=').next().unwrap_or(arg);
            if matches!(
                flag,
                "--permission-mode"
                    | "--permission-prompt-tool"
                    | "--dangerously-skip-permissions"
                    | "--allow-dangerously-skip-permissions"
                    | "--input-format"
                    | "--output-format"
                    | "--resume"
                    | "--model"
                    | "--continue"
                    | "--session-id"
                    | "--fork-session"
                    | "--no-session-persistence"
            ) {
                return Err(protocol("extra arguments override a managed Claude option"));
            }
        }
        spec.args.extend(
            [
                "--print",
                "--output-format",
                "stream-json",
                "--verbose",
                "--input-format",
                "stream-json",
                "--include-partial-messages",
                "--permission-prompt-tool=stdio",
                "--permission-mode",
            ]
            .map(str::to_owned),
        );
        spec.args.push(
            match spec.permission_mode {
                PermissionMode::Default => "default",
                PermissionMode::AutoReview => "auto",
                PermissionMode::AcceptEdits => "acceptEdits",
                PermissionMode::Plan => "plan",
                PermissionMode::Bypass => "bypassPermissions",
            }
            .into(),
        );
        if spec.permission_mode == PermissionMode::Bypass {
            spec.args
                .push("--allow-dangerously-skip-permissions".into());
        }
        if let Some(model) = &spec.model {
            spec.args.extend(["--model".into(), model.clone()]);
        }
        if let Some(id) = &spec.fresh_session_id {
            spec.args.extend(["--session-id".into(), id.clone()]);
        }
        if let Some(handle) = &spec.resume {
            spec.args
                .extend(["--resume".into(), handle.native_id.clone()]);
        }
        Ok(())
    }

    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if spec.provider != ProviderKind::Claude {
            return Err(protocol("Claude codec requires Claude provider"));
        }
        if self.started || self.closed {
            return Err(protocol("Claude codec already started"));
        }
        self.started = true;
        self.state_limit = spec.max_frame_bytes;
        self.queue_limit = spec.queue_capacity;
        self.cwd = spec.cwd.clone();
        self.expected_session_id = spec
            .resume
            .as_ref()
            .map(|h| h.native_id.clone())
            .or_else(|| spec.fresh_session_id.clone());
        Ok(vec![self.control(
            Control::Initialize,
            json!({"subtype":"initialize"}),
        )])
    }

    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        if self.closed {
            return Err(ProviderError::Closed);
        }
        match command {
            Command::ReadPromptHistory { request_id } => {
                let result = if !self.ready || self.turn.is_some() || !self.permissions.is_empty() {
                    Err(crate::contract::PromptHistoryFailure::Busy)
                } else if let Some(id) = self
                    .native_id
                    .as_ref()
                    .or(self.expected_session_id.as_ref())
                {
                    return Ok(vec![Action::ReadClaudePromptHistory {
                        request_id,
                        session_id: id.clone(),
                    }]);
                } else {
                    Err(crate::contract::PromptHistoryFailure::Unavailable)
                };
                Ok(vec![Action::PromptHistoryComplete { request_id, result }])
            }
            Command::RewindConversation { request_id, .. } => Ok(vec![Action::RewindComplete {
                request_id,
                result: Err(crate::contract::RewindFailure::NotApplied),
            }]),
            Command::Send { turn_id, text } => {
                if !self.ready {
                    return Err(protocol("Claude handshake not complete"));
                }
                if self.turn.is_some() || !self.permissions.is_empty() {
                    return Err(ProviderError::Backpressure("Claude turn"));
                }
                if turn_id.is_empty() || turn_id.len() > 1024 {
                    return Err(protocol("turn ID must be nonempty and at most 1024 bytes"));
                }
                let message_id = uuid::Uuid::new_v4().to_string();
                self.turn = Some(Turn {
                    id: turn_id.clone(),
                    message: None,
                    blocks: BTreeMap::new(),
                    tools: BTreeSet::new(),
                    interrupted: false,
                    bytes: 0,
                    limit: self.state_limit,
                });
                Ok(vec![
                    Action::WriteJson(
                        json!({"type":"user", "uuid":message_id, "session_id":self.native_id.as_deref().or(self.expected_session_id.as_deref()).unwrap_or(""),
                        "message":{"role":"user", "content":text}, "parent_tool_use_id":null}),
                    ),
                    Action::PromptSubmitted {
                        turn_id,
                        message_id,
                    },
                ])
            }
            Command::ReplyPermission {
                request_id,
                decision,
            } => {
                let permission = self
                    .permissions
                    .get(&request_id)
                    .ok_or_else(|| protocol("unknown Claude permission request ID"))?;
                let mut answer = match decision {
                    PermissionDecision::Allow { updated_input } => {
                        let input = if permission.question {
                            claude_question_answer(&permission.input, updated_input.as_ref())?
                        } else {
                            updated_input.unwrap_or_else(|| permission.input.clone())
                        };
                        if !input.is_object() {
                            return Err(protocol("updatedInput must be an object"));
                        }
                        json!({"behavior":"allow", "updatedInput":input})
                    }
                    PermissionDecision::Cancel => {
                        json!({"behavior":"deny","message":"Interrupted","interrupt":true})
                    }
                    PermissionDecision::Deny { message } => {
                        json!({"behavior":"deny", "message":message.unwrap_or_else(|| "Permission denied".into())})
                    }
                };
                if let Some(id) = &permission.tool_id {
                    answer["toolUseID"] = Value::String(id.clone());
                }
                self.permissions.remove(&request_id);
                Ok(vec![Action::WriteJson(
                    json!({"type":"control_response", "response":{
                        "subtype":"success", "request_id":request_id, "response":answer
                    }}),
                )])
            }
            Command::Steer { .. } | Command::SteerQuestion { .. } => Err(ProviderError::Protocol(
                "Steer not supported by this provider".into(),
            )),
            Command::Interrupt => {
                let Some(turn) = self.turn.as_mut() else {
                    return Ok(vec![]);
                };
                if turn.interrupted {
                    return Ok(vec![]);
                }
                turn.interrupted = true;
                Ok(vec![self.control(
                    Control::Interrupt,
                    json!({"subtype":"interrupt"}),
                )])
            }
            Command::Close => {
                let mut actions = vec![];
                self.finish(TurnOutcome::Interrupted, &mut actions);
                self.controls.clear();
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
            return Err(protocol("Claude frame received before start"));
        }
        let mut actions = vec![];
        self.session(&frame, &mut actions)?;
        if self.expected_session_id.is_some()
            && self.native_id.is_none()
            && matches!(
                frame["type"].as_str(),
                Some("stream_event" | "assistant" | "result")
            )
        {
            return Err(protocol(
                "Claude turn output before expected session identity",
            ));
        }
        if frame["type"] == "assistant" && frame["parent_tool_use_id"].is_null() {
            // Validate the child input cache before touching parent snapshot/tool state.
            // Commit it only after the parent frame itself has been accepted.
            let mut children = self.children.clone();
            if self.turn.is_some() {
                children.observe(&frame, self.state_limit)?;
            }
            let mut parent_actions = self.assistant(&frame)?;
            self.children = children;
            actions.append(&mut parent_actions);
            return Ok(actions);
        }
        if let Some(turn) = &self.turn {
            for event in self.children.observe(&frame, self.state_limit)? {
                actions.push(Action::Emit(ProviderEvent::ProviderSubagent {
                    turn_id: turn.id.clone(),
                    event,
                }));
            }
        }
        // Child frames are reduced above, and never enter the parent text/tool state.
        if frame
            .get("parent_tool_use_id")
            .is_some_and(|id| !id.is_null())
        {
            return Ok(actions);
        }
        actions.extend(match required_str(&frame, "type")? {
            "control_response" => self.response(&frame)?,
            "control_request" => self.permission(&frame)?,
            "control_cancel_request" => {
                let request_id = required_str(&frame, "request_id")?;
                if self.permissions.remove(request_id).is_some() {
                    vec![Action::Emit(ProviderEvent::PermissionCancelled {
                        request_id: request_id.to_owned(),
                    })]
                } else {
                    vec![]
                }
            }
            "stream_event" => self.stream(&frame)?,
            "assistant" => self.assistant(&frame)?,
            "result" => self.result(&frame)?,
            // system/init supplies the native session ID, not a turn completion.
            _ => vec![],
        });
        Ok(actions)
    }

    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>> {
        if self.closed {
            return Ok(vec![]);
        }
        let mut actions = vec![];
        let message = format!("Claude process exited ({code:?})");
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
        if !self.ready || code != Some(0) {
            actions.push(Action::Emit(ProviderEvent::SessionFailed { message }));
        }
        self.controls.clear();
        self.permissions.clear();
        self.closed = true;
        Ok(actions)
    }

    fn pending_count(&self) -> usize {
        self.controls.len() + self.permissions.len() + usize::from(self.turn.is_some())
    }
}

fn protocol(message: &str) -> ProviderError {
    ProviderError::Protocol(message.into())
}
fn required_str_allow_empty<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| protocol(&format!("Claude frame requires string {key}")))
}
fn required_str<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    required_str_allow_empty(value, key).and_then(|s| {
        if s.is_empty() || s.len() > 1024 {
            Err(protocol(&format!(
                "Claude {key} must be nonempty and at most 1024 bytes"
            )))
        } else {
            Ok(s)
        }
    })
}
fn emit_delta(
    turn_id: &str,
    message_id: Option<String>,
    thinking: bool,
    text: &str,
    actions: &mut Vec<Action>,
) {
    if text.is_empty() {
        return;
    }
    actions.push(Action::Emit(if thinking {
        ProviderEvent::ThinkingDelta {
            turn_id: turn_id.into(),
            message_id,
            text: text.into(),
        }
    } else {
        ProviderEvent::TextDelta {
            turn_id: turn_id.into(),
            message_id,
            text: text.into(),
        }
    }));
}
fn snapshot(
    turn: &mut Turn,
    message: &str,
    index: u64,
    thinking: bool,
    text: &str,
    actions: &mut Vec<Action>,
) -> Result<()> {
    if turn.blocks.len() >= 1024 && !turn.blocks.contains_key(&(message.into(), index)) {
        return Err(protocol("Claude content block state overflow"));
    }
    let block = turn.blocks.entry((message.into(), index)).or_default();
    let previous = if thinking {
        &mut block.thinking
    } else {
        &mut block.text
    };
    if let Some(suffix) = text.strip_prefix(previous.as_str()) {
        turn.bytes = turn.bytes.saturating_add(suffix.len());
        if turn.bytes > turn.limit {
            return Err(protocol("Claude turn content exceeds state limit"));
        }
        emit_delta(&turn.id, Some(message.into()), thinking, suffix, actions);
        *previous = text.into();
    } else if !previous.starts_with(text) {
        return Err(protocol("Claude snapshot conflicts with streamed content"));
    }
    Ok(())
}

#[cfg(test)]
#[path = "claude_session_tests.rs"]
mod session_tests;
