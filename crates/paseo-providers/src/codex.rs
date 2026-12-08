//! Codex app-server bidirectional RPC state machine (Paseo core PRD, W2.2).
//!
//! Client responses, notifications, and server requests have separate dispatch paths.
//! No transition waits for I/O: the actor can keep draining stdout during an RPC.
use std::collections::{HashMap, HashSet, VecDeque};
use serde_json::{json, Value};
use crate::contract::{Action, Codec, Command, PermissionDecision, PermissionMode, ProviderError,
    ProviderEvent as Event, ProviderKind, Result, ResumeHandle, SessionSpec, TurnOutcome};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodexState { New, Initializing, LoadingThread, Ready, StartingTurn, Running, Interrupting, Failed, Closed }
#[derive(Debug)]
enum Pending { Initialize, Thread { resume: Option<String> }, Turn { local: String }, Interrupt { local: String } }
#[derive(Debug)]
struct Turn { local: String, native: Option<String>, interrupt: bool, buffered: VecDeque<Value> }
#[derive(Debug)]
struct Approval { id: Value, local: String }

pub struct CodexCodec {
    state: CodexState,
    spec: Option<SessionSpec>,
    next_id: u64,
    pending: HashMap<u64, Pending>,
    approvals: HashMap<String, Approval>,
    thread: Option<String>,
    turn: Option<Turn>,
    // Native turn IDs from a resume transcript must never bind to a new local turn.
    retired: HashSet<String>,
    local_ids: HashSet<String>,
}
impl Default for CodexCodec { fn default() -> Self { Self::new() } }
impl CodexCodec {
    pub fn new() -> Self {
        Self { state: CodexState::New, spec: None, next_id: 1, pending: HashMap::new(),
            approvals: HashMap::new(), thread: None, turn: None, retired: HashSet::new(), local_ids: HashSet::new() }
    }
    pub fn state(&self) -> CodexState { self.state }
    pub fn thread_id(&self) -> Option<&str> { self.thread.as_deref() }
    fn rpc(&mut self, method: &str, params: Value, kind: Pending) -> Action {
        let id = self.next_id;
        self.next_id += 1;
        self.pending.insert(id, kind);
        Action::WriteJson(json!({"id":id,"method":method,"params":params}))
    }
    fn policy(&self) -> (&'static str, &'static str, Value) {
        match self.spec.as_ref().unwrap().permission_mode {
            PermissionMode::Bypass => ("never", "danger-full-access", json!({"type":"dangerFullAccess"})),
            PermissionMode::Plan => ("on-request", "read-only", json!({"type":"readOnly"})),
            PermissionMode::Default | PermissionMode::AcceptEdits => ("on-request", "workspace-write",
                json!({"type":"workspaceWrite","networkAccess":false,"writableRoots":[],
                    "excludeSlashTmp":false,"excludeTmpdirEnvVar":false})),
        }
    }
    fn load_thread(&mut self) -> Action {
        self.state = CodexState::LoadingThread;
        let spec = self.spec.as_ref().unwrap();
        let resume = spec.resume.as_ref().map(|h| h.native_id.clone());
        let (approval, sandbox, _) = self.policy();
        let mut params = json!({"cwd":spec.cwd,"approvalPolicy":approval,"sandbox":sandbox});
        if let Some(model) = &spec.model { params["model"] = json!(model); }
        let method = if let Some(id) = &resume {
            params["threadId"] = json!(id);
            // Include history IDs so delayed old-turn notifications can be rejected.
            "thread/resume"
        } else { "thread/start" };
        self.rpc(method, params, Pending::Thread { resume })
    }
    fn cancel_approvals(&mut self) -> Vec<Action> {
        self.approvals.drain().map(|(_, p)| Action::WriteJson(json!({"id":p.id,"result":{"decision":"cancel"}}))).collect()
    }
    fn finish(&mut self, outcome: TurnOutcome) -> Vec<Action> {
        let Some(turn) = self.turn.take() else { return vec![]; };
        if let Some(native) = turn.native { self.retired.insert(native); }
        let mut actions = self.cancel_approvals();
        // A terminal notification also settles RPCs whose replies are still in flight.
        self.pending.retain(|_, p| !matches!(p, Pending::Turn { local } | Pending::Interrupt { local } if *local == turn.local));
        self.state = CodexState::Ready;
        actions.push(Action::Emit(Event::TurnFinished { turn_id: turn.local, outcome }));
        actions
    }
    fn fail(&mut self, message: impl Into<String>) -> Vec<Action> {
        let message = message.into();
        let mut actions = self.finish(TurnOutcome::Failed { message: message.clone() });
        actions.extend(self.cancel_approvals());
        self.pending.clear();
        self.state = CodexState::Failed;
        actions.push(Action::Emit(Event::SessionFailed { message }));
        actions.push(Action::Close);
        actions
    }
    fn interrupt_rpc(&mut self) -> Vec<Action> {
        let Some(turn) = &self.turn else { return vec![]; };
        let Some(native) = &turn.native else { return vec![]; };
        if self.pending.values().any(|p| matches!(p, Pending::Interrupt { .. })) { return vec![]; }
        let local = turn.local.clone();
        let params = json!({"threadId":self.thread,"turnId":native});
        self.state = CodexState::Interrupting;
        let mut actions = self.cancel_approvals();
        actions.push(self.rpc("turn/interrupt", params, Pending::Interrupt { local }));
        actions
    }
    fn response(&mut self, frame: Value) -> Result<Vec<Action>> {
        // Typed IDs matter: server string "1" is not client numeric 1.
        let Some(id) = frame.get("id").and_then(Value::as_u64) else { return Ok(vec![]); };
        let Some(pending) = self.pending.remove(&id) else { return Ok(vec![]); };
        if let Some(error) = frame.get("error") {
            let method = match &pending { Pending::Initialize => "initialize", Pending::Thread { resume: Some(_) } => "thread/resume",
                Pending::Thread { .. } => "thread/start", Pending::Turn { .. } => "turn/start", Pending::Interrupt { .. } => "turn/interrupt" };
            let code = error.get("code").and_then(Value::as_i64).unwrap_or(0);
            let message = error.get("message").and_then(Value::as_str).unwrap_or("unknown RPC error");
            return Ok(self.fail(format!("Codex {method} RPC error {code}: {message}")));
        }
        let Some(result) = frame.get("result") else { return Ok(self.fail("Codex response missing result/error")); };
        match pending {
            Pending::Initialize => {
                if self.state != CodexState::Initializing { return Ok(self.fail("unexpected initialize response")); }
                let initialized = Action::WriteJson(json!({"method":"initialized","params":{}}));
                let load = self.load_thread();
                Ok(vec![initialized, load])
            }
            Pending::Thread { resume } => {
                let Some(thread) = result.get("thread") else { return Ok(self.fail("Codex thread response missing thread")); };
                let Some(id) = nonempty(thread.get("id")) else { return Ok(self.fail("Codex thread response missing native ID")); };
                if resume.as_ref().is_some_and(|expected| expected != id) {
                    return Ok(self.fail("Codex thread/resume returned a different native thread ID"));
                }
                let spec = self.spec.as_ref().unwrap();
                if let Some(cwd) = thread.get("cwd").and_then(Value::as_str) {
                    if std::path::Path::new(cwd) != spec.cwd { return Ok(self.fail("Codex resumed thread cwd mismatch")); }
                }
                if let Some(turns) = thread.get("turns").and_then(Value::as_array) {
                    for turn in turns { if let Some(id) = nonempty(turn.get("id")) { self.retired.insert(id.into()); } }
                }
                let handle = ResumeHandle { provider: ProviderKind::Codex, native_id: id.into(), cwd: spec.cwd.clone() };
                self.thread = Some(id.into());
                self.state = CodexState::Ready;
                Ok(vec![Action::Emit(Event::PersistenceUpdated(handle)), Action::Emit(Event::Ready)])
            }
            Pending::Turn { local } => {
                if self.turn.as_ref().is_none_or(|t| t.local != local) { return Ok(vec![]); }
                let Some(native) = result.get("turn").and_then(|t| nonempty(t.get("id"))) else {
                    return Ok(self.fail("Codex turn/start response missing native turn ID"));
                };
                if self.retired.contains(native) { return Ok(self.fail("Codex reused a retired native turn ID")); }
                self.turn.as_mut().unwrap().native = Some(native.into());
                self.state = CodexState::Running;
                let buffered = std::mem::take(&mut self.turn.as_mut().unwrap().buffered);
                let mut actions = vec![];
                for frame in buffered {
                    actions.extend(self.dispatch(frame)?);
                    if self.turn.is_none() { break; }
                }
                if self.turn.as_ref().is_some_and(|t| t.interrupt) { actions.extend(self.interrupt_rpc()); }
                Ok(actions)
            }
            Pending::Interrupt { local } => {
                // Ack is not a terminal event: await turn/completed (or fail on exit).
                if self.turn.as_ref().is_some_and(|t| t.local == local) { self.state = CodexState::Interrupting; }
                Ok(vec![])
            }
        }
    }
    fn server_request(&mut self, frame: Value) -> Result<Vec<Action>> {
        let id = frame["id"].clone();
        let method = frame["method"].as_str().unwrap_or("");
        let params = &frame["params"];
        if !matches!(method, "item/commandExecution/requestApproval" | "item/fileChange/requestApproval") {
            return Ok(vec![Action::WriteJson(json!({"id":id,"error":{"code":-32601,"message":"Unsupported Codex server request"}}))]);
        }
        if !self.matches_turn(params) {
            return Ok(vec![Action::WriteJson(json!({"id":id,"result":{"decision":"cancel"}}))]);
        }
        let key = format!("codex:{}", serde_json::to_string(&id).unwrap());
        if self.approvals.contains_key(&key) { return Ok(vec![]); }
        let local = self.turn.as_ref().unwrap().local.clone();
        self.approvals.insert(key.clone(), Approval { id, local: local.clone() });
        Ok(vec![Action::Emit(Event::PermissionRequest { request_id: key, turn_id: Some(local),
            tool_name: if method == "item/commandExecution/requestApproval" { "CodexBash" } else { "CodexFileChange" }.into(), input: params.clone() })])
    }
    fn matches_turn(&self, params: &Value) -> bool {
        let Some(turn) = &self.turn else { return false; };
        params.get("threadId").and_then(Value::as_str) == self.thread.as_deref()
            && params.get("turnId").and_then(Value::as_str).is_some_and(|id| turn.native.as_deref() == Some(id) && !self.retired.contains(id))
    }
    fn notification(&mut self, frame: Value) -> Result<Vec<Action>> {
        let method = frame["method"].as_str().unwrap_or("");
        let params = &frame["params"];
        if method == "turn/started" { return Ok(vec![]); } // turn/start response is authoritative.
        let mut correlation = params.clone();
        if method == "turn/completed" { correlation["turnId"] = params["turn"]["id"].clone(); }
        if !self.matches_turn(&correlation) { return Ok(vec![]); }
        let local = self.turn.as_ref().unwrap().local.clone();
        let message_id = params.get("itemId").and_then(Value::as_str).map(str::to_owned);
        let event = match method {
            "item/agentMessage/delta" | "item/reasoning/summaryTextDelta" | "item/reasoning/textDelta" => {
                let Some(text) = params.get("delta").and_then(Value::as_str) else { return Ok(self.fail("Codex delta is not text")); };
                if method == "item/agentMessage/delta" { Event::TextDelta { turn_id: local, message_id, text: text.into() } }
                else { Event::ThinkingDelta { turn_id: local, message_id, text: text.into() } }
            }
            "item/started" => {
                let item = &params["item"];
                let name = match item["type"].as_str().unwrap_or("") {
                    "commandExecution" => "CodexBash", "fileChange" => "CodexFileChange",
                    "mcpToolCall" => "mcp", _ => return Ok(vec![]),
                };
                let Some(id) = nonempty(item.get("id")) else { return Ok(self.fail("Codex tool missing item ID")); };
                Event::ToolCall { turn_id: local, tool_id: id.into(), name: name.into(), input: item.clone() }
            }
            "turn/completed" => {
                let turn = &params["turn"];
                let outcome = match turn["status"].as_str() {
                    Some("completed") => TurnOutcome::Completed,
                    Some("interrupted") => TurnOutcome::Interrupted,
                    Some("failed") => TurnOutcome::Failed { message: turn["error"]["message"].as_str().unwrap_or("Codex turn failed").into() },
                    _ => return Ok(self.fail("Codex terminal turn has invalid status")),
                };
                return Ok(self.finish(outcome));
            }
            _ => return Ok(vec![]),
        };
        Ok(vec![Action::Emit(event)])
    }
    fn dispatch(&mut self, frame: Value) -> Result<Vec<Action>> {
        if frame.get("method").is_some() {
            if frame.get("id").is_some() { self.server_request(frame) } else { self.notification(frame) }
        } else { self.response(frame) }
    }
}
fn nonempty(value: Option<&Value>) -> Option<&str> { value.and_then(Value::as_str).filter(|s| !s.trim().is_empty()) }
impl Codec for CodexCodec {
    fn configure(&self, spec: &mut SessionSpec) -> Result<()> {
        spec.validate()?;
        if spec.provider != ProviderKind::Codex { return Err(ProviderError::Protocol("Codex provider mismatch".into())); }
        if !spec.args.iter().any(|a| a == "app-server") { spec.args.push("app-server".into()); }
        Ok(())
    }
    fn start(&mut self, spec: &SessionSpec) -> Result<Vec<Action>> {
        spec.validate()?;
        if spec.provider != ProviderKind::Codex || self.state != CodexState::New { return Err(ProviderError::Protocol("invalid Codex session start".into())); }
        self.spec = Some(spec.clone());
        self.state = CodexState::Initializing;
        Ok(vec![self.rpc("initialize", json!({"clientInfo":{"name":"rust-paseo","title":"Paseo","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{"experimentalApi":true}}), Pending::Initialize)])
    }
    fn on_command(&mut self, command: Command) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) { return Err(ProviderError::Closed); }
        match command {
            Command::Send { turn_id, text } => {
                if self.state != CodexState::Ready || self.turn.is_some() { return Err(ProviderError::Protocol("Codex session is not ready for a new turn".into())); }
                if turn_id.is_empty() || !self.local_ids.insert(turn_id.clone()) { return Err(ProviderError::Protocol("Codex local turn ID must be unique and nonempty".into())); }
                let spec = self.spec.as_ref().unwrap();
                let (approval, _, sandbox) = self.policy();
                let mut params = json!({"threadId":self.thread,"cwd":spec.cwd,"input":[{"type":"text","text":text,"text_elements":[]}],
                    "approvalPolicy":approval,"sandboxPolicy":sandbox});
                if let Some(model) = &spec.model { params["model"] = json!(model); }
                self.turn = Some(Turn { local: turn_id.clone(), native: None, interrupt: false, buffered: VecDeque::new() });
                self.state = CodexState::StartingTurn;
                Ok(vec![self.rpc("turn/start", params, Pending::Turn { local: turn_id })])
            }
            Command::ReplyPermission { request_id, decision } => {
                if let PermissionDecision::Allow { updated_input: Some(_) } = &decision {
                    return Err(ProviderError::Protocol("Codex approvals cannot rewrite tool input".into()));
                }
                let pending = self.approvals.remove(&request_id).ok_or_else(|| ProviderError::Protocol("unknown Codex approval request".into()))?;
                if self.turn.as_ref().is_none_or(|t| t.local != pending.local) { return Err(ProviderError::Protocol("stale Codex approval".into())); }
                let decision = match decision { PermissionDecision::Allow { .. } => "accept", PermissionDecision::Deny { .. } => "decline" };
                Ok(vec![Action::WriteJson(json!({"id":pending.id,"result":{"decision":decision}}))])
            }
            Command::Interrupt => {
                if let Some(turn) = &mut self.turn { turn.interrupt = true; Ok(self.interrupt_rpc()) } else { Ok(vec![]) }
            }
            Command::Close => {
                let mut actions = self.finish(TurnOutcome::Interrupted);
                actions.extend(self.cancel_approvals());
                self.pending.clear();
                self.state = CodexState::Closed;
                actions.push(Action::Close);
                Ok(actions)
            }
        }
    }
    fn on_frame(&mut self, frame: Value) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) { return Ok(vec![]); }
        if !frame.is_object() { return Ok(self.fail("Codex frame must be a JSON object")); }
        // Buffer only turn-scoped events while start is pending. This permits requests and
        // notifications to overtake the response without binding an old turn to this one.
        if self.turn.as_ref().is_some_and(|t| t.native.is_none()) && frame.get("method").is_some()
            && frame["params"]["threadId"].as_str() == self.thread.as_deref()
            && (frame["params"].get("turnId").is_some() || frame["params"].get("turn").is_some()) {
            let turn = self.turn.as_mut().unwrap();
            if turn.buffered.len() >= 1024 { return Ok(self.fail("Codex pre-response event buffer overflow")); }
            turn.buffered.push_back(frame);
            return Ok(vec![]);
        }
        self.dispatch(frame)
    }
    fn on_exit(&mut self, code: Option<i32>) -> Result<Vec<Action>> {
        if matches!(self.state, CodexState::Closed | CodexState::Failed) { self.pending.clear(); self.approvals.clear(); return Ok(vec![]); }
        if self.turn.is_some() || !self.pending.is_empty() || code != Some(0) { return Ok(self.fail(format!("Codex app-server exited ({code:?})"))); }
        self.state = CodexState::Closed;
        Ok(vec![])
    }
    fn pending_count(&self) -> usize { self.pending.len() + self.approvals.len() }
}
