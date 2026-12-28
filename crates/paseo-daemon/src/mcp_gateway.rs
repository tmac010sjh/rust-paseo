//! Native MCP JSON-RPC tool gateway primitives.
//!
//! A gateway instance is one client scope: its active-request cancellation map,
//! concurrency budget, and tool handlers are never shared with another client.
use std::{
    collections::BTreeMap,
    future::Future,
    net::SocketAddr,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    time::Duration,
};

use futures_util::FutureExt;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch},
    task::JoinSet,
};

mod agent_tools;
mod outbox;
mod schedule_tools;
mod terminal_keys;
#[cfg(test)]
mod wire_tests;

use outbox::{Outbox, Reply};

const PROTOCOL_VERSION: &str = "2025-06-18";
const MAX_REQUEST_ID_BYTES: usize = 256;
const MAX_TOOL_NAME_BYTES: usize = 128;
const MAX_SERVER_INFO_BYTES: usize = 128;
const MAX_TOOLS: usize = 256;
const MAX_DESCRIPTION_BYTES: usize = 16 * 1024;
const MAX_SCHEMA_BYTES: usize = 64 * 1024;
const MAX_ARGUMENT_BYTES: usize = 1024 * 1024;
const MAX_RESULT_BYTES: usize = 4 * 1024 * 1024;
const MAX_FRAME_BYTES: usize = 5 * 1024 * 1024;
const MAX_CONNECTION_REQUESTS: usize = 256;
const FRAME_READ_TIMEOUT: Duration = Duration::from_secs(30);
const RESPONSE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

type ToolFuture = Pin<Box<dyn Future<Output = Result<Value, ToolError>> + Send + 'static>>;
type Handler = Arc<dyn Fn(Value) -> ToolFuture + Send + Sync + 'static>;

/// A tool failure is returned as a structured MCP tool result, not as a
/// transport/protocol failure. `code` is stable and safe for callers to branch on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolError {
    pub code: String,
    pub message: String,
}

impl ToolError {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }

    fn timeout() -> Self {
        Self::new("REQUEST_TIMEOUT", "Tool call exceeded its deadline")
    }

    fn cancelled() -> Self {
        Self::new("REQUEST_CANCELLED", "Tool call was cancelled")
    }
}

/// Registered MCP tool metadata and its async implementation.
#[derive(Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Tool {
    name: String,
    description: String,
    input_schema: Value,
    #[serde(skip)]
    handler: Handler,
}

impl Tool {
    pub fn new<F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: Value,
        handler: F,
    ) -> Self
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, ToolError>> + Send + 'static,
    {
        Self {
            name: name.into(),
            description: description.into(),
            input_schema,
            handler: Arc::new(move |input| Box::pin(handler(input))),
        }
    }

    fn validate(&self) -> Result<(), &'static str> {
        if self.name.is_empty()
            || self.name.len() > MAX_TOOL_NAME_BYTES
            || !self
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
        {
            return Err("Tool name must be 1..128 ASCII letters, digits, '.', '_' or '-'");
        }
        if self.description.len() > MAX_DESCRIPTION_BYTES {
            return Err("Tool description is too large");
        }
        if self.input_schema.as_object().is_none()
            || serde_json::to_vec(&self.input_schema)
                .map_or(true, |schema| schema.len() > MAX_SCHEMA_BYTES)
            || self.input_schema["type"] != "object"
        {
            return Err("Tool input schema must be a bounded JSON Schema object");
        }
        validate_tool_schema(&self.input_schema)?;
        Ok(())
    }
}

struct GatewayState {
    phase: AtomicU8,
    inflight: std::sync::Mutex<BTreeMap<String, watch::Sender<bool>>>,
    replies: Arc<Semaphore>,
}

impl GatewayState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            phase: AtomicU8::new(0),
            inflight: std::sync::Mutex::new(BTreeMap::new()),
            replies: Arc::new(Semaphore::new(MAX_CONNECTION_REQUESTS)),
        })
    }
}

#[derive(Debug, thiserror::Error)]
enum ReadError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("MCP writer stopped")]
    WriterStopped,
}

enum Action {
    Json(Value),
    List(Value),
    Call(Call),
}

struct Call {
    id: Value,
    handler: Handler,
    arguments: Value,
    deadline: Duration,
    cancelled: watch::Receiver<bool>,
    registration: InflightRegistration,
    ticket: OwnedSemaphorePermit,
}

impl Call {
    async fn execute(self) -> (Value, Result<Value, ToolError>, OwnedSemaphorePermit) {
        let Self {
            id,
            handler,
            arguments,
            deadline,
            mut cancelled,
            registration,
            ticket,
        } = self;
        let result = tokio::select! {
            biased;
            changed = cancelled.changed() => {
                let _ = changed;
                Err(ToolError::cancelled())
            }
            result = tokio::time::timeout(
                deadline,
                AssertUnwindSafe(async move { (handler)(arguments).await }).catch_unwind(),
            ) => {
                match result {
                    Ok(Ok(result)) => result,
                    Ok(Err(_)) => Err(ToolError::new(
                        "TOOL_PANIC",
                        "Tool handler panicked while processing the request",
                    )),
                    Err(_) => Err(ToolError::timeout()),
                }
            }
        };
        drop(registration);
        (id, result, ticket)
    }
}

// Per-client, bounded map operations only; never held over I/O or handler code.
struct InflightRegistration {
    state: Arc<GatewayState>,
    key: String,
}

impl Drop for InflightRegistration {
    fn drop(&mut self) {
        self.state
            .inflight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key);
    }
}

/// MCP server core bound to one client identity/authorization scope.
///
/// Construct a distinct gateway for every client. The handler closure may
/// capture that client's daemon session, so this type intentionally offers no
/// global/default registry. Calls over capacity are rejected immediately.
#[derive(Clone)]
pub struct McpGateway {
    tools: Arc<BTreeMap<String, Tool>>,
    state: Arc<GatewayState>,
    deadline: Duration,
    name: String,
    version: String,
    max_inflight: usize,
}

impl McpGateway {
    pub fn new(
        tools: impl IntoIterator<Item = Tool>,
        max_inflight: usize,
        deadline: Duration,
    ) -> Result<Self, &'static str> {
        Self::with_server_info(
            tools,
            max_inflight,
            deadline,
            "rust-paseo",
            env!("CARGO_PKG_VERSION"),
        )
    }

    pub fn with_server_info(
        tools: impl IntoIterator<Item = Tool>,
        max_inflight: usize,
        deadline: Duration,
        name: impl Into<String>,
        version: impl Into<String>,
    ) -> Result<Self, &'static str> {
        if max_inflight == 0 || max_inflight > 256 {
            return Err("MCP in-flight limit must be in 1..=256");
        }
        if deadline.is_zero() || deadline > Duration::from_secs(300) {
            return Err("MCP request deadline must be in 1ms..=300s");
        }
        let name = name.into();
        let version = version.into();
        if name.is_empty()
            || name.len() > MAX_SERVER_INFO_BYTES
            || version.is_empty()
            || version.len() > MAX_SERVER_INFO_BYTES
        {
            return Err("MCP server name and version must be 1..=128 UTF-8 bytes");
        }
        let mut catalog = BTreeMap::new();
        for tool in tools {
            if catalog.len() >= MAX_TOOLS {
                return Err("MCP tool catalog exceeds 256 tools");
            }
            tool.validate()?;
            if catalog.insert(tool.name.clone(), tool).is_some() {
                return Err("Duplicate MCP tool name");
            }
        }
        Ok(Self {
            tools: Arc::new(catalog),
            state: GatewayState::new(),
            deadline,
            name,
            version,
            max_inflight,
        })
    }

    /// A Gateway instance is also reusable as a connection template. Every
    /// stream gets fresh protocol/cancellation state and its own call budget;
    /// only the configured tool catalog and its already-bound handler scope are
    /// shared with the template.
    fn connection_scope(&self) -> Self {
        Self {
            tools: self.tools.clone(),
            state: GatewayState::new(),
            deadline: self.deadline,
            name: self.name.clone(),
            version: self.version.clone(),
            max_inflight: self.max_inflight,
        }
    }

    /// Return an independent gateway exposing only the named tools.
    /// Unknown names are rejected so configuration typos cannot silently
    /// widen or accidentally empty an authorization scope.
    pub fn restricted_to<I, S>(&self, names: I) -> Result<Self, &'static str>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let allowed: std::collections::BTreeSet<String> = names
            .into_iter()
            .map(|name| name.as_ref().to_owned())
            .collect();
        if allowed.iter().any(|name| !self.tools.contains_key(name)) {
            return Err("MCP tool allowlist contains an unknown tool");
        }
        Self::with_server_info(
            allowed
                .iter()
                .map(|name| self.tools.get(name).expect("allowlist checked").clone()),
            self.max_inflight,
            self.deadline,
            self.name.clone(),
            self.version.clone(),
        )
    }

    /// Handle one parsed JSON-RPC message. A notification returns `None`.
    pub async fn handle(&self, message: Value) -> Option<Value> {
        Some(match self.dispatch(message)? {
            Action::Json(response) => response,
            Action::List(id) => {
                let tools = self.tools.values().collect::<Vec<_>>();
                json!({"jsonrpc":"2.0","id":id,"result":{"tools":tools}})
            }
            Action::Call(call) => {
                let (id, result, _) = call.execute().await;
                outbox::direct(id, result)
            }
        })
    }

    // Synchronous, in wire order: direct and stream callers have identical
    // validation, notification side effects and admission error precedence.
    fn dispatch(&self, message: Value) -> Option<Action> {
        let respond = |value| Some(Action::Json(value));
        let Value::Object(mut object) = message else {
            return respond(error_response(Value::Null, -32600, "Invalid Request"));
        };
        let raw_params = object.remove("params");
        if object.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return respond(error_response(
                request_id(&object),
                -32600,
                "Invalid Request",
            ));
        }
        let Some(method) = object.get("method").and_then(Value::as_str) else {
            return respond(error_response(
                request_id(&object),
                -32600,
                "Invalid Request",
            ));
        };
        let id = match object.get("id") {
            None => None,
            Some(Value::String(value)) if value.len() <= MAX_REQUEST_ID_BYTES => {
                object.get("id").cloned()
            }
            Some(Value::Number(value)) if value.to_string().len() <= MAX_REQUEST_ID_BYTES => {
                object.get("id").cloned()
            }
            Some(Value::String(_) | Value::Number(_)) => {
                return respond(error_response(
                    Value::Null,
                    -32600,
                    "Request id is too large",
                ));
            }
            Some(_) => return respond(error_response(Value::Null, -32600, "Invalid Request")),
        };
        let params = match raw_params {
            None => json!({}),
            Some(params @ Value::Object(_)) => params,
            Some(_) => {
                return id.and_then(|id| respond(error_response(id, -32602, "Invalid params")));
            }
        };

        if id.is_none() && method == "notifications/cancelled" {
            if let Some(key) = params.get("requestId").and_then(id_key)
                && let Some(cancel) = self
                    .state
                    .inflight
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&key)
            {
                cancel.send_replace(true);
            }
            return None;
        }
        let Some(id) = id else {
            if method == "notifications/initialized" {
                let _ =
                    self.state
                        .phase
                        .compare_exchange(1, 2, Ordering::AcqRel, Ordering::Acquire);
            }
            return None;
        };
        match method {
            "initialize" => respond(self.initialize(id, &params)),
            "ping" => respond(json!({"jsonrpc":"2.0","id":id,"result":{}})),
            "tools/list" | "tools/call" if self.state.phase.load(Ordering::Acquire) != 2 => {
                respond(error_response(id, -32002, "Server not initialized"))
            }
            "tools/list" => Some(Action::List(id)),
            "tools/call" => Some(match self.admit(id, params) {
                Ok(call) => Action::Call(call),
                Err(error) => Action::Json(error),
            }),
            _ => respond(error_response(id, -32601, "Method not found")),
        }
    }

    /// Serve newline-delimited JSON-RPC over one byte stream. The gateway is
    /// owned by this connection, so its initialization state, cancellation map,
    /// and tool scope cannot leak to another connection. Frames and concurrent
    /// requests are bounded; disconnect aborts outstanding handlers.
    pub async fn serve_connection<S>(&self, stream: S) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        self.serve_stream(stream, true).await
    }

    async fn serve_stream<S>(&self, stream: S, lookahead: bool) -> std::io::Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let gateway = self.connection_scope();
        let (read, write) = tokio::io::split(stream);
        let (outbox, rx) = Outbox::new();
        let mut requests = JoinSet::new();
        // The reader never performs writes. The writer is independently
        // scheduled, but abort-on-drop even if the host cancels this future.
        let mut writer = JoinSet::new();
        let scope = gateway.clone();
        writer.spawn(async move { outbox::pump(&scope, write, rx, lookahead).await });
        let result = {
            let joined = async {
                writer
                    .join_next()
                    .await
                    .expect("one MCP writer")
                    .map_err(std::io::Error::other)?
            };
            tokio::pin!(joined);
            tokio::select! {
                biased;
                result = &mut joined => result,
                read = gateway.read_requests(read, outbox, &mut requests) => match read {
                    Ok(()) => Ok(()),
                    Err(ReadError::Io(error)) => Err(error),
                    // An ack can disappear while the writer is still joining
                    // its prefetch task. Preserve the original transport error.
                    Err(ReadError::WriterStopped) => joined.await,
                },
            }
        };
        writer.shutdown().await;
        requests.shutdown().await;
        result
    }

    async fn read_requests<R: AsyncRead + Unpin>(
        &self,
        read: R,
        outbox: Outbox,
        requests: &mut JoinSet<()>,
    ) -> Result<(), ReadError> {
        let mut reader = BufReader::new(read);
        loop {
            while let Some(done) = requests.try_join_next() {
                done.map_err(std::io::Error::other)?;
            }
            tokio::task::consume_budget().await;
            // A client waiting for a tool response is not idle. Wait for
            // the first byte or handler completion without consuming input;
            // once a frame starts, its timeout cannot be reset by task joins.
            if !requests.is_empty() && reader.buffer().is_empty() {
                tokio::select! {
                    Some(done) = requests.join_next() => {
                        done.map_err(std::io::Error::other)?;
                        continue;
                    },
                    input = reader.fill_buf() => {
                        if input?.is_empty() { break; }
                    }
                }
            }
            let mut frame = Vec::new();
            let mut limited = (&mut reader).take((MAX_FRAME_BYTES + 1) as u64);
            let count =
                tokio::time::timeout(FRAME_READ_TIMEOUT, limited.read_until(b'\n', &mut frame))
                    .await
                    .map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "MCP frame read timed out",
                        )
                    })??;
            if count == 0 {
                break;
            }
            // A frame that fills the entire bounded read may have been
            // truncated. Close instead of parsing an ambiguous prefix.
            if frame.len() > MAX_FRAME_BYTES || !frame.ends_with(b"\n") {
                break;
            }
            while frame.last().is_some_and(u8::is_ascii_whitespace) {
                frame.pop();
            }
            if frame.is_empty() {
                continue;
            }
            let action = match serde_json::from_slice::<Value>(&frame) {
                Ok(message) => self.dispatch(message),
                Err(_) => Some(Action::Json(error_response(
                    Value::Null,
                    -32700,
                    "Parse error",
                ))),
            };
            drop(frame);
            match action {
                None => {}
                Some(Action::Json(response)) => {
                    let handshake = response["result"].get("protocolVersion").is_some();
                    outbox.control(Reply::Json(response), handshake).await?;
                }
                Some(Action::List(id)) => outbox.control(Reply::List(id), false).await?,
                Some(Action::Call(call)) => {
                    let outbox = outbox.clone();
                    let (started, registered) = oneshot::channel();
                    requests.spawn(async move {
                        // Hand off after the first poll. Immediately-ready tools
                        // have already freed their execution slot at this point.
                        let mut running = std::pin::pin!(call.execute());
                        let first = futures_util::poll!(&mut running);
                        let _ = started.send(());
                        let (id, result, ticket) = match first {
                            std::task::Poll::Ready(done) => done,
                            std::task::Poll::Pending => running.await,
                        };
                        outbox.call(Reply::tool(id, result), ticket).await;
                    });
                    let _ = registered.await;
                }
            }
        }
        Ok(())
    }

    fn initialize(&self, id: Value, params: &Value) -> Value {
        let Some(requested) = params.get("protocolVersion").and_then(Value::as_str) else {
            return error_response(id, -32602, "initialize requires a string protocolVersion");
        };
        if !params.get("capabilities").is_some_and(Value::is_object)
            || !params.get("clientInfo").is_some_and(|client| {
                client.get("name").and_then(Value::as_str).is_some()
                    && client.get("version").and_then(Value::as_str).is_some()
            })
        {
            return error_response(
                id,
                -32602,
                "initialize requires object capabilities and clientInfo name/version",
            );
        }
        let version = match requested {
            "2025-06-18" | "2025-03-26" | "2024-11-05" => requested,
            _ => PROTOCOL_VERSION,
        };
        if self
            .state
            .phase
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return error_response(id, -32600, "Server is already initializing or initialized");
        }
        json!({
            "jsonrpc":"2.0", "id":id,
            "result": {
                "protocolVersion":version,
                "capabilities":{"tools":{"listChanged":false}},
                "serverInfo":{"name":self.name,"version":self.version}
            }
        })
    }

    fn admit(&self, id: Value, mut params: Value) -> Result<Call, Value> {
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return Err(error_response(
                id,
                -32602,
                "tools/call requires a string name",
            ));
        };
        let Some(tool) = self.tools.get(name) else {
            return Err(error_response(id, -32602, "Unknown tool"));
        };
        let arguments = params
            .get_mut("arguments")
            .map(Value::take)
            .unwrap_or_else(|| json!({}));
        drop(params);
        if crate::timeline::encoded_size(&arguments, MAX_ARGUMENT_BYTES).is_err() {
            return Err(error_response(
                id,
                -32602,
                "Tool arguments exceed the 1 MiB limit",
            ));
        }
        if let Err(message) = validate_arguments(&tool.input_schema, &arguments) {
            return Err(error_response(id, -32602, message));
        }
        let key = id_key(&id).expect("validated request id");
        let (cancel, cancelled) = watch::channel(false);
        // The map itself counts execution slots. A completed call waiting to
        // write still owns a connection ticket but its ID is reusable.
        let ticket = {
            let mut inflight = self
                .state
                .inflight
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if inflight.contains_key(&key) {
                return Err(error_response(id, -32600, "Request id is already in use"));
            }
            let Ok(ticket) = self.state.replies.clone().try_acquire_owned() else {
                return Err(error_response(
                    id,
                    -32000,
                    "MCP connection request capacity reached",
                ));
            };
            if inflight.len() >= self.max_inflight {
                return Err(error_response(id, -32000, "MCP tool call capacity reached"));
            }
            inflight.insert(key.clone(), cancel);
            ticket
        };
        Ok(Call {
            id,
            handler: tool.handler.clone(),
            arguments,
            deadline: self.deadline,
            cancelled,
            registration: InflightRegistration {
                state: self.state.clone(),
                key,
            },
            ticket,
        })
    }

    /// Build the daemon's MCP tool scope from its existing, validated RPC surface.
    /// Each authenticated connection gets a fresh connection_scope while
    /// sharing the immutable tool catalog and daemon services.
    pub fn for_dispatcher(
        dispatcher: Arc<crate::dispatch::SessionDispatcher>,
    ) -> Result<Self, &'static str> {
        let mut tools = Vec::new();

        agent_tools::register(&mut tools, &dispatcher);

        let permissions_dispatcher = dispatcher.clone();
        tools.push(Tool::new(
            "list_pending_permissions",
            "List provider permission requests currently awaiting a decision.",
            json!({"type":"object","properties":{},"additionalProperties":false}),
            move |_| {
                let dispatcher = permissions_dispatcher.clone();
                async move { Ok(dispatcher.pending_permissions().await) }
            },
        ));

        let terminal_dispatcher = dispatcher.clone();
        tools.push(Tool::new("list_terminals", "List daemon-managed terminals, optionally filtered by working directory.", json!({
            "type":"object","properties":{"cwd":{"type":"string","minLength":1,"maxLength":4096},"all":{"type":"boolean"}},"additionalProperties":false
        }), move |args| {
            let dispatcher = terminal_dispatcher.clone();
            async move {
                let mut request = json!({"type":"list_terminals_request","requestId":tool_request_id()});
                if args["all"] != true && let Some(cwd) = args.get("cwd") { request["cwd"] = cwd.clone(); }
                let response = dispatch_tool(&dispatcher, request).await?;
                Ok(json!({"terminals":response["payload"]["terminals"]}))
            }
        }));

        let create_terminal_dispatcher = dispatcher.clone();
        tools.push(Tool::new("create_terminal", "Create a terminal in an existing workspace.", json!({
            "type":"object","properties":{
                "cwd":{"type":"string","minLength":1,"maxLength":4096},
                "workspaceId":{"type":"string","minLength":1,"maxLength":200},
                "name":{"type":"string","minLength":1,"maxLength":200}
            },"required":["cwd"],"additionalProperties":false
        }), move |args| {
            let dispatcher = create_terminal_dispatcher.clone();
            async move {
                let mut request = json!({"type":"create_terminal_request","requestId":tool_request_id(),"cwd":args["cwd"]});
                if let Some(id) = args.get("workspaceId") { request["workspaceId"] = id.clone(); }
                if let Some(name) = args.get("name") { request["name"] = name.clone(); }
                let response = dispatch_tool(&dispatcher, request).await?;
                if !response["payload"]["error"].is_null() {
                    return Err(ToolError::new("TERMINAL_CREATE_FAILED", "Terminal could not be created"));
                }
                Ok(response["payload"]["terminal"].clone())
            }
        }));

        let capture_dispatcher = dispatcher.clone();
        tools.push(Tool::new("capture_terminal", "Capture text from a terminal screen.", json!({
            "type":"object","properties":{
                "terminalId":{"type":"string","minLength":1,"maxLength":200},
                "start":{"type":"integer","minimum":-2147483648_i64,"maximum":2147483647},
                "end":{"type":"integer","minimum":-2147483648_i64,"maximum":2147483647},
                "scrollback":{"type":"boolean"},"stripAnsi":{"type":"boolean"}
            },"required":["terminalId"],"additionalProperties":false
        }), move |args| {
            let dispatcher = capture_dispatcher.clone();
            async move {
                let mut request = json!({"type":"capture_terminal_request","requestId":tool_request_id(),
                    "terminalId":args["terminalId"],"stripAnsi":args["stripAnsi"] != false});
                for key in ["start","end"] {
                    if let Some(value) = args[key].as_f64() { request[key] = json!(value as i64); }
                }
                if args["scrollback"] == true { request["start"] = json!(0); }
                let response = dispatch_tool(&dispatcher, request).await?;
                let payload = &response["payload"];
                // Legacy RPC returns a zero-height placeholder for a missing PTY.
                // A real screen always has at least one row, even for an empty slice.
                if payload["totalLines"] == 0 {
                    return Err(ToolError::new("TERMINAL_NOT_FOUND", "Terminal was not found"));
                }
                Ok(json!({"terminalId":payload["terminalId"],"lines":payload["lines"],"totalLines":payload["totalLines"]}))
            }
        }));

        tools.push(terminal_keys::tool(dispatcher.clone()));
        let kill_terminal_dispatcher = dispatcher.clone();
        tools.push(Tool::new("kill_terminal", "Stop a daemon-managed terminal.", json!({
            "type":"object","properties":{"terminalId":{"type":"string","minLength":1,"maxLength":200}},
            "required":["terminalId"],"additionalProperties":false
        }), move |args| {
            let dispatcher = kill_terminal_dispatcher.clone();
            async move {
                let response = dispatch_tool(&dispatcher, json!({
                    "type":"kill_terminal_request","requestId":tool_request_id(),"terminalId":args["terminalId"]
                })).await?;
                if response["payload"]["success"] != true {
                    return Err(ToolError::new("TERMINAL_KILL_FAILED", "Terminal was not found or cannot be stopped"));
                }
                Ok(json!({"success":true}))
            }
        }));

        let permission_dispatcher = dispatcher.clone();
        tools.push(Tool::new(
            "respond_to_permission",
            "Resolve a pending agent permission request.",
            json!({
                "type":"object","properties":{
                    "agentId":{"type":"string","minLength":1,"maxLength":200},
                    "requestId":{"type":"string","minLength":1,"maxLength":200},
                    "response":{"type":"object","oneOf":[
                        {"type":"object","properties":{"behavior":{"type":"string","enum":["allow"]},"updatedInput":{"type":"object"}},
                         "required":["behavior"],"additionalProperties":false},
                        {"type":"object","properties":{"behavior":{"type":"string","enum":["deny"]},"message":{"type":"string","maxLength":16384}},
                         "required":["behavior"],"additionalProperties":false}
                    ]}
                },"required":["agentId","requestId","response"],"additionalProperties":false
            }),
            move |args| {
                let dispatcher = permission_dispatcher.clone();
                async move {
                    agent_tools::visible_agent(&dispatcher, &args)?;
                    dispatch_tool(
                        &dispatcher,
                        json!({
                            "type":"agent_permission_response","requestId":args["requestId"],
                            "agentId":args["agentId"],"response":args["response"]
                        }),
                    )
                    .await?;
                    Ok(json!({"success":true}))
                }
            },
        ));

        schedule_tools::register(&mut tools);
        Self::new(tools, 32, Duration::from_secs(30))
    }
}

pub struct McpTcpServer {
    address: SocketAddr,
    shutdown: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<std::io::Result<()>>>,
}

impl McpTcpServer {
    /// Bind an opt-in loopback MCP listener. Every connection first proves the
    /// daemon's local credential, then receives a fresh MCP gateway scope.
    pub async fn bind(
        address: SocketAddr,
        dispatcher: Arc<crate::dispatch::SessionDispatcher>,
        credential: crate::auth::LocalCredential,
    ) -> std::io::Result<Self> {
        Self::bind_with_gateway(
            address,
            credential,
            McpGateway::for_dispatcher(dispatcher)
                .map_err(|_| std::io::Error::other("MCP tool catalog initialization failed"))?,
        )
        .await
    }

    /// Bind a listener whose authenticated clients may access only the named
    /// MCP tools. The allowlist is a listener-wide static scope; per-credential
    /// dynamic authorization is intentionally not implied.
    pub async fn bind_with_tool_allowlist<I, S>(
        address: SocketAddr,
        dispatcher: Arc<crate::dispatch::SessionDispatcher>,
        credential: crate::auth::LocalCredential,
        allowed_tools: I,
    ) -> std::io::Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let gateway = McpGateway::for_dispatcher(dispatcher)
            .and_then(|gateway| gateway.restricted_to(allowed_tools))
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "invalid MCP tool allowlist",
                )
            })?;
        Self::bind_with_gateway(address, credential, gateway).await
    }

    async fn bind_with_gateway(
        address: SocketAddr,
        credential: crate::auth::LocalCredential,
        gateway: McpGateway,
    ) -> std::io::Result<Self> {
        if !address.ip().is_loopback() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "MCP listener must use a loopback address",
            ));
        }
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (shutdown, mut stopping) = watch::channel(false);
        let task = tokio::spawn(async move {
            let connections = Arc::new(Semaphore::new(128));
            let mut handlers = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.changed() => break,
                    Some(_) = handlers.join_next(), if !handlers.is_empty() => {},
                    accepted = listener.accept() => {
                        let (stream, _) = accepted?;
                        let Ok(permit) = connections.clone().try_acquire_owned() else {
                            drop(stream);
                            continue;
                        };
                        let gateway = gateway.clone();
                        let credential = credential.clone();
                        handlers.spawn(async move {
                            let _permit = permit;
                            let _ = serve_authenticated_mcp(stream, gateway, credential).await;
                        });
                    }
                }
            }
            handlers.abort_all();
            while handlers.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self {
            address,
            shutdown,
            task: Some(task),
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    pub fn request_shutdown(&self) {
        self.shutdown.send_replace(true);
    }

    pub async fn wait(&mut self) -> std::io::Result<()> {
        match self.task.take() {
            Some(task) => task.await.map_err(std::io::Error::other)?,
            None => Ok(()),
        }
    }

    pub async fn shutdown(mut self) -> std::io::Result<()> {
        self.request_shutdown();
        match self.task.take() {
            Some(task) => task.await.map_err(std::io::Error::other)?,
            None => Ok(()),
        }
    }
}

struct AuthenticatedMcpStream {
    reader: BufReader<TcpStream>,
}

impl tokio::io::AsyncRead for AuthenticatedMcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(&mut self.reader).poll_read(context, buffer)
    }
}

impl AsyncWrite for AuthenticatedMcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
        buffer: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        Pin::new(self.reader.get_mut()).poll_write(context, buffer)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(self.reader.get_mut()).poll_flush(context)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        Pin::new(self.reader.get_mut()).poll_shutdown(context)
    }
}

async fn serve_authenticated_mcp(
    stream: TcpStream,
    gateway: McpGateway,
    credential: crate::auth::LocalCredential,
) -> std::io::Result<()> {
    const MAX_AUTH_FRAME: usize = 4096;
    let mut stream = BufReader::new(stream);
    let mut frame = Vec::new();
    let read = tokio::time::timeout(
        Duration::from_secs(5),
        (&mut stream)
            .take((MAX_AUTH_FRAME + 1) as u64)
            .read_until(b'\n', &mut frame),
    )
    .await
    .map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::TimedOut, "MCP authorization timed out")
    })??;
    if read == 0 || frame.len() > MAX_AUTH_FRAME || !frame.ends_with(b"\n") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid MCP authorization frame",
        ));
    }
    let request = serde_json::from_slice::<Value>(&frame).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid MCP authorization request",
        )
    })?;
    // Authentication is a request, not a notification. Never establish a
    // session without a reply ID or reflect arbitrary JSON as that ID.
    if request.get("id").is_none() && request["jsonrpc"] == "2.0" && request["method"].is_string() {
        return Ok(());
    }
    let id = request.as_object().map(request_id).unwrap_or(Value::Null);
    let authorized = !id.is_null()
        && request["jsonrpc"] == "2.0"
        && request["method"] == "paseo/authenticate"
        && request["params"]["token"]
            .as_str()
            .is_some_and(|token| credential.matches(token));
    let response = if id.is_null() {
        error_response(Value::Null, -32600, "Invalid Request")
    } else if authorized {
        json!({"jsonrpc":"2.0","id":id,"result":{"authorized":true}})
    } else {
        error_response(id, -32001, "Unauthorized")
    };
    let mut encoded = serde_json::to_vec(&response)
        .map_err(|_| std::io::Error::other("MCP authorization response serialization failed"))?;
    encoded.push(b'\n');
    tokio::time::timeout(Duration::from_secs(5), async {
        stream.get_mut().write_all(&encoded).await?;
        stream.get_mut().flush().await
    })
    .await
    .map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "MCP authorization response timed out",
        )
    })??;
    if !authorized {
        return Ok(());
    }
    gateway
        .serve_connection(AuthenticatedMcpStream { reader: stream })
        .await
}

fn tool_request_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

async fn dispatch_tool(
    dispatcher: &crate::dispatch::SessionDispatcher,
    request: Value,
) -> Result<Value, ToolError> {
    let response = dispatcher.dispatch(request).await;
    if response["type"] == "rpc_error" {
        let code = response["payload"]["code"]
            .as_str()
            .unwrap_or("DAEMON_ERROR");
        let message = response["payload"]["error"]
            .as_str()
            .unwrap_or("Daemon request failed");
        return Err(ToolError::new(code, message));
    }
    Ok(response)
}

fn request_id(object: &serde_json::Map<String, Value>) -> Value {
    object
        .get("id")
        .filter(|id| id_key(id).is_some())
        .cloned()
        .unwrap_or(Value::Null)
}

fn id_key(id: &Value) -> Option<String> {
    match id {
        Value::String(value) if value.len() <= MAX_REQUEST_ID_BYTES => Some(format!("s:{value}")),
        Value::Number(value) if value.to_string().len() <= MAX_REQUEST_ID_BYTES => {
            Some(format!("n:{value}"))
        }
        _ => None,
    }
}

fn error_response(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message.into()}})
}

fn tool_error_result(error: ToolError) -> Value {
    let message = error
        .message
        .char_indices()
        .take_while(|(index, character)| index + character.len_utf8() <= MAX_DESCRIPTION_BYTES)
        .map(|(_, character)| character)
        .collect::<String>();
    let code = if !error.code.is_empty()
        && error.code.len() <= 64
        && error
            .code
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
    {
        error.code
    } else {
        "TOOL_ERROR".to_owned()
    };
    json!({
        "content":[{"type":"text","text":message}],
        "structuredContent":{"error":{"code":code,"message":message}},
        "isError":true
    })
}

fn validate_tool_schema(schema: &Value) -> Result<(), &'static str> {
    validate_object_schema(schema, true)
}

fn validate_object_schema(schema: &Value, allow_variants: bool) -> Result<(), &'static str> {
    if schema["type"] != "object" {
        return Err("Tool schema must describe an object");
    }
    let properties = schema["properties"]
        .as_object()
        .ok_or("Tool input schema must define an object properties map")?;
    if let Some(additional) = schema.get("additionalProperties")
        && !additional.is_boolean()
    {
        return Err("Tool schema additionalProperties must be a boolean");
    }
    if let Some(required) = schema.get("required") {
        let required = required
            .as_array()
            .ok_or("Tool schema required must be an array")?;
        let mut seen = std::collections::BTreeSet::new();
        for name in required {
            let name = name
                .as_str()
                .ok_or("Tool schema contains an invalid required field")?;
            if !properties.contains_key(name) || !seen.insert(name) {
                return Err("Tool schema required fields must be unique declared properties");
            }
        }
    }
    // Placement alternatives are deliberately limited to a non-recursive
    // "at least one of these fields" constraint, not arbitrary subschemas.
    if let Some(any) = schema.get("anyOf") {
        let alternatives = any
            .as_array()
            .filter(|items| allow_variants && (1..=8).contains(&items.len()))
            .ok_or("Tool anyOf requires 1 to 8 top-level field alternatives")?;
        for alternative in alternatives {
            if alternative
                .as_object()
                .is_none_or(|fields| fields.len() != 1)
                || alternative["required"]
                    .as_array()
                    .is_none_or(|names| names.len() != 1)
                || alternative["required"][0]
                    .as_str()
                    .is_none_or(|key| !properties.contains_key(key))
            {
                return Err("Tool anyOf must require one declared property per alternative");
            }
        }
    }
    if let Some(dependencies) = schema.get("dependentSchemas") {
        let dependencies = dependencies
            .as_object()
            .filter(|rules| allow_variants && (1..=8).contains(&rules.len()))
            .ok_or("Tool dependentSchemas requires 1 to 8 top-level rules")?;
        for (trigger, rule) in dependencies {
            validate_object_schema(rule, false)?;
            let fields = rule["properties"]
                .as_object()
                .expect("validated property map");
            if !properties.contains_key(trigger)
                || fields.keys().any(|key| !properties.contains_key(key))
            {
                return Err("Tool dependencies must reference declared properties");
            }
        }
    }
    for property in properties.values() {
        let property = property
            .as_object()
            .ok_or("Tool property schema must be an object")?;
        if let Some(variants) = property.get("oneOf") {
            if !allow_variants || property.get("type").and_then(Value::as_str) != Some("object") {
                return Err("Tool oneOf requires a top-level object property");
            }
            let variants = variants
                .as_array()
                .filter(|items| (1..=8).contains(&items.len()))
                .ok_or("Tool oneOf requires 1 to 8 object schemas")?;
            for variant in variants {
                validate_object_schema(variant, false)?;
            }
        }
        if let Some(expected) = property.get("type")
            && !valid_schema_type(expected)
        {
            return Err("Tool property schema has an unsupported type");
        }
        if let Some(allowed) = property.get("enum")
            && allowed.as_array().is_none_or(|values| values.is_empty())
        {
            return Err("Tool property enum must be a non-empty array");
        }
        if let Some(pattern) = property.get("pattern")
            && (pattern != r"\S"
                || !property
                    .get("type")
                    .is_some_and(|ty| schema_type_allows(ty, "string")))
        {
            return Err("Only the nonblank string pattern is supported");
        }
        if let Some(expected) = property.get("type") {
            if (property.contains_key("minLength")
                || property.contains_key("maxLength")
                || property.contains_key("x-maxUtf8Bytes"))
                && !schema_type_allows(expected, "string")
            {
                return Err("Tool string length bounds require a string type");
            }
            if (property.contains_key("minimum") || property.contains_key("maximum"))
                && !schema_type_allows(expected, "number")
                && !schema_type_allows(expected, "integer")
            {
                return Err("Tool numeric bounds require a number or integer type");
            }
            if let Some(allowed) = property.get("enum").and_then(Value::as_array)
                && allowed.iter().any(|value| !matches_type(expected, value))
            {
                return Err("Tool property enum contains a value of the wrong type");
            }
        } else if property.contains_key("minLength")
            || property.contains_key("maxLength")
            || property.contains_key("x-maxUtf8Bytes")
            || property.contains_key("minimum")
            || property.contains_key("maximum")
        {
            return Err("Tool bounded properties must declare a type");
        }
        for key in ["minLength", "maxLength", "x-maxUtf8Bytes"] {
            if let Some(bound) = property.get(key)
                && bound.as_u64().is_none()
            {
                return Err("Tool string length bounds must be non-negative integers");
            }
        }
        if let Some(min) = property.get("minLength").and_then(Value::as_u64)
            && ["maxLength", "x-maxUtf8Bytes"].iter().any(|key| {
                property
                    .get(*key)
                    .and_then(Value::as_u64)
                    .is_some_and(|max| min > max)
            })
        {
            return Err("Tool schema minLength must not exceed the string limits");
        }
        for key in ["minimum", "maximum"] {
            if let Some(bound) = property.get(key)
                && bound.as_f64().is_none()
            {
                return Err("Tool numeric bounds must be finite numbers");
            }
        }
        if let (Some(min), Some(max)) = (
            property.get("minimum").and_then(Value::as_f64),
            property.get("maximum").and_then(Value::as_f64),
        ) && min > max
        {
            return Err("Tool schema minimum must not exceed maximum");
        }
        if property.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type"
                    | "oneOf"
                    | "enum"
                    | "minLength"
                    | "maxLength"
                    | "x-maxUtf8Bytes"
                    | "pattern"
                    | "minimum"
                    | "maximum"
                    | "title"
                    | "description"
            )
        }) {
            return Err("Tool property schema uses an unsupported validation keyword");
        }
    }
    if schema.as_object().is_some_and(|fields| {
        fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type"
                    | "properties"
                    | "anyOf"
                    | "dependentSchemas"
                    | "required"
                    | "additionalProperties"
                    | "title"
                    | "description"
            )
        })
    }) {
        return Err("Tool schema uses an unsupported validation keyword");
    }
    Ok(())
}

fn schema_type_allows(expected: &Value, wanted: &str) -> bool {
    match expected {
        Value::String(kind) => kind == wanted,
        Value::Array(kinds) => kinds.iter().any(|kind| kind.as_str() == Some(wanted)),
        _ => false,
    }
}

fn valid_schema_type(expected: &Value) -> bool {
    let supported = |kind: &str| {
        matches!(
            kind,
            "object" | "array" | "string" | "number" | "integer" | "boolean" | "null"
        )
    };
    match expected {
        Value::String(kind) => supported(kind),
        Value::Array(kinds) => {
            !kinds.is_empty()
                && kinds
                    .iter()
                    .all(|kind| kind.as_str().is_some_and(supported))
                && kinds
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<std::collections::BTreeSet<_>>()
                    .len()
                    == kinds.len()
        }
        _ => false,
    }
}

fn validate_arguments(schema: &Value, input: &Value) -> Result<(), &'static str> {
    let Some(values) = input.as_object() else {
        return Err("Tool arguments must be a JSON object");
    };
    let properties = schema["properties"]
        .as_object()
        .ok_or("Tool schema properties must be an object")?;
    if let Some(required) = schema["required"].as_array() {
        for key in required {
            let Some(key) = key.as_str() else {
                return Err("Tool schema contains an invalid required field");
            };
            if !values.contains_key(key) {
                return Err("Tool arguments are missing a required field");
            }
        }
    }
    if let Some(alternatives) = schema["anyOf"].as_array()
        && !alternatives.iter().any(|branch| {
            branch["required"][0]
                .as_str()
                .is_some_and(|name| values.contains_key(name))
        })
    {
        return Err("Tool arguments are missing a required alternative");
    }
    if let Some(rules) = schema["dependentSchemas"].as_object() {
        for (trigger, rule) in rules {
            if values.contains_key(trigger) {
                validate_arguments(rule, input)?;
            }
        }
    }
    if schema["additionalProperties"] == false
        && values.keys().any(|key| !properties.contains_key(key))
    {
        return Err("Tool arguments contain an unknown field");
    }
    for (name, value) in values {
        let Some(property) = properties.get(name) else {
            continue;
        };
        let expected = &property["type"];
        if !expected.is_null() && !matches_type(expected, value) {
            return Err("Tool argument has an invalid type");
        }
        if let Some(variants) = property["oneOf"].as_array()
            && variants
                .iter()
                .filter(|schema| validate_arguments(schema, value).is_ok())
                .take(2)
                .count()
                != 1
        {
            return Err("Tool argument must match exactly one object variant");
        }
        if let Some(allowed) = property["enum"].as_array()
            && !allowed.contains(value)
        {
            return Err("Tool argument is outside the allowed values");
        }
        if let Some(text) = value.as_str() {
            if property["x-maxUtf8Bytes"]
                .as_u64()
                .is_some_and(|max| text.len() as u64 > max)
            {
                return Err("Tool argument exceeds the UTF-8 byte limit");
            }
            // JSON Schema patterns use ECMAScript whitespace: FEFF is
            // included, unlike Rust's is_whitespace, and NEL is not.
            if property.get("pattern").is_some()
                && text
                    .chars()
                    .all(|c| c == '\u{feff}' || (c != '\u{85}' && c.is_whitespace()))
            {
                return Err("Tool argument must not be blank");
            }
            let min = property["minLength"].as_u64().unwrap_or(0);
            let max = property["maxLength"].as_u64().unwrap_or(u64::MAX);
            if min != 0 || max != u64::MAX {
                let len = text.chars().count() as u64;
                if len < min {
                    return Err("Tool argument is shorter than allowed");
                }
                if len > max {
                    return Err("Tool argument is longer than allowed");
                }
            }
        }
        if let (Some(number), Some(min)) = (value.as_f64(), property["minimum"].as_f64())
            && number < min
        {
            return Err("Tool argument is below the allowed minimum");
        }
        if let (Some(number), Some(max)) = (value.as_f64(), property["maximum"].as_f64())
            && number > max
        {
            return Err("Tool argument is above the allowed maximum");
        }
    }
    Ok(())
}

fn matches_type(expected: &Value, value: &Value) -> bool {
    let one = |kind: &str| match kind {
        "object" => value.is_object(),
        "array" => value.is_array(),
        "string" => value.is_string(),
        "number" => value.is_number(),
        "integer" => {
            value.as_i64().is_some()
                || value.as_u64().is_some()
                || value.as_f64().is_some_and(|number| number.fract() == 0.0)
        }
        "boolean" => value.is_boolean(),
        "null" => value.is_null(),
        _ => true,
    };
    match expected {
        Value::String(kind) => one(kind),
        Value::Array(kinds) => kinds.iter().any(|kind| kind.as_str().is_some_and(one)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{sync::Notify, time::sleep};

    fn tool<F, Fut>(name: &str, handler: F) -> Tool
    where
        F: Fn(Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value, ToolError>> + Send + 'static,
    {
        Tool::new(
            name,
            "test tool",
            json!({
                "type":"object",
                "properties":{"text":{"type":"string","minLength":1,"maxLength":20}},
                "required":["text"],
                "additionalProperties":false
            }),
            handler,
        )
    }

    fn request(id: Value, method: &str, params: Value) -> Value {
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
    }

    async fn initialize(gateway: &McpGateway) {
        let response = gateway
            .handle(request(
                json!(1),
                "initialize",
                json!({
                    "protocolVersion":PROTOCOL_VERSION,
                    "capabilities":{},
                    "clientInfo":{"name":"test-client","version":"1.0"}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(response["result"]["protocolVersion"], PROTOCOL_VERSION);
        assert_eq!(
            gateway
                .handle(request(json!(2), "tools/list", json!({})))
                .await
                .unwrap()["error"]["code"],
            -32002,
            "server must wait for notifications/initialized"
        );
        assert!(
            gateway
                .handle(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await
                .is_none()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn blocked_response_write_times_out() {
        let (writer, _reader) = tokio::io::duplex(64);
        let (outbox, rx) = Outbox::new();
        outbox
            .control(Reply::Json(json!({"payload":"x".repeat(1024)})), false)
            .await
            .unwrap();
        let write = tokio::spawn(async move {
            let gateway = McpGateway::new([], 1, Duration::from_secs(1)).unwrap();
            outbox::pump(&gateway, writer, rx, true).await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(RESPONSE_WRITE_TIMEOUT).await;
        let error = write.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(error.to_string(), "MCP response write timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn idle_connection_frame_read_times_out() {
        let gateway = McpGateway::new(Vec::<Tool>::new(), 1, Duration::from_secs(1)).unwrap();
        let (server_stream, _client_stream) = tokio::io::duplex(64);
        let server = tokio::spawn(async move { gateway.serve_connection(server_stream).await });
        tokio::task::yield_now().await;
        tokio::time::advance(FRAME_READ_TIMEOUT).await;
        let error = server.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
        assert_eq!(error.to_string(), "MCP frame read timed out");
    }

    #[tokio::test(start_paused = true)]
    async fn saturated_connection_ignores_no_id_calls_and_still_serves_ping() {
        let started = Arc::new(AtomicUsize::new(0));
        let counter = started.clone();
        let gateway = McpGateway::new(
            [tool("wait", move |_| {
                counter.fetch_add(1, Ordering::Relaxed);
                std::future::pending()
            })],
            MAX_CONNECTION_REQUESTS,
            Duration::from_secs(120),
        )
        .unwrap();
        let (stream, client) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(async move { gateway.serve_connection(stream).await });
        let mut client = BufReader::new(client);
        let params = json!({"name":"wait","arguments":{"text":"x"}});
        let mut input = format!(
            "{}\n{}\n",
            request(
                json!("init"),
                "initialize",
                json!({"protocolVersion":PROTOCOL_VERSION,
                "capabilities":{}, "clientInfo":{"name":"capacity","version":"1"}})
            ),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        );
        for id in 0..MAX_CONNECTION_REQUESTS {
            input.push_str(&format!(
                "{}\n",
                request(json!(id), "tools/call", params.clone())
            ));
        }
        input.push_str(&format!(
            "{}\n{}\n{}\n",
            json!({"jsonrpc":"2.0","method":"tools/call","params":params}),
            request(json!("over"), "tools/call", params),
            request(json!("ping"), "ping", json!({}))
        ));
        client.get_mut().write_all(input.as_bytes()).await.unwrap();
        for id in ["init", "over", "ping"] {
            let mut frame = String::new();
            client.read_line(&mut frame).await.unwrap();
            let response: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(response["id"], id, "unexpected response: {response}");
            if id == "over" {
                assert_eq!(response["error"]["code"], -32000);
            } else {
                assert!(response["result"].is_object());
            }
        }
        assert_eq!(started.load(Ordering::Relaxed), MAX_CONNECTION_REQUESTS);
        drop(client);
        server.await.unwrap().unwrap();
        assert_eq!(Arc::strong_count(&started), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_tool_is_not_idle_but_partial_frames_still_expire() {
        for partial in [false, true] {
            let gateway = McpGateway::new(
                [tool("slow", |_| std::future::pending())],
                1,
                FRAME_READ_TIMEOUT * 2,
            )
            .unwrap();
            let (stream, client) = tokio::io::duplex(4096);
            let server = tokio::spawn(async move { gateway.serve_connection(stream).await });
            let mut client = BufReader::new(client);
            let mut input = format!(
                "{}\n{}\n{}\n",
                request(
                    json!(1),
                    "initialize",
                    json!({"protocolVersion":PROTOCOL_VERSION,"capabilities":{},"clientInfo":{"name":"timeout","version":"1"}})
                ),
                json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
                request(
                    json!(2),
                    "tools/call",
                    json!({"name":"slow","arguments":{"text":"wait"}})
                )
            );
            if partial {
                input.push('{');
            }
            client.get_mut().write_all(input.as_bytes()).await.unwrap();
            let mut frame = String::new();
            client.read_line(&mut frame).await.unwrap();
            assert_eq!(serde_json::from_str::<Value>(&frame).unwrap()["id"], 1);
            let start = tokio::time::Instant::now();
            if !partial {
                frame.clear();
                client.read_line(&mut frame).await.unwrap();
                let response: Value = serde_json::from_str(&frame).unwrap();
                assert_eq!(response["id"], 2);
                assert_eq!(
                    response["result"]["structuredContent"]["error"]["code"],
                    "REQUEST_TIMEOUT"
                );
            }
            let error = server.await.unwrap().unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
            let expected = FRAME_READ_TIMEOUT * if partial { 1 } else { 3 };
            assert!((expected..expected + Duration::from_secs(1)).contains(&start.elapsed()));
        }
    }

    #[tokio::test]
    async fn initialization_requires_parameters_and_is_a_one_way_handshake() {
        let gateway = McpGateway::new(Vec::<Tool>::new(), 1, Duration::from_secs(1)).unwrap();
        assert!(
            gateway
                .handle(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await
                .is_none()
        );
        let call = gateway
            .handle(request(json!(1), "tools/list", json!({})))
            .await
            .unwrap();
        assert_eq!(call["error"]["code"], -32002);
        let incomplete = gateway
            .handle(request(
                json!(2),
                "initialize",
                json!({
                    "protocolVersion":PROTOCOL_VERSION,
                    "capabilities":{}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(incomplete["error"]["code"], -32602);
        let initialized = gateway
            .handle(request(
                json!(3),
                "initialize",
                json!({
                    "protocolVersion":PROTOCOL_VERSION,
                    "capabilities":{},
                    "clientInfo":{"name":"client","version":"1"}
                }),
            ))
            .await
            .unwrap();
        assert!(initialized.get("result").is_some());
        assert_eq!(
            gateway
                .handle(request(json!(4), "tools/list", json!({})))
                .await
                .unwrap()["error"]["code"],
            -32002
        );
        assert!(
            gateway
                .handle(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await
                .is_none()
        );
        assert_eq!(
            gateway
                .handle(request(json!(5), "tools/list", json!({})))
                .await
                .unwrap()["result"]["tools"],
            json!([])
        );
        assert_eq!(
            gateway
                .handle(request(
                    json!(6),
                    "initialize",
                    json!({
                        "protocolVersion":PROTOCOL_VERSION,
                        "capabilities":{},
                        "clientInfo":{"name":"client","version":"1"}
                    }),
                ))
                .await
                .unwrap()["error"]["code"],
            -32600
        );
    }

    #[tokio::test]
    async fn initialize_list_and_call_share_one_validated_tool_contract() {
        let gateway = McpGateway::new(
            [tool(
                "echo",
                |input| async move { Ok(input["text"].clone()) },
            )],
            4,
            Duration::from_secs(1),
        )
        .unwrap();
        initialize(&gateway).await;
        let listed = gateway
            .handle(request(json!(2), "tools/list", json!({})))
            .await
            .unwrap();
        assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 1);
        assert_eq!(listed["result"]["tools"][0]["name"], "echo");
        let called = gateway
            .handle(request(
                json!(3),
                "tools/call",
                json!({"name":"echo","arguments":{"text":"hello"}}),
            ))
            .await
            .unwrap();
        assert_eq!(called["result"]["structuredContent"], "hello");
        assert_eq!(called["result"]["isError"], false);
    }

    #[tokio::test]
    async fn invalid_arguments_unknown_tool_and_tool_errors_are_structured() {
        let executions = Arc::new(AtomicUsize::new(0));
        let seen = executions.clone();
        let gateway = McpGateway::new(
            [tool("echo", move |input| {
                let seen = seen.clone();
                async move {
                    seen.fetch_add(1, Ordering::SeqCst);
                    if input["text"] == "fail" {
                        Err(ToolError::new("DENIED", "not allowed"))
                    } else {
                        Ok(input)
                    }
                }
            })],
            2,
            Duration::from_secs(1),
        )
        .unwrap();
        initialize(&gateway).await;
        for (params, message) in [
            (
                json!({"name":"echo","arguments":{"text":4}}),
                "Tool argument has an invalid type",
            ),
            (
                json!({"name":"nope","arguments":{"text":"x"}}),
                "Unknown tool",
            ),
            (
                json!({"name":"echo","arguments":{"text":"x","extra":true}}),
                "Tool arguments contain an unknown field",
            ),
        ] {
            let response = gateway
                .handle(request(json!(2), "tools/call", params))
                .await
                .unwrap();
            assert_eq!(response["error"]["message"], message);
        }
        assert_eq!(
            executions.load(Ordering::SeqCst),
            0,
            "invalid calls never execute"
        );
        let failed = gateway
            .handle(request(
                json!(8),
                "tools/call",
                json!({"name":"echo","arguments":{"text":"fail"}}),
            ))
            .await
            .unwrap();
        assert_eq!(failed["result"]["isError"], true);
        assert_eq!(
            failed["result"]["structuredContent"]["error"]["code"],
            "DENIED"
        );
    }

    #[tokio::test]
    async fn cancellation_and_deadline_release_the_inflight_slot() {
        let started = Arc::new(Notify::new());
        let notify = started.clone();
        let gateway = McpGateway::new(
            [tool("slow", move |_| {
                let notify = notify.clone();
                async move {
                    notify.notify_one();
                    sleep(Duration::from_secs(2)).await;
                    Ok(json!("done"))
                }
            })],
            1,
            Duration::from_millis(60),
        )
        .unwrap();
        initialize(&gateway).await;
        let call_gateway = gateway.clone();
        let call = tokio::spawn(async move {
            call_gateway
                .handle(request(
                    json!("cancel-me"),
                    "tools/call",
                    json!({"name":"slow","arguments":{"text":"x"}}),
                ))
                .await
                .unwrap()
        });
        started.notified().await;
        assert!(gateway
            .handle(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"cancel-me"}}))
            .await
            .is_none());
        let cancelled = call.await.unwrap();
        assert_eq!(cancelled["result"]["isError"], true);
        assert_eq!(
            cancelled["result"]["structuredContent"]["error"]["code"],
            "REQUEST_CANCELLED"
        );
        let timeout = gateway
            .handle(request(
                json!("timeout"),
                "tools/call",
                json!({"name":"slow","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(
            timeout["result"]["structuredContent"]["error"]["code"],
            "REQUEST_TIMEOUT"
        );
    }

    #[tokio::test]
    async fn aborted_call_releases_its_id_and_inflight_slot() {
        let started = Arc::new(Notify::new());
        let handler_started = started.clone();
        let gateway = McpGateway::new(
            [
                tool("slow", move |_| {
                    let started = handler_started.clone();
                    async move {
                        started.notify_one();
                        std::future::pending::<Result<Value, ToolError>>().await
                    }
                }),
                tool("echo", |arguments| async move { Ok(arguments) }),
            ],
            1,
            Duration::from_secs(5),
        )
        .unwrap();
        initialize(&gateway).await;
        let call_gateway = gateway.clone();
        let call = tokio::spawn(async move {
            call_gateway
                .handle(request(
                    json!(77),
                    "tools/call",
                    json!({"name":"slow","arguments":{"text":"x"}}),
                ))
                .await
                .unwrap()
        });
        started.notified().await;
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());

        let reused = gateway
            .handle(request(
                json!(77),
                "tools/call",
                json!({"name":"echo","arguments":{"text":"slot released"}}),
            ))
            .await
            .unwrap();
        assert_eq!(
            reused["result"]["structuredContent"]["text"],
            "slot released"
        );
    }

    #[tokio::test]
    async fn client_scopes_have_independent_capacity_and_cancellation_maps() {
        let started = Arc::new(Notify::new());
        let notify = started.clone();
        let make_gateway = |marker: &'static str| {
            let notify = notify.clone();
            McpGateway::new(
                [tool("scope", move |_| {
                    let notify = notify.clone();
                    async move {
                        notify.notify_one();
                        if marker == "a" {
                            std::future::pending::<()>().await;
                        }
                        Ok(json!(marker))
                    }
                })],
                1,
                Duration::from_secs(1),
            )
            .unwrap()
        };
        let a = make_gateway("a");
        let b = make_gateway("b");
        initialize(&a).await;
        initialize(&b).await;
        let a_call_gateway = a.clone();
        let a_call = tokio::spawn(async move {
            a_call_gateway
                .handle(request(
                    json!("same-id"),
                    "tools/call",
                    json!({"name":"scope","arguments":{"text":"x"}}),
                ))
                .await
                .unwrap()
        });
        started.notified().await;
        let b_call = b
            .handle(request(
                json!("same-id"),
                "tools/call",
                json!({"name":"scope","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(b_call["result"]["structuredContent"], "b");
        let invalid = a
            .handle(request(
                json!(7),
                "notifications/cancelled",
                json!({"requestId":"same-id"}),
            ))
            .await
            .unwrap();
        assert_eq!(invalid["error"]["code"], -32601);
        assert!(
            !*a.state
                .inflight
                .lock()
                .unwrap()
                .get("s:same-id")
                .unwrap()
                .borrow()
        );
        let a_cancel = a
            .handle(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"same-id"}}))
            .await;
        assert!(a_cancel.is_none());
        assert_eq!(
            a_call.await.unwrap()["result"]["structuredContent"]["error"]["code"],
            "REQUEST_CANCELLED"
        );
    }

    #[test]
    fn object_variants_are_bounded_and_enforce_exactly_one_match() {
        let variants = |branches: Value| {
            json!({
                "type":"object", "properties":{"choice":{"type":"object","oneOf":branches}}
            })
        };
        let branch = json!({"type":"object","properties":{}});
        for invalid in [
            json!([]),
            json!([{"type":"string"}]),
            json!(vec![branch.clone(); 9]),
            json!([variants(json!([branch]))]),
        ] {
            assert!(validate_tool_schema(&variants(invalid)).is_err());
        }
        let ambiguous = variants(json!([branch, branch]));
        validate_tool_schema(&ambiguous).unwrap();
        assert!(validate_arguments(&ambiguous, &json!({"choice":{}})).is_err());
        let single = variants(json!([branch]));
        validate_tool_schema(&single).unwrap();
        validate_arguments(&single, &json!({"choice":{}})).unwrap();
    }

    #[test]
    fn required_alternatives_are_bounded_and_only_reference_declared_properties() {
        let schema = |any| json!({"type":"object","properties":{"a":{"type":"string"},"b":{"type":"string"}},"anyOf":any});
        let branch = json!({"required":["a"]});
        for invalid in [
            json!([]),
            json!(vec![branch.clone(); 9]),
            json!([{}]),
            json!([{"required":["absent"]}]),
            json!([{"required":["a","b"]}]),
            json!([{"required":["a"],"not":{}}]),
        ] {
            assert!(validate_tool_schema(&schema(invalid)).is_err());
        }
        let valid = schema(json!([branch,{"required":["b"]}]));
        validate_tool_schema(&valid).unwrap();
        assert!(validate_arguments(&valid, &json!({})).is_err());
        assert!(validate_arguments(&valid, &json!({"a":null})).is_err());
        validate_arguments(&valid, &json!({"b":"x"})).unwrap();
        validate_arguments(&valid, &json!({"a":"x","b":"y"})).unwrap();
    }

    #[test]
    fn schema_dependencies_are_bounded_and_nonblank_is_not_an_arbitrary_regex() {
        let mut schema = json!({"type":"object", "properties":{
            "a":{"type":"boolean"},"b":{"type":["string","null"],"pattern":r"\S"}
        }});
        let rule = json!({"type":"object","properties":{"b":{}},"required":["b"]});
        schema["dependentSchemas"] = json!({"a":rule});
        validate_tool_schema(&schema).unwrap();
        assert!(validate_arguments(&schema, &json!({"a":false})).is_err());
        for blank in ["", " \t\n", "\u{3000}\u{feff}"] {
            assert!(validate_arguments(&schema, &json!({"b":blank})).is_err());
        }
        for valid in [
            json!({}),
            json!({"a":true,"b":null}),
            json!({"b":"\u{85}"}),
            json!({"b":" 中文 "}),
        ] {
            validate_arguments(&schema, &valid).unwrap();
        }
        for invalid in [
            json!({}),
            json!({"missing":rule}),
            json!({"a":{"type":"object","properties":{"missing":{}}}}),
            json!({"a":{"type":"object","properties":{"b":{}},"dependentSchemas":{"b":rule}}}),
        ] {
            schema["dependentSchemas"] = invalid;
            assert!(validate_tool_schema(&schema).is_err());
        }
        schema["dependentSchemas"] = json!({});
        for i in 0..9 {
            let key = format!("field{i}");
            schema["properties"][&key] = json!({});
            schema["dependentSchemas"][&key] = rule.clone();
            assert_eq!(validate_tool_schema(&schema).is_ok(), i < 8);
        }
    }

    #[test]
    fn registration_rejects_ambiguous_or_unsupported_schemas() {
        let invalid_schemas = [
            json!({"type":"object","properties":{"value":{"type":"string","pattern":".*"}}}),
            json!({"type":"object","properties":{"value":{"type":"number","pattern":r"\S"}}}),
            json!({"type":"object","properties":{"value":{"pattern":r"\S"}}}),
            json!({
                "type":"object",
                "properties":{"value":{"type":"mystery"}}
            }),
            json!({
                "type":"object",
                "properties":{"value":{"type":"number","minLength":1}}
            }),
            json!({
                "type":"object",
                "properties":{"value":{"type":"string"}},
                "required":["missing"]
            }),
            json!({
                "type":"object",
                "properties":{"value":{"type":"string"}},
                "required":"value"
            }),
            json!({
                "type":"object",
                "properties":{"value":{"type":"string","minLength":4,"maxLength":2}}
            }),
            json!({"type":"object","properties":{"value":{"type":"number","x-maxUtf8Bytes":1}}}),
            json!({"type":"object","properties":{"value":{"type":"string","x-maxUtf8Bytes":-1}}}),
            json!({"type":"object","properties":{"value":{"type":"string","minLength":2,"x-maxUtf8Bytes":1}}}),
        ];
        for schema in invalid_schemas {
            let result = McpGateway::new(
                [Tool::new("invalid", "test", schema, |_| async {
                    Ok(json!(null))
                })],
                1,
                Duration::from_secs(1),
            );
            assert!(result.is_err(), "invalid schema was accepted");
        }
        let duplicate = McpGateway::new(
            [
                tool("same", |_| async { Ok(json!(null)) }),
                tool("same", |_| async { Ok(json!(null)) }),
            ],
            1,
            Duration::from_secs(1),
        );
        assert!(matches!(duplicate, Err("Duplicate MCP tool name")));
    }

    #[tokio::test]
    async fn argument_and_result_limits_fail_before_or_after_handler_execution() {
        let executions = Arc::new(AtomicUsize::new(0));
        let seen = executions.clone();
        let gateway = McpGateway::new(
            [Tool::new(
                "bounded",
                "test",
                json!({
                    "type":"object",
                    "properties":{"blob":{"type":"string"}},
                    "required":["blob"]
                }),
                move |_| {
                    let seen = seen.clone();
                    async move {
                        seen.fetch_add(1, Ordering::SeqCst);
                        Ok(json!("ok"))
                    }
                },
            )],
            1,
            Duration::from_secs(1),
        )
        .unwrap();
        initialize(&gateway).await;
        let too_large = gateway
            .handle(request(
                json!(2),
                "tools/call",
                json!({"name":"bounded","arguments":{"blob":"x".repeat(MAX_ARGUMENT_BYTES)}}),
            ))
            .await
            .unwrap();
        assert_eq!(too_large["error"]["code"], -32602);
        assert_eq!(
            too_large["error"]["message"],
            "Tool arguments exceed the 1 MiB limit"
        );
        assert_eq!(executions.load(Ordering::SeqCst), 0);

        // The wire budget includes quotes/escaping, not just the string bytes.
        let base = serde_json::to_vec(&json!({"blob":"\n界"})).unwrap().len();
        let mut blob = format!("\n界{}", "x".repeat(MAX_ARGUMENT_BYTES - base));
        let at_limit = gateway
            .handle(request(
                json!(4),
                "tools/call",
                json!({
                    "name":"bounded", "arguments":{"blob":blob}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(at_limit["result"]["structuredContent"], "ok");
        blob.push('x');
        let one_over = gateway
            .handle(request(
                json!(5),
                "tools/call",
                json!({
                    "name":"bounded", "arguments":{"blob":blob}
                }),
            ))
            .await
            .unwrap();
        assert_eq!(one_over["error"]["code"], -32602);
        assert_eq!(executions.load(Ordering::SeqCst), 1);

        let too_large_result = McpGateway::new(
            [tool("large", |_| async {
                Ok(json!("x".repeat(MAX_RESULT_BYTES / 2)))
            })],
            1,
            Duration::from_secs(1),
        )
        .unwrap();
        initialize(&too_large_result).await;
        let response = too_large_result
            .handle(request(
                json!(3),
                "tools/call",
                json!({"name":"large","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(response["result"]["isError"], true);
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"],
            "RESULT_TOO_LARGE"
        );
    }

    #[tokio::test]
    async fn duplicate_ids_are_rejected_before_capacity_and_panics_are_structured() {
        let started = Arc::new(Notify::new());
        let notify = started.clone();
        let gateway = McpGateway::new(
            [tool("slow", move |_| {
                let notify = notify.clone();
                async move {
                    notify.notify_one();
                    sleep(Duration::from_secs(1)).await;
                    Ok(json!("done"))
                }
            })],
            1,
            Duration::from_secs(2),
        )
        .unwrap();
        initialize(&gateway).await;
        let first_gateway = gateway.clone();
        let first = tokio::spawn(async move {
            first_gateway
                .handle(request(
                    json!("duplicate"),
                    "tools/call",
                    json!({"name":"slow","arguments":{"text":"x"}}),
                ))
                .await
                .unwrap()
        });
        started.notified().await;
        let duplicate = gateway
            .handle(request(
                json!("duplicate"),
                "tools/call",
                json!({"name":"slow","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(duplicate["error"]["code"], -32600);
        let at_capacity = gateway
            .handle(request(
                json!("other"),
                "tools/call",
                json!({"name":"slow","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(at_capacity["error"]["code"], -32000);
        gateway
            .handle(json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"duplicate"}}))
            .await;
        assert_eq!(
            first.await.unwrap()["result"]["structuredContent"]["error"]["code"],
            "REQUEST_CANCELLED"
        );

        let panic_gateway = McpGateway::new(
            [tool("panic", |_| async { panic!("test panic") })],
            1,
            Duration::from_secs(1),
        )
        .unwrap();
        initialize(&panic_gateway).await;
        let response = panic_gateway
            .handle(request(
                json!(4),
                "tools/call",
                json!({"name":"panic","arguments":{"text":"x"}}),
            ))
            .await
            .unwrap();
        assert_eq!(
            response["result"]["structuredContent"]["error"]["code"],
            "TOOL_PANIC"
        );
    }

    #[test]
    fn construction_bounds_tool_catalog_and_server_info() {
        let too_many = (0..=MAX_TOOLS)
            .map(|index| tool(&format!("tool_{index}"), |_| async { Ok(json!(null)) }));
        assert_eq!(
            McpGateway::new(too_many, 1, Duration::from_secs(1))
                .err()
                .unwrap(),
            "MCP tool catalog exceeds 256 tools"
        );
        assert!(
            McpGateway::with_server_info(
                Vec::<Tool>::new(),
                1,
                Duration::from_secs(1),
                "x".repeat(MAX_SERVER_INFO_BYTES + 1),
                "1"
            )
            .is_err()
        );
    }

    #[test]
    fn integer_schema_accepts_integral_json_numbers_but_not_fractions() {
        let integer = json!("integer");
        assert!(matches_type(&integer, &json!(3)));
        assert!(matches_type(&integer, &json!(3.0)));
        assert!(!matches_type(&integer, &json!(3.25)));
    }

    #[test]
    fn error_messages_are_bounded_by_utf8_bytes_and_codes_are_sanitized() {
        let result = tool_error_result(ToolError::new(
            "not-safe",
            "界".repeat(MAX_DESCRIPTION_BYTES),
        ));
        let message = result["structuredContent"]["error"]["message"]
            .as_str()
            .unwrap();
        assert!(message.len() <= MAX_DESCRIPTION_BYTES);
        assert!(message.len() > MAX_DESCRIPTION_BYTES - 4);
        assert_eq!(result["structuredContent"]["error"]["code"], "TOOL_ERROR");
        assert_eq!(result["isError"], true);
    }

    #[tokio::test]
    async fn newline_stream_over_loopback_tcp_runs_mcp_handshake_list_and_call() {
        use tokio::{
            io::AsyncBufReadExt,
            net::{TcpListener, TcpStream},
        };

        let slow_started = Arc::new(Notify::new());
        let started_in_handler = slow_started.clone();
        let gateway = McpGateway::new(
            [
                tool("echo", |arguments| async move { Ok(arguments) }),
                tool("slow", move |_| {
                    let started = started_in_handler.clone();
                    async move {
                        started.notify_one();
                        std::future::pending::<Result<Value, ToolError>>().await
                    }
                }),
            ],
            2,
            Duration::from_secs(1),
        )
        .unwrap();
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            gateway.serve_connection(stream).await.unwrap();
        });
        let client = TcpStream::connect(address).await.unwrap();
        let (read, mut write) = tokio::io::split(client);
        let mut reader = BufReader::new(read);
        let mut response = String::new();

        write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"tcp-test\",\"version\":\"1\"}}}\n",
            )
            .await
            .unwrap();
        reader.read_line(&mut response).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&response).unwrap()["result"]["protocolVersion"],
            PROTOCOL_VERSION
        );
        response.clear();

        write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"tools/call\",\"params\":{\"name\":\"echo\",\"arguments\":{\"text\":\"from tcp\"}}}\n",
            )
            .await
            .unwrap();
        reader.read_line(&mut response).await.unwrap();
        assert_eq!(serde_json::from_str::<Value>(&response).unwrap()["id"], 2);
        response.clear();
        reader.read_line(&mut response).await.unwrap();
        let result: Value = serde_json::from_str(&response).unwrap();
        assert_eq!(result["id"], 3);
        assert_eq!(result["result"]["structuredContent"]["text"], "from tcp");
        response.clear();

        write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":4,\"method\":\"tools/call\",\"params\":{\"name\":\"slow\",\"arguments\":{\"text\":\"wait\"}}}\n",
            )
            .await
            .unwrap();
        slow_started.notified().await;
        write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":4}}\n",
            )
            .await
            .unwrap();
        reader.read_line(&mut response).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&response).unwrap()["result"]["structuredContent"]["error"]
                ["code"],
            "REQUEST_CANCELLED"
        );

        write.shutdown().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn each_loopback_connection_gets_independent_protocol_state() {
        use tokio::{
            io::AsyncBufReadExt,
            net::{TcpListener, TcpStream},
            task::JoinSet,
        };

        let gateway = McpGateway::new(Vec::<Tool>::new(), 2, Duration::from_secs(1)).unwrap();
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let gateway = gateway.clone();
                connections.spawn(async move { gateway.serve_connection(stream).await.unwrap() });
            }
            while connections.join_next().await.is_some() {}
        });

        let first = TcpStream::connect(address).await.unwrap();
        let second = TcpStream::connect(address).await.unwrap();
        let (first_read, mut first_write) = tokio::io::split(first);
        let (second_read, mut second_write) = tokio::io::split(second);
        let mut first_reader = BufReader::new(first_read);
        let mut second_reader = BufReader::new(second_read);
        let initialize = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"scope-test\",\"version\":\"1\"}}}\n";
        first_write.write_all(initialize).await.unwrap();
        second_write.write_all(initialize).await.unwrap();
        let mut first_response = String::new();
        let mut second_response = String::new();
        first_reader.read_line(&mut first_response).await.unwrap();
        second_reader.read_line(&mut second_response).await.unwrap();
        assert!(serde_json::from_str::<Value>(&first_response).unwrap()["result"].is_object());
        assert!(serde_json::from_str::<Value>(&second_response).unwrap()["result"].is_object());

        first_write.shutdown().await.unwrap();
        second_write.shutdown().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn wire_cancellation_is_scoped_to_its_connection_for_matching_request_ids() {
        use tokio::{
            io::AsyncBufReadExt,
            net::{TcpListener, TcpStream},
            sync::Semaphore,
            task::JoinSet,
        };

        let started = Arc::new(Semaphore::new(0));
        let handler_started = started.clone();
        let finish = Arc::new(Notify::new());
        let handler_finish = finish.clone();
        let gateway = McpGateway::new(
            [tool("wait", move |arguments| {
                let started = handler_started.clone();
                let finish = handler_finish.clone();
                async move {
                    started.add_permits(1);
                    if arguments["text"] == "hold" {
                        std::future::pending::<Result<Value, ToolError>>().await
                    } else {
                        finish.notified().await;
                        Ok(json!("finished"))
                    }
                }
            })],
            1,
            Duration::from_secs(5),
        )
        .unwrap();
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let gateway = gateway.clone();
                connections.spawn(async move { gateway.serve_connection(stream).await.unwrap() });
            }
            while connections.join_next().await.is_some() {}
        });

        let first = TcpStream::connect(address).await.unwrap();
        let second = TcpStream::connect(address).await.unwrap();
        let (first_read, mut first_write) = tokio::io::split(first);
        let (second_read, mut second_write) = tokio::io::split(second);
        let mut first_reader = BufReader::new(first_read);
        let mut second_reader = BufReader::new(second_read);
        let init = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{},\"clientInfo\":{\"name\":\"scope-test\",\"version\":\"1\"}}}\n{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n";
        first_write.write_all(init).await.unwrap();
        second_write.write_all(init).await.unwrap();
        let mut line = String::new();
        first_reader.read_line(&mut line).await.unwrap();
        line.clear();
        second_reader.read_line(&mut line).await.unwrap();

        first_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"wait\",\"arguments\":{\"text\":\"hold\"}}}\n",
            )
            .await
            .unwrap();
        second_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":9,\"method\":\"tools/call\",\"params\":{\"name\":\"wait\",\"arguments\":{\"text\":\"finish\"}}}\n",
            )
            .await
            .unwrap();
        let _first_started = started.acquire().await.unwrap();
        let _second_started = started.acquire().await.unwrap();

        first_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"method\":\"notifications/cancelled\",\"params\":{\"requestId\":9}}\n",
            )
            .await
            .unwrap();
        let mut first_result = String::new();
        let mut second_result = String::new();
        first_reader.read_line(&mut first_result).await.unwrap();
        finish.notify_one();
        second_reader.read_line(&mut second_result).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&first_result).unwrap()["result"]["structuredContent"]["error"]
                ["code"],
            "REQUEST_CANCELLED"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&second_result).unwrap()["result"]["structuredContent"],
            "finished"
        );

        first_write.shutdown().await.unwrap();
        second_write.shutdown().await.unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn malformed_envelopes_notifications_and_unknown_methods_follow_json_rpc() {
        let gateway = McpGateway::new(Vec::<Tool>::new(), 1, Duration::from_secs(1)).unwrap();
        assert_eq!(
            gateway.handle(json!([])).await.unwrap()["error"]["code"],
            -32600
        );
        assert_eq!(
            gateway
                .handle(request(json!(1), "unknown", json!({})))
                .await
                .unwrap()["error"]["code"],
            -32601
        );
        assert_eq!(
            gateway
                .handle(json!({"jsonrpc":"1.0","id":{"bad":1},"method":"unknown"}))
                .await
                .unwrap()["id"],
            Value::Null,
            "invalid request IDs must not be reflected in JSON-RPC errors"
        );
        assert_eq!(
            gateway
                .handle(request(
                    json!(2),
                    "initialize",
                    json!({"protocolVersion":PROTOCOL_VERSION}),
                ))
                .await
                .unwrap()["error"]["code"],
            -32602,
            "initialize must reject a missing capabilities object"
        );
        let initialized = gateway
            .handle(request(
                json!(3),
                "initialize",
                json!({
                    "protocolVersion":PROTOCOL_VERSION,
                    "capabilities":{},
                    "clientInfo":{"name":"test","version":"1"}
                }),
            ))
            .await
            .unwrap();
        assert!(initialized.get("result").is_some());
        assert!(
            gateway
                .handle(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
                .await
                .is_none()
        );
        assert_eq!(
            gateway
                .handle(request(json!(2), "tools/list", json!({})))
                .await
                .unwrap()["result"]["tools"],
            json!([])
        );
    }

    #[tokio::test]
    async fn daemon_tool_catalog_is_listed_and_unavailable_schedule_is_structured() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
            .await
            .unwrap();
        let gateway = McpGateway::for_dispatcher(dispatcher.clone()).unwrap();
        initialize(&gateway).await;
        let listed = gateway
            .handle(request(json!(2), "tools/list", json!({})))
            .await
            .unwrap();
        let names: Vec<_> = listed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|tool| tool["name"].as_str())
            .collect();
        for name in [
            "list_agents",
            "create_agent",
            "send_agent_prompt",
            "get_agent_status",
            "get_agent_activity",
            "cancel_agent",
            "list_pending_permissions",
            "list_terminals",
            "create_terminal",
            "capture_terminal",
            "send_terminal_keys",
            "kill_terminal",
            "respond_to_permission",
            "list_schedules",
            "create_schedule",
        ] {
            assert!(names.contains(&name), "missing MCP tool {name}");
        }
        let result = gateway
            .handle(request(
                json!(3),
                "tools/call",
                json!({"name":"list_schedules","arguments":{}}),
            ))
            .await
            .unwrap();
        assert_eq!(result["result"]["isError"], true);
        assert_eq!(
            result["result"]["structuredContent"]["error"]["code"],
            "SCHEDULE_UNAVAILABLE"
        );
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn daemon_agent_tools_map_dispatcher_results_and_reject_invalid_arguments() {
        let home = tempfile::tempdir().unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
            .await
            .unwrap();
        let gateway = McpGateway::for_dispatcher(dispatcher.clone()).unwrap();
        initialize(&gateway).await;

        let listed = gateway
            .handle(request(
                json!(2),
                "tools/call",
                json!({"name":"list_agents","arguments":{"limit":10}}),
            ))
            .await
            .unwrap();
        assert_eq!(listed["result"]["isError"], false);
        assert!(listed["result"]["structuredContent"]["agents"].is_array());
        assert!(listed["result"]["structuredContent"]["totalCount"].is_number());
        assert!(listed["result"]["structuredContent"]["hasMore"].is_boolean());

        let invalid_limit = gateway
            .handle(request(
                json!(3),
                "tools/call",
                json!({"name":"list_agents","arguments":{"limit":101}}),
            ))
            .await
            .unwrap();
        assert_eq!(invalid_limit["error"]["code"], -32602);

        let missing_agent = gateway
            .handle(request(
                json!(4),
                "tools/call",
                json!({"name":"get_agent_status","arguments":{"agentId":"absent-agent"}}),
            ))
            .await
            .unwrap();
        assert_eq!(missing_agent["result"]["isError"], true);
        assert_eq!(
            missing_agent["result"]["structuredContent"]["error"]["code"],
            "AGENT_NOT_FOUND"
        );

        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn authenticated_tcp_listener_enforces_configured_tool_allowlist() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let home = tempfile::tempdir().unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
            .await
            .unwrap();
        let credential = crate::auth::LocalCredential::from_token(&"B".repeat(43)).unwrap();
        let invalid = McpTcpServer::bind_with_tool_allowlist(
            (std::net::Ipv4Addr::LOCALHOST, 0).into(),
            dispatcher.clone(),
            credential.clone(),
            ["unknown_tool"],
        )
        .await
        .err()
        .expect("unknown scope entry must fail closed");
        assert_eq!(invalid.kind(), std::io::ErrorKind::InvalidInput);

        let server = McpTcpServer::bind_with_tool_allowlist(
            (std::net::Ipv4Addr::LOCALHOST, 0).into(),
            dispatcher.clone(),
            credential,
            ["list_agents"],
        )
        .await
        .unwrap();
        let client = tokio::net::TcpStream::connect(server.local_addr())
            .await
            .unwrap();
        let mut reader = tokio::io::BufReader::new(client);
        async fn send(reader: &mut tokio::io::BufReader<tokio::net::TcpStream>, message: Value) {
            let mut frame = serde_json::to_vec(&message).unwrap();
            frame.push(b'\n');
            reader.get_mut().write_all(&frame).await.unwrap();
        }
        send(&mut reader, json!({"jsonrpc":"2.0","id":"auth","method":"paseo/authenticate","params":{"token":"BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB"}})).await;
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap()["result"]["authorized"],
            true
        );
        for message in [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":PROTOCOL_VERSION,"capabilities":{},"clientInfo":{"name":"scoped","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        ] {
            send(&mut reader, message).await;
        }
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap()["result"]["protocolVersion"],
            PROTOCOL_VERSION
        );
        send(
            &mut reader,
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        )
        .await;
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let listed = serde_json::from_str::<Value>(&line).unwrap();
        assert_eq!(listed["result"]["tools"].as_array().unwrap().len(), 1);
        assert_eq!(listed["result"]["tools"][0]["name"], "list_agents");
        send(
            &mut reader,
            json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"create_agent","arguments":{"provider":"pi","cwd":"/tmp"}}}),
        )
        .await;
        line.clear();
        reader.read_line(&mut line).await.unwrap();
        let denied = serde_json::from_str::<Value>(&line).unwrap();
        assert_eq!(denied["error"]["code"], -32602);
        drop(reader);
        server.shutdown().await.unwrap();
        dispatcher.shutdown().await;
    }

    #[tokio::test]
    async fn authenticated_tcp_listener_serves_mcp_over_an_ephemeral_loopback_port() {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let home = tempfile::tempdir().unwrap();
        let dispatcher = crate::dispatch::SessionDispatcher::open(home.path())
            .await
            .unwrap();
        let credential = crate::auth::LocalCredential::from_token(&"A".repeat(43)).unwrap();
        let server = McpTcpServer::bind(
            (std::net::Ipv4Addr::UNSPECIFIED, 0).into(),
            dispatcher.clone(),
            credential.clone(),
        )
        .await
        .err()
        .expect("non-loopback listener must be rejected");
        assert_eq!(server.kind(), std::io::ErrorKind::InvalidInput);
        let server = McpTcpServer::bind(
            (std::net::Ipv4Addr::LOCALHOST, 0).into(),
            dispatcher.clone(),
            credential,
        )
        .await
        .unwrap();
        let mut client = tokio::net::TcpStream::connect(server.local_addr())
            .await
            .unwrap();
        let mut auth_frame = serde_json::to_vec(&json!({
            "jsonrpc":"2.0","id":"auth","method":"paseo/authenticate",
            "params":{"token":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}
        }))
        .unwrap();
        auth_frame.push(b'\n');
        client.write_all(&auth_frame).await.unwrap();
        let mut client = tokio::io::BufReader::new(client);
        let mut line = String::new();
        client.read_line(&mut line).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap()["result"]["authorized"],
            true
        );
        for message in [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":PROTOCOL_VERSION,"capabilities":{},"clientInfo":{"name":"test","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}),
        ] {
            let mut frame = serde_json::to_vec(&message).unwrap();
            frame.push(b'\n');
            client.get_mut().write_all(&frame).await.unwrap();
        }
        line.clear();
        client.read_line(&mut line).await.unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&line).unwrap()["result"]["protocolVersion"],
            PROTOCOL_VERSION
        );
        line.clear();
        client.read_line(&mut line).await.unwrap();
        let listed = serde_json::from_str::<Value>(&line).unwrap();
        assert!(listed["result"]["tools"].as_array().unwrap().len() >= 13);
        drop(client);
        server.shutdown().await.unwrap();
        dispatcher.shutdown().await;
    }
}

#[cfg(test)]
#[path = "gateway_boundary_tests.rs"]
mod gateway_boundary_tests;

#[cfg(test)]
#[path = "admission_frame_tests.rs"]
mod admission_frame_tests;
