//! No-prompt discovery using the existing bounded process-group actor.
//! PRD: docs/prd/rp-3i-provider-catalog-compat.md (native discovery subset).
use std::collections::BTreeSet;

use paseo_protocol::ListProviderModelsResponsePayloadModelsItem as Model;
use serde_json::{Value, json};
use tokio::sync::{oneshot, watch};

use crate::{
    Action, Codec, CodecError, CodecEvent, CodecResult, Command, ProviderError, ProviderKind,
    ProviderLimits, SessionSpec, spawn_session,
};

/// Only public, validated definitions leave the probe. Accounts, config and diagnostics
/// stay within the actor and are dropped before releasing its process budget.
pub async fn discover_native_catalog(
    mut spec: SessionSpec,
    limits: ProviderLimits,
    mut stopping: watch::Receiver<bool>,
) -> Result<Vec<Model>, ProviderError> {
    if !matches!(spec.provider, ProviderKind::Claude | ProviderKind::Codex)
        || !spec.args.is_empty()
        || limits.max_frame_bytes == 0
        || limits.request_timeout.is_zero()
        || spec.resume.is_some()
    {
        return Err(ProviderError::Config(
            "Invalid native catalog configuration".into(),
        ));
    }
    if *stopping.borrow() {
        return Err(ProviderError::TaskStopped);
    }
    spec.max_frame_bytes = limits.max_frame_bytes;
    spec.handshake_timeout = limits.request_timeout;
    spec.shutdown_timeout = limits.shutdown_grace;
    spec.queue_capacity = 8;
    let (tx, mut rx) = oneshot::channel();
    let codec = CatalogCodec {
        provider: spec.provider,
        result: Some(tx),
        pending: 1,
        phase: Phase::Initialize,
        models: vec![],
        cursors: BTreeSet::new(),
        bytes: 0,
        frames: 0,
        limit: limits.max_frame_bytes,
        saved: Value::Null,
    };
    let mut handle = spawn_session(spec, Box::new(codec))
        .await
        .map_err(|_| ProviderError::Protocol("Native catalog startup failed".into()))?;
    let result = tokio::time::timeout(limits.request_timeout, async {
        loop {
            tokio::select! {
                biased;
                _ = stopping.changed() => return Err(ProviderError::TaskStopped),
                result = &mut rx => return result.map_err(|_| ProviderError::TaskStopped),
                event = handle.events.recv() => match event {
                    Some(CodecEvent::Ready) => {},
                    _ => return Err(ProviderError::InvalidFrame),
                }
            }
        }
    })
    .await
    .unwrap_or(Err(ProviderError::Timeout));
    // Join cleanup even on timeout/cancel/error; Drop alone would release admission too early.
    let _ = handle.close().await;
    result
}

#[derive(Clone, Copy)]
enum Phase {
    Initialize,
    Models,
    SavedConfig,
    Config,
    Complete,
}
struct CatalogCodec {
    provider: ProviderKind,
    result: Option<oneshot::Sender<Vec<Model>>>,
    pending: u64,
    phase: Phase,
    models: Vec<Value>,
    cursors: BTreeSet<String>,
    bytes: usize,
    frames: usize,
    limit: usize,
    saved: Value,
}
fn invalid() -> CodecError {
    CodecError::Protocol("Invalid native catalog response".into())
}
fn wire_model(value: Value) -> CodecResult<Model> {
    serde_json::from_value(value).map_err(|_| invalid())
}
fn public_string<'a>(value: &'a Value, field: &str, limit: usize) -> CodecResult<&'a str> {
    value[field]
        .as_str()
        .filter(|s| !s.trim().is_empty() && s.len() <= limit && !s.chars().any(char::is_control))
        .ok_or_else(invalid)
}
impl CatalogCodec {
    fn request(&mut self, method: &str, params: Value, phase: Phase) -> Action {
        self.pending += 1;
        self.phase = phase;
        Action::WriteJson(json!({"id":self.pending,"method":method,"params":params}))
    }
    fn finish(&mut self, models: Vec<Model>) -> CodecResult<Vec<Action>> {
        self.phase = Phase::Complete;
        let tx = self.result.take().ok_or_else(invalid)?;
        tx.send(models).map_err(|_| CodecError::Closed)?;
        Ok(vec![Action::Emit(CodecEvent::Ready)])
    }
    fn claude(&mut self, frame: Value) -> CodecResult<Vec<Action>> {
        if frame["type"] != "control_response" {
            // Native system init is informational; the SDK waits for the correlated
            // control response. Anything asking for tools/user interaction is invalid.
            return if frame["type"] == "system" {
                Ok(vec![])
            } else {
                Err(invalid())
            };
        }
        let response = &frame["response"];
        if response["request_id"] != "catalog-init" || response["subtype"] != "success" {
            return Err(invalid());
        }
        let rows = response["response"]["models"]
            .as_array()
            .filter(|v| v.len() <= 4096)
            .ok_or_else(invalid)?;
        let mut ids = BTreeSet::new();
        let mut models = Vec::with_capacity(rows.len());
        for row in rows {
            // `value` is what SDK clients pass to --model. resolvedModel is informational.
            let id = public_string(row, "value", 1024)?;
            if !ids.insert(id) {
                return Err(invalid());
            }
            let label = public_string(row, "displayName", 4096)?;
            let mut model = json!({"provider":"claude","id":id,"label":label});
            if row.get("description").is_some() {
                let description = row["description"]
                    .as_str()
                    .filter(|s| s.len() <= 16384)
                    .ok_or_else(invalid)?;
                model["description"] = json!(description);
            }
            models.push(wire_model(model)?);
        }
        self.finish(models)
    }
    fn codex(&mut self, frame: Value) -> CodecResult<Vec<Action>> {
        if frame.get("method").is_some() && frame.get("id").is_none() {
            return Ok(vec![]); // bounded notifications, never prompts/approvals.
        }
        if frame["id"] != self.pending {
            return Err(invalid());
        }
        let rpc_error = frame.get("error").is_some();
        if rpc_error
            && !(frame["error"].is_object()
                && frame["error"]["code"].is_number()
                && matches!(self.phase, Phase::SavedConfig | Phase::Config))
        {
            return Err(invalid());
        }
        let result = &frame["result"];
        match self.phase {
            Phase::Initialize => {
                if !result.is_object() {
                    return Err(invalid());
                }
                Ok(vec![
                    Action::WriteJson(json!({"method":"initialized","params":{}})),
                    self.request("model/list", json!({}), Phase::Models),
                ])
            }
            Phase::Models => {
                let rows = result["data"].as_array().ok_or_else(invalid)?;
                if self.models.len().saturating_add(rows.len()) > 4096 {
                    return Err(invalid());
                }
                for row in rows {
                    public_string(row, "id", 1024)?;
                }
                let previous = self.models.len();
                for row in rows {
                    if !self.models.iter().any(|old| old["id"] == row["id"]) {
                        self.models.push(row.clone());
                    }
                }
                match result.get("nextCursor") {
                    None | Some(Value::Null) => {}
                    Some(Value::String(cursor)) if cursor.is_empty() => {}
                    Some(Value::String(cursor))
                        if cursor.len() <= 4096
                            && self.models.len() > previous
                            && self.cursors.len() < 32
                            && self.cursors.insert(cursor.clone()) =>
                    {
                        return Ok(vec![self.request(
                            "model/list",
                            json!({"cursor":cursor}),
                            Phase::Models,
                        )]);
                    }
                    _ => return Err(invalid()),
                }
                Ok(vec![self.request(
                    "getUserSavedConfig",
                    json!({}),
                    Phase::SavedConfig,
                )])
            }
            Phase::SavedConfig => {
                if !rpc_error && !result["config"].is_object() {
                    return Err(invalid());
                }
                self.saved = if rpc_error {
                    Value::Null
                } else {
                    result["config"].clone()
                };
                if self.saved["model"].is_string() && self.saved["modelReasoningEffort"].is_string()
                {
                    self.finish_codex(Value::Null)
                } else {
                    Ok(vec![self.request("config/read", json!({}), Phase::Config)])
                }
            }
            Phase::Config => {
                if !rpc_error && !result["config"].is_object() {
                    return Err(invalid());
                }
                self.finish_codex(if rpc_error {
                    Value::Null
                } else {
                    result["config"].clone()
                })
            }
            Phase::Complete => Err(invalid()),
        }
    }
    fn finish_codex(&mut self, fallback: Value) -> CodecResult<Vec<Action>> {
        let configured = self.saved["model"]
            .as_str()
            .or_else(|| fallback["model"].as_str());
        let configured = configured.filter(|id| self.models.iter().any(|row| row["id"] == *id));
        let mut models = Vec::with_capacity(self.models.len());
        for row in &self.models {
            let id = public_string(row, "id", 1024)?;
            let label = if row.get("displayName").is_some() {
                public_string(row, "displayName", 4096)?
            } else {
                id
            };
            let mut wire = json!({"provider":"codex","id":id,"label":label});
            if let Some(default) = configured {
                wire["isDefault"] = json!(default == id);
            } else if let Some(default) = row.get("isDefault") {
                wire["isDefault"] = json!(default.as_bool().ok_or_else(invalid)?);
            }
            if let Some(description) = row.get("description") {
                wire["description"] = json!(
                    description
                        .as_str()
                        .filter(|s| s.len() <= 16384)
                        .ok_or_else(invalid)?
                );
            }
            // Effort controls are deliberately omitted: the current native run codec
            // does not apply them. Do not turn discovered metadata into a false promise.
            models.push(wire_model(wire)?);
        }
        self.finish(models)
    }
}
impl Codec for CatalogCodec {
    fn configure(&self, spec: &mut SessionSpec) -> CodecResult<()> {
        match self.provider {
            ProviderKind::Codex => spec.args.push("app-server".into()),
            ProviderKind::Claude => spec.args.extend(
                [
                    "--print",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--input-format",
                    "stream-json",
                    "--no-session-persistence",
                    "--tools",
                    "",
                    "--strict-mcp-config",
                    "--mcp-config",
                    "{\"mcpServers\":{}}",
                    "--setting-sources",
                    "user",
                    "--settings",
                    "{\"disableAllHooks\":true}",
                ]
                .map(str::to_owned),
            ),
            _ => return Err(invalid()),
        }
        Ok(())
    }
    fn start(&mut self, _spec: &SessionSpec) -> CodecResult<Vec<Action>> {
        Ok(vec![Action::WriteJson(
            if self.provider == ProviderKind::Claude {
                json!({"type":"control_request","request_id":"catalog-init","request":{"subtype":"initialize","hooks":{},"sdkMcpServers":[]}})
            } else {
                json!({"id":1,"method":"initialize","params":{"clientInfo":{"name":"codex_app_server_daemon","title":"Codex App Server Daemon","version":"0.0.0"},"capabilities":{"experimentalApi":true,"mcpServerOpenaiFormElicitation":true}}})
            },
        )])
    }
    fn on_command(&mut self, command: Command) -> CodecResult<Vec<Action>> {
        if command == Command::Close {
            Ok(vec![Action::Close])
        } else {
            Err(invalid())
        }
    }
    fn on_line(&mut self, line: &[u8]) -> CodecResult<Vec<Action>> {
        self.bytes = self.bytes.saturating_add(line.len());
        self.frames += 1;
        if self.bytes > self.limit || self.frames > 256 {
            return Err(invalid());
        }
        self.on_frame(serde_json::from_slice(line).map_err(|_| invalid())?)
    }
    fn on_frame(&mut self, frame: Value) -> CodecResult<Vec<Action>> {
        if self.provider == ProviderKind::Claude {
            self.claude(frame)
        } else {
            self.codex(frame)
        }
    }
    fn on_exit(&mut self, _code: Option<i32>) -> CodecResult<Vec<Action>> {
        Ok(vec![])
    }
}
