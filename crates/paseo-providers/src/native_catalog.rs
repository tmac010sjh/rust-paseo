//! No-prompt discovery using the existing bounded process-group actor.
//! PRD: docs/prd/rp-3i-provider-catalog-compat.md (native discovery subset).
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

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
        codex_home: codex_home(&spec),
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
    codex_home: Option<PathBuf>,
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
fn parse_toml_string_field(content: &str, key: &str) -> Option<String> {
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            break;
        }
        let Some((lhs, rhs)) = line.split_once('=') else {
            continue;
        };
        if lhs.trim() != key {
            continue;
        }
        let rhs = rhs.trim();
        if let Ok(val) = serde_json::from_str::<String>(rhs) {
            let trimmed = val.trim();
            if !trimmed.is_empty() && trimmed.len() <= 512 && !trimmed.chars().any(char::is_control)
            {
                return Some(trimmed.to_owned());
            }
        }
    }
    None
}

pub(crate) fn codex_home(spec: &SessionSpec) -> Option<PathBuf> {
    spec.env.get("CODEX_HOME").map(PathBuf::from).or_else(|| {
        spec.env
            .get("HOME")
            .map(|h| PathBuf::from(h).join(".codex"))
    })
}

pub(crate) fn read_codex_profiles(codex_home: &Path) -> impl Iterator<Item = String> {
    let mut paths: Vec<PathBuf> = std::fs::read_dir(codex_home)
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".config.toml") && n != "config.toml")
        })
        .collect();
    paths.sort_by_key(|p| {
        let name = p
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_owned();
        let is_extra = name.contains("--");
        (is_extra, name)
    });
    paths.into_iter().take(256).filter_map(read_codex_profile)
}

fn read_codex_profile(path: PathBuf) -> Option<String> {
    const MAX_BYTES: u64 = 32 * 1024;
    let eligible = |meta: std::fs::Metadata| meta.is_file() && meta.len() <= MAX_BYTES;
    if !eligible(std::fs::symlink_metadata(&path).ok()?) {
        return None;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    if !eligible(file.metadata().ok()?) {
        return None;
    }
    let mut content = String::new();
    file.take(MAX_BYTES + 1).read_to_string(&mut content).ok()?;
    (content.len() as u64 <= MAX_BYTES).then_some(content)
}

fn discover_codex_profile_models(codex_home: &Path) -> BTreeMap<String, Vec<String>> {
    let mut by_provider: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for content in read_codex_profiles(codex_home) {
        let Some(provider) = parse_toml_string_field(&content, "model_provider") else {
            continue;
        };
        let Some(model) = parse_toml_string_field(&content, "model") else {
            continue;
        };
        let list = by_provider.entry(provider).or_default();
        if !list.contains(&model) {
            list.push(model);
        }
    }
    by_provider
}

fn codex_thinking_options(default_effort: &str) -> Value {
    let levels = [
        ("low", "Low"),
        ("medium", "Medium"),
        ("high", "High"),
        ("xhigh", "XHigh"),
        ("max", "Max"),
    ];
    let effective_default = if levels.iter().any(|(id, _)| *id == default_effort) {
        default_effort
    } else {
        "high"
    };
    Value::Array(
        levels
            .iter()
            .map(|(id, label)| {
                let mut item = json!({"id": id, "label": label});
                if *id == effective_default {
                    item["isDefault"] = json!(true);
                }
                item
            })
            .collect(),
    )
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
        let default_provider = self.saved["model_provider"]
            .as_str()
            .or_else(|| fallback["model_provider"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let default_model = self.saved["model"]
            .as_str()
            .or_else(|| fallback["model"].as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let default_effort = self.saved["model_reasoning_effort"]
            .as_str()
            .or_else(|| fallback["model_reasoning_effort"].as_str())
            .map(str::trim)
            .unwrap_or("high");

        let custom_providers: Vec<String> = fallback
            .get("model_providers")
            .and_then(Value::as_object)
            .map(|obj| {
                let mut keys: Vec<String> = obj
                    .keys()
                    .filter(|k| {
                        !k.trim().is_empty() && k.len() <= 200 && !k.chars().any(char::is_control)
                    })
                    .cloned()
                    .collect();
                keys.sort();
                keys
            })
            .unwrap_or_default();

        if !custom_providers.is_empty() {
            let profile_models = self
                .codex_home
                .as_deref()
                .map(discover_codex_profile_models)
                .unwrap_or_default();
            let builtin_ids: Vec<String> = self
                .models
                .iter()
                .filter_map(|row| public_string(row, "id", 1024).ok().map(str::to_owned))
                .collect();
            let thinking_options = codex_thinking_options(default_effort);
            let default_thinking_id = thinking_options
                .as_array()
                .and_then(|arr| arr.iter().find(|v| v["isDefault"] == true))
                .and_then(|v| v["id"].as_str())
                .unwrap_or("high");

            let mut models = Vec::new();
            let mut any_default = false;
            for pid in &custom_providers {
                let mut prov_models: Vec<String> =
                    profile_models.get(pid).cloned().unwrap_or_default();
                if default_provider == Some(pid.as_str())
                    && let Some(dm) = default_model
                    && !prov_models.iter().any(|m| m == dm)
                {
                    prov_models.insert(0, dm.to_owned());
                }
                if prov_models.is_empty() {
                    prov_models.extend(builtin_ids.iter().cloned());
                }
                for mid in prov_models {
                    let full_id = format!("{pid}/{mid}");
                    let label = format!("{pid} · {mid}");
                    let is_default = default_provider == Some(pid.as_str())
                        && default_model == Some(mid.as_str());
                    if is_default {
                        any_default = true;
                    }
                    let mut wire = json!({
                        "provider": "codex",
                        "id": full_id,
                        "label": label,
                        "thinkingOptions": thinking_options,
                        "defaultThinkingOptionId": default_thinking_id,
                    });
                    if is_default {
                        wire["isDefault"] = json!(true);
                    }
                    models.push(wire_model(wire)?);
                }
            }
            if !any_default && let Some(first) = models.first_mut() {
                first.is_default = paseo_protocol::Optional::Present(true);
            }
            if !models.is_empty() {
                return self.finish(models);
            }
        }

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

#[cfg(test)]
mod codex_multi_provider_catalog_tests {
    use super::*;

    #[test]
    fn expands_custom_model_providers_with_codex_profiles() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("alpha.config.toml"),
            "model_provider = \"alpha\"\nmodel = \"model-one\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("alpha--model-two.config.toml"),
            "model_provider = \"alpha\"\nmodel = \"model-two\"\n",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("beta.config.toml"),
            "model_provider = \"beta\"\nmodel = \"model-b\"\n",
        )
        .unwrap();

        let (tx, mut rx) = oneshot::channel();
        let mut codec = CatalogCodec {
            provider: ProviderKind::Codex,
            codex_home: Some(dir.path().to_path_buf()),
            result: Some(tx),
            pending: 4,
            phase: Phase::Config,
            models: vec![json!({"id": "builtin-x"})],
            cursors: BTreeSet::new(),
            bytes: 0,
            frames: 0,
            limit: 1024 * 1024,
            saved: Value::Null,
        };
        let _ = codec
            .finish_codex(json!({
                "model_provider": "beta",
                "model": "model-b",
                "model_providers": {
                    "alpha": {"name": "alpha"},
                    "beta": {"name": "beta"},
                    "gamma": {"name": "gamma"}
                }
            }))
            .unwrap();
        let models = rx.try_recv().unwrap();
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "alpha/model-one",
                "alpha/model-two",
                "beta/model-b",
                "gamma/builtin-x"
            ]
        );
        assert_eq!(
            models[2].is_default,
            paseo_protocol::Optional::Present(true)
        );
        assert!(
            matches!(models[0].thinking_options, paseo_protocol::Optional::Present(ref opts) if opts.len() == 5)
        );
    }
}

#[cfg(test)]
#[path = "native_catalog_tests.rs"]
mod boundary_tests;
