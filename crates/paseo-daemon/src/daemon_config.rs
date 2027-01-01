//! SDK-visible preferences. The dispatcher serializes mutations per daemon home.
use super::{DispatchError, Result, SessionDispatcher, reply};
use crate::session_context::SessionContext;
use paseo_protocol::MutableDaemonConfig;
use paseo_storage::StorageError;
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{Arc, Weak},
};

pub(super) struct DaemonConfig {
    current: MutableDaemonConfig,
    observers: Vec<Weak<SessionContext>>,
}

pub(super) fn read_flag(document: &Value, home: &Path) -> Result<bool> {
    if document
        .get("daemon")
        .is_some_and(|value| !value.is_object())
    {
        return Err(DispatchError::invalid("Invalid daemon configuration"));
    }
    let Some(value) = document["daemon"].get("autoArchiveAfterMerge") else {
        return Ok(false);
    };
    let received = match value {
        Value::Bool(enabled) => return Ok(*enabled),
        Value::String(_) => "string",
        Value::Number(_) => "number",
        Value::Null => "null",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    Err(DispatchError::coded(
        "handler_error",
        format!(
            "[Config] Invalid config in {}:\n  - daemon.autoArchiveAfterMerge: Invalid input: expected boolean, received {received}",
            home.join("config.json").display()
        ),
    ))
}

impl DaemonConfig {
    pub(super) fn new(document: &Value, home: &Path) -> Result<Self> {
        let enabled = read_flag(document, home)?;
        let pairing = crate::pairing::parse_config(document)
            .map_err(|_| DispatchError::invalid("Invalid daemon configuration"))?;
        // A disabled relay has no live bridge. Use the SDK's protected default
        // unless the home explicitly selected a policy.
        let protected = if pairing.relay_enabled {
            pairing.require_protected_security
        } else {
            document["daemon"]["relay"]["requireProtectedSecurity"]
                .as_bool()
                .unwrap_or(true)
        };
        // The v0.21 SDK compares the whole public snapshot, including optional
        // preferences. Keep defaults for fields this profile doesn't manage.
        // Never forward the persisted document or its extra fields.
        let current = serde_json::from_value(json!({
            "relay":{"enabled":pairing.relay_enabled,"requireProtectedSecurity":protected},
            "mcp":{"enabled":false,"injectIntoAgents":false},
            "tools":{"enabled":false,"groups":{
                "orchestration":true,"schedules":true,"changeRequests":true,"browser":false
            }},
            "hostnames":[], "cors":{"allowedOrigins":[]}, "trustedProxies":["loopback"],
            "git":{"maxProcessesPerSecond":64,"maxProcessConcurrency":8},
            "app":{"baseUrl":pairing.app_base_url}, "usage":{"enabled":true},
            "autoArchiveAfterMerge":enabled,
            "idleRuntimeCleanup":true, "resumeOnStartup":false, "resumePrompt":"Resume working.",
            "skills":{}, "pluginsEnabled":false, "plugins":{},
            "features":{
                "dictation":{"enabled":true,"stt":{"provider":"local"}},
                "voiceMode":{"enabled":false,"stt":{"provider":"local"},"tts":{"provider":"local"}}
            },
            "envOverrides":{},
        }))
        .map_err(|_| DispatchError::internal("Invalid daemon configuration response"))?;
        Ok(Self {
            current,
            observers: Vec::new(),
        })
    }

    pub(super) fn read(&self, id: &str) -> Value {
        reply(
            "get_daemon_config_response",
            json!({"requestId":id,"config":self.current}),
        )
    }

    pub(super) fn observe(&mut self, context: &Arc<SessionContext>) {
        let observer = Arc::downgrade(context);
        self.observers
            .retain(|old| old.strong_count() != 0 && !old.ptr_eq(&observer));
        self.observers.push(observer);
    }

    pub(super) fn apply(&mut self, enabled: bool) -> bool {
        if enabled == self.current.auto_archive_after_merge {
            return false;
        }
        self.current.auto_archive_after_merge = enabled;
        let status = reply(
            "status",
            json!({"status":"daemon_config_changed","config":self.current}),
        );
        // Enqueue before replying. Each connection checks its live owners under
        // the same lock that enqueues subscription and release acknowledgements.
        self.observers.retain(|observer| {
            let Some(context) = observer.upgrade() else {
                return false;
            };
            // A live session can be between observe() and the subscription ACK.
            // Only a stopping connection is permanently ineligible for updates.
            if *context.stopping.borrow() {
                return false;
            }
            if context
                .checkout_events
                .emit_daemon_config(&context.outbound, &status)
                .is_err()
            {
                context.stopping.send_replace(true);
                return false;
            }
            true
        });
        true
    }
}

impl SessionDispatcher {
    pub(super) async fn set_daemon_config(&self, id: &str, patch: &Value) -> Result<Value> {
        let patch = patch
            .as_object()
            .ok_or_else(|| DispatchError::invalid("Invalid config patch"))?;
        if patch.keys().any(|key| key != "autoArchiveAfterMerge") {
            return Err(DispatchError::unsupported(
                "Unsupported daemon configuration field",
            ));
        }
        let mut config = self.daemon_config.lock().await;
        if let Some(enabled) = patch.get("autoArchiveAfterMerge").and_then(Value::as_bool)
            && enabled != config.current.auto_archive_after_merge
        {
            self.storage()
                .home
                .update_config(move |document| {
                    let daemon = document
                        .as_object_mut()
                        .ok_or(StorageError::Invalid("Invalid configuration"))?
                        .entry("daemon")
                        .or_insert_with(|| json!({}))
                        .as_object_mut()
                        .ok_or(StorageError::Invalid("Invalid daemon configuration"))?;
                    daemon.insert("autoArchiveAfterMerge".into(), json!(enabled));
                    Ok(())
                })
                .await?;
            config.apply(enabled);
        }
        Ok(reply(
            "set_daemon_config_response",
            json!({"requestId":id,"config":config.current}),
        ))
    }
}

#[cfg(test)]
#[path = "daemon_config_tests.rs"]
mod tests;
