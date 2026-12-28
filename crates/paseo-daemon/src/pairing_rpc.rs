use crate::{
    dispatch::{DispatchError, Result, SessionDispatcher},
    pairing::{
        DEFAULT_APP_BASE_URL, PairingConfig, PairingError, offer_payload, pairing_offer,
        parse_config,
    },
    relay_bridge::ResolvedRelayConfig,
};
use serde_json::{Value, json};
/// Pairing material is captured from the relay configuration actually bound by
/// SessionServer. Reloading a disk file cannot make a different bridge appear.
pub(crate) struct PairingRuntime {
    pub(crate) config: PairingConfig,
    pub(crate) server_id: String,
    pub(crate) daemon_public_key_b64: String,
}

impl PairingConfig {
    pub(crate) fn from_relay(relay: &ResolvedRelayConfig, startup_document: &Value) -> Self {
        let app_base_url = startup_document
            .get("app")
            .and_then(|app| app.get("baseUrl"))
            .and_then(Value::as_str)
            .unwrap_or(DEFAULT_APP_BASE_URL);
        Self {
            relay_enabled: relay.enabled,
            relay_endpoint: relay.endpoint.clone(),
            relay_public_endpoint: relay.public_endpoint.clone(),
            relay_use_tls: relay.use_tls,
            relay_public_use_tls: relay.public_use_tls,
            require_protected_security: relay.require_protected_security,
            app_base_url: app_base_url.to_owned(),
        }
    }
}

impl SessionDispatcher {
    pub(super) async fn daemon_pairing_offer(&self, request: &Value) -> Result<Value> {
        let request_id = super::text(request, "requestId")?.to_owned();
        let payload = match self.pairing_runtime.get().and_then(Option::as_ref) {
            Some(runtime) => pairing_offer(
                &request_id,
                &runtime.server_id,
                &runtime.daemon_public_key_b64,
                &runtime.config,
            )
            .map_err(|_| {
                DispatchError::coded(
                    "PAIRING_OFFER_UNAVAILABLE",
                    "Pairing offer is unavailable for this daemon configuration",
                )
            })?,
            None => offer_payload(&request_id, false, None, None),
        };
        Ok(super::reply("daemon.get_pairing_offer.response", payload))
    }

    pub(super) async fn daemon_config_reload(&self, request: &Value) -> Result<Value> {
        let request_id = super::text(request, "requestId")?;
        let home = self.storage().home.clone();
        let current = tokio::task::spawn_blocking(move || load_pairing_config(&home))
            .await
            .map_err(|_| DispatchError::internal("Config reload task failed"))?
            .map_err(|_| DispatchError::invalid("Invalid daemon configuration"))?;
        let startup = parse_config(&self.startup_config)
            .map_err(|_| DispatchError::invalid("Invalid daemon configuration"))?;
        // The pairing URL is sourced from the bridge snapshot established at
        // bind time. Any persisted endpoint/security/app changes need restart.
        let mut restart_required_paths = Vec::new();
        if current.relay_enabled != startup.relay_enabled
            || current.relay_endpoint != startup.relay_endpoint
            || current.relay_public_endpoint != startup.relay_public_endpoint
            || current.relay_use_tls != startup.relay_use_tls
            || current.relay_public_use_tls != startup.relay_public_use_tls
            || current.require_protected_security != startup.require_protected_security
        {
            restart_required_paths.push("daemon.relay".to_owned());
        }
        if current.app_base_url != startup.app_base_url {
            restart_required_paths.push("app.baseUrl".to_owned());
        }
        let current_document = self
            .storage()
            .home
            .read_config()
            .await
            .map_err(|_| DispatchError::invalid("Invalid daemon configuration"))?
            .unwrap_or_else(|| json!({}));
        if current_document["daemon"]["listen"] != self.startup_config["daemon"]["listen"] {
            restart_required_paths.push("daemon.listen".to_owned());
        }
        Ok(super::reply(
            "daemon.config.reload.response",
            json!({
                "requestId": request_id,
                "appliedPaths": Vec::<String>::new(),
                "restartRequiredPaths": restart_required_paths,
                "overrideControlledPaths": Vec::<String>::new(),
            }),
        ))
    }
}

fn load_pairing_config(
    home: &paseo_storage::HomeStorage,
) -> std::result::Result<PairingConfig, PairingError> {
    let path = home.path().join("config.json");
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // A missing config file is the empty document, not a null config:
            // `parse_config` rejects every non-object document.
            return parse_config(&json!({}));
        }
        Err(_) => return Err(PairingError),
    };
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&bytes);
    let document: Value = serde_json::from_slice(bytes).map_err(|_| PairingError)?;
    parse_config(&document)
}

#[cfg(test)]
#[path = "pairing_boundary_tests.rs"]
mod pairing_boundary_tests;
