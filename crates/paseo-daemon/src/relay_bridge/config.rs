use std::sync::Arc;

use serde::Deserialize;
use tokio_tungstenite::Connector;
use url::Url;

use super::{BridgeError, Result};

const DEFAULT_ENDPOINT: &str = "relay.paseo.sh:443";

#[cfg(test)]
mod tests;

// Keep the provider, protocol versions and verifier identical for every dial.
// Only unit tests can replace the root store with an in-memory fixture CA.
fn tls_client_config(roots: rustls::RootCertStore) -> Result<Arc<rustls::ClientConfig>> {
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|_| BridgeError::Config("TLS provider has no supported protocol versions"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(Arc::new(client))
}

/// Persisted config fields only. CLI/env precedence belongs to the daemon core.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RelayConfig {
    pub enabled: Option<bool>,
    pub endpoint: Option<String>,
    pub public_endpoint: Option<String>,
    pub use_tls: Option<bool>,
    pub public_use_tls: Option<bool>,
    pub require_protected_security: Option<bool>,
}

#[derive(Clone, Debug)]
pub struct ResolvedRelayConfig {
    pub enabled: bool,
    pub endpoint: String,
    pub public_endpoint: String,
    pub use_tls: bool,
    pub public_use_tls: bool,
    pub require_protected_security: bool,
    base_url: Url,
    tls: Option<Arc<rustls::ClientConfig>>,
}

impl RelayConfig {
    /// Extracts only this subproject's fields, never reads a home or identity.
    /// Parse errors intentionally omit the supplied config document.
    pub fn from_config_json(bytes: &[u8]) -> Result<Self> {
        #[derive(Default, Deserialize)]
        struct Daemon {
            #[serde(default)]
            relay: RelayConfig,
        }
        #[derive(Deserialize)]
        struct Config {
            #[serde(default)]
            daemon: Daemon,
        }
        serde_json::from_slice::<Config>(bytes)
            .map(|c| c.daemon.relay)
            .map_err(|_| BridgeError::Config("invalid daemon.relay document"))
    }

    pub fn resolve(self) -> Result<ResolvedRelayConfig> {
        let endpoint = self.endpoint.unwrap_or_else(|| DEFAULT_ENDPOINT.into());
        let public_endpoint = self.public_endpoint.unwrap_or_else(|| endpoint.clone());
        let use_tls = self.use_tls.unwrap_or(endpoint == DEFAULT_ENDPOINT);
        let base_url = endpoint_url(&endpoint, use_tls)?;
        let public_use_tls = self.public_use_tls.unwrap_or(use_tls);
        endpoint_url(&public_endpoint, public_use_tls)?;
        let tls = if use_tls {
            let roots = rustls::RootCertStore {
                roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
            };
            Some(tls_client_config(roots)?)
        } else {
            None
        };
        Ok(ResolvedRelayConfig {
            enabled: self.enabled.unwrap_or(false),
            endpoint,
            public_endpoint,
            use_tls,
            public_use_tls,
            require_protected_security: self.require_protected_security.unwrap_or(false),
            base_url,
            tls,
        })
    }
}

impl ResolvedRelayConfig {
    #[cfg(test)]
    pub(crate) fn with_test_tls_roots(mut self, roots: rustls::RootCertStore) -> Result<Self> {
        self.tls = Some(tls_client_config(roots)?);
        Ok(self)
    }

    // Immutable roots/provider configuration is shared across this bridge's
    // control and data dials, without installing a process-global provider.
    pub(super) fn connector(&self) -> Option<Connector> {
        self.tls.clone().map(Connector::Rustls)
    }

    /// v2 daemon control/data URL, matching URLSearchParams form encoding.
    pub fn websocket_url(&self, server_id: &str, connection_id: Option<&str>) -> Result<Url> {
        if server_id.trim().is_empty() || server_id.len() > 1024 {
            return Err(BridgeError::Config("invalid server identity"));
        }
        if connection_id.is_some_and(|id| id.trim().is_empty() || id.len() > 1024) {
            return Err(BridgeError::Config("invalid relay connection identity"));
        }
        let mut url = self.base_url.clone();
        {
            let mut params = url.query_pairs_mut();
            params.append_pair("serverId", server_id);
            params.append_pair("role", "server");
            params.append_pair("v", "2");
            if let Some(id) = connection_id {
                params.append_pair("connectionId", id);
            }
        }
        Ok(url)
    }
}

fn endpoint_url(endpoint: &str, tls: bool) -> Result<Url> {
    // Check the authority before URL parsing so paths, credentials and URL
    // normalization cannot quietly change the dial target. Require a port,
    // including for IPv6, as the Node host:port contract does.
    let endpoint = endpoint.trim();
    let (host, port) = endpoint
        .rsplit_once(':')
        .ok_or(BridgeError::Config("expected host:port"))?;
    let host = host.trim();
    if host.is_empty()
        || host
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '/' | '\\' | '@' | '?' | '#' | '%'))
        || (host.contains(':') && !(host.starts_with('[') && host.ends_with(']')))
        || port.is_empty()
        || port.len() > 5
        || !port.bytes().all(|b| b.is_ascii_digit())
        || port.parse::<u16>().ok().is_none_or(|p| p == 0)
    {
        return Err(BridgeError::Config("invalid relay host:port"));
    }
    let scheme = if tls { "wss" } else { "ws" };
    let url = Url::parse(&format!("{scheme}://{host}:{port}/ws"))
        .map_err(|_| BridgeError::Config("invalid relay host:port"))?;
    if url.host().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err(BridgeError::Config("invalid relay authority"));
    }
    Ok(url)
}
