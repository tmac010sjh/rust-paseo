//! Persisted connected-hosts directory and host-target grammar.
//! Mirrors `@getpaseo/server` `ConnectedHosts` and `@getpaseo/protocol` `parseHostTarget`.
use std::{
    collections::BTreeMap,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::dispatch::{DispatchError, Result};

const MAX_HOSTS: usize = 128;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SavedHost {
    #[serde(rename = "registrationId")]
    registration_id: String,
    #[serde(rename = "serverId")]
    server_id: Option<String>,
    connection: String,
    label: Option<String>,
    source: HostSource,
    metadata: BTreeMap<String, String>,
    enabled: bool,
    status: String,
    #[serde(rename = "targetDescription")]
    target_description: String,
    #[serde(rename = "lastOnlineAt")]
    last_online_at: Option<String>,
    #[serde(rename = "nextRetryAt")]
    next_retry_at: Option<String>,
    error: Option<HostErrorSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostSource {
    id: String,
    key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HostErrorSummary {
    code: String,
    message: String,
}

impl SavedHost {
    fn summary(&self) -> Value {
        json!({
            "registrationId": self.registration_id,
            "serverId": self.server_id,
            "label": self.label,
            "source": {
                "id": self.source.id,
                "key": self.source.key,
            },
            "metadata": self.metadata,
            "enabled": self.enabled,
            "status": self.status,
            "targetDescription": self.target_description,
            "lastOnlineAt": self.last_online_at,
            "nextRetryAt": self.next_retry_at,
            "error": self.error,
        })
    }
}

pub(crate) struct HostStore {
    home: PathBuf,
    server_id: String,
    self_label: String,
    rows: Mutex<Vec<SavedHost>>,
}

impl HostStore {
    pub(crate) async fn open(home: PathBuf, server_id: String) -> Result<Self> {
        let path = home.join("hosts.json");
        let rows = match tokio::fs::read_to_string(&path).await {
            Ok(raw) => {
                let mut rows: Vec<SavedHost> = serde_json::from_str(&raw)
                    .map_err(|_| DispatchError::internal("Cannot read saved connected hosts"))?;
                for row in &mut rows {
                    row.status = if row.enabled {
                        "connecting".into()
                    } else {
                        "disabled".into()
                    };
                    row.next_retry_at = None;
                }
                rows
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(_) => {
                return Err(DispatchError::internal("Cannot read saved connected hosts"));
            }
        };
        Ok(Self {
            home,
            server_id,
            self_label: host_label(),
            rows: Mutex::new(rows),
        })
    }

    pub(crate) async fn list(&self) -> Value {
        let rows = self.rows.lock().await;
        let hosts: Vec<Value> = rows.iter().map(SavedHost::summary).collect();
        json!({
            "self": {
                "serverId": self.server_id,
                "label": self.self_label,
            },
            "hosts": hosts,
        })
    }

    pub(crate) async fn add(&self, input: &Value) -> Result<Value> {
        let connection = input
            .get("connection")
            .and_then(Value::as_str)
            .ok_or_else(invalid_connection)?;
        let target_description = parse_host_target_description(connection)?;
        let label = input
            .get("label")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let metadata = parse_metadata(input.get("metadata"))?;
        let source_key = input
            .get("sourceKey")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| Uuid::new_v4().to_string());
        let source = HostSource {
            id: "local".into(),
            key: source_key,
        };

        let mut rows = self.rows.lock().await;
        if let Some(existing) = rows
            .iter()
            .find(|row| row.source.id == source.id && row.source.key == source.key)
        {
            if existing.connection == connection
                && existing.label == label
                && existing.metadata == metadata
            {
                return Ok(existing.summary());
            }
            return Err(DispatchError::coded(
                "source_conflict",
                "This source key already exists. Update its registration explicitly.",
            ));
        }
        if rows.len() >= MAX_HOSTS {
            return Err(DispatchError::coded(
                "resource_limit",
                "Remove a host before adding another (limit 128)",
            ));
        }
        let row = SavedHost {
            registration_id: format!("hst_{}", Uuid::new_v4()),
            server_id: None,
            connection: connection.to_owned(),
            label,
            source,
            metadata,
            enabled: true,
            status: "connecting".into(),
            target_description,
            last_online_at: None,
            next_retry_at: None,
            error: None,
        };
        let mut next_rows = rows.clone();
        next_rows.push(row.clone());
        persist_rows(&self.home, &next_rows).await?;
        *rows = next_rows;
        Ok(row.summary())
    }

    pub(crate) async fn update(&self, registration_id: &str, patch: &Value) -> Result<Value> {
        let mut rows = self.rows.lock().await;
        let idx = rows
            .iter()
            .position(|row| row.registration_id == registration_id)
            .ok_or_else(|| DispatchError::coded("host_unknown", "Unknown host registration"))?;

        let replace_identity = patch
            .get("replaceIdentity")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let new_connection = patch.get("connection").and_then(Value::as_str);
        if replace_identity && new_connection.is_none() {
            return Err(DispatchError::coded(
                "invalid_connection",
                "Identity replacement requires a replacement connection",
            ));
        }

        let mut updated = rows[idx].clone();
        if let Some(label_val) = patch.get("label") {
            updated.label = if label_val.is_null() {
                None
            } else {
                Some(
                    label_val
                        .as_str()
                        .ok_or_else(|| DispatchError::invalid("Invalid host label"))?
                        .to_owned(),
                )
            };
        }
        if let Some(meta_val) = patch.get("metadata") {
            updated.metadata = parse_metadata(Some(meta_val))?;
        }
        if let Some(enabled_val) = patch.get("enabled") {
            updated.enabled = enabled_val
                .as_bool()
                .ok_or_else(|| DispatchError::invalid("Invalid host enabled flag"))?;
        }
        if let Some(conn) = new_connection {
            updated.target_description = parse_host_target_description(conn)?;
            updated.connection = conn.to_owned();
        }
        if replace_identity {
            updated.server_id = None;
        }
        let restart =
            new_connection.is_some() || patch.get("enabled").is_some() || replace_identity;
        if restart {
            updated.status = if updated.enabled {
                "connecting".into()
            } else {
                "disabled".into()
            };
            updated.error = None;
            updated.next_retry_at = None;
        }

        let mut next_rows = rows.clone();
        next_rows[idx] = updated.clone();
        persist_rows(&self.home, &next_rows).await?;
        *rows = next_rows;
        Ok(updated.summary())
    }

    pub(crate) async fn remove(&self, registration_id: &str) -> Result<()> {
        let mut rows = self.rows.lock().await;
        let idx = rows
            .iter()
            .position(|row| row.registration_id == registration_id)
            .ok_or_else(|| DispatchError::coded("host_unknown", "Unknown host registration"))?;
        let mut next_rows = rows.clone();
        next_rows.remove(idx);
        persist_rows(&self.home, &next_rows).await?;
        *rows = next_rows;
        Ok(())
    }
}

fn parse_metadata(value: Option<&Value>) -> Result<BTreeMap<String, String>> {
    let Some(value) = value else {
        return Ok(BTreeMap::new());
    };
    serde_json::from_value(value.clone())
        .map_err(|_| DispatchError::invalid("Invalid host metadata"))
}

async fn persist_rows(home: &Path, rows: &[SavedHost]) -> Result<()> {
    tokio::fs::create_dir_all(home)
        .await
        .map_err(|_| DispatchError::internal("Cannot persist connected hosts"))?;
    let bytes = serde_json::to_vec(rows)
        .map_err(|_| DispatchError::internal("Cannot serialize connected hosts"))?;
    let temp = home.join(format!(".hosts-{}.tmp", Uuid::new_v4()));
    let dest = home.join("hosts.json");
    if tokio::fs::write(&temp, &bytes).await.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(DispatchError::internal("Cannot persist connected hosts"));
    }
    let _ = tokio::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600)).await;
    if tokio::fs::rename(&temp, &dest).await.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
        return Err(DispatchError::internal("Cannot persist connected hosts"));
    }
    Ok(())
}

fn host_label() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into the buffer.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    if rc == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(name) = std::str::from_utf8(&buf[..end])
            && !name.is_empty()
        {
            return name.to_owned();
        }
    }
    "localhost".into()
}

fn invalid_connection() -> DispatchError {
    DispatchError::coded(
        "invalid_connection",
        "Invalid host connection. Use host:port, ws(s)://, tcp://, unix://, pipe://, ssh:// or a pairing URL.",
    )
}

/// Parses a Paseo host connection string into its sanitized `targetDescription`.
/// Never echoes credentials or query tokens in errors or descriptions.
pub(crate) fn parse_host_target_description(raw: &str) -> Result<String> {
    let input = raw.trim();
    if input.is_empty() {
        return Err(invalid_connection());
    }
    if let Some(rest) = input.strip_prefix("unix://") {
        if rest.is_empty() || rest == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("unix://{rest}"));
    }
    if let Some(rest) = input.strip_prefix("pipe://") {
        if rest.is_empty() || rest == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("pipe://{rest}"));
    }
    if input.starts_with('/') || input.starts_with('~') {
        if input == "~" {
            return Err(invalid_connection());
        }
        return Ok(format!("unix://{input}"));
    }
    if let Some(rest) = input.strip_prefix(r"\\.\pipe\") {
        if rest.is_empty() {
            return Err(invalid_connection());
        }
        return Ok(format!("pipe://{input}"));
    }
    if let Some(rest) = input.strip_prefix("tcp://") {
        let authority = rest.split('?').next().unwrap_or(rest);
        if authority.contains('#') {
            return Err(invalid_connection());
        }
        let authority = authority.strip_suffix('/').unwrap_or(authority);
        if authority.contains('/') {
            return Err(invalid_connection());
        }
        let host_port = authority.rsplit('@').next().unwrap_or(authority);
        let normalized = validate_host_port(host_port)?;
        return Ok(format!("tcp://{normalized}"));
    }
    if input.starts_with("ws://") || input.starts_with("wss://") {
        let scheme_len = if input.starts_with("wss://") { 6 } else { 5 };
        let scheme = &input[..scheme_len - 3];
        let rest = &input[scheme_len..];
        if rest.contains('#') {
            return Err(invalid_connection());
        }
        let authority = rest.split(['/', '?']).next().unwrap_or("");
        if authority.is_empty() || authority.contains('@') {
            return Err(invalid_connection());
        }
        let (host, port) = split_authority(authority)?;
        if host.is_empty() {
            return Err(invalid_connection());
        }
        let default_port = if scheme == "wss" { 443 } else { 80 };
        let origin = match port {
            Some(p) if p != default_port => format!("{scheme}://{host}:{p}"),
            _ => format!("{scheme}://{host}"),
        };
        return Ok(origin);
    }
    if let Some(rest) = input.strip_prefix("ssh://") {
        if rest.contains('#') {
            return Err(invalid_connection());
        }
        let (before_query, query) = rest.split_once('?').unwrap_or((rest, ""));
        let authority = before_query.split('/').next().unwrap_or("");
        let host_port = authority.rsplit('@').next().unwrap_or(authority);
        let (host, ssh_port) = split_authority(host_port)?;
        if host.is_empty() {
            return Err(invalid_connection());
        }
        let mut daemon_port: u16 = 6767;
        for pair in query.split('&').filter(|s| !s.is_empty()) {
            if let Some((k, v)) = pair.split_once('=')
                && k == "daemonPort"
            {
                daemon_port = v
                    .parse::<u16>()
                    .ok()
                    .filter(|&p| p > 0)
                    .ok_or_else(invalid_connection)?;
            }
        }
        return Ok(match ssh_port {
            Some(p) => format!("ssh://{host}:{p} (daemon port {daemon_port})"),
            None => format!("ssh://{host} (daemon port {daemon_port})"),
        });
    }
    if let Some(rest) = input.strip_prefix("relay://") {
        let before_query = rest.split(['?', '#']).next().unwrap_or("");
        let (endpoint, server_id) = before_query
            .split_once('/')
            .ok_or_else(invalid_connection)?;
        let endpoint = validate_host_port(endpoint)?;
        if server_id.is_empty() || server_id.contains('/') {
            return Err(invalid_connection());
        }
        return Ok(format!("relay://{endpoint}/{server_id}"));
    }
    if input.chars().all(|c| c.is_ascii_digit()) {
        let port = input
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok(format!("tcp://127.0.0.1:{port}"));
    }
    let normalized = validate_host_port(input)?;
    Ok(format!("tcp://{normalized}"))
}

fn validate_host_port(input: &str) -> Result<String> {
    let (host, port) = split_authority(input)?;
    let port = port.ok_or_else(invalid_connection)?;
    if host.is_empty() {
        return Err(invalid_connection());
    }
    Ok(format!("{host}:{port}"))
}

fn split_authority(authority: &str) -> Result<(String, Option<u16>)> {
    if authority.is_empty() || authority.contains(char::is_whitespace) {
        return Err(invalid_connection());
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (ipv6, after) = rest.split_once(']').ok_or_else(invalid_connection)?;
        if ipv6.is_empty()
            || !ipv6
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
        {
            return Err(invalid_connection());
        }
        let host = format!("[{ipv6}]");
        if after.is_empty() {
            return Ok((host, None));
        }
        let port_str = after.strip_prefix(':').ok_or_else(invalid_connection)?;
        let port = port_str
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok((host, Some(port)));
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if host.is_empty() || host.contains(':') || !valid_hostname(host) {
            return Err(invalid_connection());
        }
        let port = port_str
            .parse::<u16>()
            .ok()
            .filter(|&p| p > 0)
            .ok_or_else(invalid_connection)?;
        return Ok((host.to_ascii_lowercase(), Some(port)));
    }
    if !valid_hostname(authority) {
        return Err(invalid_connection());
    }
    Ok((authority.to_ascii_lowercase(), None))
}

fn valid_hostname(host: &str) -> bool {
    let bytes = host.as_bytes();
    !bytes.is_empty()
        && (bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
}

#[cfg(test)]
#[path = "host_boundary_tests.rs"]
mod host_boundary_tests;
