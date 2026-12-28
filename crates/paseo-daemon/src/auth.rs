//! Shared local/relay hello validation and explicit session admission.
//! Never format raw hello/auth payloads in diagnostics.

use crate::auth_admission::{AdmissionCredential, AdmissionPolicy, AdmissionRejection};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::{fmt, io, path::Path};
use subtle::ConstantTimeEq;

#[derive(Clone)]
pub struct LocalCredential([u8; 43]);

impl fmt::Debug for LocalCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LocalCredential([REDACTED])")
    }
}

impl LocalCredential {
    pub fn from_token(token: &str) -> Result<Self, HelloError> {
        if token.len() != 43
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(HelloError);
        }
        let mut bytes = [0; 43];
        bytes.copy_from_slice(token.as_bytes());
        Ok(Self(bytes))
    }

    /// Explicit home only. Generation/rotation is delegated to paseo-storage.
    pub async fn load(home: &Path) -> std::io::Result<Self> {
        use tokio::io::AsyncReadExt;
        let file = tokio::fs::File::open(home.join("local-credential")).await?;
        let mut token = String::new();
        file.take(129).read_to_string(&mut token).await?;
        if token.len() > 128 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid local credential format",
            ));
        }
        Self::from_token(token.trim()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid local credential format",
            )
        })
    }

    pub fn matches(&self, candidate: &str) -> bool {
        // Length is public and fixed. Contents use timing-safe comparison.
        candidate.len() == self.0.len() && bool::from(self.0.ct_eq(candidate.as_bytes()))
    }
}

/// One policy instance is shared by local and secured relay ingress. Existing
/// bind APIs deliberately construct the strict variant, independent of config.
#[derive(Debug)]
pub enum SessionAdmission {
    LocalCredential(LocalCredential),
    NodeCompatible(AdmissionPolicy),
}

impl SessionAdmission {
    /// Read only the caller's explicit home. Configuration errors are fixed text
    /// so serde/bcrypt diagnostics can never expose a configured hash or token.
    pub async fn load(
        home: &paseo_storage::HomeStorage,
        credential: LocalCredential,
    ) -> io::Result<Self> {
        let document = home
            .read_config()
            .await
            .map_err(|_| io::Error::other("invalid session admission configuration"))?;
        let policy =
            Self::from_config_with_home(document.as_ref(), credential, Some(home.clone()))?;
        match policy
            .with_environment_password(std::env::var("PASEO_PASSWORD").ok())
            .await?
        {
            Some(environment) => Ok(environment),
            None => Ok(policy),
        }
    }

    pub fn from_config(document: Option<&Value>, credential: LocalCredential) -> io::Result<Self> {
        Self::from_config_with_home(document, credential, None)
    }

    fn from_config_with_home(
        document: Option<&Value>,
        credential: LocalCredential,
        home: Option<paseo_storage::HomeStorage>,
    ) -> io::Result<Self> {
        let invalid = || io::Error::other("invalid session admission configuration");
        let Some(auth) = document
            .and_then(|doc| doc.get("daemon"))
            .and_then(|d| d.get("auth"))
        else {
            return Ok(Self::LocalCredential(credential));
        };
        let auth = auth.as_object().ok_or_else(invalid)?;
        let mode = auth
            .get("mode")
            .map(|mode| mode.as_str().ok_or_else(invalid))
            .transpose()?
            .unwrap_or("localCredential");
        let hash = auth
            .get("password")
            .map(|hash| {
                hash.as_str()
                    .filter(|hash| node_bcrypt_format(hash))
                    .ok_or_else(invalid)
            })
            .transpose()?;
        match mode {
            "localCredential" => Ok(Self::LocalCredential(credential)),
            "nodeCompatible" => Ok(Self::NodeCompatible(AdmissionPolicy::with_password_store(
                crate::daemon_password::DaemonPasswordStore::new(
                    hash.map(str::to_owned),
                    false,
                    home,
                ),
                Some(credential),
            ))),
            _ => Err(invalid()),
        }
    }

    /// Pure startup helper: bounded by the one explicit daemon initialization.
    /// Environment password hashing never runs on an async worker or touches disk.
    pub async fn with_environment_password(
        &self,
        candidate: Option<String>,
    ) -> io::Result<Option<Self>> {
        let Self::NodeCompatible(policy) = self else {
            return Ok(None);
        };
        let candidate = candidate
            .map(|value| {
                value
                    .trim_matches(|c: char| c == '\u{feff}' || c.is_whitespace() && c != '\u{0085}')
                    .to_owned()
            })
            .filter(|value| !value.is_empty());
        let Some(candidate) = candidate else {
            return Ok(None);
        };
        let hash = tokio::task::spawn_blocking(move || bcrypt::hash(candidate, 12))
            .await
            .map_err(|_| io::Error::other("Daemon environment password initialization failed"))?
            .map_err(|_| io::Error::other("Daemon environment password initialization failed"))?;
        Ok(Some(Self::NodeCompatible(
            AdmissionPolicy::with_password_store(
                policy.password_store().environment_store(hash),
                policy.local_credential().cloned(),
            ),
        )))
    }

    pub(crate) fn password_store(&self) -> Option<&crate::daemon_password::DaemonPasswordStore> {
        match self {
            Self::NodeCompatible(policy) => Some(policy.password_store()),
            Self::LocalCredential(_) => None,
        }
    }

    pub(crate) fn has_password(&self) -> bool {
        matches!(self, Self::NodeCompatible(policy) if policy.has_password())
    }

    pub(crate) fn accepts(&self) -> &'static [&'static str] {
        match self {
            Self::LocalCredential(_) => &[],
            Self::NodeCompatible(policy) if policy.has_password() => &["password"],
            Self::NodeCompatible(_) => &[],
        }
    }
}

// Match Node's persisted configuration regex, not the resolver's falsy-hash
// shortcut. A malformed configured password must never mean "no password".
fn node_bcrypt_format(hash: &str) -> bool {
    let bytes = hash.as_bytes();
    bytes.len() == 60
        && &bytes[..2] == b"$2"
        && matches!(bytes[2], b'a' | b'b' | b'y')
        && bytes[3] == b'$'
        && bytes[4..6].iter().all(u8::is_ascii_digit)
        && bytes[6] == b'$'
        && bytes[7..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'/'))
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ClientType {
    Mobile,
    Browser,
    Cli,
    Mcp,
    Hub,
}

/// Sanitized session identity; credentials are never exposed to dispatchers.
#[derive(Clone, Debug)]
pub struct Hello {
    pub client_id: String,
    pub client_type: ClientType,
    pub protocol_version: i64,
    pub terminal_chunked_replay: bool,
    pub frame_options: paseo_protocol::frame_transport::FrameOptions,
    pub owned_subscriptions: bool,
    pub timeline_provider_switches: bool,
    pub timeline_rewind_operations: bool,
    pub workspace_waiting_status: bool,
    pub projected_subagent_timeline: bool,
    pub provider_subagents: bool,
    pub timeline_notifications: bool,
    pub client_info: Value,
    pub app_version: Option<String>,
    pub auth_method: &'static str,
    /// Password epoch captured before verification; contains no auth material.
    pub auth_version: u64,
    pub host_link: bool,
}

#[derive(Debug, thiserror::Error)]
#[error("invalid hello message")]
pub struct HelloError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HelloRejection {
    Required,
    Incorrect,
    Protocol,
}

impl HelloRejection {
    pub fn reason(self) -> &'static str {
        match self {
            Self::Required => "password_required",
            Self::Incorrect => "incorrect_password",
            Self::Protocol => "incompatible_protocol",
        }
    }
}

// serde's default Option accepts null, while Zod optional fields reject it.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(tag = "kind")]
enum HelloAuth {
    #[serde(rename = "localCredential")]
    Local { token: String },
    #[serde(rename = "password")]
    Password { password: String },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawHello {
    #[serde(rename = "type")]
    kind: String,
    client_id: String,
    client_type: ClientType,
    protocol_version: serde_json::Number,
    #[serde(default)]
    capabilities: Value,
    #[serde(default)]
    client_info: Value,
    #[serde(default)]
    app_version: Option<String>,
    #[serde(default)]
    host_link: bool,
    #[serde(default, deserialize_with = "present")]
    auth: Option<HelloAuth>,
}

/// Validate the complete wire hello before applying the shared credential gate.
/// An absent rejection means malformed input, which must fail closed silently.
pub(crate) async fn authenticate_hello(
    bytes: &[u8],
    admission: &SessionAdmission,
    protocol_version: i64,
) -> Result<Hello, Option<HelloRejection>> {
    let value = serde_json::from_slice(bytes).map_err(|_| None)?;
    HelloRequest::parse(value)
        .map_err(|_| None)?
        .admit(admission, protocol_version, true)
        .await
        .map_err(Some)
}

pub(crate) async fn authenticate_relay_hello(
    bytes: &[u8],
    admission: &SessionAdmission,
    protocol_version: i64,
) -> Result<Hello, Option<HelloRejection>> {
    let value = serde_json::from_slice(bytes).map_err(|_| None)?;
    HelloRequest::parse(value)
        .map_err(|_| None)?
        .admit(admission, protocol_version, false)
        .await
        .map_err(Some)
}

/// Invalidate a WebSocket still waiting for hello or bcrypt. The watch retains
/// the latest configured-password rotation even if a later mutation clears it.
pub(crate) async fn wait_for_password_rotation(
    changes: &mut Option<tokio::sync::watch::Receiver<crate::daemon_password::PasswordEpoch>>,
) -> &'static str {
    let Some(changes) = changes else {
        return std::future::pending().await;
    };
    while changes.changed().await.is_ok() {
        let epoch = *changes.borrow_and_update();
        if epoch.configured && epoch.version > 0 {
            return epoch.close_reason;
        }
    }
    std::future::pending().await
}

/// Core hello fields only. The full capability/permission schema belongs to
/// paseo-protocol; authorization policy is shared by local and secured relay ingress.
pub struct HelloRequest {
    hello: Hello,
    auth: Option<HelloAuth>,
}

impl HelloRequest {
    pub fn parse(value: Value) -> Result<Self, HelloError> {
        // Use the same full hello validation as both network ingresses, including
        // clientInfo, while retaining no auth material in the resulting identity.
        let decoded =
            paseo_protocol::decode_client(&serde_json::to_vec(&value).map_err(|_| HelloError)?)
                .map_err(|_| HelloError)?;
        if !matches!(decoded, paseo_protocol::ClientMessage::Hello(_)) {
            return Err(HelloError);
        }
        let raw: RawHello =
            serde_json::from_value(serde_json::to_value(decoded).map_err(|_| HelloError)?)
                .map_err(|_| HelloError)?;
        let version = raw.protocol_version.as_f64().ok_or(HelloError)?;
        if raw.kind != "hello"
            || raw.client_id.trim().is_empty()
            || version.fract() != 0.0
            || version.abs() > ((1_u64 << 53) - 1) as f64
        {
            return Err(HelloError);
        }
        let auth_method = match &raw.auth {
            Some(HelloAuth::Local { .. }) => "local_credential",
            Some(HelloAuth::Password { .. }) => "password",
            None => "unprotected",
        };
        Ok(Self {
            hello: Hello {
                client_info: raw.client_info,
                app_version: raw.app_version,
                auth_method,
                auth_version: 0,
                host_link: raw.host_link,
                client_id: raw.client_id.trim().to_owned(),
                client_type: raw.client_type,
                protocol_version: version as i64,
                terminal_chunked_replay: raw.capabilities["terminal_chunked_replay"] == true,
                frame_options: paseo_protocol::frame_transport::FrameOptions::from_hello(
                    &raw.capabilities,
                ),
                owned_subscriptions: raw.capabilities["owned_subscriptions"] == true,
                timeline_provider_switches: raw.capabilities["timeline_provider_switches"] == true,
                timeline_rewind_operations: raw.capabilities["timeline_rewind_operations"] == true,
                workspace_waiting_status: raw.capabilities["workspace_waiting_status"] == true,
                projected_subagent_timeline: raw.capabilities["projected_subagent_timeline"]
                    == true,
                provider_subagents: raw.capabilities["provider_subagents"] == true,
                timeline_notifications: raw.capabilities["timeline_notifications"] == true,
            },
            auth: raw.auth,
        })
    }

    async fn admit(
        mut self,
        admission: &SessionAdmission,
        protocol_version: i64,
        allow_local_credential: bool,
    ) -> Result<Hello, HelloRejection> {
        if self.hello.protocol_version != protocol_version {
            return Err(HelloRejection::Protocol);
        }
        match admission {
            SessionAdmission::LocalCredential(credential) => {
                self.authenticate(credential, protocol_version)
            }
            SessionAdmission::NodeCompatible(policy) => {
                if !allow_local_credential && matches!(self.auth, Some(HelloAuth::Local { .. })) {
                    return Err(HelloRejection::Incorrect);
                }
                let version = policy.password_store().version();
                let credential = self.auth.as_ref().map(|auth| match auth {
                    HelloAuth::Local { token } => AdmissionCredential::LocalCredential(token),
                    HelloAuth::Password { password } => AdmissionCredential::Password(password),
                });
                let method = policy.admitted_auth_method(credential);
                policy
                    .authenticate(credential)
                    .await
                    .map_err(|error| match error {
                        AdmissionRejection::PasswordRequired => HelloRejection::Required,
                        AdmissionRejection::IncorrectPassword => HelloRejection::Incorrect,
                    })?;
                self.hello.auth_method = method;
                self.hello.auth_version = version;
                let rejection = if credential.is_some() {
                    HelloRejection::Incorrect
                } else {
                    HelloRejection::Required
                };
                policy
                    .password_store()
                    .admit_current(version, method == "local_credential", || self.hello)
                    .ok_or(rejection)
            }
        }
    }

    pub fn authenticate(
        self,
        credential: &LocalCredential,
        protocol_version: i64,
    ) -> Result<Hello, HelloRejection> {
        if self.hello.protocol_version != protocol_version {
            return Err(HelloRejection::Protocol);
        }
        match self.auth {
            Some(HelloAuth::Local { token }) if credential.matches(&token) => Ok(self.hello),
            Some(_) => Err(HelloRejection::Incorrect),
            None => Err(HelloRejection::Required),
        }
    }
}

#[cfg(test)]
#[path = "hello_boundary_tests.rs"]
mod hello_boundary_tests;
