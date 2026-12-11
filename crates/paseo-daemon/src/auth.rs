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
        Self::from_config_with_home(document.as_ref(), credential, Some(home.clone()))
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

    pub(crate) fn has_password(&self) -> bool {
        matches!(self, Self::NodeCompatible(policy) if policy.has_password())
    }

    pub(crate) fn accepts(&self) -> &'static [&'static str] {
        match self {
            Self::LocalCredential(_) => &[],
            Self::NodeCompatible(_) => &["password"],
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
    pub owned_subscriptions: bool,
    pub client_info: Value,
    pub app_version: Option<String>,
    pub auth_method: &'static str,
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
        .admit(admission, protocol_version)
        .await
        .map_err(Some)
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
                host_link: raw.host_link,
                client_id: raw.client_id.trim().to_owned(),
                client_type: raw.client_type,
                protocol_version: version as i64,
                terminal_chunked_replay: raw.capabilities["terminal_chunked_replay"] == true,
                owned_subscriptions: raw.capabilities["owned_subscriptions"] == true,
            },
            auth: raw.auth,
        })
    }

    async fn admit(
        mut self,
        admission: &SessionAdmission,
        protocol_version: i64,
    ) -> Result<Hello, HelloRejection> {
        if self.hello.protocol_version != protocol_version {
            return Err(HelloRejection::Protocol);
        }
        match admission {
            SessionAdmission::LocalCredential(credential) => {
                self.authenticate(credential, protocol_version)
            }
            SessionAdmission::NodeCompatible(policy) => {
                let credential = self.auth.as_ref().map(|auth| match auth {
                    HelloAuth::Local { token } => AdmissionCredential::LocalCredential(token),
                    HelloAuth::Password { password } => AdmissionCredential::Password(password),
                });
                policy
                    .authenticate(credential)
                    .await
                    .map_err(|error| match error {
                        AdmissionRejection::PasswordRequired => HelloRejection::Required,
                        AdmissionRejection::IncorrectPassword => HelloRejection::Incorrect,
                    })?;
                self.hello.auth_method = policy.admitted_auth_method(credential);
                Ok(self.hello)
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
