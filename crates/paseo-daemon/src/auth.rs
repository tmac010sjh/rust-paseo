//! Local hello credential gate. Never format raw hello/auth payloads in diagnostics.

use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::{fmt, path::Path};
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
    Password {
        #[serde(rename = "password")]
        _password: String,
    },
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
    #[serde(default, deserialize_with = "present")]
    auth: Option<HelloAuth>,
}

/// Validate the complete wire hello before applying the shared credential gate.
/// An absent rejection means malformed input, which must fail closed silently.
pub(crate) fn authenticate_hello(
    bytes: &[u8],
    credential: &LocalCredential,
    protocol_version: i64,
) -> Result<Hello, Option<HelloRejection>> {
    if !matches!(
        paseo_protocol::decode_client(bytes).map_err(|_| None)?,
        paseo_protocol::ClientMessage::Hello(_)
    ) {
        return Err(None);
    }
    let value = serde_json::from_slice(bytes).map_err(|_| None)?;
    HelloRequest::parse(value)
        .map_err(|_| None)?
        .authenticate(credential, protocol_version)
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
        let raw: RawHello = serde_json::from_value(value).map_err(|_| HelloError)?;
        let version = raw.protocol_version.as_f64().ok_or(HelloError)?;
        if raw.kind != "hello"
            || raw.client_id.is_empty()
            || version.fract() != 0.0
            || version.abs() > ((1_u64 << 53) - 1) as f64
        {
            return Err(HelloError);
        }
        Ok(Self {
            hello: Hello {
                client_id: raw.client_id,
                client_type: raw.client_type,
                protocol_version: version as i64,
                terminal_chunked_replay: raw.capabilities["terminal_chunked_replay"] == true,
                owned_subscriptions: raw.capabilities["owned_subscriptions"] == true,
            },
            auth: raw.auth,
        })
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
