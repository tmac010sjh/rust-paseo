//! Opt-in v0.21 file messages. These codecs handle the complete `session`
//! envelope without adding `file_*` or `fs.*` to the core daemon profile.
//! `readFile` uses the shared explorer RPC, not an `fs.file.read` message.

mod transfer;
pub use transfer::*;

use crate::{Nullable, Optional, RpcErrorPayload, SubscriptionReleaseResponsePayload};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{Error as _, IntoDeserializer},
};
use serde_json::Value;

// Serde also accepts e.g. {"text": null} for a unit variant. Zod enums are
// string literals, including when nested under Optional.
fn literal<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<T, D::Error> {
    T::deserialize(String::deserialize(d)?.into_deserializer())
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Envelope<T> {
    Session { message: T },
}

// Check object and discriminator shapes before serde's tagged dispatch: it
// otherwise accepts positional arrays for structs and numeric variant indices.
fn session(bytes: &[u8]) -> serde_json::Result<Value> {
    let mut frame: Value = serde_json::from_slice(bytes)?;
    if frame["type"] != "session" || !frame["message"]["type"].is_string() {
        return Err(serde_json::Error::custom(
            "expected a tagged session message",
        ));
    }
    Ok(frame["message"].take())
}

pub fn decode_client(bytes: &[u8]) -> serde_json::Result<FileRequest> {
    serde_json::from_value(session(bytes)?)
}

pub fn encode_client(message: &FileRequest) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&Envelope::Session { message })
}

pub fn decode_daemon(bytes: &[u8]) -> serde_json::Result<FileResponse> {
    let message = session(bytes)?;
    let payload = &message["payload"];
    let objects = match message["type"].as_str() {
        Some("file_explorer_response") => {
            let directory = &payload["directory"];
            let file = &payload["file"];
            (file.is_null() || file.is_object())
                && (directory.is_null()
                    || directory["entries"]
                        .as_array()
                        .is_some_and(|entries| entries.iter().all(Value::is_object)))
        }
        Some("fs.file.subscribe.response") => payload["initial"]["status"].is_string(),
        Some("fs.file.update") => payload["version"]["status"].is_string(),
        _ => true,
    };
    if !payload.is_object() || !objects {
        return Err(serde_json::Error::custom(
            "invalid file response payload shape",
        ));
    }
    serde_json::from_value(message)
}

pub fn encode_daemon(message: &FileResponse) -> serde_json::Result<Vec<u8>> {
    serde_json::to_vec(&Envelope::Session { message })
}

/// A JS safe integer. Versions allow zero; the optional read limit starts at one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "f64")]
pub struct ByteCount<const MIN: u64 = 0>(u64);

impl<const MIN: u64> ByteCount<MIN> {
    pub fn get(self) -> u64 {
        self.0
    }
}

impl<const MIN: u64> TryFrom<u64> for ByteCount<MIN> {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if (MIN..=9_007_199_254_740_991).contains(&value) {
            Ok(Self(value))
        } else {
            Err("byte count outside the permitted safe integer range")
        }
    }
}

impl<const MIN: u64> TryFrom<f64> for ByteCount<MIN> {
    type Error = &'static str;

    fn try_from(value: f64) -> Result<Self, Self::Error> {
        // Zod accepts 1.0 and 1e0, not just JSON integer literals.
        if value < 0.0 || value.fract() != 0.0 {
            return Err("expected a nonnegative integer byte count");
        }
        Self::try_from(value as u64)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum FileRequest {
    #[serde(rename = "file_explorer_request")]
    Explorer(FileExplorerRequest),
    #[serde(rename = "fs.file.subscribe.request")]
    Subscribe(FileSubscribeRequest),
    #[serde(rename = "fs.file.unsubscribe.request")]
    Unsubscribe(FileUnsubscribeRequest),
    /// The owned-subscriptions path uses the generic release RPC instead.
    #[serde(rename = "subscription.release.request")]
    Release(FileUnsubscribeRequest),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "payload")]
pub enum FileResponse {
    #[serde(rename = "file_explorer_response")]
    Explorer(FileExplorerResponsePayload),
    #[serde(rename = "fs.file.subscribe.response")]
    Subscribe(FileSubscribeResponsePayload),
    #[serde(rename = "fs.file.update")]
    Update(FileUpdatePayload),
    #[serde(rename = "fs.file.unsubscribe.response")]
    Unsubscribe(SubscriptionReleaseResponsePayload),
    #[serde(rename = "subscription.release.response")]
    Release(SubscriptionReleaseResponsePayload),
    #[serde(rename = "rpc_error")]
    RpcError(RpcErrorPayload),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileExplorerMode {
    File,
    List,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileExplorerRequest {
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub path: Optional<String>,
    #[serde(deserialize_with = "literal")]
    pub mode: FileExplorerMode,
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub accept_binary: Optional<bool>,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub max_bytes: Optional<ByteCount<1>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileExplorerResponsePayload {
    pub cwd: String,
    pub path: String,
    #[serde(deserialize_with = "literal")]
    pub mode: FileExplorerMode,
    pub directory: Nullable<FileExplorerDirectory>,
    pub file: Nullable<FileExplorerFile>,
    pub error: Nullable<String>,
    pub request_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileKind {
    Text,
    Image,
    Binary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileEncoding {
    #[serde(rename = "utf-8")]
    Utf8,
    Base64,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileExplorerFile {
    pub path: String,
    #[serde(deserialize_with = "literal")]
    pub kind: FileKind,
    #[serde(deserialize_with = "literal")]
    pub encoding: FileEncoding,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub content: Optional<String>,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub mime_type: Optional<String>,
    // Explorer sizes are z.number(), unlike the integer FileVersion.size.
    pub size: serde_json::Number,
    pub modified_at: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub revision: Optional<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileExplorerDirectory {
    pub path: String,
    pub entries: Vec<FileExplorerEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FileExplorerEntryKind {
    File,
    Directory,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileExplorerEntry {
    pub name: String,
    pub path: String,
    #[serde(deserialize_with = "literal")]
    pub kind: FileExplorerEntryKind,
    pub size: serde_json::Number,
    pub modified_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSubscribeRequest {
    pub cwd: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub subscription_id: Optional<String>,
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileUnsubscribeRequest {
    pub subscription_id: String,
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSubscribeResponsePayload {
    pub subscription_id: String,
    pub initial: FileVersion,
    pub request_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileUpdatePayload {
    pub subscription_id: String,
    pub version: FileVersion,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "lowercase",
    rename_all_fields = "camelCase"
)]
pub enum FileVersion {
    Ready {
        cwd: String,
        path: String,
        size: ByteCount,
        modified_at: String,
        #[serde(default, skip_serializing_if = "Optional::is_missing")]
        revision: Optional<String>,
        #[serde(
            default,
            skip_serializing_if = "Optional::is_missing",
            deserialize_with = "literal"
        )]
        kind: Optional<FileKind>,
        #[serde(default, skip_serializing_if = "Optional::is_missing")]
        mime_type: Optional<String>,
    },
    Missing {
        cwd: String,
        path: String,
    },
    Error {
        cwd: String,
        path: String,
        error: String,
    },
}

impl FileRequest {
    pub fn request_id(&self) -> &str {
        match self {
            Self::Explorer(r) => &r.request_id,
            Self::Subscribe(r) => &r.request_id,
            Self::Unsubscribe(r) | Self::Release(r) => &r.request_id,
        }
    }
}

impl FileResponse {
    /// Match the SDK's correlated RPCs by response type and request ID. A
    /// generic `rpc_error` rejects any matching request; updates never do.
    pub fn is_response_to(&self, request: &FileRequest) -> bool {
        self.request_id() == Some(request.request_id())
            && matches!(
                (self, request),
                (Self::Explorer(_), FileRequest::Explorer(_))
                    | (Self::Subscribe(_), FileRequest::Subscribe(_))
                    | (Self::Unsubscribe(_), FileRequest::Unsubscribe(_))
                    | (Self::Release(_), FileRequest::Release(_))
                    | (Self::RpcError(_), _)
            )
    }

    /// Updates route by subscription, never by an outstanding request ID.
    pub fn request_id(&self) -> Option<&str> {
        Some(match self {
            Self::Explorer(r) => &r.request_id,
            Self::Subscribe(r) => &r.request_id,
            Self::Update(_) => return None,
            Self::Unsubscribe(r) | Self::Release(r) => &r.request_id,
            Self::RpcError(r) => &r.request_id,
        })
    }

    pub fn subscription_id(&self) -> Option<&str> {
        Some(match self {
            Self::Subscribe(r) => &r.subscription_id,
            Self::Update(r) => &r.subscription_id,
            Self::Unsubscribe(r) | Self::Release(r) => &r.subscription_id,
            Self::Explorer(_) | Self::RpcError(_) => return None,
        })
    }
}
