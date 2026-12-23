//! Single readFile response frames, before application frame transport.
//! `@getpaseo/protocol/dist/binary-frames/file-transfer-wire.js` (0.21.0).

use super::ByteCount;
use crate::Optional;
use serde::{Deserialize, Serialize};

const BEGIN: u8 = 0x10;
const CHUNK: u8 = 0x11;
const END: u8 = 0x12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FileTransferEncoding {
    #[serde(rename = "utf-8")]
    Utf8,
    #[serde(rename = "binary")]
    Binary,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileBeginMetadata {
    pub mime: String,
    pub size: ByteCount,
    #[serde(deserialize_with = "super::literal")]
    pub encoding: FileTransferEncoding,
    pub modified_at: String,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub revision: Optional<String>,
    #[serde(default, skip_serializing_if = "Optional::is_missing")]
    pub file_name: Optional<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileTransfer<'a> {
    Begin(FileBeginMetadata),
    Chunk(&'a [u8]),
    End,
}

/// The request ID and chunk borrow the input. No allocation based on file size.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTransferFrame<'a> {
    pub request_id: &'a str,
    pub body: FileTransfer<'a>,
}

impl<'a> FileTransferFrame<'a> {
    /// Returns `None` for malformed frames or opcodes belonging to other protocols.
    pub fn decode(bytes: &'a [u8]) -> Option<Self> {
        let [opcode, id_len, rest @ ..] = bytes else {
            return None;
        };
        let (id, body) = rest.split_at_checked(usize::from(*id_len))?;
        if id.is_empty() {
            return None;
        }
        let request_id = std::str::from_utf8(id).ok()?;
        let body = match (*opcode, body) {
            (BEGIN, [hi, lo, json @ ..]) => {
                if json.len() != usize::from(u16::from_be_bytes([*hi, *lo]))
                    || !json.trim_ascii_start().starts_with(b"{")
                {
                    return None;
                }
                let metadata: FileBeginMetadata = serde_json::from_slice(json).ok()?;
                if metadata.mime.is_empty() {
                    return None;
                }
                FileTransfer::Begin(metadata)
            }
            (CHUNK, data) => FileTransfer::Chunk(data),
            (END, []) => FileTransfer::End,
            _ => return None,
        };
        Some(Self { request_id, body })
    }

    pub fn encode(&self) -> Result<Vec<u8>, &'static str> {
        let id_len = u8::try_from(self.request_id.len()).map_err(|_| "file request ID too long")?;
        if id_len == 0 {
            return Err("empty file request ID");
        }
        let (opcode, len) = match &self.body {
            FileTransfer::Begin(_) => (BEGIN, 2),
            FileTransfer::Chunk(data) => (CHUNK, data.len()),
            FileTransfer::End => (END, 0),
        };
        let mut bytes = Vec::with_capacity(2 + self.request_id.len() + len);
        bytes.extend_from_slice(&[opcode, id_len]);
        bytes.extend_from_slice(self.request_id.as_bytes());
        match &self.body {
            FileTransfer::Begin(metadata) => {
                if metadata.mime.is_empty() {
                    return Err("empty file MIME type");
                }
                let offset = bytes.len();
                bytes.extend_from_slice(&[0, 0]);
                serde_json::to_writer(&mut bytes, metadata).map_err(|_| "invalid file metadata")?;
                let len = u16::try_from(bytes.len() - offset - 2)
                    .map_err(|_| "file metadata too long")?;
                bytes[offset..offset + 2].copy_from_slice(&len.to_be_bytes());
            }
            FileTransfer::Chunk(data) => bytes.extend_from_slice(data),
            FileTransfer::End => {}
        }
        Ok(bytes)
    }
}
