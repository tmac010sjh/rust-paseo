//! v0.21 application framing, between the message serializer and encryption.
//! Each connection has its own decoder. Drain one outbound iterator completely
//! before starting another message. Discard the connection on any receive error.

use miniz_oxide::{deflate::compress_to_vec, inflate::decompress_to_vec_with_limit};

pub const DEFLATE_RAW: &str = "deflate-raw";
pub const DIRECT_FRAME_BYTES: usize = 512 * 1024;
const MIN_COMPRESS_BYTES: usize = 1024;
const OPCODE: u8 = 0x31;
const VERSION: u8 = 1;
const HEADER: usize = 4;
const START: u8 = 1;
const END: u8 = 2;
const ENCODED: u8 = 4;

#[derive(Debug, PartialEq, Eq)]
pub enum Frame {
    Text(String),
    Binary(Vec<u8>),
}

impl Frame {
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Text(text) => text.as_bytes(),
            Self::Binary(bytes) => bytes,
        }
    }

    fn from_payload(kind: u8, bytes: Vec<u8>) -> Result<Self, FrameError> {
        if kind == 1 {
            return Ok(Self::Binary(bytes));
        }
        let mut text = String::from_utf8(bytes).map_err(|_| FrameError::InvalidText)?;
        // Match TextDecoder('utf-8', { fatal: true }) for enveloped text.
        if text.starts_with('\u{feff}') {
            text.remove(0);
        }
        Ok(Self::Text(text))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameError {
    Budget,
    Header,
    Sequence,
    NotNegotiated,
    InvalidText,
    InvalidDeflate,
}

/// Only the intersection of the two application-level offers is retained.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FrameOptions {
    pub chunking: bool,
    pub deflate_raw: bool,
}

impl FrameOptions {
    /// `capabilities` must already have passed Hello schema validation.
    pub fn from_hello(capabilities: &serde_json::Value) -> Self {
        Self {
            chunking: capabilities["binary_chunking_v1"] == true,
            deflate_raw: capabilities["frame_codecs"]
                .as_array()
                .is_some_and(|ids| ids.iter().any(|id| id == DEFLATE_RAW)),
        }
    }

    pub fn may_compress(self, frame: &Frame) -> bool {
        self.deflate_raw && frame.as_bytes().len() >= MIN_COMPRESS_BYTES
    }

    /// `frame_bytes` is the sender's chunking threshold. A peer that did not
    /// negotiate chunking can still receive a single compressed envelope.
    pub fn encode(
        self,
        frame: Frame,
        frame_bytes: usize,
        max_message_bytes: usize,
    ) -> Result<Frames, FrameError> {
        let raw_len = frame.as_bytes().len();
        if frame_bytes <= HEADER || raw_len > max_message_bytes {
            return Err(FrameError::Budget);
        }
        let kind = u8::from(matches!(frame, Frame::Binary(_)));
        let compressed = self
            .may_compress(&frame)
            .then(|| compress_to_vec(frame.as_bytes(), 4))
            .filter(|data| data.len() + HEADER < raw_len);
        let encoded = compressed.is_some();
        if !encoded && (!self.chunking || raw_len <= frame_bytes) {
            return Ok(Frames::Single(Some(frame)));
        }
        let data = compressed.unwrap_or_else(|| match frame {
            Frame::Text(text) => text.into_bytes(),
            Frame::Binary(bytes) => bytes,
        });
        let capacity = if self.chunking {
            frame_bytes - HEADER
        } else {
            data.len()
        };
        Ok(Frames::Envelopes(Envelopes {
            data,
            kind,
            encoded,
            capacity,
            offset: 0,
        }))
    }
}

/// Materialize just one envelope at a time, even with a small wire budget.
pub enum Frames {
    Single(Option<Frame>),
    Envelopes(Envelopes),
}

pub struct Envelopes {
    data: Vec<u8>,
    kind: u8,
    encoded: bool,
    capacity: usize,
    offset: usize,
}

impl Iterator for Frames {
    type Item = Frame;

    fn next(&mut self) -> Option<Frame> {
        let chunks = match self {
            Self::Single(frame) => return frame.take(),
            Self::Envelopes(chunks) => chunks,
        };
        let start = chunks.offset;
        if start == chunks.data.len() {
            return None;
        }
        let end = start.saturating_add(chunks.capacity).min(chunks.data.len());
        let mut flags = if chunks.encoded { ENCODED } else { 0 };
        if start == 0 {
            flags |= START;
        }
        if end == chunks.data.len() {
            flags |= END;
        }
        let mut wire = Vec::with_capacity(HEADER + (end - start));
        wire.extend_from_slice(&[OPCODE, VERSION, chunks.kind, flags]);
        wire.extend_from_slice(&chunks.data[start..end]);
        chunks.offset = end;
        Some(Frame::Binary(wire))
    }
}

struct Assembly {
    kind: u8,
    encoded: bool,
    data: Vec<u8>,
}

pub struct Decoder {
    options: FrameOptions,
    max_message_bytes: usize,
    assembly: Option<Assembly>,
}

/// A complete message. Inflation can be scheduled off the socket worker even
/// when a very small compressed frame expands to the full logical byte limit.
pub enum Inbound {
    Plain(Frame),
    Compressed(Compressed),
}

pub struct Compressed {
    kind: u8,
    data: Vec<u8>,
    limit: usize,
}

impl Inbound {
    pub fn decode(self) -> Result<Frame, FrameError> {
        match self {
            Self::Plain(frame) => Ok(frame),
            Self::Compressed(compressed) => {
                let data = decompress_to_vec_with_limit(&compressed.data, compressed.limit)
                    .map_err(|_| FrameError::InvalidDeflate)?;
                Frame::from_payload(compressed.kind, data)
            }
        }
    }
}

impl Decoder {
    pub fn new(options: FrameOptions, max_message_bytes: usize) -> Self {
        Self {
            options,
            max_message_bytes,
            assembly: None,
        }
    }

    pub fn receive(&mut self, frame: Frame) -> Result<Option<Inbound>, FrameError> {
        let bytes = match frame {
            Frame::Binary(bytes) if bytes.first() == Some(&OPCODE) => bytes,
            other => {
                if self.assembly.is_some() {
                    return Err(FrameError::Sequence);
                }
                if other.as_bytes().len() > self.max_message_bytes {
                    return Err(FrameError::Budget);
                }
                return Ok(Some(Inbound::Plain(other)));
            }
        };
        let Some(([_, VERSION, kind @ 0..=1, flags], payload)) =
            bytes.split_first_chunk::<HEADER>()
        else {
            return Err(FrameError::Header);
        };
        if payload.is_empty() || flags & !(START | END | ENCODED) != 0 {
            return Err(FrameError::Header);
        }
        let start = flags & START != 0;
        let end = flags & END != 0;
        let encoded = flags & ENCODED != 0;
        if (encoded && !self.options.deflate_raw)
            || (!self.options.chunking && !(encoded && start && end))
        {
            return Err(FrameError::NotNegotiated);
        }
        if start == self.assembly.is_some() {
            return Err(FrameError::Sequence);
        }
        let mut assembly = self.assembly.take().unwrap_or_else(|| Assembly {
            kind: *kind,
            encoded,
            data: Vec::new(),
        });
        if assembly.kind != *kind || encoded != assembly.encoded {
            return Err(FrameError::Sequence);
        }
        if payload.len() > self.max_message_bytes - assembly.data.len() {
            return Err(FrameError::Budget);
        }
        assembly.data.extend_from_slice(payload);
        if !end {
            self.assembly = Some(assembly);
            return Ok(None);
        }
        Ok(Some(if encoded {
            Inbound::Compressed(Compressed {
                kind: *kind,
                data: assembly.data,
                limit: self.max_message_bytes,
            })
        } else {
            Inbound::Plain(Frame::from_payload(*kind, assembly.data)?)
        }))
    }
}
