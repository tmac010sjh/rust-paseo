//! Authenticated application framing; transport AD is always empty.
use crate::{
    Error, Result,
    noise::{CipherState, NOISE_MAX_MESSAGE_BYTES, NOISE_TAG_BYTES},
};

pub const MAX_CHUNK_DATA_BYTES: usize = NOISE_MAX_MESSAGE_BYTES - NOISE_TAG_BYTES - 6;
pub const MAX_FRAME_BYTES: u64 = u32::MAX as u64;
const CHUNK_OVERHEAD: u64 = 2 + 6 + NOISE_TAG_BYTES as u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameKind {
    Text,
    Binary,
}
impl FrameKind {
    fn byte(self) -> u8 {
        if self == Self::Text { 0 } else { 1 }
    }
    fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Text),
            1 => Ok(Self::Binary),
            _ => Err(Error::Protocol("invalid frame kind")),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Frame {
    pub kind: FrameKind,
    pub data: Vec<u8>,
}
impl Frame {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            kind: FrameKind::Text,
            data: text.into().into_bytes(),
        }
    }
    pub fn binary(bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            kind: FrameKind::Binary,
            data: bytes.into(),
        }
    }
    pub fn as_text(&self) -> Result<&str> {
        std::str::from_utf8(&self.data).map_err(|_| Error::Protocol("invalid UTF-8 text frame"))
    }
}

pub fn chunk_count(frame_bytes: u64) -> u64 {
    frame_bytes.div_ceil(MAX_CHUNK_DATA_BYTES as u64).max(1)
}
pub fn protected_record_byte_length(frame_bytes: u64) -> u64 {
    frame_bytes.saturating_add(chunk_count(frame_bytes).saturating_mul(CHUNK_OVERHEAD))
}

pub fn encode_protected_record(
    kind: FrameKind,
    frame: &[u8],
    sender: &mut CipherState,
) -> Result<Vec<u8>> {
    if !sender.has_key() {
        return Err(Error::Protocol("protected record requires a transport key"));
    }
    if frame.len() as u64 > MAX_FRAME_BYTES {
        return Err(Error::Protocol("frame too large"));
    }
    let chunks = chunk_count(frame.len() as u64) as usize;
    let len = usize::try_from(protected_record_byte_length(frame.len() as u64))
        .map_err(|_| Error::Protocol("record too large"))?;
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| Error::Protocol("record allocation failed"))?;
    for index in 0..chunks {
        let start = index * MAX_CHUNK_DATA_BYTES;
        let end = frame.len().min(start + MAX_CHUNK_DATA_BYTES);
        let mut plaintext = Vec::with_capacity(6 + end - start);
        plaintext.push(kind.byte());
        plaintext.push(u8::from(index == 0) | (u8::from(index == chunks - 1) << 1));
        plaintext.extend_from_slice(&(frame.len() as u32).to_be_bytes());
        plaintext.extend_from_slice(&frame[start..end]);
        let ciphertext = sender.encrypt_with_ad(&[], &plaintext)?;
        out.extend_from_slice(&(ciphertext.len() as u16).to_be_bytes());
        out.extend_from_slice(&ciphertext);
    }
    Ok(out)
}

/// Decode one complete wire record. Any framing or authentication failure
/// poisons the receive state before returning, so a caller cannot accidentally
/// continue after consuming only a prefix of a record. The caller MUST still
/// close the channel and discard the send state as well.
pub fn decode_protected_record(record: &[u8], receiver: &mut CipherState) -> Result<Frame> {
    let result = decode_protected_record_inner(record, receiver);
    if result.is_err() {
        receiver.clear();
    }
    result
}

fn decode_protected_record_inner(record: &[u8], receiver: &mut CipherState) -> Result<Frame> {
    if !receiver.has_key() {
        return Err(Error::Protocol("protected record requires a transport key"));
    }
    if record.is_empty() {
        return Err(Error::Protocol("empty record"));
    }
    let mut offset = 0;
    let mut index = 0;
    let mut assembly: Option<Frame> = None;
    let mut total = 0;
    let mut expected_chunks = 0;
    while offset < record.len() {
        if assembly.is_some() && index >= expected_chunks {
            return Err(Error::Protocol("unexpected chunk after final"));
        }
        if record.len() - offset < 2 {
            return Err(Error::Protocol("record truncated"));
        }
        let len = u16::from_be_bytes(record[offset..offset + 2].try_into().unwrap()) as usize;
        offset += 2;
        if len < NOISE_TAG_BYTES + 6 {
            return Err(Error::Protocol("invalid chunk length"));
        }
        if record.len() - offset < len {
            return Err(Error::Protocol("record truncated"));
        }
        let plaintext = receiver.decrypt_with_ad(&[], &record[offset..offset + len])?;
        offset += len;
        let kind = FrameKind::from_byte(plaintext[0])?;
        let flags = plaintext[1];
        if flags & !3 != 0 {
            return Err(Error::Protocol("reserved flag set"));
        }
        let claimed = u32::from_be_bytes(plaintext[2..6].try_into().unwrap()) as usize;
        if let Some(frame) = &assembly {
            if flags & 1 != 0 {
                return Err(Error::Protocol("FIRST repeated inside record"));
            }
            if frame.kind != kind {
                return Err(Error::Protocol("frame kind changed inside record"));
            }
            if total != claimed {
                return Err(Error::Protocol("frame length changed inside record"));
            }
        } else {
            if flags & 1 == 0 {
                return Err(Error::Protocol("record does not start with FIRST"));
            }
            // The exact wire length must match BEFORE using a claimed allocation size.
            if protected_record_byte_length(claimed as u64) != record.len() as u64 {
                return Err(Error::Protocol("record length mismatch"));
            }
            total = claimed;
            expected_chunks = chunk_count(total as u64) as usize;
            let mut data = Vec::new();
            data.try_reserve_exact(total)
                .map_err(|_| Error::Protocol("frame allocation failed"))?;
            assembly = Some(Frame { kind, data });
        }
        let last = index == expected_chunks - 1;
        if (flags & 2 != 0) != last {
            return Err(Error::Protocol("FINAL flag mismatch"));
        }
        let expected_data = if last {
            total - index * MAX_CHUNK_DATA_BYTES
        } else {
            MAX_CHUNK_DATA_BYTES
        };
        if plaintext.len() - 6 != expected_data {
            return Err(Error::Protocol("chunk size mismatch"));
        }
        assembly
            .as_mut()
            .unwrap()
            .data
            .extend_from_slice(&plaintext[6..]);
        index += 1;
    }
    let frame = assembly.ok_or(Error::Protocol("empty record"))?;
    if index != expected_chunks || frame.data.len() != total {
        return Err(Error::Protocol("record incomplete"));
    }
    Ok(frame)
}
