//! Standard padded Base64 on send; URL-safe/unpadded and surrounding whitespace on receive.
use ::base64::{
    Engine, alphabet,
    engine::{GeneralPurpose, GeneralPurposeConfig, general_purpose::STANDARD},
};

use crate::{Error, Result};

pub fn encode(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

pub fn decode(text: &str) -> Result<Vec<u8>> {
    let mut normalized = text.trim().replace('-', "+").replace('_', "/");
    let padding = (4 - normalized.len() % 4) % 4;
    normalized.extend(std::iter::repeat_n('=', padding));
    // base64-js accepts unused low bits; wire frames are not pairing identities.
    GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    )
    .decode(normalized)
    .map_err(|_| Error::Base64)
}

/// Pairing public keys must have one canonical representation (unlike wire frames).
pub fn decode_canonical(text: &str) -> Result<Vec<u8>> {
    let bytes = STANDARD.decode(text).map_err(|_| Error::Base64)?;
    if encode(&bytes) != text {
        return Err(Error::Base64);
    }
    Ok(bytes)
}
