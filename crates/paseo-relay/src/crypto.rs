//! X25519 identity keys and the legacy NaCl box construction.
use std::fmt;

use crypto_secretbox::{KeyInit, XSalsa20Poly1305, aead::Aead};
use rand_core::{OsRng, RngCore};
use salsa20::{cipher::consts::U10, hsalsa};
use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, ZeroizeOnDrop, Zeroizing};

use crate::{Error, Result, base64};

#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct KeyPair {
    pub public_key: [u8; 32],
    secret_key: [u8; 32],
}

impl fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPair")
            .field("public_key", &export_public_key(&self.public_key))
            .finish_non_exhaustive()
    }
}

impl KeyPair {
    pub fn generate() -> Self {
        let mut secret = Zeroizing::new([0; 32]);
        OsRng.fill_bytes(secret.as_mut());
        Self::from_secret(*secret)
    }

    pub fn from_secret(secret_key: [u8; 32]) -> Self {
        let public_key = PublicKey::from(&StaticSecret::from(secret_key)).to_bytes();
        Self {
            public_key,
            secret_key,
        }
    }

    pub fn secret_key(&self) -> &[u8; 32] {
        &self.secret_key
    }

    /// Import the actual v2 daemon-keypair.json shape without touching a Paseo home.
    /// Reject a mismatched pair instead of silently replacing an existing identity.
    pub fn from_daemon_json(json: &str) -> Result<Self> {
        let doc: KeyDocument = serde_json::from_str(json).map_err(|_| Error::KeyDocument)?;
        if doc.v != 2 {
            return Err(Error::KeyDocument);
        }
        let public = import_public_key(&doc.public_key_b64)?;
        let secret = import_secret_key(&doc.secret_key_b64)?;
        let pair = Self::from_secret(*secret);
        if !bool::from(pair.public_key.ct_eq(&public)) {
            return Err(Error::KeyDocument);
        }
        Ok(pair)
    }

    /// The returned string contains a secret; callers must persist it privately.
    pub fn to_daemon_json(&self) -> Result<Zeroizing<String>> {
        let doc = KeyDocument {
            v: 2,
            public_key_b64: export_public_key(&self.public_key),
            secret_key_b64: export_secret_key(&self.secret_key),
        };
        let text = serde_json::to_string_pretty(&doc).map_err(|_| Error::KeyDocument)?;
        Ok(Zeroizing::new(text + "\n"))
    }
}

#[derive(Deserialize, Serialize, Zeroize, ZeroizeOnDrop)]
#[serde(rename_all = "camelCase")]
struct KeyDocument {
    v: u8,
    public_key_b64: String,
    secret_key_b64: Zeroizing<String>,
}

pub fn export_public_key(key: &[u8; 32]) -> String {
    base64::encode(key)
}
pub fn export_secret_key(key: &[u8; 32]) -> Zeroizing<String> {
    Zeroizing::new(base64::encode(key))
}
pub fn import_public_key(text: &str) -> Result<[u8; 32]> {
    base64::decode_canonical(text)?
        .try_into()
        .map_err(|_| Error::KeyLength)
}
pub fn import_secret_key(text: &str) -> Result<Zeroizing<[u8; 32]>> {
    let bytes = Zeroizing::new(base64::decode(text)?);
    Ok(Zeroizing::new(
        bytes.as_slice().try_into().map_err(|_| Error::KeyLength)?,
    ))
}

pub(crate) fn dh(secret: &[u8; 32], public: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>> {
    let shared = StaticSecret::from(*secret).diffie_hellman(&PublicKey::from(*public));
    if !shared.was_contributory() {
        return Err(Error::InvalidPublicKey);
    }
    Ok(Zeroizing::new(shared.to_bytes()))
}

/// NaCl's HSalsa20-precomputed key, distinct from the raw Noise X25519 result.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct SharedKey([u8; 32]);
impl SharedKey {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
    pub fn clear(&mut self) {
        self.0.zeroize();
    }
}

pub fn derive_shared_key(secret: &[u8; 32], public: &[u8; 32]) -> Result<SharedKey> {
    let raw = dh(secret, public)?;
    let key = Zeroizing::new(hsalsa::<U10>(raw.as_ref().into(), &Default::default()));
    Ok(SharedKey::from_bytes((*key).into()))
}

/// Legacy wire bundle: random nonce(24) || Poly1305 tag(16) || encrypted data.
pub fn encrypt(shared: &SharedKey, plaintext: &[u8]) -> Result<Vec<u8>> {
    let mut nonce = [0; 24];
    OsRng.fill_bytes(&mut nonce);
    encrypt_with_nonce(shared, plaintext, &nonce)
}

/// Explicit nonce is useful for deterministic protocol vectors. Never reuse a nonce with a key.
pub fn encrypt_with_nonce(
    shared: &SharedKey,
    plaintext: &[u8],
    nonce: &[u8; 24],
) -> Result<Vec<u8>> {
    let cipher = XSalsa20Poly1305::new(shared.as_bytes().into());
    let ciphertext = cipher
        .encrypt(nonce.into(), plaintext)
        .map_err(|_| Error::Authentication)?;
    let mut bundle = Vec::with_capacity(24 + ciphertext.len());
    bundle.extend_from_slice(nonce);
    bundle.extend_from_slice(&ciphertext);
    Ok(bundle)
}

pub fn decrypt(shared: &SharedKey, bundle: &[u8]) -> Result<Vec<u8>> {
    if bundle.len() < 40 {
        return Err(Error::Protocol("ciphertext bundle too short"));
    }
    XSalsa20Poly1305::new(shared.as_bytes().into())
        .decrypt(bundle[..24].into(), &bundle[24..])
        .map_err(|_| Error::Authentication)
}
