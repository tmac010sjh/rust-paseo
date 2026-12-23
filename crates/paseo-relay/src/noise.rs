//! Noise rev34 NK, using audited RustCrypto and dalek primitives.
use chacha20poly1305::{
    ChaCha20Poly1305, KeyInit,
    aead::{Aead, Payload},
};
use hkdf::Hkdf;
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    Error, Result,
    crypto::{KeyPair, dh},
};

pub const NOISE_NK_PROTOCOL_NAME: &str = "Noise_NK_25519_ChaChaPoly_SHA256";
pub const NOISE_MAX_MESSAGE_BYTES: usize = 65535;
pub const NOISE_TAG_BYTES: usize = 16;
pub const DH_BYTES: usize = 32;

#[derive(Default)]
pub struct CipherState {
    key: Option<Zeroizing<[u8; 32]>>,
    nonce: u64,
}

impl CipherState {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn initialize_key(&mut self, key: Option<[u8; 32]>, nonce: u64) {
        self.key = key.map(Zeroizing::new);
        self.nonce = nonce;
    }
    pub fn has_key(&self) -> bool {
        self.key.is_some()
    }
    pub fn nonce(&self) -> u64 {
        self.nonce
    }
    pub fn clear(&mut self) {
        self.key = None;
        self.nonce = u64::MAX;
    }

    fn encoded_nonce(&self) -> Result<[u8; 12]> {
        if self.nonce == u64::MAX {
            return Err(Error::Protocol("nonce exhausted"));
        }
        let mut nonce = [0; 12];
        nonce[4..].copy_from_slice(&self.nonce.to_le_bytes());
        Ok(nonce)
    }

    pub fn encrypt_with_ad(&mut self, ad: &[u8], plaintext: &[u8]) -> Result<Vec<u8>> {
        let Some(key) = &self.key else {
            return Ok(plaintext.to_vec());
        };
        let nonce = self.encoded_nonce()?;
        // Reserve before encryption, so even an encryption failure cannot reuse it.
        self.nonce += 1;
        ChaCha20Poly1305::new(key.as_ref().into())
            .encrypt(
                (&nonce).into(),
                Payload {
                    msg: plaintext,
                    aad: ad,
                },
            )
            .map_err(|_| Error::Authentication)
    }
    pub fn decrypt_with_ad(&mut self, ad: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>> {
        let Some(key) = &self.key else {
            return Ok(ciphertext.to_vec());
        };
        let nonce = self.encoded_nonce()?;
        let plaintext = ChaCha20Poly1305::new(key.as_ref().into())
            .decrypt(
                (&nonce).into(),
                Payload {
                    msg: ciphertext,
                    aad: ad,
                },
            )
            .map_err(|_| Error::Authentication)?;
        self.nonce += 1;
        Ok(plaintext)
    }
}

pub struct SymmetricState {
    cipher: CipherState,
    chaining_key: Zeroizing<[u8; 32]>,
    hash: [u8; 32],
    split: bool,
}

impl Drop for SymmetricState {
    fn drop(&mut self) {
        // The transcript hash is not needed after the handshake object leaves
        // scope. Clear it even after a successful split; failure paths call
        // `clear` earlier, but Drop is the final defense against stale copies.
        self.hash.zeroize();
    }
}
impl SymmetricState {
    pub fn new(protocol_name: &str) -> Self {
        let mut hash = [0; 32];
        if protocol_name.len() <= 32 {
            hash[..protocol_name.len()].copy_from_slice(protocol_name.as_bytes());
        } else {
            hash = Sha256::digest(protocol_name.as_bytes()).into();
        }
        Self {
            cipher: CipherState::new(),
            chaining_key: Zeroizing::new(hash),
            hash,
            split: false,
        }
    }
    fn active(&self) -> Result<()> {
        if self.split {
            Err(Error::Protocol("symmetric state already split"))
        } else {
            Ok(())
        }
    }
    pub fn mix_key(&mut self, material: &[u8]) -> Result<()> {
        self.active()?;
        let (ck, key) = hkdf2(&self.chaining_key, material);
        self.chaining_key = ck;
        self.cipher.initialize_key(Some(*key), 0);
        Ok(())
    }
    pub fn mix_hash(&mut self, data: &[u8]) -> Result<()> {
        self.active()?;
        let mut hash = Sha256::new();
        hash.update(self.hash);
        hash.update(data);
        self.hash = hash.finalize().into();
        Ok(())
    }
    pub fn handshake_hash(&self) -> [u8; 32] {
        self.hash
    }
    fn clear(&mut self) {
        self.cipher.clear();
        self.chaining_key.zeroize();
        self.hash.zeroize();
        self.split = true;
    }
    pub fn encrypt_and_hash(&mut self, plaintext: &[u8]) -> Result<Vec<u8>> {
        self.active()?;
        let ciphertext = self.cipher.encrypt_with_ad(&self.hash, plaintext)?;
        self.mix_hash(&ciphertext)?;
        Ok(ciphertext)
    }
    pub fn decrypt_and_hash(&mut self, ciphertext: &[u8]) -> Result<Vec<u8>> {
        self.active()?;
        let plaintext = self.cipher.decrypt_with_ad(&self.hash, ciphertext)?;
        self.mix_hash(ciphertext)?;
        Ok(plaintext)
    }
    pub fn split(&mut self) -> Result<(CipherState, CipherState)> {
        self.active()?;
        let (k1, k2) = hkdf2(&self.chaining_key, &[]);
        let mut c1 = CipherState::new();
        let mut c2 = CipherState::new();
        c1.initialize_key(Some(*k1), 0);
        c2.initialize_key(Some(*k2), 0);
        self.chaining_key.zeroize();
        self.cipher.clear();
        self.split = true;
        Ok((c1, c2))
    }
}

fn hkdf2(ck: &[u8; 32], input: &[u8]) -> (Zeroizing<[u8; 32]>, Zeroizing<[u8; 32]>) {
    let hkdf = Hkdf::<Sha256>::new(Some(ck), input);
    let mut output = Zeroizing::new([0; 64]);
    // Noise HKDF2 is RFC5869 expand with empty info and exactly two SHA256 blocks.
    hkdf.expand(&[], output.as_mut())
        .expect("64 is a valid HKDF output length");
    (
        Zeroizing::new(output[..32].try_into().unwrap()),
        Zeroizing::new(output[32..].try_into().unwrap()),
    )
}

pub struct TransportKeys {
    pub send: CipherState,
    pub receive: CipherState,
}

/// NK: <- s; -> e, es; <- e, ee. Any failed message poisons the handshake.
pub struct HandshakeState {
    symmetric: SymmetricState,
    initiator: bool,
    local_static: Option<KeyPair>,
    remote_static: Option<[u8; 32]>,
    ephemeral: Option<KeyPair>,
    remote_ephemeral: Option<[u8; 32]>,
    index: u8,
    failed: bool,
    split: bool,
}

impl HandshakeState {
    pub fn initiator(remote_static: [u8; 32], prologue: &[u8], ephemeral: Option<KeyPair>) -> Self {
        Self::new(true, None, Some(remote_static), prologue, ephemeral)
    }
    pub fn responder(local_static: KeyPair, prologue: &[u8], ephemeral: Option<KeyPair>) -> Self {
        Self::new(false, Some(local_static), None, prologue, ephemeral)
    }
    fn new(
        initiator: bool,
        local_static: Option<KeyPair>,
        remote_static: Option<[u8; 32]>,
        prologue: &[u8],
        ephemeral: Option<KeyPair>,
    ) -> Self {
        let mut symmetric = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
        symmetric.mix_hash(prologue).unwrap();
        let public = if initiator {
            remote_static.as_ref().unwrap()
        } else {
            &local_static.as_ref().unwrap().public_key
        };
        symmetric.mix_hash(public).unwrap();
        Self {
            symmetric,
            initiator,
            local_static,
            remote_static,
            ephemeral,
            remote_ephemeral: None,
            index: 0,
            failed: false,
            split: false,
        }
    }
    pub fn is_complete(&self) -> bool {
        self.index == 2 && !self.failed
    }
    pub fn handshake_hash(&self) -> [u8; 32] {
        self.symmetric.handshake_hash()
    }
    fn check_turn(&self, writing: bool) -> Result<()> {
        if self.failed {
            return Err(Error::Protocol("handshake failed"));
        }
        if self.index >= 2 || self.split {
            return Err(Error::Protocol("handshake complete"));
        }
        if (self.index == 0) != (self.initiator == writing) {
            return Err(Error::Protocol("handshake message out of turn"));
        }
        Ok(())
    }
    pub fn write_message(&mut self, payload: &[u8]) -> Result<Vec<u8>> {
        self.check_turn(true)?;
        if payload.len() > NOISE_MAX_MESSAGE_BYTES - DH_BYTES - NOISE_TAG_BYTES {
            return Err(Error::Protocol("handshake message too large"));
        }
        let result = self.write_inner(payload);
        if result.is_err() {
            self.poison();
        }
        result
    }
    fn write_inner(&mut self, payload: &[u8]) -> Result<Vec<u8>> {
        let ephemeral = self.ephemeral.get_or_insert_with(KeyPair::generate);
        let mut message = ephemeral.public_key.to_vec();
        self.symmetric.mix_hash(&ephemeral.public_key)?;
        self.mix_dh()?;
        message.extend_from_slice(&self.symmetric.encrypt_and_hash(payload)?);
        self.index += 1;
        Ok(message)
    }
    pub fn read_message(&mut self, message: &[u8]) -> Result<Vec<u8>> {
        self.check_turn(false)?;
        let result = self.read_inner(message);
        if result.is_err() {
            self.poison();
        }
        result
    }
    fn poison(&mut self) {
        self.failed = true;
        self.symmetric.clear();
        self.local_static = None;
        self.ephemeral = None;
        self.remote_static = None;
        self.remote_ephemeral = None;
    }
    fn read_inner(&mut self, message: &[u8]) -> Result<Vec<u8>> {
        if message.len() > NOISE_MAX_MESSAGE_BYTES {
            return Err(Error::Protocol("handshake message too large"));
        }
        if message.len() < DH_BYTES + NOISE_TAG_BYTES {
            return Err(Error::Protocol("handshake message truncated"));
        }
        let remote: [u8; 32] = message[..DH_BYTES].try_into().unwrap();
        self.remote_ephemeral = Some(remote);
        self.symmetric.mix_hash(&remote)?;
        self.mix_dh()?;
        let payload = self.symmetric.decrypt_and_hash(&message[DH_BYTES..])?;
        self.index += 1;
        Ok(payload)
    }
    fn mix_dh(&mut self) -> Result<()> {
        let (local, remote) = if self.index == 0 {
            if self.initiator {
                (self.ephemeral.as_ref(), self.remote_static.as_ref())
            } else {
                (self.local_static.as_ref(), self.remote_ephemeral.as_ref())
            }
        } else {
            (self.ephemeral.as_ref(), self.remote_ephemeral.as_ref())
        };
        let shared = dh(
            local.ok_or(Error::Protocol("missing DH key"))?.secret_key(),
            remote.ok_or(Error::Protocol("missing DH key"))?,
        )?;
        self.symmetric.mix_key(shared.as_ref())
    }
    pub fn split(&mut self) -> Result<TransportKeys> {
        if !self.is_complete() {
            return Err(Error::Protocol("handshake incomplete"));
        }
        if self.split {
            return Err(Error::Protocol("handshake already split"));
        }
        let (c1, c2) = self.symmetric.split()?;
        self.split = true;
        self.ephemeral = None;
        self.local_static = None;
        Ok(if self.initiator {
            TransportKeys {
                send: c1,
                receive: c2,
            }
        } else {
            TransportKeys {
                send: c2,
                receive: c1,
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_read_clears_handshake_secrets_and_poisoned_state() {
        let mut initiator = HandshakeState::initiator(
            KeyPair::from_secret([1; 32]).public_key,
            b"paseo-relay-e2ee/1",
            Some(KeyPair::from_secret([2; 32])),
        );
        let mut responder = HandshakeState::responder(
            KeyPair::from_secret([1; 32]),
            b"paseo-relay-e2ee/1",
            Some(KeyPair::from_secret([3; 32])),
        );
        let mut message = initiator.write_message(&[1, 1]).unwrap();
        message[49] ^= 1;
        assert!(responder.read_message(&message).is_err());
        assert!(responder.failed);
        assert!(responder.symmetric.split);
        assert!(!responder.symmetric.cipher.has_key());
        assert_eq!(responder.symmetric.cipher.nonce(), u64::MAX);
        assert!(
            responder
                .symmetric
                .chaining_key
                .iter()
                .all(|byte| *byte == 0)
        );
        assert_eq!(responder.symmetric.hash, [0; 32]);
        assert!(responder.local_static.is_none());
        assert!(responder.ephemeral.is_none());
        assert!(responder.remote_ephemeral.is_none());
        assert!(responder.read_message(&message).is_err());
    }

    #[test]
    fn failed_write_clears_partially_derived_handshake_secrets() {
        let mut initiator = HandshakeState::initiator(
            [0; 32],
            b"paseo-relay-e2ee/1",
            Some(KeyPair::from_secret([2; 32])),
        );
        assert!(initiator.write_message(&[1, 1]).is_err());
        assert!(initiator.failed);
        assert!(!initiator.symmetric.cipher.has_key());
        assert_eq!(initiator.symmetric.chaining_key.as_ref(), &[0; 32]);
        assert!(initiator.ephemeral.is_none());
    }

    #[test]
    fn symmetric_authentication_failure_preserves_transcript_and_split_clears_secrets() {
        let mut sender = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
        let mut receiver = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
        sender.mix_hash(b"prologue").unwrap();
        receiver.mix_hash(b"prologue").unwrap();
        sender.mix_key(&[8; 32]).unwrap();
        receiver.mix_key(&[8; 32]).unwrap();
        let ciphertext = sender.encrypt_and_hash(b"payload").unwrap();
        let hash_before = receiver.handshake_hash();
        let mut tampered = ciphertext.clone();
        tampered[0] ^= 1;
        assert!(receiver.decrypt_and_hash(&tampered).is_err());
        assert_eq!(receiver.handshake_hash(), hash_before);
        assert_eq!(receiver.cipher.nonce(), 0);
        assert_eq!(receiver.decrypt_and_hash(&ciphertext).unwrap(), b"payload");
        assert_eq!(sender.handshake_hash(), receiver.handshake_hash());
        let (mut s1, _) = sender.split().unwrap();
        let (mut r1, _) = receiver.split().unwrap();
        assert!(sender.chaining_key.iter().all(|byte| *byte == 0));
        assert!(!sender.cipher.has_key());
        assert!(sender.mix_key(b"reuse").is_err());
        assert!(sender.encrypt_and_hash(b"reuse").is_err());
        let transport = s1.encrypt_with_ad(&[], b"transport").unwrap();
        assert_eq!(r1.decrypt_with_ad(&[], &transport).unwrap(), b"transport");
    }

    #[test]
    fn symmetric_rekey_resets_nonce_but_rejects_previous_key_records() {
        let mut sender = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
        let mut receiver = SymmetricState::new(NOISE_NK_PROTOCOL_NAME);
        sender.mix_key(&[1; 32]).unwrap();
        receiver.mix_key(&[1; 32]).unwrap();

        let old_key_record = sender.encrypt_and_hash(b"before rotation").unwrap();
        assert_eq!(
            receiver.decrypt_and_hash(&old_key_record).unwrap(),
            b"before rotation"
        );
        assert_eq!(sender.cipher.nonce(), 1);
        assert_eq!(receiver.cipher.nonce(), 1);

        sender.mix_key(&[2; 32]).unwrap();
        receiver.mix_key(&[2; 32]).unwrap();
        assert_eq!(sender.cipher.nonce(), 0);
        assert_eq!(receiver.cipher.nonce(), 0);
        assert!(receiver.decrypt_and_hash(&old_key_record).is_err());
        assert_eq!(receiver.cipher.nonce(), 0);

        let new_key_record = sender.encrypt_and_hash(b"after rotation").unwrap();
        assert_eq!(
            receiver.decrypt_and_hash(&new_key_record).unwrap(),
            b"after rotation"
        );
        assert_eq!(sender.handshake_hash(), receiver.handshake_hash());
    }

    #[test]
    fn protocol_name_padding_and_hashing_follow_noise_initialization() {
        let short = SymmetricState::new("NK");
        assert_eq!(&short.handshake_hash()[..2], b"NK");
        assert!(short.handshake_hash()[2..].iter().all(|byte| *byte == 0));
        let long = "Noise_NK_25519_ChaChaPoly_SHA256_with_a_long_test_name";
        assert_eq!(
            SymmetricState::new(long).handshake_hash(),
            <[u8; 32]>::from(Sha256::digest(long))
        );
    }
}
