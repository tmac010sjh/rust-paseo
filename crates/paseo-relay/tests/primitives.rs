use paseo_relay::{
    base64,
    crypto::{self, KeyPair},
    noise::*,
    protected_records::*,
};

fn cipher(nonce: u64) -> CipherState {
    let mut c = CipherState::new();
    c.initialize_key(Some([7; 32]), nonce);
    c
}

#[test]
fn keys_and_daemon_document_roundtrip() {
    let pair = KeyPair::generate();
    let json = pair.to_daemon_json().unwrap();
    let imported = KeyPair::from_daemon_json(&json).unwrap();
    assert_eq!(pair.public_key, imported.public_key);
    assert_eq!(pair.secret_key(), imported.secret_key());
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["v"],
        2
    );
    assert!(!format!("{pair:?}").contains(&*crypto::export_secret_key(pair.secret_key())));
    let mut value: serde_json::Value = serde_json::from_str(&json).unwrap();
    value["publicKeyB64"] = crypto::export_public_key(&KeyPair::generate().public_key).into();
    assert!(KeyPair::from_daemon_json(&value.to_string()).is_err());
    for invalid in [
        "",
        "AA==",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        " AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAB=",
    ] {
        assert!(crypto::import_public_key(invalid).is_err());
    }
    assert!(KeyPair::from_daemon_json(r#"{"v":1}"#).is_err());
}

#[test]
fn low_order_dh_and_legacy_box() {
    let a = KeyPair::generate();
    let b = KeyPair::generate();
    for public in [[0; 32], {
        let mut b = [0; 32];
        b[0] = 1;
        b
    }] {
        assert!(crypto::derive_shared_key(a.secret_key(), &public).is_err());
    }
    let ab = crypto::derive_shared_key(a.secret_key(), &b.public_key).unwrap();
    let ba = crypto::derive_shared_key(b.secret_key(), &a.public_key).unwrap();
    assert_eq!(ab.as_bytes(), ba.as_bytes());
    let msg = b"hello \0 binary \xff";
    let first = crypto::encrypt(&ab, msg).unwrap();
    let second = crypto::encrypt(&ab, msg).unwrap();
    assert_ne!(first, second);
    assert_eq!(first.len(), msg.len() + 40);
    assert_eq!(crypto::decrypt(&ba, &first).unwrap(), msg);
    let mut tampered = first;
    tampered[25] ^= 1;
    assert!(crypto::decrypt(&ba, &tampered).is_err());
    assert!(crypto::decrypt(&ba, &[0; 39]).is_err());
}

#[test]
fn wire_base64_normalization() {
    let bytes = [255, 255, 251, 0];
    let canonical = base64::encode(&bytes);
    let url = canonical
        .replace('+', "-")
        .replace('/', "_")
        .trim_end_matches('=')
        .to_string();
    assert_eq!(base64::decode(&format!(" \n{url}\t")).unwrap(), bytes);
    assert!(base64::decode_canonical(&url).is_err());
    assert!(base64::decode("!").is_err());
    assert_eq!(base64::decode("AB==").unwrap(), [0]);
    assert!(base64::decode_canonical("AB==").is_err());
}

#[test]
fn cipher_authentication_nonce_replay_and_exhaustion() {
    let mut send = cipher(0);
    let mut recv = cipher(0);
    let encrypted = send.encrypt_with_ad(b"ad", b"plaintext").unwrap();
    assert!(recv.decrypt_with_ad(b"wrong ad", &encrypted).is_err());
    assert_eq!(recv.nonce(), 0);
    assert_eq!(
        recv.decrypt_with_ad(b"ad", &encrypted).unwrap(),
        b"plaintext"
    );
    assert!(recv.decrypt_with_ad(b"ad", &encrypted).is_err());
    assert_eq!(recv.nonce(), 1);
    let mut send = cipher(u64::MAX - 1);
    let mut recv = cipher(u64::MAX - 1);
    let last = send.encrypt_with_ad(&[], b"last").unwrap();
    assert_eq!(recv.decrypt_with_ad(&[], &last).unwrap(), b"last");
    assert!(send.encrypt_with_ad(&[], &[]).is_err());
    assert!(recv.decrypt_with_ad(&[], &last).is_err());
    let mut empty = CipherState::new();
    assert_eq!(
        empty.encrypt_with_ad(b"ignored", b"clear").unwrap(),
        b"clear"
    );
    assert_eq!(empty.nonce(), 0);
    send.clear();
    assert!(!send.has_key());
}

#[test]
fn protected_record_exhaustion_mid_record_cannot_reuse_nonce() {
    let mut sender = cipher(u64::MAX - 1);
    let frame = vec![b'x'; MAX_CHUNK_DATA_BYTES + 1];

    // The first chunk consumes the final usable nonce. The second chunk cannot
    // wrap the counter, and the partially built record is never returned.
    assert!(encode_protected_record(FrameKind::Binary, &frame, &mut sender).is_err());
    assert_eq!(sender.nonce(), u64::MAX);
    assert!(sender.has_key());
    assert!(sender.encrypt_with_ad(&[], b"retry").is_err());
    assert_eq!(sender.nonce(), u64::MAX);
}

fn handshake() -> (HandshakeState, HandshakeState) {
    let static_key = KeyPair::from_secret([1; 32]);
    let initiator = HandshakeState::initiator(
        static_key.public_key,
        b"paseo-relay-e2ee/1",
        Some(KeyPair::from_secret([2; 32])),
    );
    let responder = HandshakeState::responder(
        static_key,
        b"paseo-relay-e2ee/1",
        Some(KeyPair::from_secret([3; 32])),
    );
    (initiator, responder)
}

#[test]
fn nk_turns_hash_and_directional_keys() {
    let (mut i, mut r) = handshake();
    assert!(i.split().is_err());
    assert!(r.write_message(b"out of turn").is_err());
    let msg1 = i.write_message(&[1, 1]).unwrap();
    assert_eq!(msg1.len(), 50);
    assert!(i.write_message(&[]).is_err());
    assert_eq!(r.read_message(&msg1).unwrap(), [1, 1]);
    let msg2 = r.write_message(b"selected").unwrap();
    assert_eq!(i.read_message(&msg2).unwrap(), b"selected");
    assert_eq!(i.handshake_hash(), r.handshake_hash());
    let mut ik = i.split().unwrap();
    let mut rk = r.split().unwrap();
    assert!(i.split().is_err());
    assert!(i.read_message(&msg2).is_err());
    assert_eq!(
        rk.receive
            .decrypt_with_ad(&[], &ik.send.encrypt_with_ad(&[], b"one").unwrap())
            .unwrap(),
        b"one"
    );
    assert_eq!(
        ik.receive
            .decrypt_with_ad(&[], &rk.send.encrypt_with_ad(&[], b"two").unwrap())
            .unwrap(),
        b"two"
    );
}

#[test]
fn handshake_rejects_wrong_identity_tamper_prologue_and_low_order() {
    for mode in 0..4 {
        let (mut i, mut r) = handshake();
        if mode == 0 {
            r = HandshakeState::responder(
                KeyPair::from_secret([4; 32]),
                b"paseo-relay-e2ee/1",
                None,
            );
        }
        if mode == 1 {
            r = HandshakeState::responder(KeyPair::from_secret([1; 32]), b"wrong prologue", None);
        }
        let mut msg = i.write_message(&[1, 1]).unwrap();
        if mode == 2 {
            msg[49] ^= 1;
        }
        if mode == 3 {
            msg[..32].fill(0);
        }
        assert!(r.read_message(&msg).is_err());
        assert!(r.read_message(&i.handshake_hash()).is_err());
        assert!(r.write_message(&[]).is_err());
    }
    let (mut i, mut r) = handshake();
    assert!(
        i.write_message(&vec![0; NOISE_MAX_MESSAGE_BYTES - 47])
            .is_err()
    );
    let msg = i
        .write_message(&vec![0; NOISE_MAX_MESSAGE_BYTES - 48])
        .unwrap();
    assert_eq!(msg.len(), NOISE_MAX_MESSAGE_BYTES);
    assert_eq!(
        r.read_message(&msg).unwrap().len(),
        NOISE_MAX_MESSAGE_BYTES - 48
    );
}

#[test]
fn record_chunk_boundaries_and_kind() {
    for size in [
        0,
        1,
        MAX_CHUNK_DATA_BYTES - 1,
        MAX_CHUNK_DATA_BYTES,
        MAX_CHUNK_DATA_BYTES + 1,
        MAX_CHUNK_DATA_BYTES * 2,
        MAX_CHUNK_DATA_BYTES * 2 + 1,
    ] {
        for kind in [FrameKind::Text, FrameKind::Binary] {
            let bytes = vec![b'a'; size];
            let mut send = cipher(0);
            let mut recv = cipher(0);
            let record = encode_protected_record(kind, &bytes, &mut send).unwrap();
            assert_eq!(
                record.len() as u64,
                protected_record_byte_length(size as u64)
            );
            let result = decode_protected_record(&record, &mut recv).unwrap();
            assert_eq!(result, Frame { kind, data: bytes });
            assert_eq!(send.nonce(), chunk_count(size as u64));
            assert_eq!(recv.nonce(), send.nonce());
        }
    }
    assert_eq!(chunk_count(u32::MAX as u64), 65560);
    assert!(decode_protected_record(&[], &mut cipher(0)).is_err());
}

fn raw_record(chunks: &[Vec<u8>]) -> Vec<u8> {
    let mut sender = cipher(0);
    let mut out = Vec::new();
    for plain in chunks {
        let ct = sender.encrypt_with_ad(&[], plain).unwrap();
        out.extend_from_slice(&(ct.len() as u16).to_be_bytes());
        out.extend(ct);
    }
    out
}

#[test]
fn continued_chunks_cannot_change_metadata_or_chunking() {
    fn chunk(kind: u8, flags: u8, total: u32, size: usize) -> Vec<u8> {
        let mut plain = vec![kind, flags];
        plain.extend_from_slice(&total.to_be_bytes());
        plain.resize(6 + size, 42);
        plain
    }
    let total = (MAX_CHUNK_DATA_BYTES + 1) as u32;
    let good_first = chunk(1, 1, total, MAX_CHUNK_DATA_BYTES);
    let good_last = chunk(1, 2, total, 1);
    let valid = raw_record(&[good_first.clone(), good_last.clone()]);
    assert_eq!(
        decode_protected_record(&valid, &mut cipher(0))
            .unwrap()
            .data
            .len(),
        total as usize
    );
    for (first, last) in [
        (good_first.clone(), chunk(1, 3, total, 1)), // repeated FIRST
        (good_first.clone(), chunk(0, 2, total, 1)), // changed kind
        (good_first.clone(), chunk(1, 2, total + 1, 1)), // changed total
        (chunk(1, 3, total, MAX_CHUNK_DATA_BYTES), good_last.clone()), // premature FINAL
        (good_first.clone(), chunk(1, 0, total, 1)), // missing FINAL
        (
            chunk(1, 1, total, MAX_CHUNK_DATA_BYTES - 1),
            chunk(1, 2, total, 2),
        ), // re-chunked data, identical wire size
    ] {
        assert!(decode_protected_record(&raw_record(&[first, last]), &mut cipher(0)).is_err());
    }
    let split = 2 + NOISE_MAX_MESSAGE_BYTES;
    assert!(decode_protected_record(&valid[..split], &mut cipher(0)).is_err());
    assert!(decode_protected_record(&valid[split..], &mut cipher(1)).is_err());
    let mut reordered = valid[split..].to_vec();
    reordered.extend_from_slice(&valid[..split]);
    assert!(decode_protected_record(&reordered, &mut cipher(0)).is_err());
}

#[test]
fn record_rejects_authenticated_framing_attacks() {
    let invalid = [
        vec![0, 2, 0, 0, 0, 0],         // missing FIRST
        vec![0, 7, 0, 0, 0, 0],         // reserved bit
        vec![2, 3, 0, 0, 0, 0],         // unknown kind
        vec![0, 1, 0, 0, 0, 0],         // missing FINAL
        vec![0, 3, 255, 255, 255, 255], // huge allocation claim
        vec![0, 3, 0, 0, 0, 0, 9],      // unclaimed data
    ];
    for header in invalid {
        assert!(decode_protected_record(&raw_record(&[header]), &mut cipher(0)).is_err());
    }
    // Two well-authenticated one-chunk frames must not merge into one record.
    let merged = raw_record(&[vec![0, 3, 0, 0, 0, 0], vec![0, 3, 0, 0, 0, 0]]);
    assert!(decode_protected_record(&merged, &mut cipher(0)).is_err());
    // Mutations in every position reject, including the unencrypted length prefix.
    let record = encode_protected_record(FrameKind::Binary, b"secret", &mut cipher(0)).unwrap();
    for idx in 0..record.len() {
        let mut corrupt = record.clone();
        corrupt[idx] ^= 128;
        assert!(decode_protected_record(&corrupt, &mut cipher(0)).is_err());
    }
    for end in 0..record.len() {
        assert!(decode_protected_record(&record[..end], &mut cipher(0)).is_err());
    }
    let mut receiver = cipher(0);
    assert!(decode_protected_record(&record, &mut receiver).is_ok());
    assert!(decode_protected_record(&record, &mut receiver).is_err());
    assert!(!receiver.has_key());
    assert_eq!(receiver.nonce(), u64::MAX);
}
