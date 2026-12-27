use paseo_relay::{
    ClientHandshake, Error, Frame, FrameKind, KeyPair, SecurityMode, WireFrame,
    accept_daemon_hello, base64,
    channel::{ChannelEvent, NOISE_PROLOGUE, base64_byte_length},
    noise::{CipherState, DH_BYTES, HandshakeState, NOISE_MAX_MESSAGE_BYTES, NOISE_TAG_BYTES},
    protected_records::encode_protected_record,
};
use serde_json::{Value, json};

#[test]
fn hello_fields_are_validated_before_open() {
    let key = KeyPair::generate();

    let oversized = "A".repeat(base64_byte_length(NOISE_MAX_MESSAGE_BYTES as u64) as usize + 1);
    for (value, reason) in [
        (json!([]), "malformed handshake envelope"),
        (json!({"type":"e2ee_ready"}), "malformed handshake envelope"),
        (
            json!({"type":"e2ee_hello","key":"  "}),
            "malformed hello key",
        ),
        (
            json!({"type":"e2ee_hello","key":"unused","capabilities":false}),
            "malformed capabilities",
        ),
        (
            json!({"type":"e2ee_hello","key":"unused","capabilities":{"binaryCiphertext":1}}),
            "malformed capabilities",
        ),
        (
            json!({"type":"e2ee_hello","key":"unused","protected":{"v":1,"message":""}}),
            "malformed protected envelope",
        ),
        (
            json!({"type":"e2ee_hello","key":"unused","protected":{"v":1,"message":oversized}}),
            "handshake message too large",
        ),
    ] {
        let wire = WireFrame::Text(value.to_string());
        assert!(
            matches!(accept_daemon_hello(&key, SecurityMode::Legacy, &wire),Err(Error::Protocol(actual)) if actual==reason),
            "expected {reason}"
        );
    }
}

#[test]
fn old_adapter_without_opcode_recovers_legacy_text_and_binary() {
    let key = KeyPair::generate();
    let mut client = ClientHandshake::legacy(key.public_key).unwrap();
    let WireFrame::Text(text) = client.hello() else {
        panic!()
    };
    let mut value: Value = serde_json::from_str(text).unwrap();
    value.as_object_mut().unwrap().remove("capabilities");
    let hello = WireFrame::Text(value.to_string());
    assert!(client.receive_ready(&hello).unwrap().is_none());
    let (mut daemon, ready) = accept_daemon_hello(&key, SecurityMode::Legacy, &hello).unwrap();
    let mut client = client.receive_ready(&ready).unwrap().unwrap();
    assert!(!client.binary_ciphertext() && !daemon.binary_ciphertext());
    assert_eq!(client.receive(&hello).unwrap(), ChannelEvent::Ignored);
    for frame in [Frame::text("旧版"), Frame::binary([0xff, 0, 0x80])] {
        let WireFrame::Text(encoded) = client.encode(&frame).unwrap() else {
            panic!()
        };
        assert_eq!(
            encoded.len() as u64,
            client.outbound_wire_byte_length(&frame)
        );
        let lost_opcode = WireFrame::Binary(encoded.into_bytes());
        assert_eq!(
            daemon.receive(&lost_opcode).unwrap(),
            ChannelEvent::Frame(frame.clone())
        );
        let WireFrame::Text(reply) = daemon.encode(&frame).unwrap() else {
            panic!()
        };
        let raw = WireFrame::Binary(base64::decode(&reply).unwrap());
        assert_eq!(client.receive(&raw).unwrap(), ChannelEvent::Frame(frame));
    }
}

#[test]
fn invalid_input_lengths_terminate_only_the_current_handshake() {
    let key = KeyPair::generate();
    for (len, reason) in [
        (
            DH_BYTES + NOISE_TAG_BYTES - 1,
            "handshake message truncated",
        ),
        (NOISE_MAX_MESSAGE_BYTES + 1, "handshake message too large"),
    ] {
        let mut peer = HandshakeState::responder(key.clone(), NOISE_PROLOGUE, None);
        assert!(
            matches!(peer.read_message(&vec![0;len]),Err(Error::Protocol(actual)) if actual==reason)
        );
        assert!(!peer.is_complete());
        assert!(matches!(
            peer.read_message(&[]),
            Err(Error::Protocol("handshake failed"))
        ));
    }
    let mut peer = HandshakeState::responder(key.clone(), NOISE_PROLOGUE, None);
    let mut client = HandshakeState::initiator(key.public_key, NOISE_PROLOGUE, None);
    let max = vec![42; NOISE_MAX_MESSAGE_BYTES - DH_BYTES - NOISE_TAG_BYTES];
    let message = client.write_message(&max).unwrap();
    assert_eq!(message.len(), NOISE_MAX_MESSAGE_BYTES);
    assert_eq!(peer.read_message(&message).unwrap(), max);
}

#[test]
fn protected_records_require_initialized_transport_and_identity_format_v2() {
    let mut state = CipherState::new();
    assert_eq!(state.decrypt_with_ad(&[], b"pre-key").unwrap(), b"pre-key");
    assert!(matches!(
        encode_protected_record(FrameKind::Text, b"app", &mut state),
        Err(Error::Protocol("protected record requires a transport key"))
    ));
    assert_eq!(state.nonce(), 0);
    let old = json!({"v":1,"publicKeyB64":"","secretKeyB64":""});
    assert!(matches!(
        KeyPair::from_daemon_json(&old.to_string()),
        Err(Error::KeyDocument)
    ));
}
