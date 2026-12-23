use paseo_relay::{channel::*, noise::HandshakeState, protected_records::*, *};
use serde_json::{Value, json};

fn protected_pair(binary: bool) -> (EncryptedChannel, EncryptedChannel, WireFrame, WireFrame) {
    assert!(binary);
    let key = KeyPair::from_secret([11; 32]);
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    let (daemon, ready) =
        accept_daemon_hello(&key, SecurityMode::Protected, client.hello()).unwrap();
    let endpoint = client.receive_ready(&ready).unwrap().unwrap();
    (endpoint, daemon, client.hello().clone(), ready)
}

#[test]
fn c2_typed_text_uses_identical_wire_budget_and_nonce_sequence() {
    for legacy in [false, true] {
        let key = KeyPair::from_secret([42; 32]);
        let mut handshake = if legacy {
            ClientHandshake::legacy(key.public_key)
        } else {
            ClientHandshake::new(key.public_key, SecurityMode::Protected)
        }
        .unwrap();
        let (mut daemon, ready) =
            accept_daemon_hello(&key, SecurityMode::Legacy, handshake.hello()).unwrap();
        let mut client = handshake.receive_ready(&ready).unwrap().unwrap();
        assert!(
            client.outbound_wire_byte_length_for(FrameKind::Text, usize::MAX) >= usize::MAX as u64
        );
        for text in ["", "中🦀 null", &"x".repeat(MAX_CHUNK_DATA_BYTES * 2 + 1)] {
            let frame = Frame::text(text);
            let length = client.outbound_wire_byte_length_for(FrameKind::Text, text.len());
            assert_eq!(length, client.outbound_wire_byte_length(&frame));
            let wire = client.encode_text(text).unwrap();
            assert_eq!(matches!(wire, WireFrame::Binary(_)), !legacy);
            assert_eq!(wire.byte_length() as u64, length);
            assert_eq!(daemon.receive(&wire).unwrap(), ChannelEvent::Frame(frame));
            let reply = daemon.encode_text(text).unwrap();
            assert_eq!(
                client.receive(&reply).unwrap(),
                ChannelEvent::Frame(Frame::text(text))
            );
        }
        client.close(1000, "done");
        assert!(client.encode_text("after close").is_err());
    }
}

#[test]
fn protected_endpoints_preserve_frame_kind_and_wire_length() {
    let (mut client, mut daemon, _, _) = protected_pair(true);
    assert_eq!(client.security_mode(), SecurityMode::Protected);
    for frame in [
        Frame::text(""),
        Frame::text("中文 🦀\n"),
        Frame::binary(b"valid utf8 binary".to_vec()),
        Frame::binary(vec![255; MAX_CHUNK_DATA_BYTES * 2 + 1]),
    ] {
        let wire = client.encode(&frame).unwrap();
        assert_eq!(
            wire.byte_length() as u64,
            client.outbound_wire_byte_length(&frame)
        );
        assert!(matches!(wire, WireFrame::Binary(_)));
        assert_eq!(
            daemon.receive(&wire).unwrap(),
            ChannelEvent::Frame(frame.clone())
        );
        let wire = daemon.encode(&frame).unwrap();
        assert_eq!(client.receive(&wire).unwrap(), ChannelEvent::Frame(frame));
    }
}

#[test]
fn protected_retry_is_exact_and_does_not_reset_counters() {
    let (mut client, mut daemon, hello, ready) = protected_pair(true);
    let wire = client.encode(&Frame::text("before retry")).unwrap();
    daemon.receive(&wire).unwrap();
    assert_eq!(
        daemon.receive(&hello).unwrap(),
        ChannelEvent::Reply(ready.clone())
    );
    assert_eq!(client.receive(&ready).unwrap(), ChannelEvent::Ignored);
    let wire = client.encode(&Frame::text("after retry")).unwrap();
    daemon.receive(&wire).unwrap();
    let WireFrame::Text(text) = hello else {
        panic!()
    };
    // Even identical JSON semantics are a changed transcript.
    assert!(
        daemon
            .receive(&WireFrame::Text(format!(" {text}")))
            .is_err()
    );
    assert_eq!(daemon.close_info().unwrap().code, 1008);
    assert!(!daemon.is_open());
    assert!(daemon.encode(&Frame::text("closed")).is_err());
}

#[test]
fn record_failures_close_with_role_specific_code() {
    for target_client in [true, false] {
        let (mut client, mut daemon, _, _) = protected_pair(true);
        let endpoint = if target_client {
            &mut client
        } else {
            &mut daemon
        };
        assert!(endpoint.receive(&WireFrame::Binary(vec![0; 24])).is_err());
        assert_eq!(
            endpoint.close_info().unwrap().code,
            if target_client { 4003 } else { 1011 }
        );
        assert!(
            endpoint
                .receive(&WireFrame::Text("ignored once closed".into()))
                .is_err()
        );
    }
    let (mut client, mut daemon, _, _) = protected_pair(true);
    let record = client.encode(&Frame::text("unique")).unwrap();
    daemon.receive(&record).unwrap();
    assert!(daemon.receive(&record).is_err());
    assert!(!daemon.is_open());
}

#[test]
fn wire_corruption_and_out_of_order_records_permanently_close_channel() {
    for damaged in [
        WireFrame::Text("%%%not-base64%%%".into()),
        WireFrame::Text("AAAA".into()),
    ] {
        let (_, mut daemon, _, _) = protected_pair(true);
        assert!(daemon.receive(&damaged).is_err());
        assert!(!daemon.is_open());
        assert!(daemon.receive(&damaged).is_err());
    }

    let (mut client, mut daemon, _, _) = protected_pair(true);
    let mut tampered = client.encode(&Frame::text("authenticated")).unwrap();
    let WireFrame::Binary(bytes) = &mut tampered else {
        panic!("protected endpoint should use binary wire");
    };
    *bytes.last_mut().unwrap() ^= 0x80; // authenticated ciphertext/MAC corruption
    assert!(daemon.receive(&tampered).is_err());
    assert!(!daemon.is_open());

    let (mut client, mut daemon, _, _) = protected_pair(true);
    let earlier = client.encode(&Frame::text("first nonce")).unwrap();
    let later = client.encode(&Frame::text("second nonce")).unwrap();
    assert!(daemon.receive(&later).is_err());
    assert!(!daemon.is_open());
    assert!(daemon.receive(&earlier).is_err());
}

#[test]
fn replayed_accepted_record_closes_channel_in_both_directions() {
    // Legacy XSalsa20 boxes use random nonces and, like upstream
    // secure-channel.js, carry no replay protection; Protected minimum mode
    // refuses that downgrade. Noise records must reject replays outright.
    {
        let (mut client, mut daemon, _, _) = protected_pair(true);

        let to_daemon = client.encode(&Frame::text("once")).unwrap();
        let next_to_daemon = client.encode(&Frame::text("after replay")).unwrap();
        assert_eq!(
            daemon.receive(&to_daemon).unwrap(),
            ChannelEvent::Frame(Frame::text("once"))
        );
        assert!(daemon.receive(&to_daemon).is_err());
        assert!(!daemon.is_open());
        // The failed replay poisons the channel; the next genuine record is
        // not delivered either.
        assert!(daemon.receive(&next_to_daemon).is_err());

        let (mut client, mut daemon, _, _) = protected_pair(true);
        let to_client = daemon.encode(&Frame::text("reply")).unwrap();
        assert_eq!(
            client.receive(&to_client).unwrap(),
            ChannelEvent::Frame(Frame::text("reply"))
        );
        assert!(client.receive(&to_client).is_err());
        assert!(!client.is_open());
    }
}

#[test]
fn reconnect_uses_fresh_noise_keys_and_rejects_old_session_records() {
    let (mut old_client, _old_daemon, _, _) = protected_pair(true);
    let old_record = old_client
        .encode(&Frame::text("from old connection"))
        .unwrap();

    let (mut new_client, mut new_daemon, _, _) = protected_pair(true);
    let fresh = new_client.encode(&Frame::text("new connection")).unwrap();
    assert_eq!(
        new_daemon.receive(&fresh).unwrap(),
        ChannelEvent::Frame(Frame::text("new connection"))
    );
    assert!(new_daemon.receive(&old_record).is_err());
    assert!(!new_daemon.is_open());
}

#[test]
fn plaintext_and_invalid_utf8_are_fatal() {
    let key = KeyPair::from_secret([9; 32]);
    for plain in ["{}", "{broken", r#"{"type":"app"}"#] {
        let (_, mut daemon, _, _) = protected_pair(true);
        assert!(daemon.receive(&WireFrame::Text(plain.into())).is_err());
    }
    let mut noise = HandshakeState::initiator(key.public_key, NOISE_PROLOGUE, None);
    let msg = noise.write_message(&[1, 0]).unwrap();
    let hello=WireFrame::Text(json!({"type":"e2ee_hello","key":"route","protected":{"v":1,"message":paseo_relay::base64::encode(&msg)}}).to_string());
    let (mut daemon, ready) = accept_daemon_hello(&key, SecurityMode::Protected, &hello).unwrap();
    let WireFrame::Text(text) = ready else {
        panic!()
    };
    let val: Value = serde_json::from_str(&text).unwrap();
    noise
        .read_message(
            &paseo_relay::base64::decode(val["protected"]["message"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
    let mut keys = noise.split().unwrap();
    let record = encode_protected_record(FrameKind::Text, &[255], &mut keys.send).unwrap();
    assert!(
        daemon
            .receive(&WireFrame::Text(paseo_relay::base64::encode(&record)))
            .is_err()
    );
    assert!(!daemon.is_open());
}

#[test]
fn absent_protected_can_fallback_but_invalid_protected_never_can() {
    let key = KeyPair::generate();
    let legacy = ClientHandshake::legacy(key.public_key).unwrap();
    let rejected = accept_daemon_hello(&key, SecurityMode::Protected, legacy.hello());
    assert!(matches!(rejected, Err(Error::Rejected { code: 1008, .. })));
    for bad in [
        Value::Null,
        json!({}),
        json!({"v":2,"message":"AAAA"}),
        json!({"v":1,"message":"!!!!"}),
        json!({"v":1,"message":paseo_relay::base64::encode(&[0;50])}),
    ] {
        let WireFrame::Text(text) = legacy.hello() else {
            panic!()
        };
        let mut val: Value = serde_json::from_str(text).unwrap();
        val["protected"] = bad.clone();
        assert!(
            accept_daemon_hello(
                &key,
                SecurityMode::Legacy,
                &WireFrame::Text(val.to_string())
            )
            .is_err()
        );
        let mut client = ClientHandshake::new(key.public_key, SecurityMode::Legacy).unwrap();
        let ready = WireFrame::Text(json!({"type":"e2ee_ready","protected":bad}).to_string());
        assert!(client.receive_ready(&ready).is_err());
        assert!(
            client
                .receive_ready(&WireFrame::Text(r#"{"type":"e2ee_ready"}"#.into()))
                .is_err()
        );
    }
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Protected).unwrap();
    assert!(
        client
            .receive_ready(&WireFrame::Text("unrelated".into()))
            .unwrap()
            .is_none()
    );
    assert!(
        client
            .receive_ready(&WireFrame::Binary(vec![]))
            .unwrap()
            .is_none()
    );
    assert!(
        client
            .receive_ready(&WireFrame::Text(r#"{"type":"e2ee_ready"}"#.into()))
            .is_err()
    );
    let mut client = ClientHandshake::new(key.public_key, SecurityMode::Legacy).unwrap();
    let WireFrame::Text(text) = client.hello() else {
        panic!()
    };
    let mut value: Value = serde_json::from_str(text).unwrap();
    value.as_object_mut().unwrap().remove("protected");
    let (mut daemon, ready) = accept_daemon_hello(
        &key,
        SecurityMode::Legacy,
        &WireFrame::Text(value.to_string()),
    )
    .unwrap();
    let mut client = client.receive_ready(&ready).unwrap().unwrap();
    assert_eq!(client.security_mode(), SecurityMode::Legacy);
    let wire = client.encode(&Frame::text("compatible")).unwrap();
    assert_eq!(
        daemon.receive(&wire).unwrap(),
        ChannelEvent::Frame(Frame::text("compatible"))
    );
}

#[test]
fn legacy_retry_and_negotiated_binary() {
    let key = KeyPair::generate();
    let mut client = ClientHandshake::legacy(key.public_key).unwrap();
    let (mut daemon, ready) =
        accept_daemon_hello(&key, SecurityMode::Legacy, client.hello()).unwrap();
    assert_eq!(
        daemon.receive(client.hello()).unwrap(),
        ChannelEvent::Reply(ready.clone())
    );
    let mut client = client.receive_ready(&ready).unwrap().unwrap();
    for frame in [
        Frame::binary(b"utf8 must stay binary".to_vec()),
        Frame::text("text"),
        Frame::binary(vec![255]),
    ] {
        let wire = client.encode(&frame).unwrap();
        assert_eq!(
            matches!(wire, WireFrame::Binary(_)),
            frame.kind == FrameKind::Binary
        );
        assert_eq!(
            wire.byte_length() as u64,
            client.outbound_wire_byte_length(&frame)
        );
        assert_eq!(daemon.receive(&wire).unwrap(), ChannelEvent::Frame(frame));
    }
    let different = ClientHandshake::legacy(key.public_key).unwrap();
    assert!(daemon.receive(different.hello()).is_err());
    assert_eq!(daemon.close_info().unwrap().code, 1008);
}

#[test]
fn authenticated_params_override_outer_capabilities() {
    let key = KeyPair::generate();
    for payload in [vec![], vec![2, 0], vec![1, 2], vec![1, 0, 0]] {
        let mut noise = HandshakeState::initiator(key.public_key, NOISE_PROLOGUE, None);
        let msg = noise.write_message(&payload).unwrap();
        let hello=WireFrame::Text(json!({"type":"e2ee_hello","key":"route","protected":{"v":1,"message":paseo_relay::base64::encode(&msg)}}).to_string());
        assert!(accept_daemon_hello(&key, SecurityMode::Legacy, &hello).is_err());
    }
    let mut noise = HandshakeState::initiator(key.public_key, NOISE_PROLOGUE, None);
    let message = noise.write_message(&[1, 0]).unwrap();
    let hello = WireFrame::Text(json!({"type":"e2ee_hello","key":"route", "capabilities":{"binaryCiphertext":true},"protected":{"v":1,"message":paseo_relay::base64::encode(&message)}}).to_string());
    let (mut daemon, ready) = accept_daemon_hello(&key, SecurityMode::Protected, &hello).unwrap();
    let WireFrame::Text(ready) = ready else {
        panic!()
    };
    let value: Value = serde_json::from_str(&ready).unwrap();
    let selected = noise
        .read_message(
            &paseo_relay::base64::decode(value["protected"]["message"].as_str().unwrap()).unwrap(),
        )
        .unwrap();
    assert_eq!(selected, [1, 0]);
    let binary = Frame::binary(vec![0; 16]);
    assert!(!daemon.binary_ciphertext());
    let wire = daemon.encode(&binary).unwrap();
    assert!(matches!(wire, WireFrame::Text(_)));
    assert_eq!(
        wire.byte_length() as u64,
        daemon.outbound_wire_byte_length(&binary)
    );
}

#[test]
fn protected_records_accept_both_wire_opcodes_with_authenticated_kind() {
    let key = KeyPair::from_secret([71; 32]);
    for binary in [false, true] {
        let mut noise = HandshakeState::initiator(key.public_key, NOISE_PROLOGUE, None);
        let message = noise.write_message(&[1, u8::from(binary)]).unwrap();
        // Outer capabilities deliberately disagree with authenticated params.
        let hello = WireFrame::Text(
            json!({
                "type":"e2ee_hello", "key":"route",
                "capabilities":{"binaryCiphertext":!binary},
                "protected":{"v":1,"message":paseo_relay::base64::encode(&message)}
            })
            .to_string(),
        );
        let (mut daemon, ready) =
            accept_daemon_hello(&key, SecurityMode::Protected, &hello).unwrap();
        let WireFrame::Text(ready) = ready else {
            panic!("handshake envelopes must remain text");
        };
        let value: Value = serde_json::from_str(&ready).unwrap();
        assert_eq!(
            noise
                .read_message(
                    &paseo_relay::base64::decode(value["protected"]["message"].as_str().unwrap())
                        .unwrap()
                )
                .unwrap(),
            [1, u8::from(binary)]
        );
        let mut keys = noise.split().unwrap();
        for frame in [
            Frame::text(""),
            Frame::text("中🦀"),
            Frame::binary(b"binary despite valid UTF-8".to_vec()),
            Frame::binary(vec![255; MAX_CHUNK_DATA_BYTES + 1]),
            Frame::text("x".repeat(MAX_CHUNK_DATA_BYTES * 2 + 1)),
        ] {
            // Old Node sends text apps as Base64; new Node sends binary.
            // Both can be received on one nonce sequence, without kind inference.
            for wire_binary in [false, true] {
                let record =
                    encode_protected_record(frame.kind, &frame.data, &mut keys.send).unwrap();
                let wire = if wire_binary {
                    WireFrame::Binary(record)
                } else {
                    WireFrame::Text(paseo_relay::base64::encode(&record))
                };
                assert_eq!(
                    daemon.receive(&wire).unwrap(),
                    ChannelEvent::Frame(frame.clone())
                );
                let length = protected_record_byte_length(frame.data.len() as u64);
                let expected_length = if binary {
                    length
                } else {
                    base64_byte_length(length)
                };
                assert_eq!(daemon.outbound_wire_byte_length(&frame), expected_length);
                let wire = daemon.encode(&frame).unwrap();
                assert_eq!(matches!(wire, WireFrame::Binary(_)), binary);
                assert_eq!(wire.byte_length() as u64, expected_length);
                let record = match wire {
                    WireFrame::Binary(record) => record,
                    WireFrame::Text(text) => paseo_relay::base64::decode(&text).unwrap(),
                };
                assert_eq!(
                    decode_protected_record(&record, &mut keys.receive).unwrap(),
                    frame
                );
            }
        }
    }
}

#[test]
fn sizing_is_safe_across_chunk_boundaries() {
    assert_eq!(max_secured_plaintext_byte_length(87384), 65490);
    for wire in [
        0,
        1,
        32,
        56,
        100,
        65535,
        87384,
        87388,
        174768,
        1000000,
        u32::MAX as u64,
    ] {
        let bound = max_secured_plaintext_byte_length(wire);
        if bound > 0 {
            assert!(base64_encrypted_wire_byte_length(bound) <= wire);
            assert!(base64_byte_length(protected_record_byte_length(bound)) <= wire);
        }
    }
}
