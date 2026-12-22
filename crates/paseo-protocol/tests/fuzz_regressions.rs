//! Deterministic, bounded property-style regression tests for hostile wire inputs.
//! The generator intentionally uses no third-party RNG so `--offline --locked`
//! produces the same corpus on every run.
use paseo_protocol::frame_transport::{Decoder, Frame, FrameOptions};
use paseo_protocol::{decode_client, decode_daemon, encode_client, encode_daemon};
use serde_json::json;
use std::panic::{AssertUnwindSafe, catch_unwind};

const JSON_INPUT_LIMIT: usize = 4096;
const FRAME_MESSAGE_LIMIT: usize = 4096;
const CASES: usize = 4096;

/// Small xorshift generator: stable across platforms and Rust versions.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn byte(&mut self) -> u8 {
        self.next() as u8
    }

    fn range(&mut self, upper: usize) -> usize {
        (self.next() as usize) % upper
    }
}

fn assert_no_panic<T>(case: &str, operation: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(operation))
        .unwrap_or_else(|_| panic!("protocol operation panicked for {case}"))
}

fn check_client(bytes: &[u8], case: &str) {
    let decoded = assert_no_panic(case, || decode_client(bytes));
    if let Ok(message) = decoded {
        let encoded = encode_client(&message).expect("decoded client message must re-encode");
        assert!(
            encoded.len() <= bytes.len().saturating_mul(2).max(JSON_INPUT_LIMIT * 2),
            "client encoding exceeded its input-relative budget"
        );
        let decoded_again = decode_client(&encoded).expect("canonical client message must decode");
        assert_eq!(
            decoded_again, message,
            "client codec is not a stable round trip"
        );
    }
}

fn check_daemon(bytes: &[u8], case: &str) {
    let decoded = assert_no_panic(case, || decode_daemon(bytes));
    if let Ok(message) = decoded {
        let encoded = encode_daemon(&message).expect("decoded daemon message must re-encode");
        assert!(
            encoded.len() <= bytes.len().saturating_mul(2).max(JSON_INPUT_LIMIT * 2),
            "daemon encoding exceeded its input-relative budget"
        );
        let decoded_again = decode_daemon(&encoded).expect("canonical daemon message must decode");
        assert_eq!(
            decoded_again, message,
            "daemon codec is not a stable round trip"
        );
    }
}

#[test]
fn fixed_seed_arbitrary_json_bytes_never_panic_or_break_successful_round_trips() {
    let mut rng = Rng(0x5eed_21f0_0dd5_cafe);
    for case in 0..CASES {
        let len = rng.range(JSON_INPUT_LIMIT + 1);
        let mut bytes = Vec::with_capacity(len);
        for _ in 0..len {
            bytes.push(rng.byte());
        }
        check_client(&bytes, &format!("client random bytes case {case}"));
        check_daemon(&bytes, &format!("daemon random bytes case {case}"));
    }
}

#[test]
fn deterministic_valid_mutations_and_all_truncation_points_are_panic_free() {
    let seeds: &[&[u8]] = &[
        br#"{"type":"hello","clientId":"property-cli","clientType":"cli","protocolVersion":1}"#,
        br#"{"type":"ping"}"#,
        br#"{"type":"pong"}"#,
        br#"{"type":"session","message":{"type":"project.list.request","requestId":"fuzz-1"}}"#,
        br#"{"type":"session","message":{"type":"project.list.response","payload":{"projects":[],"requestId":"fuzz-2"}}}"#,
    ];
    let mut rng = Rng(0x0dd5_cafe_7a11_2026);
    for (seed_index, seed) in seeds.iter().enumerate() {
        for prefix in 0..seed.len() {
            check_client(
                &seed[..prefix],
                &format!("client truncation {seed_index}:{prefix}"),
            );
            check_daemon(
                &seed[..prefix],
                &format!("daemon truncation {seed_index}:{prefix}"),
            );
        }
        for mutation in 0..256 {
            let mut bytes = seed.to_vec();
            match mutation % 4 {
                0 => {
                    let index = rng.range(bytes.len());
                    let bit = rng.range(8);
                    bytes[index] ^= 1 << bit;
                }
                1 => bytes.insert(rng.range(bytes.len() + 1), rng.byte()),
                2 if !bytes.is_empty() => {
                    bytes.remove(rng.range(bytes.len()));
                }
                _ => bytes.extend_from_slice(&[0xff, 0x00, b'{']),
            }
            check_client(&bytes, &format!("client mutation {seed_index}:{mutation}"));
            check_daemon(&bytes, &format!("daemon mutation {seed_index}:{mutation}"));
        }
    }
}

#[test]
fn oversized_unicode_deep_json_and_unknown_fields_have_explicit_safe_outcomes() {
    let huge_hello = format!(
        r#"{{"type":"hello","clientId":"{}","clientType":"cli","protocolVersion":1}}"#,
        "界😀".repeat(80_000)
    );
    // The upstream schema intentionally has no maximum for clientId. Keep the
    // generated allocation explicit and bound canonical output relative to it.
    assert!(huge_hello.len() < 1_000_000);
    check_client(huge_hello.as_bytes(), "oversized unicode hello field");
    check_daemon(
        huge_hello.as_bytes(),
        "oversized unicode daemon-shaped input",
    );

    let oversized_constrained_field = json!({
        "type":"session", "message":{
            "type":"hosts.update.request", "requestId":"r", "registrationId":"h",
            "patch":{"label":"x".repeat(257)}
        }
    });
    assert!(decode_client(oversized_constrained_field.to_string().as_bytes()).is_err());

    for depth in [128, 256, 1024] {
        let nested = format!(
            "{{\"type\":\"hello\",\"clientId\":\"x\",\"clientType\":\"cli\",\"protocolVersion\":1,\"future\":{}}}",
            "[".repeat(depth) + "0" + &"]".repeat(depth)
        );
        assert!(nested.len() < JSON_INPUT_LIMIT * 2);
        check_client(
            nested.as_bytes(),
            &format!("deep nested JSON depth {depth}"),
        );
        check_daemon(
            nested.as_bytes(),
            &format!("deep nested JSON depth {depth}"),
        );
    }

    let future = json!({
        "type":"hello", "clientId":"property-cli", "clientType":"cli", "protocolVersion":1,
        "future_extension":{"opaque":[true, null, {"version":999}]}
    });
    let parsed = decode_client(future.to_string().as_bytes()).unwrap();
    let canonical = serde_json::to_value(parsed).unwrap();
    assert!(canonical.get("future_extension").is_none());
}

#[test]
fn arbitrary_and_malformed_binary_frames_never_panic_or_escape_the_message_budget() {
    let options = FrameOptions {
        chunking: true,
        deflate_raw: true,
    };
    let mut rng = Rng(0xf00d_baad_1234_5678);
    for case in 0..CASES {
        let len = rng.range(FRAME_MESSAGE_LIMIT + 1);
        let mut bytes = Vec::with_capacity(len);
        for _ in 0..len {
            bytes.push(rng.byte());
        }
        // Force a mixture of ordinary binary messages and frame-envelope headers.
        if case % 2 == 0 && bytes.len() >= 4 {
            bytes[..4].copy_from_slice(&[0x31, rng.byte(), rng.byte() & 1, rng.byte()]);
        }
        let mut decoder = Decoder::new(options, FRAME_MESSAGE_LIMIT);
        let result = assert_no_panic(&format!("frame bytes case {case}"), || {
            decoder.receive(Frame::Binary(bytes))
        });
        if let Ok(Some(inbound)) = result {
            let frame = assert_no_panic(&format!("frame decode case {case}"), || inbound.decode());
            if let Ok(frame) = frame {
                assert!(frame.as_bytes().len() <= FRAME_MESSAGE_LIMIT);
            }
        }
    }
}

#[test]
fn fixed_seed_frame_sequences_reject_inconsistency_without_panicking() {
    let options = FrameOptions {
        chunking: true,
        deflate_raw: true,
    };
    let mut rng = Rng(0xface_feed_9921_10cc);
    for case in 0..2048 {
        let mut decoder = Decoder::new(options, FRAME_MESSAGE_LIMIT);
        let count = 1 + rng.range(4);
        for part in 0..count {
            let payload_len = 1 + rng.range(32);
            let mut wire = vec![0x31, 1, rng.byte() & 1, rng.byte() & 7];
            wire.extend((0..payload_len).map(|_| rng.byte()));
            // Add valid-looking start/end boundaries as well as random flag patterns.
            if case % 3 == 0 {
                wire[3] = u8::from(part == 0) | (u8::from(part + 1 == count) << 1);
            }
            let result = assert_no_panic(&format!("frame sequence {case}:{part}"), || {
                decoder.receive(Frame::Binary(wire))
            });
            match result {
                Ok(Some(inbound)) => {
                    let _ =
                        assert_no_panic(&format!("frame sequence decode {case}:{part}"), || {
                            inbound.decode()
                        });
                    break;
                }
                Ok(None) => {}
                Err(_) => break,
            }
        }
    }
}

#[test]
fn utf8_truncation_invalid_versions_and_deflate_bombs_fail_closed() {
    let options = FrameOptions {
        chunking: true,
        deflate_raw: true,
    };
    for wire in [
        vec![0x31, 1, 0, 3, 0xff],
        vec![0x31, 2, 0, 3, b'x'],
        vec![0x31, 1, 0, 3, 0xf0, 0x9f],
        vec![0x31, 1, 0, 7, 0xff],
    ] {
        let mut decoder = Decoder::new(options, FRAME_MESSAGE_LIMIT);
        let result = decoder.receive(Frame::Binary(wire));
        if let Ok(Some(inbound)) = result {
            assert!(inbound.decode().is_err());
        }
    }
    let oversized = Frame::Text("x".repeat(FRAME_MESSAGE_LIMIT + 1));
    let mut decoder = Decoder::new(options, FRAME_MESSAGE_LIMIT);
    assert!(decoder.receive(oversized).is_err());

    for invalid in [
        &b"{\"type\":\"hello\",\"clientId\":\"x\",\"clientType\":\"cli\",\"protocolVersion\":1"[..],
        &b"{\"type\":\"hello\",\"clientId\":\"x\",\"clientType\":\"cli\",\"protocolVersion\":1}\xff"[..],
    ] {
        check_client(invalid, "invalid UTF-8 or truncated JSON");
        check_daemon(invalid, "invalid UTF-8 or truncated JSON");
    }
}
