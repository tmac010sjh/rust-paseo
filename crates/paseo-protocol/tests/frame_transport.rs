use paseo_protocol::frame_transport::{Decoder, Frame, FrameError, FrameOptions};
use serde_json::json;

const BOTH: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: true,
};
const RAW: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: false,
};
const CODEC: FrameOptions = FrameOptions {
    chunking: false,
    deflate_raw: true,
};

fn decode(
    options: FrameOptions,
    limit: usize,
    frames: impl IntoIterator<Item = Frame>,
) -> Result<Option<Frame>, FrameError> {
    let mut decoder = Decoder::new(options, limit);
    let mut result = None;
    for frame in frames {
        assert!(result.is_none());
        result = decoder.receive(frame)?.map(|m| m.decode()).transpose()?;
    }
    Ok(result)
}

fn envelope(kind: u8, flags: u8, payload: &[u8]) -> Frame {
    Frame::Binary([&[0x31, 1, kind, flags][..], payload].concat())
}

#[test]
fn validated_hello_only_selects_exact_application_offers() {
    for caps in [
        json!({}),
        json!({"frame_codecs":[]}),
        json!({"frame_codecs":["DEFLATE-RAW","unknown"]}),
        json!({"binaryCiphertext":true,"frameCodecs":["deflate-raw"],"binary_chunking_v1":1}),
    ] {
        assert_eq!(FrameOptions::from_hello(&caps), FrameOptions::default());
    }
    assert_eq!(
        FrameOptions::from_hello(&json!({"binary_chunking_v1":true})),
        RAW
    );
    assert_eq!(
        FrameOptions::from_hello(&json!({"frame_codecs":["other","deflate-raw","deflate-raw"]})),
        CODEC
    );
    for invalid in [json!(true), json!(null), json!([""]), json!([1])] {
        let hello = json!({"type":"hello","protocolVersion":1,"clientType":"cli","clientId":"test","capabilities":{"frame_codecs":invalid}});
        assert!(paseo_protocol::decode_client(hello.to_string().as_bytes()).is_err());
    }
}

#[test]
fn encoding_threshold_counts_utf8_and_reverts_when_compression_does_not_pay() {
    let text = "🦀".repeat(255) + "abc";
    let mut plain = BOTH.encode(Frame::Text(text.clone()), 1024, 1024).unwrap();
    assert_eq!(plain.next(), Some(Frame::Text(text)));
    assert!(plain.next().is_none());
    let text = "🦀".repeat(256);
    let frames: Vec<_> = CODEC
        .encode(Frame::Text(text.clone()), 5, 1024)
        .unwrap()
        .collect();
    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0].as_bytes()[..4], &[0x31, 1, 0, 7]);
    assert_eq!(
        decode(CODEC, 1024, frames).unwrap(),
        Some(Frame::Text(text))
    );
    let mut seed = 123u32;
    let noise: Vec<_> = (0..1024)
        .map(|_| {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            (seed >> 24) as u8
        })
        .collect();
    let mut frames = BOTH
        .encode(Frame::Binary(noise.clone()), 1024, 1024)
        .unwrap();
    assert_eq!(frames.next(), Some(Frame::Binary(noise)));
    assert!(frames.next().is_none());
}

#[test]
fn raw_and_compressed_messages_split_at_the_payload_boundary_then_decode_once() {
    for (options, kind, flags, message) in [
        (RAW, 0, 0, Frame::Text("x中🦀".repeat(240))),
        (BOTH, 1, 4, Frame::Binary([0, 0xff, 0, 1].repeat(900))),
        (BOTH, 0, 4, Frame::Text("🦀".repeat(400))),
    ] {
        let original = message.as_bytes().to_vec();
        let frames: Vec<_> = options.encode(message, 9, 4096).unwrap().collect();
        assert!(frames.len() >= 3);
        for (index, frame) in frames.iter().enumerate() {
            assert!(matches!(frame, Frame::Binary(_)));
            let last = index == frames.len() - 1;
            let want = flags | u8::from(index == 0) | (u8::from(last) << 1);
            assert_eq!(&frame.as_bytes()[..4], &[0x31, 1, kind, want]);
            assert!(if last {
                (5..=9).contains(&frame.as_bytes().len())
            } else {
                frame.as_bytes().len() == 9
            });
        }
        let message = decode(options, 4096, frames).unwrap().unwrap();
        assert_eq!(message.as_bytes(), original);
        assert_eq!(matches!(message, Frame::Binary(_)), kind == 1);
    }
    for frame in [
        Frame::Text("1".into()),
        Frame::Binary(vec![]),
        Frame::Binary(b"{\"type\":\"ping\"}".to_vec()),
    ] {
        let kind = matches!(frame, Frame::Binary(_));
        let message = decode(BOTH, 128, [frame]).unwrap().unwrap();
        assert_eq!(matches!(message, Frame::Binary(_)), kind);
    }
}

#[test]
fn malformed_headers_unnegotiated_encoding_and_inconsistent_sequences_fail() {
    for wire in [
        vec![0x31],
        vec![0x31, 1, 0, 3],
        vec![0x31, 2, 0, 3, 0],
        vec![0x31, 1, 2, 3, 0],
        vec![0x31, 1, 1, 8, 0],
    ] {
        assert_eq!(
            decode(BOTH, 32, [Frame::Binary(wire)]),
            Err(FrameError::Header)
        );
    }
    for (opts, flags) in [
        (FrameOptions::default(), 3),
        (RAW, 7),
        (CODEC, 3),
        (CODEC, 5),
    ] {
        assert_eq!(
            decode(opts, 32, [envelope(0, flags, &[1])]),
            Err(FrameError::NotNegotiated)
        );
    }
    assert_eq!(
        decode(BOTH, 32, [envelope(0, 2, b"x")]),
        Err(FrameError::Sequence)
    );
    for next in [
        envelope(0, 1, b"x"),
        envelope(1, 2, b"x"),
        envelope(0, 6, b"x"),
        envelope(0, 7, b"x"),
        Frame::Binary(vec![1]),
        Frame::Text("x".into()),
    ] {
        assert_eq!(
            decode(BOTH, 32, [envelope(0, 1, b"a"), next]),
            Err(FrameError::Sequence)
        );
    }
    assert_eq!(
        decode(BOTH, 32, [envelope(0, 3, &[0xff])]),
        Err(FrameError::InvalidText)
    );
    let invalid = miniz_oxide::deflate::compress_to_vec(&[0xff], 4);
    assert_eq!(
        decode(BOTH, 32, [envelope(0, 7, &invalid)]),
        Err(FrameError::InvalidText)
    );
    assert_eq!(
        decode(BOTH, 32, [envelope(1, 7, &invalid)]).unwrap(),
        Some(Frame::Binary(vec![0xff]))
    );
}

#[test]
fn bounded_assembly_and_inflate_reject_truncation_and_excess_output() {
    assert!(BOTH.encode(Frame::Binary(vec![0; 33]), 16, 32).is_err());
    assert!(BOTH.encode(Frame::Binary(vec![]), 4, 32).is_err());
    assert_eq!(
        decode(BOTH, 3, [Frame::Text("🦀".into())]),
        Err(FrameError::Budget)
    );
    for bit in [0, 4] {
        assert_eq!(
            decode(
                BOTH,
                3,
                [envelope(0, 1 | bit, b"ab"), envelope(0, 2 | bit, b"cd")]
            ),
            Err(FrameError::Budget)
        );
    }
    let data = vec![0; 1024 * 1024];
    let compressed = miniz_oxide::deflate::compress_to_vec(&data, 4);
    for bad in [&[0xff][..], &compressed[..compressed.len() - 2]] {
        assert_eq!(
            decode(BOTH, data.len(), [envelope(1, 7, bad)]),
            Err(FrameError::InvalidDeflate)
        );
    }
    assert!(decode(BOTH, data.len() - 1, [envelope(1, 7, &compressed)]).is_err());
    assert_eq!(
        decode(BOTH, data.len(), [envelope(1, 7, &compressed)]).unwrap(),
        Some(Frame::Binary(data))
    );
}
