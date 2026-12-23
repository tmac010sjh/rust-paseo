//! Bounded v0.21 message round trips, including connection-local reassembly.
use paseo_protocol::frame_transport::{
    DIRECT_FRAME_BYTES, Decoder, Frame, FrameError, FrameOptions, Inbound,
};
use serde_json::json;
use std::collections::BTreeSet;

const SEED: u32 = 0x6a09_e667;
const HEADER: usize = 4;
const LIMIT: usize = 4096;

fn negotiated() -> [FrameOptions; 4] {
    [
        (json!({}), false, false),
        (
            json!({"binary_chunking_v1":true,"frame_codecs":["unknown"]}),
            true,
            false,
        ),
        (json!({"frame_codecs":["other","deflate-raw"]}), false, true),
        (
            json!({"binary_chunking_v1":true,"frame_codecs":["deflate-raw"]}),
            true,
            true,
        ),
    ]
    .map(|(caps, chunking, deflate_raw)| {
        let options = FrameOptions::from_hello(&caps);
        assert_eq!(
            options,
            FrameOptions {
                chunking,
                deflate_raw
            },
            "{caps}"
        );
        options
    })
}

fn next(state: &mut u32) -> u32 {
    *state ^= *state << 13;
    *state ^= *state >> 17;
    *state ^= *state << 5;
    *state
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sample {
    Text,
    Binary,
    Noise,
}
use Sample::{Binary, Noise, Text};

impl Sample {
    fn frame(self, len: usize) -> Frame {
        match self {
            Text => {
                const UNIT: &str = "x界🦀";
                Frame::Text(UNIT.repeat(len / UNIT.len()) + &"a".repeat(len % UNIT.len()))
            }
            Binary => Frame::Binary(
                [0, 0x31, 0xff, 0x80]
                    .into_iter()
                    .cycle()
                    .take(len)
                    .collect(),
            ),
            Noise => {
                // Restart per sample. Keep byte zero clear of the reserved 0x31 opcode.
                let mut state = SEED ^ len as u32;
                let mut bytes = vec![0; len];
                for byte in bytes.iter_mut().skip(1) {
                    *byte = next(&mut state) as u8;
                }
                Frame::Binary(bytes)
            }
        }
    }
}

fn round_trip(
    options: FrameOptions,
    frame_bytes: usize,
    limit: usize,
    messages: &[(Sample, usize)],
) {
    let mut decoder = Decoder::new(options, limit);
    let mut delivered = 0;
    for (index, &(sample, len)) in messages.iter().enumerate() {
        let case = format!(
            "seed={SEED:#x} {options:?} frame={frame_bytes} limit={limit} msg={index} {sample:?} len={len}"
        );
        let expected = sample.frame(len);
        assert_eq!(expected.as_bytes().len(), len, "{case}");
        let eligible = options.deflate_raw && len >= 1024;
        assert_eq!(options.may_compress(&expected), eligible, "{case}");
        // Repeated units pay for the header; the seeded noise must fall back.
        let compressed = eligible && sample != Noise;
        let direct = !compressed && (!options.chunking || len <= frame_bytes);
        let mut frames = options
            .encode(sample.frame(len), frame_bytes, limit)
            .unwrap_or_else(|e| panic!("{case} encode: {e:?}"))
            .peekable();
        let mut parts = 0;
        let mut payload_bytes = 0;
        while let Some(wire) = frames.next() {
            parts += 1;
            assert!(parts <= len.max(1), "{case} too many parts: {parts}");
            let last = frames.peek().is_none();
            let size = wire.as_bytes().len();
            if options.chunking {
                assert!(size <= frame_bytes, "{case} part={parts} size={size}");
            }
            if direct {
                assert!(wire == expected, "{case} expected unchanged wire frame");
            } else {
                assert!(
                    matches!(wire, Frame::Binary(_)) && size > HEADER,
                    "{case} part={parts}"
                );
                if !last {
                    assert_eq!(size, frame_bytes, "{case} part={parts}");
                }
                payload_bytes += size - HEADER;
            }

            let inbound = decoder
                .receive(wire)
                .unwrap_or_else(|e| panic!("{case} part={parts} receive: {e:?}"));
            assert_eq!(inbound.is_some(), last, "{case} part={parts}");
            if let Some(message) = inbound {
                assert_eq!(
                    matches!(message, Inbound::Compressed(_)),
                    compressed,
                    "{case}"
                );
                let actual = message
                    .decode()
                    .unwrap_or_else(|e| panic!("{case} decode: {e:?}"));
                assert!(actual == expected, "{case} decoded kind or bytes differ");
                delivered += 1;
            }
        }
        assert_eq!(delivered, index + 1, "{case} parts={parts}");
        if compressed {
            assert!(
                payload_bytes + HEADER < len,
                "{case} compressed={payload_bytes}"
            );
        }
        let expected_parts = if direct || !options.chunking {
            1
        } else {
            let bytes = if compressed { payload_bytes } else { len };
            bytes.div_ceil(frame_bytes - HEADER)
        };
        assert_eq!(parts, expected_parts, "{case}");
    }
}

#[test]
fn negotiated_round_trips_at_byte_boundaries_and_seeded_sizes() {
    // Fail first on the smallest (length, frame budget) in the corpus.
    let mut sizes = BTreeSet::new();
    for frame in [5, 7, 12, 64, 1024, 1028] {
        for boundary in [frame, 2 * (frame - HEADER), 1024] {
            for len in boundary - 1..=boundary + 1 {
                sizes.insert((len, frame));
            }
        }
        sizes.extend([0, 1, LIMIT].map(|len| (len, frame)));
    }
    let mut state = SEED;
    for _ in 0..64 {
        let len = next(&mut state) as usize % (LIMIT + 1);
        let frame = HEADER + 1 + next(&mut state) as usize % 1024;
        sizes.insert((len, frame));
    }
    // Never cross the large direct threshold with one-byte payload budgets.
    assert_eq!(DIRECT_FRAME_BYTES, 512 * 1024);
    for len in DIRECT_FRAME_BYTES - 1..=DIRECT_FRAME_BYTES + 1 {
        sizes.insert((len, DIRECT_FRAME_BYTES));
    }

    let modes = negotiated();
    for (len, frame) in sizes {
        for options in modes {
            for sample in [Text, Binary, Noise] {
                round_trip(options, frame, len, &[(sample, len)]);
            }
        }
    }
}

#[test]
fn consecutive_messages_share_one_decoder_without_mixing_or_duplicates() {
    let messages = [
        (Text, 0),
        (Binary, 1),
        (Text, 77),
        (Binary, 1023),
        (Text, 1024),
        (Text, 1024),
        (Noise, 1025),
        (Binary, LIMIT),
        (Noise, LIMIT),
        (Binary, 0),
        (Text, 1),
    ];
    for frame in [5, 33, 1024, LIMIT] {
        for options in negotiated() {
            round_trip(options, frame, LIMIT, &messages);
        }
    }
}

#[test]
fn header_only_and_one_byte_short_message_budgets_fail_even_with_compression() {
    for (frame, limit) in [(HEADER, 1024), (HEADER + 1, 1023)] {
        for options in negotiated() {
            for sample in [Text, Binary, Noise] {
                assert!(
                    matches!(
                        options.encode(sample.frame(1024), frame, limit),
                        Err(FrameError::Budget)
                    ),
                    "seed={SEED:#x} {options:?} frame={frame} limit={limit} {sample:?} len=1024"
                );
            }
        }
    }
}
