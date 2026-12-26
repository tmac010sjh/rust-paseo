use paseo_protocol::frame_transport::{Decoder, Frame, FrameError, FrameOptions};

const OPTIONS: FrameOptions = FrameOptions {
    chunking: true,
    deflate_raw: true,
};
const LIMIT: usize = 4096;

fn envelope(kind: u8, flags: u8, payload: &[u8]) -> Frame {
    Frame::Binary([&[0x31, 1, kind, flags][..], payload].concat())
}

fn frames(message: Frame, frame_bytes: usize) -> Vec<Frame> {
    OPTIONS
        .encode(message, frame_bytes, LIMIT)
        .expect("fixture fits budget")
        .collect()
}

#[test]
fn seeded_valid_sequences_mix_direct_raw_and_compressed_messages() {
    let seed = 0x16_fa_ce_01_5eed_u64;
    let mut state = seed as u32;
    let raw_bytes: Vec<u8> = (0..1200)
        .map(|_| {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            (state >> 24) as u8
        })
        .collect();
    let plain = Frame::Binary(raw_bytes.clone());
    let compressed = Frame::Binary(vec![0x5a; 1400]);
    let mut sequence = frames(Frame::Binary(raw_bytes), 23);
    sequence.extend(frames(Frame::Binary(vec![0x5a; 1400]), 31));
    sequence.push(Frame::Text("direct after envelopes".into()));

    let mut decoder = Decoder::new(OPTIONS, LIMIT);
    let mut decoded = Vec::new();
    for (index, frame) in sequence.into_iter().enumerate() {
        let inbound = decoder.receive(frame).unwrap_or_else(|error| {
            panic!("seed={seed:#018x} frame={index} unexpected receive error {error:?}")
        });
        if let Some(inbound) = inbound {
            decoded.push(inbound.decode().unwrap_or_else(|error| {
                panic!("seed={seed:#018x} frame={index} unexpected decode error {error:?}")
            }));
        }
    }
    assert_eq!(
        decoded,
        vec![
            plain,
            compressed,
            Frame::Text("direct after envelopes".into())
        ]
    );
}

#[test]
fn seeded_mutations_fail_closed_and_fresh_decoders_are_independent() {
    let cases = [
        (
            OPTIONS,
            0x16_fa_ce_02_0001_u64,
            FrameError::Header,
            vec![Frame::Binary(vec![0x31, 1, 0])],
        ),
        (
            OPTIONS,
            0x16_fa_ce_02_0002_u64,
            FrameError::Sequence,
            vec![envelope(0, 1, b"open"), Frame::Text("interleaved".into())],
        ),
        (
            OPTIONS,
            0x16_fa_ce_02_0003_u64,
            FrameError::Budget,
            vec![envelope(1, 1, &[7; 2048]), envelope(1, 2, &[8; 2049])],
        ),
        (
            FrameOptions {
                chunking: true,
                deflate_raw: false,
            },
            0x16_fa_ce_02_0004_u64,
            FrameError::NotNegotiated,
            vec![envelope(0, 7, b"x")],
        ),
    ];
    for (options, seed, expected, transcript) in cases {
        let mut decoder = Decoder::new(options, LIMIT);
        let mut failed = false;
        for (index, frame) in transcript.into_iter().enumerate() {
            match decoder.receive(frame) {
                Err(actual) => {
                    assert_eq!(actual, expected, "seed={seed:#018x} frame={index}");
                    failed = true;
                    break;
                }
                Ok(_) => {}
            }
        }
        assert!(failed, "seed={seed:#018x} expected {expected:?} at a frame");
        let mut fresh = Decoder::new(OPTIONS, LIMIT);
        let valid = Frame::Text(format!("fresh for {seed:#x}"));
        let inbound = fresh
            .receive(valid)
            .expect("fresh decoder accepts valid frame")
            .unwrap();
        assert_eq!(
            inbound.decode().unwrap(),
            Frame::Text(format!("fresh for {seed:#x}")),
            "seed={seed:#018x} fresh decoder"
        );
    }
}

#[test]
fn seeded_truncated_compressed_message_errors_and_next_connection_recovers() {
    let seed = 0x16_fa_ce_03_7777_u64;
    let mut encoded = frames(Frame::Binary(vec![0x33; 1200]), 2048);
    let Frame::Binary(mut wire) = encoded.remove(0) else {
        unreachable!("encoded fixture is enveloped")
    };
    assert_eq!(wire[3] & 7, 7, "fixture should be one compressed envelope");
    wire.truncate(wire.len() - 2);
    let mut broken = Decoder::new(OPTIONS, LIMIT);
    let inbound = broken
        .receive(Frame::Binary(wire))
        .unwrap_or_else(|error| panic!("seed={seed:#018x} frame=0 receive {error:?}"))
        .expect("complete envelope is returned before inflate validation");
    assert_eq!(
        inbound.decode().err(),
        Some(FrameError::InvalidDeflate),
        "seed={seed:#018x} frame=0"
    );

    let mut next_connection = Decoder::new(OPTIONS, LIMIT);
    let valid = Frame::Text("after truncated compressed input".into());
    let inbound = next_connection
        .receive(valid)
        .expect("new connection accepts valid frame")
        .expect("direct frame completes immediately");
    assert_eq!(
        inbound.decode().unwrap(),
        Frame::Text("after truncated compressed input".into()),
        "seed={seed:#018x} frame=1"
    );
}
