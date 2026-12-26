//! File response frames before application transport chunking (v0.21).
use paseo_protocol::Optional;
use paseo_protocol::file::{
    FileBeginMetadata, FileTransfer, FileTransferEncoding, FileTransferFrame,
};
use std::fmt::Display;
use std::panic::catch_unwind;

const SEED: u32 = 0x16d0_0021;
const ID: &str = "r界";
const HEADER: usize = 2 + ID.len();
const DATA: &[u8] = b"x\xff\0\x10\x11\x12\xf0\x9f\xa6\x80";

fn begin(json_len: usize) -> (FileTransfer<'static>, Vec<u8>) {
    // Count serialized UTF-8 bytes independently of the frame encoder.
    let prefix =
        r#"{"mime":"text/plain","size":0,"encoding":"utf-8","modifiedAt":"now","fileName":"界"#;
    let suffix = r#""}"#;
    let padding = "a".repeat(json_len - prefix.len() - suffix.len());
    let json = format!("{prefix}{padding}{suffix}");
    let metadata = FileBeginMetadata {
        mime: "text/plain".into(),
        size: 0_u64.try_into().unwrap(),
        encoding: FileTransferEncoding::Utf8,
        modified_at: "now".into(),
        revision: Optional::Missing,
        file_name: Optional::Present(format!("界{padding}")),
    };
    assert_eq!(json.len(), json_len);
    assert_eq!(serde_json::to_vec(&metadata).unwrap().len(), json_len);
    // A wrapped length of zero for 65,536 gives us a malformed decode fixture.
    let declared = u16::try_from(json_len).unwrap_or(0);
    let wire = [
        b"\x10\x04".as_slice(),
        ID.as_bytes(),
        &declared.to_be_bytes(),
        json.as_bytes(),
    ]
    .concat();
    (FileTransfer::Begin(metadata), wire)
}

fn short_frames() -> [(FileTransfer<'static>, Vec<u8>); 3] {
    [
        begin(128),
        (
            FileTransfer::Chunk(DATA),
            [b"\x11\x04".as_slice(), ID.as_bytes(), DATA].concat(),
        ),
        (
            FileTransfer::End,
            [b"\x12\x04".as_slice(), ID.as_bytes()].concat(),
        ),
    ]
}

fn check(wire: &[u8], expected: Option<&FileTransferFrame<'_>>, case: impl Display) {
    let case = format_args!("seed={SEED:#x} {case}");
    let decoded = catch_unwind(|| FileTransferFrame::decode(wire))
        .unwrap_or_else(|_| panic!("decode panicked: {case}"));
    let (frame, expected) = match (decoded, expected) {
        (None, None) => return,
        (Some(_), None) => panic!("unexpected acceptance: {case}"),
        (None, Some(_)) => panic!("unexpected rejection: {case}"),
        (Some(frame), Some(expected)) => (frame, expected),
    };
    let encoded = catch_unwind(|| frame.encode())
        .unwrap_or_else(|_| panic!("encode panicked: {case}"))
        .unwrap_or_else(|err| panic!("{case} {err}"));
    if encoded != wire {
        let offset = encoded
            .iter()
            .zip(wire)
            .position(|(a, b)| a != b)
            .unwrap_or(encoded.len().min(wire.len()));
        panic!("{case} first encoded difference at offset={offset}");
    }
    assert!(&frame == expected, "decoded fields differ: {case}");
}

fn check_prefixes(frame: &FileTransferFrame<'_>, wire: &[u8]) {
    for cut in 0..wire.len() {
        // Chunk has no length field. Even an empty payload is complete.
        let expected = match frame.body {
            FileTransfer::Chunk(data) if cut >= HEADER => Some(FileTransferFrame {
                request_id: ID,
                body: FileTransfer::Chunk(&data[..cut - HEADER]),
            }),
            _ => None,
        };
        check(
            &wire[..cut],
            expected.as_ref(),
            format_args!("opcode={:#x} len={} cut offset={cut}", wire[0], wire.len()),
        );
    }
}

#[test]
fn request_id_length_can_move_the_chunk_boundary() {
    for (body, mut wire) in short_frames() {
        for len in 0..=u8::MAX {
            if usize::from(len) == ID.len() {
                continue;
            }
            wire[1] = len;
            // Only two other nonempty UTF-8 IDs fit before the 0xff in DATA.
            let id = match (&body, len) {
                (FileTransfer::Chunk(_), 1) => Some("r"),
                (FileTransfer::Chunk(_), 5) => Some("r界x"),
                _ => None,
            };
            let expected = id.map(|request_id| FileTransferFrame {
                request_id,
                body: FileTransfer::Chunk(&wire[2 + request_id.len()..]),
            });
            check(
                &wire,
                expected.as_ref(),
                format_args!("opcode={:#x} id_len={len} offset=1", wire[0]),
            );
        }
    }
}

#[test]
fn fixed_seed_mutations_and_every_truncation() {
    for (body, wire) in short_frames() {
        let frame = FileTransferFrame {
            request_id: ID,
            body,
        };
        let opcode = wire[0];
        let mut state = SEED;
        let mut next = || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        };
        check(
            &wire,
            Some(&frame),
            format_args!("opcode={opcode:#x} original offset=0"),
        );
        check_prefixes(&frame, &wire);

        // A same-width ASCII substitution preserves all three frame kinds.
        let mut changed = wire.clone();
        changed[2] = b'A' + next() % 26;
        let renamed = FileTransferFrame {
            request_id: std::str::from_utf8(&changed[2..HEADER]).unwrap(),
            body: frame.body.clone(),
        };
        check(
            &changed,
            Some(&renamed),
            format_args!("opcode={opcode:#x} rename offset=2"),
        );

        let chunk = matches!(frame.body, FileTransfer::Chunk(_));
        let check_change = |changed: &[u8], op: &str, offset: usize| {
            let expected = (chunk && offset >= HEADER).then(|| FileTransferFrame {
                request_id: ID,
                body: FileTransfer::Chunk(&changed[HEADER..]),
            });
            check(
                changed,
                expected.as_ref(),
                format_args!("opcode={opcode:#x} {op} offset={offset}"),
            );
        };
        // 0xf5..=0xfe cannot occur in UTF-8, identify a frame, or be a
        // valid length byte for these short fixtures. Chunk data is opaque.
        for offset in 0..wire.len() {
            let mut changed = wire.clone();
            changed[offset] = 0xf5 + next() % 10;
            check_change(&changed, "replace", offset);
        }

        // Insert and delete after the header, keeping the Begin length intact.
        let start = match frame.body {
            FileTransfer::Begin(_) => HEADER + 2,
            _ => HEADER,
        };
        for offset in start..=wire.len() {
            let mut changed = wire.clone();
            changed.insert(offset, next());
            check_change(&changed, "insert", offset);
            if offset < wire.len() {
                let mut changed = wire.clone();
                changed.remove(offset);
                check_change(&changed, "delete", offset);
            }
        }
    }
}

#[test]
fn begin_metadata_at_the_u16_byte_limit() {
    for length in [65_534, 65_535, 65_536] {
        let (body, mut wire) = begin(length);
        let frame = FileTransferFrame {
            request_id: ID,
            body,
        };
        for declared in [0_u16, 65_534, 65_535] {
            wire[HEADER..HEADER + 2].copy_from_slice(&declared.to_be_bytes());
            let expected = (usize::from(declared) == length).then_some(&frame);
            check(
                &wire,
                expected,
                format_args!("length={length} declared={declared} offset={HEADER}"),
            );
            if expected.is_some() {
                check_prefixes(&frame, &wire);
            }
        }
        if length == 65_536 {
            assert_eq!(
                frame.encode().err(),
                Some("file metadata too long"),
                "seed={SEED:#x} length={length} offset={HEADER}"
            );
        }
    }
}
