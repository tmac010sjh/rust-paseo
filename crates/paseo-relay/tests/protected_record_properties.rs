//! Bounded, reproducible protected-record cases. Each decode gets exactly one
//! transport message. Consecutive messages share the same cipher state.
use std::fmt::Debug;

use paseo_relay::{
    Error::{self, Authentication, Protocol},
    FrameKind,
    noise::CipherState,
    protected_records::{
        MAX_CHUNK_DATA_BYTES, MAX_FRAME_BYTES, chunk_count, decode_protected_record,
        encode_protected_record, protected_record_byte_length,
    },
};

const SEED: u64 = 0x7270_3135_615f_0001;
// Wire sizes from W1.2, independent of the production sizing helpers.
const FULL: usize = 2 + u16::MAX as usize;
const OVERHEAD: usize = 2 + 6 + 16;
const CHUNK: usize = FULL - OVERHEAD;

fn state() -> CipherState {
    let mut c = CipherState::new();
    c.initialize_key(Some([0x5a; 32]), 0);
    c
}

fn sample(len: usize, mut seed: u64) -> Vec<u8> {
    (0..len)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed as u8
        })
        .collect()
}

// Construct authenticated chunks independently so that inconsistent metadata
// reaches the framing checks even after a valid, full-size prefix.
fn seal(tx: &mut CipherState, kind: u8, flags: u8, total: u32, data: &[u8]) -> Vec<u8> {
    let mut plain = vec![kind, flags];
    plain.extend_from_slice(&total.to_be_bytes());
    plain.extend_from_slice(data);
    let ciphertext = tx.encrypt_with_ad(&[], &plain).unwrap();
    let mut wire = u16::try_from(ciphertext.len())
        .unwrap()
        .to_be_bytes()
        .to_vec();
    wire.extend(ciphertext);
    wire
}

#[track_caller]
fn reject(wire: &[u8], expected: Error, case: impl Debug) {
    let mut rx = state();
    let Err(error) = decode_protected_record(wire, &mut rx) else {
        panic!("returned plaintext: seed={SEED:#x} case={case:?}");
    };
    let correct_error = match (&error, &expected) {
        (Authentication, Authentication) => true,
        (Protocol(got), Protocol(want)) => got == want,
        _ => false,
    };
    assert!(
        correct_error,
        "seed={SEED:#x} case={case:?}: {error:?}, expected {expected:?}"
    );
    assert!(
        !rx.has_key() && rx.nonce() == u64::MAX,
        "seed={SEED:#x} case={case:?}"
    );
}

#[test]
fn consecutive_records_match_independent_chunk_layout_and_nonce_cursor() {
    assert_eq!(MAX_CHUNK_DATA_BYTES, CHUNK);
    let (mut tx, mut reference, mut rx) = (state(), state(), state());
    let mut cursor = 0;
    let boundaries = [
        0,
        1,
        CHUNK - 1,
        CHUNK,
        CHUNK + 1,
        0,
        2 * CHUNK - 1,
        2 * CHUNK,
        2 * CHUNK + 1,
        3 * CHUNK + 17,
        0,
    ];
    let short = sample(32, SEED).into_iter().map(usize::from);
    for (case, len) in boundaries.into_iter().chain(short).enumerate() {
        let mut data = sample(len, SEED + case as u64);
        let kind = if case % 2 == 0 {
            FrameKind::Binary
        } else {
            data.iter_mut().for_each(|b| *b &= 0x7f);
            FrameKind::Text
        };
        let wire = encode_protected_record(kind, &data, &mut tx).unwrap();
        let count = len.div_ceil(CHUNK).max(1);
        assert_eq!(wire.len(), len + count * OVERHEAD);
        for (index, chunk) in wire.chunks(FULL).enumerate() {
            let flags = match (index == 0, index + 1 == count) {
                (true, true) => 3,
                (true, false) => 1,
                (false, true) => 2,
                (false, false) => 0,
            };
            let part = &data[index * CHUNK..len.min((index + 1) * CHUNK)];
            let expected = seal(
                &mut reference,
                u8::from(kind == FrameKind::Binary),
                flags,
                len as u32,
                part,
            );
            assert!(
                chunk == expected,
                "seed={SEED:#x} case={case} chunk={index}"
            );
        }
        let frame = decode_protected_record(&wire, &mut rx).unwrap();
        assert!(
            frame.kind == kind && frame.data == data,
            "seed={SEED:#x} case={case}"
        );
        cursor += count as u64;
        assert_eq!((tx.nonce(), rx.nonce()), (cursor, cursor), "case={case}");
    }
}

#[test]
fn authenticated_length_claims_are_checked_against_the_wire_budget() {
    assert_eq!(MAX_FRAME_BYTES, u32::MAX as u64);
    for total in [
        0,
        1,
        CHUNK as u32,
        CHUNK as u32 + 1,
        1 << 31,
        u32::MAX - 1,
        u32::MAX,
    ] {
        let n = u64::from(total);
        let chunks = n.div_ceil(CHUNK as u64).max(1);
        assert_eq!(chunk_count(n), chunks);
        assert_eq!(
            protected_record_byte_length(n),
            n + chunks * OVERHEAD as u64
        );
        // Only 26 wire bytes, even for a purported 4 GiB frame. Require the
        // size precheck, not an allocation failure or a later FINAL error.
        let wire = seal(&mut state(), 1, 3, total, &[0, 1]);
        reject(&wire, Protocol("record length mismatch"), total);
    }
    assert_eq!(protected_record_byte_length(u64::MAX), u64::MAX);
}

#[test]
fn two_chunk_record_rejects_all_cuts_bad_tail_lengths_and_extra_bytes() {
    // A one-byte tail keeps the number of full first-chunk decryptions bounded.
    let mut tx = state();
    let wire =
        encode_protected_record(FrameKind::Binary, &sample(CHUNK + 1, SEED), &mut tx).unwrap();
    for end in 0..wire.len() {
        let error = match end {
            0 => Protocol("empty record"),
            1..FULL => Protocol("record truncated"),
            _ => Protocol("record length mismatch"),
        };
        reject(&wire[..end], error, end);
    }
    let next = encode_protected_record(FrameKind::Text, b"", &mut tx).unwrap();
    for suffix in [&[0x7f][..], &next[..2], &next[..]] {
        let merged = [wire.as_slice(), suffix].concat();
        reject(&merged, Protocol("record length mismatch"), suffix.len());
    }
    // Change only the second prefix. The overall record length still matches.
    for (declared, error) in [
        (21u16, Protocol("invalid chunk length")),
        (22, Authentication),
        (24, Protocol("record truncated")),
        (u16::MAX, Protocol("record truncated")),
    ] {
        let mut changed = wire.clone();
        changed[FULL..FULL + 2].copy_from_slice(&declared.to_be_bytes());
        reject(&changed, error, declared);
    }
}

#[test]
fn same_size_reordering_duplication_and_corruption_fail_after_valid_chunks() {
    let data = sample(3 * CHUNK, SEED);
    let wire = encode_protected_record(FrameKind::Binary, &data, &mut state()).unwrap();
    let (chunks, remainder) = wire.as_chunks::<FULL>();
    assert!(remainder.is_empty());
    assert_eq!(chunks.len(), 3);
    // Preserve both the authenticated first chunk and the overall wire budget.
    for order in [[0, 2, 1], [0, 0, 2], [0, 1, 1]] {
        let changed = order.map(|i: usize| chunks[i].as_slice()).concat();
        reject(&changed, Authentication, order);
    }
    for index in 0..3 {
        for offset in [2, FULL / 2, FULL - 1] {
            let mut changed = wire.clone();
            changed[index * FULL + offset] ^= 0x80;
            reject(&changed, Authentication, (index, offset));
        }
    }
}

#[test]
fn authenticated_continuations_must_preserve_geometry_and_metadata() {
    let total = (2 * CHUNK + 1) as u32;
    let data = sample(CHUNK, SEED);
    for (kind, flags, claimed, size, reason) in [
        (1, 0, total, CHUNK - 1, "chunk size mismatch"),
        (1, 1, total, CHUNK, "FIRST repeated inside record"),
        (1, 2, total, CHUNK, "FINAL flag mismatch"),
        (1, 0x80, total, CHUNK, "reserved flag set"),
        (0, 0, total, CHUNK, "frame kind changed inside record"),
        (1, 0, u32::MAX, CHUNK, "frame length changed inside record"),
    ] {
        let mut tx = state();
        let mut wire = seal(&mut tx, 1, 1, total, &data);
        wire.extend(seal(&mut tx, kind, flags, claimed, &data[..size]));
        wire.extend(seal(&mut tx, 1, 2, total, &data[..CHUNK + 1 - size]));
        assert_eq!(wire.len(), total as usize + 3 * OVERHEAD);
        reject(&wire, Protocol(reason), reason);
    }
}

#[test]
fn seeded_bytes_exercise_invalid_truncated_and_complete_length_prefixes() {
    for case in 0..512 {
        let len = 22 + (case * 37 + 11) % 4096;
        let mut wire = sample(2 + len, SEED + case as u64);
        // Force some inputs past the length gate, unlike uniform random u16s.
        let (declared, expected) = match case % 5 {
            0 => (case % 22, Protocol("invalid chunk length")),
            1 => (len + 1, Protocol("record truncated")),
            2 => (u16::MAX as usize, Protocol("record truncated")),
            3 => (22, Authentication),
            _ => (len, Authentication),
        };
        wire[..2].copy_from_slice(&(declared as u16).to_be_bytes());
        reject(&wire, expected, case);
    }
}
