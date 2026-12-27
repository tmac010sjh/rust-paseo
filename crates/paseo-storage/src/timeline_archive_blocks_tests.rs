use super::*;

fn invalid<T>(result: Result<T>) {
    assert!(matches!(
        result,
        Err(StorageError::Invalid("invalid compressed timeline block"))
    ));
}

const ROWS:&[u8]=b"{\"seq\":1,\"timestamp\":\"t\",\"item\":null}\n{\"seq\":2,\"timestamp\":\"t\",\"item\":null}\n";
const DIR: usize = DIRECTORY_RECORD + DIRECTORY_TAIL;

#[test]
fn directory_bounds_are_checked_after_digest_verification() {
    let home = tempfile::tempdir().unwrap();
    let mut file = tempfile::tempfile_in(home.path()).unwrap();
    let (report, hash) = encode_durable(home.path(), "a", &mut &ROWS[..], 2, &mut file).unwrap();
    let mut original = vec![0; file.metadata().unwrap().len() as usize];
    file.read_exact_at(&mut original, 0).unwrap();
    let start = original.len() - DIR;
    let end = start as u64;
    let directory = &original[start..];
    let digest = |data: &[u8]| format!("{:x}", Sha256::digest(data));
    assert_eq!(digest(directory), hash);
    invalid(DurableArchive::open(&file, "short"));
    invalid(DurableArchive::open(&file, &"a".repeat(64)));
    for (offset, n) in [
        (0, 0),
        (0, 1),
        (0, 1 << 53),
        (8, 0),
        (8, BATCH + 1),
        (16, end + 1),
        (16, HEADER as u64),
        (16, end - 1),
        (DIRECTORY_RECORD, 0),
        (DIRECTORY_RECORD + 8, 0),
        (DIRECTORY_RECORD + 16, 1),
        (DIRECTORY_RECORD + 16, MAX_RAW as u64 + 1),
        (DIR - 8, 0),
        (DIR - 8, MAX_DURABLE_BLOCKS as u64 + 1),
    ] {
        let mut bad = directory.to_vec();
        bad[offset..offset + 8].copy_from_slice(&n.to_le_bytes());
        file.write_all_at(&bad, end).unwrap();
        invalid(DurableArchive::open(&file, &digest(&bad)));
    }
    file.write_all_at(directory, end).unwrap();
    let mutations: [fn(&mut TimelineArchiveReport); 4] = [
        |r| r.first_seq += 1,
        |r| r.last_seq += 1,
        |r| r.rows += 1,
        |r| r.bytes += 1,
    ];
    for change in mutations {
        let mut other = report.clone();
        change(&mut other);
        invalid(DurableArchive::for_report(&file, &hash, &other));
    }
    let mut archive = DurableArchive::for_report(&file, &hash, &report).unwrap();
    let mut decoded = Vec::new();
    archive
        .verify_all(&file, |_, line| {
            decoded.extend_from_slice(line);
            Ok(())
        })
        .unwrap();
    assert_eq!(decoded, ROWS);
    archive.raw_bytes += 1;
    invalid(archive.verify_all(&file, |_, _| Ok(())));
    archive.raw_bytes -= 1;
    archive.raw_digest[0] ^= 1;
    invalid(archive.verify_all(&file, |_, _| Ok(())));
    let mut reader = PackedReader::new(&file, &hash).unwrap();
    assert!(!reader.complete().unwrap());
    assert_eq!(reader.read(&mut []).unwrap(), 0);
    let mut bytes = vec![0; 1];
    reader.read_exact(&mut bytes).unwrap();
    assert!(!reader.complete().unwrap());
    reader.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, ROWS);
    assert!(reader.complete().unwrap());
    file.set_len(DIR as u64).unwrap();
    assert!(!reader.complete().unwrap());
    file.write_all_at(directory, 0).unwrap();
    invalid(DurableArchive::open(&file, &hash));
    file.set_len(0).unwrap();
    invalid(DurableArchive::open(&file, &hash));
}

#[test]
fn frame_limits_and_incomplete_or_corrupt_payloads() {
    let mut budget = FrameBudget::default();
    assert!(!budget.fits());
    for _ in 0..MAX_DURABLE_BLOCKS {
        budget.push(MAX_RAW);
    }
    assert!(budget.fits());
    budget.push(1);
    assert!(!budget.fits());
    let mut file = tempfile::tempfile().unwrap();
    let mut empty = Encoder::new(&mut file, 0);
    empty.push(1, b"x\n").unwrap();
    assert!(matches!(
        empty.finish(),
        Err(StorageError::Invalid(
            "compressed archive block budget exceeded"
        ))
    ));
    assert_eq!(file.metadata().unwrap().len(), 0);
    let mut encoder = Encoder::new(&mut file, 1);
    encoder.push(1, b"x\n").unwrap();
    let blocks = encoder.finish().unwrap();
    let mut frame = vec![0; blocks[0].end as usize];
    file.read_exact_at(&mut frame, 0).unwrap();
    assert_eq!(decode(&frame).unwrap(), b"x\n");
    invalid(decode(&frame[..HEADER - 1]));
    for (offset, byte) in [
        (0, 0),
        (8, 0),
        (8, 1),
        (12, 1),
        (16, frame[16] ^ 1),
        (HEADER + 1, b'y'),
    ] {
        let mut bad = frame.clone();
        bad[offset] = byte;
        invalid(decode(&bad));
    }
    let mut payload = compress_to_vec(ROWS, 6);
    assert!(payload.len() < ROWS.len());
    frame.truncate(HEADER);
    frame[8..12].copy_from_slice(&(ROWS.len() as u32 + 1).to_le_bytes());
    frame[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    frame[16..].copy_from_slice(&Sha256::digest(ROWS));
    frame.append(&mut payload);
    invalid(decode(&frame));
    frame[8..12].copy_from_slice(&(ROWS.len() as u32).to_le_bytes());
    assert_eq!(decode(&frame).unwrap(), ROWS);
}

#[test]
fn validated_frame_must_contain_exactly_the_advertised_range() {
    for (first, last, rows) in [
        (2, 2, 2),
        (1, 1, 2),
        (1, 2, 1),
        (1, 2, 3),
        (1, 3, 2),
        (1, 2, 2),
    ] {
        let mut file = tempfile::tempfile().unwrap();
        let mut encoder = Encoder::new(&mut file, 1);
        for (i, line) in ROWS.split_inclusive(|&b| b == b'\n').enumerate() {
            encoder.push(i as u64 + 1, line).unwrap();
        }
        let mut blocks = encoder.finish().unwrap();
        blocks[0].last_seq = last;
        blocks[0].rows = rows;
        let mut seen = Vec::new();
        let visit = visit_block(&file, first, &blocks, 0, |row, _, ordinal| {
            seen.push((row.seq, ordinal));
            Ok(())
        });
        if (first, last, rows) == (1, 2, 2) {
            visit.unwrap();
            assert_eq!(seen, [(1, 0), (2, 1)]);
        } else {
            invalid(visit);
        }
    }
}

#[test]
fn refuse_nonempty_or_positioned_outputs_before_consuming_the_source() {
    let home = tempfile::tempdir().unwrap();
    for existing in [true, false] {
        let mut file = tempfile::tempfile_in(home.path()).unwrap();
        if existing {
            file.write_all(b"keep").unwrap();
            file.rewind().unwrap();
        } else {
            file.seek(std::io::SeekFrom::Start(2)).unwrap();
        }
        let mut input = ROWS;
        invalid(encode_durable(home.path(), "a", &mut input, 2, &mut file));
        assert_eq!(input, ROWS);
        assert_eq!(
            file.stream_position().unwrap(),
            if existing { 0 } else { 2 }
        );
        assert_eq!(file.metadata().unwrap().len(), if existing { 4 } else { 0 });
        if existing {
            let mut kept = [0; 4];
            file.read_exact_at(&mut kept, 0).unwrap();
            assert_eq!(&kept, b"keep");
        }
    }
}

#[test]
fn valid_compression_cannot_hide_a_duplicate_sequence_in_the_same_block() {
    let mut file = tempfile::tempfile().unwrap();
    let mut encoder = Encoder::new(&mut file, 1);
    let first = ROWS.split_inclusive(|b| *b == b'\n').next().unwrap();
    for seq in [1, 2] {
        encoder.push(seq, first).unwrap();
    }
    let blocks = encoder.finish().unwrap();
    let packed = TimelineArchiveBlocks {
        file,
        first_seq: 1,
        blocks,
    };
    assert!(matches!(
        packed.read_range(0, 1),
        Err(StorageError::Invalid("timeline range starts at one"))
    ));
    // The entire selected block is checked even for a one-row response.
    invalid(packed.read_range(1, 1));
    invalid(packed.read_range(1, 2));
}
