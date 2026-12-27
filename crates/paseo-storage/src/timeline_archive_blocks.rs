//! Independent, bounded frames shared by temporary copies and durable archives.
use std::{
    fs::File,
    io::{self, BufRead, Cursor, Read, Seek, Write},
    os::unix::fs::FileExt,
    path::Path,
};

use miniz_oxide::{deflate::compress_to_vec, inflate::decompress_to_vec_with_limit};
use sha2::{Digest, Sha256};

use super::{
    TimelineArchiveChain, TimelineArchiveReport,
    index::{BATCH, Page, Query},
    open_regular_nofollow, verify,
};
use crate::{Result, StorageError, TimelineRow};

pub(super) const MAX_RAW: usize = crate::timeline::MAX_ROW + 1;
const MAGIC: &[u8; 8] = b"PSBLK001";
pub(super) const HEADER: usize = 8 + 4 + 4 + 32;
pub(super) const INVALID: StorageError = StorageError::Invalid("invalid compressed timeline block");
const MAX_DURABLE_BLOCKS: usize = 8192;
const DIRECTORY_MAGIC: &[u8; 8] = b"PSZDIR01";
const DIRECTORY_RECORD: usize = 8 + 8 + 8 + 32;
const DIRECTORY_TAIL: usize = 8 + 8 + 8 + 32 + 8;

fn split(rows: u64, bytes: usize, next: usize) -> bool {
    rows == BATCH || bytes + next > MAX_RAW
}

/// Exact directory cost, including short blocks forced by wide JSONL rows.
#[derive(Clone, Copy, Default)]
pub(super) struct FrameBudget {
    full: usize,
    rows: u64,
    bytes: usize,
}

impl FrameBudget {
    pub fn push(&mut self, len: usize) {
        if split(self.rows, self.bytes, len) {
            self.full += 1;
            self.rows = 0;
            self.bytes = 0;
        }
        self.rows += 1;
        self.bytes += len;
    }

    pub fn fits(&self) -> bool {
        self.rows != 0 && self.full < MAX_DURABLE_BLOCKS
    }
}

pub(super) struct Block {
    pub last_seq: u64,
    pub rows: u64,
    pub end: u64,
    pub digest: [u8; 32],
}

pub(super) struct Encoder<'a> {
    file: &'a mut File,
    budget: usize,
    blocks: Vec<Block>,
    raw: Vec<u8>,
    last: u64,
    rows: u64,
}

impl<'a> Encoder<'a> {
    pub fn new(file: &'a mut File, budget: usize) -> Self {
        Self {
            file,
            budget,
            blocks: Vec::new(),
            raw: Vec::new(),
            last: 0,
            rows: 0,
        }
    }

    pub fn push(&mut self, seq: u64, line: &[u8]) -> Result<()> {
        let previous = self.blocks.last().map_or(0, |b| b.rows);
        if split(self.rows - previous, self.raw.len(), line.len()) {
            self.flush()?;
        }
        self.raw.extend_from_slice(line);
        self.last = seq;
        self.rows += 1;
        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<Block>> {
        if !self.raw.is_empty() {
            self.flush()?;
        }
        Ok(self.blocks)
    }

    fn flush(&mut self) -> Result<()> {
        if self.blocks.len() == self.budget {
            return Err(StorageError::Invalid(
                "compressed archive block budget exceeded",
            ));
        }
        let raw = self.raw.as_slice();
        let compressed = compress_to_vec(raw, 6);
        let payload = if compressed.len() < raw.len() {
            &compressed
        } else {
            raw
        };
        let mut header = [0; HEADER];
        header[..8].copy_from_slice(MAGIC);
        header[8..12].copy_from_slice(&(raw.len() as u32).to_le_bytes());
        header[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());
        header[16..].copy_from_slice(&Sha256::digest(raw));
        self.file.write_all(&header)?;
        storage_write!("packed.frame", self.file, payload)?;
        let offset = self.blocks.last().map_or(0, |b| b.end);
        self.blocks.push(Block {
            last_seq: self.last,
            rows: self.rows,
            end: offset + (HEADER + payload.len()) as u64,
            digest: Sha256::new()
                .chain_update(header)
                .chain_update(payload)
                .finalize()
                .into(),
        });
        self.raw.clear();
        Ok(())
    }
}

/// Validated, self-contained directory. An orphan has no manifest to supply
/// its bounds; a published segment must additionally match its report.
pub(super) struct DurableArchive {
    pub first_seq: u64,
    pub last_seq: u64,
    pub rows: u64,
    pub raw_bytes: u64,
    raw_digest: [u8; 32],
    blocks: Vec<Block>,
}

/// Stream a hot prefix directly to a private same-directory temp. No plain
/// intermediate segment or manifest is ever published.
pub(super) fn encode_durable(
    directory: &Path,
    id: &str,
    input: &mut impl BufRead,
    through: u64,
    output: &mut File,
) -> Result<(TimelineArchiveReport, String)> {
    if output.metadata()?.len() != 0 || output.stream_position()? != 0 {
        return Err(INVALID);
    }
    let mut encoder = Encoder::new(output, MAX_DURABLE_BLOCKS);
    let (report, raw_digest) =
        super::scan_prefix(directory, id, input, through, u64::MAX, |row, line| {
            encoder.push(row.seq, line)
        })?;
    let blocks = encoder.finish()?;
    if blocks.last().is_none_or(|block| block.rows != report.rows) {
        return Err(StorageError::Invalid(
            "compressed archive requires nonempty prefix",
        ));
    }
    let mut directory = Vec::with_capacity(blocks.len() * DIRECTORY_RECORD + DIRECTORY_TAIL);
    for block in &blocks {
        directory.extend_from_slice(&block.last_seq.to_le_bytes());
        directory.extend_from_slice(&block.rows.to_le_bytes());
        directory.extend_from_slice(&block.end.to_le_bytes());
        directory.extend_from_slice(&block.digest);
    }
    directory.extend_from_slice(DIRECTORY_MAGIC);
    directory.extend_from_slice(&report.first_seq.to_le_bytes());
    directory.extend_from_slice(&report.bytes.to_le_bytes());
    directory.extend_from_slice(&raw_digest);
    directory.extend_from_slice(&(blocks.len() as u64).to_le_bytes());
    storage_write!("packed.directory", *output, &directory)?;
    output.flush()?;

    Ok((report, format!("{:x}", Sha256::digest(&directory))))
}

impl DurableArchive {
    /// Reopen without scanning frame payloads. Validate the complete bounded
    /// directory and all offsets before any range can be selected.
    pub fn open(file: &File, directory_sha256: &str) -> Result<Self> {
        if !super::manifest::valid_digest(directory_sha256) {
            return Err(INVALID);
        }
        let file_len = file.metadata()?.len();
        if file_len < DIRECTORY_TAIL as u64 {
            return Err(INVALID);
        }
        let mut tail = [0; DIRECTORY_TAIL];
        file.read_exact_at(&mut tail, file_len - DIRECTORY_TAIL as u64)?;
        if &tail[..8] != DIRECTORY_MAGIC {
            return Err(INVALID);
        }
        let first_seq = u64::from_le_bytes(tail[8..16].try_into().unwrap());
        let raw_bytes = u64::from_le_bytes(tail[16..24].try_into().unwrap());
        let raw_digest: [u8; 32] = tail[24..56].try_into().unwrap();
        let count = usize::try_from(u64::from_le_bytes(tail[56..64].try_into().unwrap()))
            .map_err(|_| INVALID)?;
        if !(1..=MAX_DURABLE_BLOCKS).contains(&count) || first_seq == 0 {
            return Err(INVALID);
        }
        let directory_bytes = count
            .checked_mul(DIRECTORY_RECORD)
            .and_then(|len| len.checked_add(DIRECTORY_TAIL))
            .ok_or(INVALID)?;
        let data_end = file_len
            .checked_sub(directory_bytes as u64)
            .ok_or(INVALID)?;
        if data_end == 0 {
            return Err(INVALID);
        }
        let mut records = vec![0; count * DIRECTORY_RECORD];
        file.read_exact_at(&mut records, data_end)?;
        let digest = Sha256::new()
            .chain_update(&records)
            .chain_update(tail)
            .finalize();
        if format!("{digest:x}") != directory_sha256 {
            return Err(INVALID);
        }

        let mut blocks = Vec::with_capacity(count);
        let (mut previous_seq, mut previous_rows, mut previous_end) = (first_seq - 1, 0, 0);
        for record in records.as_chunks::<DIRECTORY_RECORD>().0 {
            let last_seq = u64::from_le_bytes(record[..8].try_into().unwrap());
            let rows = u64::from_le_bytes(record[8..16].try_into().unwrap());
            let end = u64::from_le_bytes(record[16..24].try_into().unwrap());
            let frame_len = end.checked_sub(previous_end).ok_or(INVALID)?;
            let block_rows = rows.checked_sub(previous_rows).ok_or(INVALID)?;
            if !(1..=BATCH).contains(&block_rows)
                || last_seq <= previous_seq
                || last_seq > super::MAX_SEQ
                || end > data_end
                || !(HEADER as u64 + 1..=HEADER as u64 + MAX_RAW as u64).contains(&frame_len)
                || block_rows > last_seq.saturating_sub(previous_seq)
            {
                return Err(INVALID);
            }
            blocks.push(Block {
                last_seq,
                rows,
                end,
                digest: record[24..56].try_into().unwrap(),
            });
            previous_seq = last_seq;
            previous_rows = rows;
            previous_end = end;
        }
        if previous_end != data_end
            || raw_bytes < previous_rows
            || raw_bytes > count as u64 * MAX_RAW as u64
        {
            return Err(INVALID);
        }
        Ok(Self {
            first_seq,
            last_seq: previous_seq,
            rows: previous_rows,
            raw_bytes,
            raw_digest,
            blocks,
        })
    }

    pub fn for_report(file: &File, hash: &str, report: &TimelineArchiveReport) -> Result<Self> {
        let directory = Self::open(file, hash)?;
        if directory.first_seq != report.first_seq
            || directory.last_seq != report.last_seq
            || directory.rows != report.rows
            || directory.raw_bytes != report.bytes
        {
            return Err(INVALID);
        }
        Ok(directory)
    }

    pub fn page(&self, file: &File, query: Query, page: &mut Page) -> Result<()> {
        select(file, self.first_seq, &self.blocks, query, page)
    }

    /// Verify every compressed frame and the directory's original-byte digest.
    pub fn verify_all(
        &self,
        file: &File,
        mut visit: impl FnMut(TimelineRow, &[u8]) -> Result<()>,
    ) -> Result<[u8; 32]> {
        let mut hasher = Sha256::new();
        let mut bytes = 0u64;
        for index in 0..self.blocks.len() {
            visit_block(file, self.first_seq, &self.blocks, index, |row, line, _| {
                bytes = bytes.checked_add(line.len() as u64).ok_or(INVALID)?;
                hasher.update(line);
                visit(row, line)
            })?;
        }
        if bytes != self.raw_bytes || hasher.finalize()[..] != self.raw_digest {
            return Err(INVALID);
        }
        Ok(self.raw_digest)
    }
}

/// Independent decoder for a snapshot scan. The directory digest was pinned
/// at snapshot creation. Read only from that descriptor, never by pathname.
pub(crate) struct PackedReader<'a> {
    file: &'a File,
    directory: DurableArchive,
    next: usize,
    raw: Cursor<Vec<u8>>,
}

impl<'a> PackedReader<'a> {
    pub(super) fn new(file: &'a File, hash: &str) -> io::Result<Self> {
        let directory = DurableArchive::open(file, hash).map_err(io::Error::other)?;
        Ok(Self {
            file,
            directory,
            next: 0,
            raw: Cursor::default(),
        })
    }

    pub(crate) fn complete(&self) -> io::Result<bool> {
        let blocks = &self.directory.blocks;
        let size =
            blocks.last().unwrap().end + (blocks.len() * DIRECTORY_RECORD + DIRECTORY_TAIL) as u64;
        Ok(self.next == blocks.len()
            && self.raw.position() == self.raw.get_ref().len() as u64
            && self.file.metadata()?.len() == size)
    }
}

impl Read for PackedReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if !buf.is_empty()
            && self.raw.position() == self.raw.get_ref().len() as u64
            && self.next < self.directory.blocks.len()
        {
            self.raw = Cursor::new(
                read_block(self.file, &self.directory.blocks, self.next)
                    .map_err(io::Error::other)?,
            );
            self.next += 1;
        }
        self.raw.read(buf)
    }
}

/// Temporary compressed copy of one verified physical segment. The directory
/// stays in memory; dropping this handle discards the file. Both calls block.
pub struct TimelineArchiveBlocks {
    file: File,
    first_seq: u64,
    blocks: Vec<Block>,
}

impl TimelineArchiveBlocks {
    /// Stream a segment from compact_archive or extend_archive without republishing it.
    pub fn encode(report: &TimelineArchiveReport) -> Result<Self> {
        TimelineArchiveChain::new(vec![report.clone()], 0)?;
        let directory = report.archive_path.parent().ok_or(INVALID)?;
        let source = open_regular_nofollow(&report.archive_path)?;
        let mut file = tempfile::tempfile_in(directory)?;
        let mut encoder = Encoder::new(&mut file, usize::MAX);
        verify(report, &source, |row, line| encoder.push(row.seq, line))?;
        let blocks = encoder.finish()?;
        Ok(Self {
            file,
            first_seq: report.first_seq,
            blocks,
        })
    }

    /// Verify only blocks needed for this page; never return a partial page on error.
    pub fn read_range(&self, start_seq: u64, limit: usize) -> Result<Vec<TimelineRow>> {
        if start_seq == 0 {
            return Err(StorageError::Invalid("timeline range starts at one"));
        }
        let mut page = Page::default();
        select(
            &self.file,
            self.first_seq,
            &self.blocks,
            Query::Range {
                start: start_seq,
                limit,
            },
            &mut page,
        )?;
        Ok(page.rows)
    }
}

pub(super) fn select(
    file: &File,
    first_seq: u64,
    blocks: &[Block],
    query: Query,
    page: &mut Page,
) -> Result<()> {
    let first = match query {
        Query::Range { start, .. } => blocks.partition_point(|b| b.last_seq < start),
        Query::Tail { skip, .. } => blocks.partition_point(|b| b.rows <= skip),
    };
    for i in first..blocks.len() {
        if page.rows.len() == query.limit() {
            break;
        }
        let offset = if i == 0 { 0 } else { blocks[i - 1].end };
        page.bytes += blocks[i].end - offset;
        visit_block(file, first_seq, blocks, i, |row, _, ordinal| {
            query.collect(&mut page.rows, row, ordinal);
            Ok(())
        })?;
    }
    Ok(())
}

/// Validate the complete frame, including the rows beyond the requested page.
pub(super) fn visit_block(
    file: &File,
    first_seq: u64,
    blocks: &[Block],
    i: usize,
    mut visit: impl FnMut(TimelineRow, &[u8], u64) -> Result<()>,
) -> Result<()> {
    let raw = read_block(file, blocks, i)?;
    let (mut previous, mut ordinal) = if i == 0 {
        (0, 0)
    } else {
        (blocks[i - 1].last_seq, blocks[i - 1].rows)
    };
    for line in raw.split_inclusive(|&b| b == b'\n') {
        let row: TimelineRow = serde_json::from_slice(line).map_err(|_| INVALID)?;
        if row.seq <= previous
            || row.seq > blocks[i].last_seq
            || (ordinal == 0 && row.seq != first_seq)
            || ordinal >= blocks[i].rows
        {
            return Err(INVALID);
        }
        previous = row.seq;
        visit(row, line, ordinal)?;
        ordinal += 1;
    }
    if ordinal != blocks[i].rows || previous != blocks[i].last_seq {
        return Err(INVALID);
    }
    Ok(())
}

pub(super) fn read_block(file: &File, blocks: &[Block], i: usize) -> Result<Vec<u8>> {
    let offset = if i == 0 { 0 } else { blocks[i - 1].end };
    let mut frame = vec![0; (blocks[i].end - offset) as usize];
    file.read_exact_at(&mut frame, offset)?;
    if Sha256::digest(&frame)[..] != blocks[i].digest {
        return Err(INVALID);
    }
    decode(&frame)
}

fn decode(frame: &[u8]) -> Result<Vec<u8>> {
    let payload = frame.get(HEADER..).ok_or(INVALID)?;
    let size = u32::from_le_bytes(frame[8..12].try_into().unwrap()) as usize;
    if &frame[..8] != MAGIC
        || !(1..=MAX_RAW).contains(&size)
        || payload.len() > size
        || frame[12..16] != (payload.len() as u32).to_le_bytes()
    {
        return Err(INVALID);
    }
    let raw = if payload.len() == size {
        payload.to_vec()
    } else {
        decompress_to_vec_with_limit(payload, size).map_err(|_| INVALID)?
    };
    if raw.len() != size
        || raw.last() != Some(&b'\n')
        || Sha256::digest(&raw)[..] != frame[16..HEADER]
    {
        return Err(INVALID);
    }
    Ok(raw)
}

#[cfg(test)]
#[tokio::test]
async fn durable_compressed_directory_reopens_and_checks_only_selected_frames() {
    let home = tempfile::tempdir().unwrap();
    let store = crate::TimelineStore::new(home.path());
    let data: String = (1..=257)
        .map(|i| format!("{{\"seq\":{},\"timestamp\":\"t\",\"item\":null}}\n", i * 2))
        .collect();
    std::fs::write(home.path().join("durable.jsonl"), &data).unwrap();
    let report = store.compact_archive("durable", 514).await.unwrap();
    let mut packed = tempfile::tempfile_in(home.path()).unwrap();
    let (source, hash) = encode_durable(
        home.path(),
        "durable",
        &mut data.as_bytes(),
        514,
        &mut packed,
    )
    .unwrap();
    assert_eq!(source.bytes, report.bytes);
    packed.sync_all().unwrap();
    let packed_bytes = packed.metadata().unwrap().len();
    eprintln!(
        "durable compressed archive: {} source bytes -> {packed_bytes} bytes ({} blocks, {} directory bytes)",
        report.bytes,
        report.rows.div_ceil(128),
        report.rows.div_ceil(128) * DIRECTORY_RECORD as u64 + DIRECTORY_TAIL as u64,
    );
    assert!(packed_bytes < report.bytes);

    let archive = DurableArchive::for_report(&packed, &hash, &report).unwrap();
    archive.verify_all(&packed, |_, _| Ok(())).unwrap();
    assert_eq!(archive.rows, 257);
    assert_eq!(archive.last_seq, 514);
    let page = |archive: &DurableArchive, start, limit| -> Result<Vec<TimelineRow>> {
        let mut page = Page::default();
        archive.page(&packed, Query::Range { start, limit }, &mut page)?;
        Ok(page.rows)
    };
    assert_eq!(page(&archive, 1, usize::MAX).unwrap().len(), 257);
    for (start, limit) in [(513, 1), (255, 3), (1, 257), (257, 1), (515, 2)] {
        let expected = store
            .read_archive_range("durable", start, limit)
            .await
            .unwrap();
        assert_eq!(page(&archive, start, limit).unwrap(), expected);
    }

    // A damaged frame fails closed when selected, while an independent later
    // frame remains readable; no whole-file fallback masks the corruption.
    packed.write_all_at(b"!", HEADER as u64).unwrap();
    let reopened = DurableArchive::open(&packed, &hash).unwrap();
    assert!(page(&reopened, 1, 1).is_err());
    assert_eq!(page(&reopened, 514, 1).unwrap()[0].seq, 514);
    assert!(reopened.verify_all(&packed, |_, _| Ok(())).is_err());

    let footer_byte = packed.metadata().unwrap().len() - 1;
    packed.write_all_at(b"!", footer_byte).unwrap();
    assert!(DurableArchive::open(&packed, &hash).is_err());
}

#[cfg(test)]
#[tokio::test]
async fn compressed_blocks_random_access() {
    let home = tempfile::tempdir().unwrap();
    let store = crate::TimelineStore::new(home.path());
    let data: String = (1..=257)
        .map(|i| format!("{{\"seq\":{},\"timestamp\":\"t\",\"item\":null}}\n", i * 2))
        .collect();
    std::fs::write(home.path().join("a.jsonl"), &data).unwrap();
    let report = store.compact_archive("a", 514).await.unwrap();
    let copy = TimelineArchiveBlocks::encode(&report).unwrap();
    assert_eq!(copy.blocks.len(), 3);
    let stored = copy.file.metadata().unwrap().len();
    eprintln!("{} source bytes -> {stored} block bytes", report.bytes);
    assert!(stored < report.bytes);
    for (start, limit) in [(513, 1), (255, 3), (1, 257), (257, 1), (515, 2)] {
        let expected = store.read_archive_range("a", start, limit).await.unwrap();
        assert_eq!(copy.read_range(start, limit).unwrap(), expected);
    }
    let mut frame = vec![0; copy.blocks[0].end as usize];
    copy.file.read_exact_at(&mut frame, 0).unwrap();
    for size in [1024, MAX_RAW + 1] {
        frame[8..12].copy_from_slice(&(size as u32).to_le_bytes());
        assert!(decode(&frame).is_err());
    }
    copy.file.write_all_at(b"!", copy.blocks[0].end).unwrap();
    assert!(copy.read_range(256, 2).is_err());
    assert_eq!(copy.read_range(513, 1).unwrap()[0].seq, 514);
    assert_eq!(std::fs::read(report.archive_path).unwrap(), data.as_bytes());
}

#[cfg(test)]
#[path = "timeline_archive_blocks_tests.rs"]
mod recovery_tests;
