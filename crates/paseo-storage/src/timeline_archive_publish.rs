//! Plan against physical row counts, then stream only final output segments.
//! The caller holds the transaction and hot history locks until root publication.
use std::{
    fs::File,
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    ops::Range,
    path::Path,
};

use super::{
    MAX_SEGMENTS, PinnedArchive, TimelineArchiveChain, TimelineArchiveReport as Report,
    blocks::FrameBudget, index, open_regular_nofollow, scan_prefix, verify,
};
use crate::{Result, StorageError};

/// An empty range at the end means append without rewriting any old segment.
/// The fresh delta costs the same in every plan. Charge only the old bytes
/// rewritten per slot freed, accounting for every output chunk of the run.
fn choose_merge(old: &[Report], fresh_rows: u64) -> Result<Range<usize>> {
    let n = old.len();
    let fresh_slots = fresh_rows.div_ceil(index::MAX_ROWS);
    let needed = (n as u64 + fresh_slots).saturating_sub(MAX_SEGMENTS as u64);
    if needed == 0 {
        return Ok(n..n);
    }
    let mut best: Option<(u128, u128, Range<usize>)> = None;
    for start in 0..n {
        let (mut rows, mut bytes) = (0, 0u128);
        for end in start + 1..=n {
            let segment = &old[end - 1];
            if segment.rows > index::MAX_ROWS {
                break; // Keep an oversized explicit single-file seal intact.
            }
            bytes += u128::from(segment.bytes);
            rows += segment.rows;
            let mut inputs = (end - start) as u64;
            if end == n {
                inputs += fresh_slots;
                rows += fresh_rows;
            }
            let freed = inputs - rows.div_ceil(index::MAX_ROWS);
            if freed < needed {
                continue;
            }
            let freed = u128::from(freed);
            // Exact ratio, then most spare slots, then earliest start.
            if best.as_ref().is_none_or(|(cost, slots, _)| {
                bytes * slots < cost * freed || (bytes * slots == cost * freed && freed > *slots)
            }) {
                best = Some((bytes, freed, start..end));
            }
        }
    }
    best.map(|(_, _, range)| range).ok_or(StorageError::Invalid(
        "archive segment capacity exceeded; compact explicitly",
    ))
}

/// Count the delta and every possible adjacent pair in the same pass that
/// checks the snapshot. Sequence numbers are not physical row counts.
#[derive(Default)]
pub(super) struct Delta {
    pairs: [FrameBudget; MAX_SEGMENTS],
    fresh: FrameBudget,
    slot: usize,
    last: u64,
    pub bytes: u64,
}

impl Delta {
    pub fn observe(&mut self, old: &[Report], seq: u64, len: usize) {
        while self.slot < old.len() && seq > old[self.slot].last_seq {
            self.slot += 1;
        }
        if self.slot == old.len() {
            self.fresh.push(len);
            self.bytes += len as u64;
            self.last = seq;
        }
        if old.len() == MAX_SEGMENTS {
            if self.slot > 0 {
                self.pairs[self.slot - 1].push(len);
            }
            if self.slot < old.len() {
                self.pairs[self.slot].push(len);
            }
        }
    }

    /// Index of the left member. The final candidate includes the new rows.
    fn merge(&self, old: &[Report], through: u64) -> Result<Option<usize>> {
        if self.last != through || !self.fresh.fits() {
            return Err(StorageError::Invalid("invalid or oversized trim delta"));
        }
        if old.len() < MAX_SEGMENTS {
            return Ok(None);
        }
        (0..old.len())
            .filter(|&i| self.pairs[i].fits())
            .min_by_key(|&i| old[i].bytes + old.get(i + 1).map_or(0, |r| r.bytes))
            .map(Some)
            .ok_or(StorageError::Invalid("no adjacent trim segments fit"))
    }
}

pub(super) struct Publisher<'a> {
    pub directory: &'a Path,
    pub id: &'a str,
    pub hot: &'a File,
    #[cfg(test)]
    pub counters: &'a super::ArchiveCache,
}

impl Publisher<'_> {
    fn reader_at(&self, offset: u64) -> Result<BufReader<&File>> {
        let mut file = self.hot;
        file.seek(SeekFrom::Start(offset))?;
        Ok(BufReader::new(file))
    }

    pub fn extend(&self, base: &TimelineArchiveChain, through: u64) -> Result<Vec<Report>> {
        let old = &base.segments;
        let n = old.len();
        let free_rows = (MAX_SEGMENTS - n) as u64 * index::MAX_ROWS;
        // A sequence gap may be retired. Only skip counting when even the
        // largest possible delta fits, never use a gap to decide to merge.
        let merge = if through.saturating_sub(base.last_seq) <= free_rows {
            n..n
        } else {
            let (delta, _) = scan_prefix(
                self.directory,
                self.id,
                &mut self.reader_at(base.bytes)?,
                through,
                MAX_SEGMENTS as u64 * index::MAX_ROWS + 1,
                |_, _| Ok(()),
            )?;
            if delta.rows == 0 {
                return Ok(old.clone());
            }
            choose_merge(old, delta.rows)?
        };
        let mut segments = old[..merge.start].to_vec();
        if merge.end < n {
            // Interior run: preserve the untouched suffix, including its
            // independent index hashes. Seek past it before writing the delta.
            self.write_until(&mut segments, old[merge.end - 1].last_seq, index::MAX_ROWS)?;
            segments.extend_from_slice(&old[merge.end..]);
        }
        // A suffix merge streams straight through the seam, with no staging
        // of a delta file that would immediately become unreachable.
        self.write_until(&mut segments, through, index::MAX_ROWS)?;
        Ok(segments)
    }

    pub fn compact(&self, through: u64) -> Result<Vec<Report>> {
        let mut segments = Vec::new();
        self.write_until(&mut segments, through, u64::MAX)?;
        Ok(segments)
    }

    pub fn compress(&self, through: u64) -> Result<Report> {
        self.compress_from(&mut self.reader_at(0)?, through)
    }

    /// Recompress at most one pair from the pinned old chain. Only the hot
    /// delta can follow its last segment; never seek by cumulative cold bytes.
    pub fn advance(
        &self,
        base: &TimelineArchiveChain,
        pinned: &PinnedArchive,
        through: u64,
        delta: &Delta,
    ) -> Result<TimelineArchiveChain> {
        let mut segments = base.segments.clone();
        let merge = delta.merge(&segments, through)?;
        let mut hot = self.hot;
        hot.rewind()?;
        let fresh = hot.take(delta.bytes);
        if let Some(i) = merge {
            let end = (i + 2).min(segments.len());
            let cold = crate::timeline_retirement::cold_reader(&pinned.segments[i..end]);
            if i + 1 == segments.len() {
                segments[i] =
                    self.compress_from(&mut BufReader::new(cold.chain(fresh)), through)?;
                return TimelineArchiveChain::new(segments, base.sealed_high_seq);
            }
            let pair = self.compress_from(&mut BufReader::new(cold), segments[i + 1].last_seq)?;
            segments.splice(i..end, [pair]);
        }
        segments.push(self.compress_from(&mut BufReader::new(fresh), through)?);
        TimelineArchiveChain::new(segments, base.sealed_high_seq)
    }

    fn compress_from(&self, input: &mut impl std::io::BufRead, through: u64) -> Result<Report> {
        let mut temp = tempfile::Builder::new()
            .prefix(".archive-")
            .tempfile_in(self.directory)?;
        let (mut report, hash) = super::blocks::encode_durable(
            self.directory,
            self.id,
            input,
            through,
            temp.as_file_mut(),
        )?;
        report.version = super::PACKED_VERSION;
        report.archive_path = self
            .directory
            .join(format!("{}.archive-{hash}.zarc", self.id));
        self.persist(temp, &report)?;
        Ok(report)
    }

    fn persist(&self, temp: tempfile::NamedTempFile, report: &Report) -> Result<File> {
        storage_io!("segment.sync", temp.as_file().sync_all())?;
        #[cfg(test)]
        self.counters.cold_written.fetch_add(
            temp.as_file().metadata()?.len(),
            std::sync::atomic::Ordering::Relaxed,
        );
        let cold = match storage_publish!("segment.rename", temp, &report.archive_path) {
            Ok(file) => file,
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {
                let file = open_regular_nofollow(&report.archive_path)?;
                verify(report, &file, |_, _| Ok(()))?;
                file
            }
            Err(error) => return Err(error.error.into()),
        };
        #[cfg(test)]
        super::segments_tests::checkpoint(self.directory, "data");
        Ok(cold)
    }

    fn write_until(&self, segments: &mut Vec<Report>, through: u64, chunk: u64) -> Result<()> {
        let mut input = self.reader_at(segments.iter().map(|s| s.bytes).sum())?;
        while segments.last().is_none_or(|s| s.last_seq < through) {
            let mut temp = tempfile::Builder::new()
                .prefix(".archive-")
                .tempfile_in(self.directory)?;
            let mut index = index::Builder::default();
            let mut report = {
                let file = temp.as_file_mut();
                #[cfg(test)]
                let file = crate::io_recovery::writer("segment.write", file);
                let mut out = BufWriter::new(file);
                let (report, _) = scan_prefix(
                    self.directory,
                    self.id,
                    &mut input,
                    through,
                    chunk,
                    |row, line| {
                        index.push(row.seq, line);
                        out.write_all(line)?;
                        Ok(())
                    },
                )?;
                out.flush()?;
                report
            };
            if report.rows == 0 && !segments.is_empty() {
                break;
            }
            let cold = self.persist(temp, &report)?;
            index.publish(self.directory, &mut report, &cold, self.hot)?;
            let full = report.rows == chunk;
            segments.push(report);
            if !full {
                break;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advance_frame_limit_counts_wide_lines_not_sequence_distance() {
        // One maximum-size JSONL line per block. Charge actual lengths without
        // allocating 32 GiB just to exercise a directory capacity boundary.
        let wide = super::super::blocks::MAX_RAW;
        let plan = |rows: u64, fresh: u64| {
            let old: Vec<_> = (0..MAX_SEGMENTS as u64)
                .map(|i| Report {
                    version: super::super::PACKED_VERSION,
                    agent_id: "agent".into(),
                    first_seq: 2 * i * rows + 1,
                    last_seq: 2 * (i + 1) * rows - 1,
                    rows,
                    bytes: rows * wide as u64,
                    archive_path: Default::default(),
                    index_sha256: None,
                })
                .collect();
            let mut delta = Delta::default();
            let through = old.last().unwrap().last_seq + 2 * fresh;
            for seq in (1..=through).step_by(2) {
                delta.observe(&old, seq, wide);
            }
            assert_eq!(delta.bytes, fresh * wide as u64);
            delta.merge(&old, through)
        };
        assert_eq!(plan(4096, 4096).unwrap(), Some(7)); // cheaper suffix
        assert_eq!(plan(4096, 4097).unwrap(), Some(0)); // first interior pair
        assert_eq!(plan(4096, 8192).unwrap(), Some(0));
        assert!(plan(4096, 8193).is_err()); // oversized delta
        assert!(plan(4097, 4096).is_err()); // no adjacent pair fits
    }

    #[test]
    fn archive_v3_merge_charges_net_slots_after_rechunking() {
        let cap = index::MAX_ROWS;
        let mut old: Vec<_> = (0..MAX_SEGMENTS as u64)
            .map(|i| Report {
                version: super::super::VERSION,
                agent_id: "agent".into(),
                first_seq: i * cap + 1,
                last_seq: (i + 1) * cap,
                rows: cap,
                bytes: cap * 100,
                archive_path: Default::default(),
                index_sha256: None,
            })
            .collect();
        assert_eq!(choose_merge(&old, 0).unwrap(), 8..8);
        assert!(choose_merge(&old, 1).is_err());
        // No pair fits a single chunk. Three adjacent 2/3-full chunks
        // release one slot, not two. The cheapest such run is in the middle.
        for s in &mut old {
            s.rows = (cap * 2) / 3;
        }
        for s in &mut old[2..5] {
            s.bytes = cap * 40;
        }
        assert_eq!(choose_merge(&old, cap).unwrap(), 2..5);
        // Two new chunks force a larger run. Three are impossible.
        assert_eq!(choose_merge(&old, 2 * cap).unwrap(), 0..6);
        assert!(choose_merge(&old, 3 * cap).is_err());
        // One new row fits inside the last segment. It must never force a
        // rewrite of a legacy oversized explicit prefix.
        old[0].rows = cap + 1;
        assert_eq!(choose_merge(&old, 1).unwrap(), 7..8);
        assert!(choose_merge(&old, 8 * cap).is_err());
    }
}

#[cfg(test)]
#[path = "timeline_archive_chunk_tests.rs"]
mod chunk_tests;
