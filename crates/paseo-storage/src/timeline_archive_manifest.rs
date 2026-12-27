//! The manifest is the only authority for membership. Never infer a missing
//! segment from a sequence gap: that gap may be a genuine retirement.
use std::{io::Read, path::Path};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    INDEXED_VERSION, MAX_MANIFEST, MAX_SEQ, PACKED_VERSION, TimelineArchiveReport as Report,
    VERSION, open_regular_nofollow,
};
use crate::{Result, StorageError};

const CHAIN_VERSION: u32 = 3;
pub(super) const MAX_SEGMENTS: usize = 8;
const INVALID: StorageError = StorageError::Invalid("invalid timeline archive manifest");

/// Normalized physical coverage. A segment report describes one immutable
/// file, not the cumulative prefix. `sealed_high_seq` survives a shorter reseal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimelineArchiveChain {
    pub version: u32,
    pub segments: Vec<Report>,
    pub first_seq: u64,
    pub last_seq: u64,
    pub rows: u64,
    pub bytes: u64,
    pub sealed_high_seq: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment {
    first_seq: u64,
    last_seq: u64,
    rows: u64,
    bytes: u64,
    sha256: String,
    // Legacy roots committed to the implicit `.jsonl` path. Omit false
    // to preserve their exact field order and canonical hash input.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    cold: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    packed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    index_sha256: Option<String>,
}

// Field order is part of the v3 format. Hash compact JSON without the final
// field, not an unordered JSON map or the spelling of the input document.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Root {
    version: u32,
    agent_id: String,
    sealed_high_seq: u64,
    segments: Vec<Segment>,
    #[serde(skip_serializing_if = "String::is_empty")]
    root_sha256: String,
}

pub(super) fn valid_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub(super) fn digest(report: &Report) -> Result<&str> {
    report
        .archive_path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(&format!("{}.archive-", report.agent_id)))
        .and_then(|name| {
            if report.is_packed() {
                name.strip_suffix(".zarc")
            } else {
                name.strip_suffix(".jsonl")
                    .or_else(|| name.strip_suffix(".cold"))
            }
        })
        .filter(|hash| valid_digest(hash))
        .ok_or(INVALID)
}

impl Root {
    fn commitment(&self) -> Result<String> {
        debug_assert!(self.root_sha256.is_empty());
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }

    fn decode(mut self, directory: &Path, id: &str) -> Result<TimelineArchiveChain> {
        let expected = std::mem::take(&mut self.root_sha256);
        if !matches!(self.version, CHAIN_VERSION | PACKED_VERSION)
            || self.agent_id != id
            || self.commitment()? != expected
            || !(1..=MAX_SEGMENTS).contains(&self.segments.len())
        {
            return Err(INVALID);
        }
        let mut reports = Vec::with_capacity(self.segments.len());
        for segment in self.segments {
            if !valid_digest(&segment.sha256) {
                return Err(INVALID);
            }
            let ext = match (segment.cold, segment.packed) {
                (true, true) => return Err(INVALID),
                (true, false) => "cold",
                (false, true) => "zarc",
                (false, false) => "jsonl",
            };
            reports.push(Report {
                version: if segment.packed {
                    PACKED_VERSION
                } else if segment.index_sha256.is_some() {
                    INDEXED_VERSION
                } else {
                    VERSION
                },
                agent_id: id.to_owned(),
                first_seq: segment.first_seq,
                last_seq: segment.last_seq,
                rows: segment.rows,
                bytes: segment.bytes,
                archive_path: directory.join(format!("{id}.archive-{}.{ext}", segment.sha256)),
                index_sha256: segment.index_sha256,
            });
        }
        let chain = TimelineArchiveChain::new(reports, self.sealed_high_seq)?;
        if chain.sealed_high_seq != self.sealed_high_seq || chain.version != self.version {
            return Err(INVALID);
        }
        Ok(chain)
    }
}

impl TimelineArchiveChain {
    pub(super) fn new(segments: Vec<Report>, old_high: u64) -> Result<Self> {
        if !(1..=MAX_SEGMENTS).contains(&segments.len()) || old_high > MAX_SEQ {
            return Err(INVALID);
        }
        let (mut last, mut bytes, mut rows) = (0, 0u64, 0u64);
        for report in &segments {
            let bounds = if report.rows == 0 {
                segments.len() == 1
                    && report.first_seq == 0
                    && report.last_seq == 0
                    && report.bytes == 0
            } else {
                report.first_seq > last
                    && report.first_seq <= report.last_seq
                    && report.last_seq <= MAX_SEQ
                    && report.rows <= report.last_seq - report.first_seq + 1
                    && report.bytes >= report.rows
            };
            let format = match report.version {
                VERSION => report.index_sha256.is_none(),
                INDEXED_VERSION => report.index_sha256.as_deref().is_some_and(valid_digest),
                PACKED_VERSION => {
                    report.rows != 0 && report.index_sha256.is_none() && digest(report).is_ok()
                }
                _ => false,
            };
            if !bounds || !format {
                return Err(INVALID);
            }
            last = report.last_seq;
            bytes = bytes.checked_add(report.bytes).ok_or(INVALID)?;
            rows = rows.checked_add(report.rows).ok_or(INVALID)?;
        }
        Ok(Self {
            version: if segments.iter().any(Report::is_packed) {
                PACKED_VERSION
            } else if segments.len() > 1 || old_high > last {
                CHAIN_VERSION
            } else {
                segments[0].version
            },
            first_seq: segments[0].first_seq,
            last_seq: last,
            sealed_high_seq: last.max(old_high),
            rows,
            bytes,
            segments,
        })
    }

    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = if self.version <= INDEXED_VERSION {
            serde_json::to_vec_pretty(&self.segments[0])?
        } else {
            let mut root = Root {
                version: self.version,
                agent_id: self.segments[0].agent_id.clone(),
                sealed_high_seq: self.sealed_high_seq,
                segments: Vec::with_capacity(self.segments.len()),
                root_sha256: String::new(),
            };
            for segment in &self.segments {
                root.segments.push(Segment {
                    first_seq: segment.first_seq,
                    last_seq: segment.last_seq,
                    rows: segment.rows,
                    bytes: segment.bytes,
                    sha256: digest(segment)?.to_owned(),
                    cold: segment.is_cold_path(),
                    packed: segment.is_packed(),
                    index_sha256: segment.index_sha256.clone(),
                });
            }
            root.root_sha256 = root.commitment()?;
            serde_json::to_vec(&root)?
        };
        bytes.push(b'\n');
        if bytes.len() > MAX_MANIFEST {
            return Err(INVALID);
        }
        Ok(bytes)
    }
}

pub(super) fn load_manifest(directory: &Path, id: &str) -> Result<Option<TimelineArchiveChain>> {
    let file = match open_regular_nofollow(&directory.join(format!("{id}.archive.json"))) {
        Ok(file) => file,
        Err(StorageError::Io(error)) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(None);
        }
        Err(error) => return Err(error),
    };
    let mut bytes = Vec::new();
    file.take(MAX_MANIFEST as u64 + 1).read_to_end(&mut bytes)?;
    decode_manifest(directory, id, &bytes).map(Some)
}

pub(super) fn decode_manifest(
    directory: &Path,
    id: &str,
    bytes: &[u8],
) -> Result<TimelineArchiveChain> {
    if bytes.len() > MAX_MANIFEST {
        return Err(INVALID);
    }
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Wire {
        Single(Report),
        Multiple(Root),
    }
    match serde_json::from_slice(bytes).map_err(|_| INVALID)? {
        Wire::Multiple(root) => root.decode(directory, id),
        Wire::Single(mut report) => {
            if report.version > INDEXED_VERSION {
                return Err(INVALID);
            }
            let hash = digest(&report)?;
            let ext = if report.is_cold_path() {
                "cold"
            } else {
                "jsonl"
            };
            let expected = directory.join(format!("{id}.archive-{hash}.{ext}"));
            if report.agent_id != id || report.archive_path.as_os_str() != expected.as_os_str() {
                return Err(INVALID);
            }
            report.version = report.version.max(VERSION);
            TimelineArchiveChain::new(vec![report], 0)
        }
    }
}

#[cfg(test)]
#[path = "timeline_archive_manifest_tests.rs"]
mod recovery_tests;
