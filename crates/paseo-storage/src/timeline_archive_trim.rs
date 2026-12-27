//! First cut: publish the receipt first. Later cuts require a WAL since the
//! previous receipt is still authoritative until the hot inode is replaced.
use std::{
    fs::{self, File, Metadata},
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{TimelineArchiveChain as Chain, open_optional_regular, open_regular_nofollow};
use crate::{
    Result, StorageError, TimelineStore, blocking, component,
    timeline::{history_stamp, metadata_stamp},
};

#[path = "timeline_archive_advance.rs"]
mod advance;
pub(super) use advance::pending;
pub(crate) use advance::recover;

const INVALID: StorageError = StorageError::Invalid("invalid timeline trim receipt or source");
const MAX_RECEIPT: u64 = 2048;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cut {
    version: u32,
    before: [u64; 2],
    after: [u64; 2],
    root: [u8; 32],
    retained: u64,
    digest: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Receipt {
    cut: Cut,
    pub(crate) token: String,
}

fn identity(meta: &Metadata) -> [u64; 2] {
    [meta.dev(), meta.ino()]
}

fn commitment(cut: &Cut) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(cut)?)))
}

fn read_receipt(path: &Path) -> Result<Option<Receipt>> {
    let Some(file) = open_optional_regular(&path.with_extension("trim.json"))? else {
        return Ok(None);
    };
    if file.metadata()?.len() > MAX_RECEIPT {
        return Err(INVALID);
    }
    let receipt: Receipt =
        serde_json::from_reader(file.take(MAX_RECEIPT + 1)).map_err(|_| INVALID)?;
    receipt.validate()?;
    Ok(Some(receipt))
}

/// Only the initial (v1) receipt may be visible before the rename. A v2
/// receipt on the wrong inode can never turn a suffix into a full source.
pub(crate) fn active(path: &Path) -> Result<Option<Receipt>> {
    let Some(receipt) = read_receipt(path)? else {
        return Ok(None);
    };
    let cut = &receipt.cut;
    let meta = path.symlink_metadata()?;
    if !meta.is_file() {
        return Err(INVALID);
    }
    if cut.version == 1 && identity(&meta) == cut.before {
        return Ok(None);
    }
    if identity(&meta) != cut.after || meta.len() < cut.retained {
        return Err(INVALID);
    }
    Ok(Some(receipt))
}

pub(super) fn layout(path: &Path) -> Result<(Option<Chain>, Option<Receipt>)> {
    let root = super::manifest_for(path)?;
    let receipt = active(path)?;
    if let Some(receipt) = &receipt
        && !receipt.matches(root.as_ref().ok_or(INVALID)?)?
    {
        return Err(INVALID);
    }
    Ok((root, receipt))
}

impl Receipt {
    fn validate(&self) -> Result<()> {
        if !matches!(self.cut.version, 1 | 2)
            || self.cut.before == self.cut.after
            || self.cut.retained == 0
            || commitment(&self.cut)? != self.token
        {
            return Err(INVALID);
        }
        Ok(())
    }

    fn matches(&self, root: &Chain) -> Result<bool> {
        Ok(self.cut.root == <[u8; 32]>::from(Sha256::digest(root.encode()?)))
    }

    pub(crate) fn covers_offset(&self, offset: u64) -> bool {
        offset >= self.cut.retained
    }

    /// The retained baseline is irreplaceable. Never quarantine a damaged
    /// baseline as if it were a torn append, even when the first row is valid.
    pub(super) fn verify(&self, path: &Path, mut hot: &File) -> Result<()> {
        let before = hot.metadata()?;
        if identity(&before) != self.cut.after {
            return Err(INVALID);
        }
        hot.rewind()?;
        let mut hash = Sha256::new();
        if std::io::copy(&mut hot.take(self.cut.retained), &mut hash)? != self.cut.retained
            || hash.finalize()[..] != self.cut.digest
            || metadata_stamp(&before) != history_stamp(hot)?
        {
            return Err(INVALID);
        }
        hot.rewind()?;
        // Reject stale full-file redo *before* any crash-tail repair.
        crate::timeline_control::validate_trim_control(path)
    }
}

/// Persistent writers must notice edits to any source of their pinned prefix.
#[derive(Debug)]
pub(super) struct Witness(Vec<(PathBuf, String)>);

impl Witness {
    pub(super) fn capture(path: &Path, root: &Chain) -> Result<Self> {
        let files = [
            path.with_extension("trim.json"),
            path.with_extension("archive.json"),
        ]
        .into_iter()
        .chain(root.segments.iter().map(|r| r.archive_path.clone()));
        let mut versions = Vec::new();
        for file in files {
            versions.push((file.clone(), metadata_stamp(&file.symlink_metadata()?)));
        }
        Ok(Self(versions))
    }

    pub(super) fn unchanged(&self) -> bool {
        self.0.iter().all(|(path, version)| {
            path.symlink_metadata()
                .is_ok_and(|m| m.is_file() && metadata_stamp(&m) == *version)
        })
    }
}

impl TimelineStore {
    /// Replace a validated full JSONL with its nonempty unarchived suffix.
    /// Returns the logical bytes removed, not blocks freed (snapshots pin FDs).
    /// After this cut the current archive is immutable and required for writes.
    pub async fn trim_archive_prefix(&self, agent_id: &str, through_seq: u64) -> Result<u64> {
        component(agent_id)?;
        let guard = self.locks.get(agent_id).lock_owned().await;
        let path = self.directory.join(format!("{agent_id}.jsonl"));
        blocking(move || {
            let _guard = guard;
            let _transaction = crate::timeline_control::transaction_lock(&path, true)?;
            trim(&path, through_seq)
        })
        .await
    }
}

fn ready_control(path: &Path) -> Result<crate::TimelineControl> {
    let control = crate::timeline_control::read_detached(path)?;
    if control.provider_switch.is_some()
        || control.rewind.is_some()
        || control.claude_rewind_redo.is_some()
    {
        return Err(StorageError::Invalid(
            "timeline transaction pending before trim",
        ));
    }
    Ok(control)
}

fn trim(path: &Path, through: u64) -> Result<u64> {
    let (root, receipt) = layout(path)?;
    let root = root.ok_or(INVALID)?;
    if receipt.is_some()
        || through == 0
        || through != root.last_seq
        || through != root.sealed_high_seq
        || root
            .segments
            .iter()
            .any(|s| !s.is_packed() && !s.is_cold_path())
    {
        return Err(StorageError::Invalid(
            "timeline archive is not eligible for trimming",
        ));
    }
    let hot = open_regular_nofollow(path)?;
    FileExt::lock_exclusive(&hot)?;
    let meta = hot.metadata()?;
    if meta.len() <= root.bytes || super::verify_overlap(&root, Some(&hot), |_| {})?.detached() {
        return Err(INVALID);
    }
    let snapshot = crate::timeline_retirement::snapshot_locked(path, ready_control(path)?)?;
    if snapshot.complete_len != meta.len() {
        return Err(INVALID);
    }
    snapshot.scan(|_| Ok(()))?;

    let directory = path.parent().ok_or(INVALID)?;
    let (temp, receipt) = prepare_suffix(directory, &hot, &meta, &root, root.bytes, 1)?;
    crate::write_file_atomic(
        &path.with_extension("trim.json"),
        &serde_json::to_vec(&receipt)?,
    )?;
    #[cfg(test)]
    super::segments_tests::checkpoint(directory, "trim-prepared");
    if metadata_stamp(&meta) != metadata_stamp(&fs::symlink_metadata(path)?) {
        return Err(INVALID);
    }
    storage_io!("trim.rename", temp.persist(path).map_err(|e| e.error))?;
    #[cfg(test)]
    super::segments_tests::checkpoint(directory, "trim-renamed");
    storage_io!("trim.dir", File::open(directory)?.sync_all())?;
    Ok(root.bytes)
}

fn prepare_suffix(
    directory: &Path,
    mut hot: &File,
    meta: &Metadata,
    root: &Chain,
    skip: u64,
    version: u32,
) -> Result<(tempfile::NamedTempFile, Receipt)> {
    if skip >= meta.len() {
        return Err(INVALID);
    }
    let mut temp = tempfile::Builder::new()
        .prefix(".trim-")
        .tempfile_in(directory)?;
    hot.seek(SeekFrom::Start(skip))?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 32 * 1024];
    loop {
        let count = hot.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hash.update(&buffer[..count]);
        storage_write!("suffix.write", temp, &buffer[..count])?;
    }
    storage_io!("suffix.sync", temp.as_file().sync_all())?;
    let suffix = temp.as_file().metadata()?;
    if suffix.len() != meta.len() - skip || metadata_stamp(meta) != history_stamp(hot)? {
        return Err(INVALID);
    }
    let cut = Cut {
        version,
        before: identity(meta),
        after: identity(&suffix),
        root: Sha256::digest(root.encode()?).into(),
        retained: suffix.len(),
        digest: hash.finalize().into(),
    };
    let receipt = Receipt {
        token: commitment(&cut)?,
        cut,
    };
    Ok((temp, receipt))
}

#[cfg(test)]
#[path = "timeline_archive_trim_tests.rs"]
mod recovery_tests;
