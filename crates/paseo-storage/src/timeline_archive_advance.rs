//! Re-seal an already detached suffix. Neither metadata rename is the commit
//! point: until the WAL is removed, the hot inode decides which pair to use.
use std::{
    fs::{self, File},
    io::Read,
    os::unix::fs::MetadataExt,
    path::Path,
    sync::Arc,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Chain, Receipt, identity, layout, prepare_suffix, read_receipt, ready_control};
#[cfg(test)]
use crate::timeline_archive::segments_tests::checkpoint;
use crate::{
    Result, StorageError, TimelineSnapshot, TimelineStore, blocking, component,
    timeline::metadata_stamp,
    timeline_archive::{
        manifest::decode_manifest,
        manifest_for, open_optional_regular, open_regular_nofollow, pin_trimmed,
        publish::{Delta, Publisher},
    },
    timeline_retirement::build_snapshot,
    write_file_atomic,
};

const INVALID: StorageError = StorageError::Invalid("invalid timeline trim transition");
const MAX_WAL: u64 = 16 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Transition {
    version: u32,
    previous: Receipt,
    next: Receipt,
    manifest: String,
    temporary: String,
    generation: u64,
    history: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Journal {
    transition: Transition,
    checksum: [u8; 32],
}

impl TimelineStore {
    /// Seal another physical prefix and replace the already trimmed hot file.
    /// Keep at least one hot row. Retrying the current seal validates it without
    /// writing anything; on an ambiguous error retry with the same sequence.
    pub async fn advance_trimmed_archive(&self, agent_id: &str, through_seq: u64) -> Result<Chain> {
        component(agent_id)?;
        let guard = self.locks.get(agent_id).lock_owned().await;
        let directory = self.directory.clone();
        let id = agent_id.to_owned();
        #[cfg(test)]
        let counters = self.archives.clone();
        blocking(move || {
            let _guard = guard;
            let path = directory.join(format!("{id}.jsonl"));
            let _transaction = crate::timeline_control::transaction_lock(&path, true)?;
            let hot = open_regular_nofollow(&path)?;
            FileExt::lock_exclusive(&hot)?;
            let publisher = Publisher {
                directory: &directory,
                id: &id,
                hot: &hot,
                #[cfg(test)]
                counters: &counters,
            };
            advance(&path, &publisher, through_seq)
        })
        .await
    }
}

/// Do not call the usual history recovery here. A missing row, unfinished
/// marker or damaged tail must abort a cut, not be repaired as a side effect.
fn snapshot(path: &Path, hot: &File, root: &Chain, cut: &Receipt) -> Result<TimelineSnapshot> {
    if root.rows == 0
        || root.last_seq != root.sealed_high_seq
        || root
            .segments
            .iter()
            .any(|s| !s.is_packed() && !s.is_cold_path())
        || !cut.matches(root)?
    {
        return Err(INVALID);
    }
    cut.verify(path, hot)?;
    let pinned = pin_trimmed(path, root, hot)?;
    let view = build_snapshot(
        path,
        ready_control(path)?,
        Some(hot.try_clone()?),
        Some(Arc::new(pinned)),
    )?;
    if view.complete_len != hot.metadata()?.len() {
        return Err(INVALID);
    }
    Ok(view)
}

fn fingerprint(view: &TimelineSnapshot, mut visit: impl FnMut(u64, usize)) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    view.scan_source(|row, _, line| {
        digest.update(line);
        visit(row.seq, line.len());
        Ok(())
    })?;
    Ok(digest.finalize().into())
}

fn advance(path: &Path, writer: &Publisher<'_>, through: u64) -> Result<Chain> {
    let (root, previous) = layout(path)?;
    let (root, previous) = (root.ok_or(INVALID)?, previous.ok_or(INVALID)?);
    if through < root.last_seq {
        return Err(INVALID);
    }
    let meta = writer.hot.metadata()?;
    let view = snapshot(path, writer.hot, &root, &previous)?;
    let pinned = view.archive.as_ref().ok_or(INVALID)?;
    let mut delta = Delta::default();
    let history = fingerprint(&view, |seq, len| {
        if seq <= through {
            delta.observe(&root.segments, seq, len);
        }
    })?;
    let unchanged = || -> Result<bool> {
        Ok(pinned.sources_unchanged()
            && metadata_stamp(&path.symlink_metadata()?) == metadata_stamp(&meta))
    };
    if !unchanged()? || delta.bytes >= meta.len() {
        return Err(INVALID);
    }
    if through == root.last_seq {
        return Ok(root);
    }
    let next_root = writer.advance(&root, pinned, through, &delta)?;
    if next_root.last_seq != through || next_root.bytes.checked_sub(root.bytes) != Some(delta.bytes)
    {
        return Err(INVALID);
    }
    let dir = writer.directory;
    let (temp, next) = prepare_suffix(dir, writer.hot, &meta, &next_root, delta.bytes, 2)?;
    FileExt::lock_exclusive(temp.as_file())?;
    let transition = Transition {
        version: 1,
        previous,
        next,
        manifest: String::from_utf8(next_root.encode()?).map_err(|_| INVALID)?,
        temporary: temp
            .path()
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or(INVALID)?
            .to_owned(),
        generation: view.control.generation,
        history,
    };
    let journal = Journal {
        checksum: transition.checksum()?,
        transition,
    };
    let bytes = serde_json::to_vec(&journal)?;
    if bytes.len() as u64 > MAX_WAL || !unchanged()? {
        return Err(INVALID);
    }
    // Make both the new segment names and the private suffix durable before
    // allowing a committed hot inode to depend on them.
    storage_io!("advance.prepare", File::open(dir)?.sync_all())?;
    write_file_atomic(&path.with_extension("trim.wal"), &bytes)?;
    #[cfg(test)]
    checkpoint(dir, "advance-prepared");
    if !unchanged()?
        || identity(&temp.path().symlink_metadata()?) != journal.transition.next.cut.after
    {
        return Err(INVALID);
    }
    let _replacement = storage_io!("advance.rename", temp.persist(path).map_err(|e| e.error))?;
    #[cfg(test)]
    checkpoint(dir, "advance-renamed");
    journal.transition.publish(path)?;
    clear(path)?;
    Ok(next_root)
}

impl Transition {
    fn checksum(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(serde_json::to_vec(self)?).into())
    }

    fn publish(&self, path: &Path) -> Result<()> {
        let directory = path.parent().ok_or(INVALID)?;
        storage_io!("advance.dir", File::open(directory)?.sync_all())?;
        write_file_atomic(
            &path.with_extension("archive.json"),
            self.manifest.as_bytes(),
        )?;
        #[cfg(test)]
        checkpoint(directory, "advance-manifest");
        write_file_atomic(
            &path.with_extension("trim.json"),
            &serde_json::to_vec(&self.next)?,
        )?;
        #[cfg(test)]
        checkpoint(directory, "advance-receipt");
        Ok(())
    }

    fn rollback(&self, directory: &Path) -> Result<()> {
        // NamedTempFile may already have cleaned up after a regular I/O error.
        // Never unlink another transaction's file, even if the name was reused.
        component(&self.temporary)?;
        if !self.temporary.starts_with(".trim-") {
            return Err(INVALID);
        }
        let path = directory.join(&self.temporary);
        if let Some(file) = open_optional_regular(&path)? {
            let meta = file.metadata()?;
            if identity(&meta) != self.next.cut.after || meta.nlink() != 1 {
                return Err(INVALID);
            }
            fs::remove_file(path)?;
        }
        Ok(())
    }
}

fn clear(path: &Path) -> Result<()> {
    storage_io!(
        "wal.clear",
        fs::remove_file(path.with_extension("trim.wal"))
    )?;
    let directory = path.parent().ok_or(INVALID)?;
    storage_io!("wal.dir_clear", File::open(directory)?.sync_all())?;
    Ok(())
}

/// Check under the transaction lock. Cleanup must not try to interpret a
/// possibly mixed manifest/receipt pair, even after planning against old FDs.
pub(in crate::timeline_archive) fn pending(path: &Path) -> Result<bool> {
    match path.with_extension("trim.wal").symlink_metadata() {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

/// Caller holds the exclusive transaction lock but no hot flock. On failure
/// keep all remaining evidence; no fallback to an unreceipted hot history.
pub(crate) fn recover(path: &Path) -> Result<()> {
    let Some(file) = open_optional_regular(&path.with_extension("trim.wal"))? else {
        return Ok(());
    };
    if file.metadata()?.len() > MAX_WAL {
        return Err(INVALID);
    }
    let Journal {
        transition: tx,
        checksum,
    } = serde_json::from_reader(file.take(MAX_WAL + 1)).map_err(|_| INVALID)?;
    if tx.version != 1
        || tx.checksum()? != checksum
        || tx.next.cut.version != 2
        || tx.previous.cut.after != tx.next.cut.before
        || tx.previous.cut.root == tx.next.cut.root
    {
        return Err(INVALID);
    }
    tx.previous.validate()?;
    tx.next.validate()?;
    let dir = path.parent().ok_or(INVALID)?;
    let id = path.file_stem().and_then(|s| s.to_str()).ok_or(INVALID)?;
    let next = decode_manifest(dir, id, tx.manifest.as_bytes())?;
    let current = manifest_for(path)?.ok_or(INVALID)?;
    let receipt = read_receipt(path)?.ok_or(INVALID)?;
    let hot = open_regular_nofollow(path)?;
    FileExt::lock_exclusive(&hot)?;
    let meta = hot.metadata()?;
    let committed = identity(&meta) == tx.next.cut.after;
    // Only (old, old) before the hot rename. After it, allow that same pair,
    // (new, old), and (new, new), never (old, new) or an unrelated generation.
    let old_pair = tx.previous.matches(&current)? && receipt.token == tx.previous.token;
    let new_pair =
        current == next && (receipt.token == tx.previous.token || receipt.token == tx.next.token);
    if !tx.next.matches(&next)? || !(old_pair || committed && new_pair) {
        return Err(INVALID);
    }
    let (target, cut) = if committed {
        (&next, &tx.next)
    } else {
        (&current, &tx.previous)
    };
    let view = snapshot(path, &hot, target, cut)?;
    if view.control.generation != tx.generation
        || fingerprint(&view, |_, _| {})? != tx.history
        || !view.archive.as_ref().is_some_and(|a| a.sources_unchanged())
        || metadata_stamp(&meta) != metadata_stamp(&path.symlink_metadata()?)
    {
        return Err(INVALID);
    }
    if committed {
        tx.publish(path)?;
    } else {
        tx.rollback(dir)?;
    }
    clear(path)
}

#[cfg(test)]
#[path = "timeline_archive_wal_tests.rs"]
mod boundary_tests;
