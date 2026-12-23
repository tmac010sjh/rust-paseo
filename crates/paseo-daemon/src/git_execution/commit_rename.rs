//! Commit-file diffs: discover renames before narrowing Git's pathspec.
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde_json::Value;
use tokio::sync::OnceCell;

use super::{DiffError, GitExecution, parse_patch_for, patch_options_with, validate_path};

const MAX_SCANS: usize = 100;
const TTL: Duration = Duration::from_secs(60);
// Keep compact NUL records, not 100 potentially MiB-sized maps of owned names.
// Larger outputs still share the running scan and obey the normal command cap.
const MAX_CACHED_BYTES: usize = 16 * 1024;

pub(super) fn is_full_oid(sha: &str) -> bool {
    matches!(sha.len(), 40 | 64) && sha.bytes().all(|b| b.is_ascii_hexdigit())
}

struct Scan {
    root: PathBuf,
    sha: String,
    expires: Instant,
    output: OnceCell<Result<Vec<u8>, DiffError>>,
}

#[derive(Default)]
pub(super) struct RenameCache(Mutex<VecDeque<Arc<Scan>>>);

impl RenameCache {
    fn flight(&self, root: &Path, sha: &str) -> Arc<Scan> {
        let mut entries = self.0.lock().expect("rename cache lock");
        let now = Instant::now();
        entries.retain(|scan| scan.expires > now);
        if let Some(scan) = entries.iter().find(|s| s.root == root && s.sha == sha) {
            return scan.clone();
        }
        if entries.len() >= MAX_SCANS {
            entries.pop_front();
        }
        let scan = Arc::new(Scan {
            root: root.to_owned(),
            sha: sha.into(),
            expires: now + TTL,
            output: OnceCell::new(),
        });
        entries.push_back(scan.clone());
        scan
    }

    fn discard(&self, scan: &Arc<Scan>) {
        self.0
            .lock()
            .expect("rename cache lock")
            .retain(|entry| !Arc::ptr_eq(entry, scan));
    }
}

impl GitExecution {
    pub(super) async fn commit_file_diff(
        &self,
        root: &Path,
        revision: &str,
        path: &str,
    ) -> Result<Vec<Value>, DiffError> {
        // Pin moving refs once, so discovery and rendering compare the same trees.
        let sha = self.revision(root, revision).await?;
        let scan = self.0.renames.flight(root, &sha);
        let mut args = vec![
            "show".into(),
            "--format=".into(),
            "--root".into(),
            "--diff-merges=first-parent".into(),
            sha,
        ];
        // This runs within the existing detached, permit-owning diff worker.
        let records = scan
            .output
            .get_or_init(|| async {
                let mut lookup = args.clone();
                lookup.extend([
                    "--name-status".into(),
                    "-z".into(),
                    "-M".into(),
                    "--diff-filter=R".into(),
                    "--no-ext-diff".into(),
                    "--no-textconv".into(),
                    "--".into(),
                ]);
                self.command(root, &lookup, false).await
            })
            .await;
        if !matches!(records, Ok(bytes) if bytes.len() <= MAX_CACHED_BYTES) {
            self.0.renames.discard(&scan);
        }
        let records = records.as_ref().map_err(|error| *error)?;
        args.extend(patch_options_with("-M"));
        args.push("--".into());
        if let Some(source) = rename_source(records, path)? {
            args.push(format!(":(literal){source}"));
        }
        args.push(format!(":(literal){path}"));
        let patch = self.command(root, &args, false).await?;
        let mut files = parse_patch_for(&patch, Some(path))?;
        // The history viewer treats binary-only changes as absent, but a pure
        // rename is a real file entry even though it too has no textual hunks.
        files.retain(|file| file["status"] != "binary");
        Ok(files)
    }
}

fn rename_source<'a>(records: &'a [u8], path: &str) -> Result<Option<&'a str>, DiffError> {
    if records.is_empty() {
        return Ok(None);
    }
    let records = records.strip_suffix(b"\0").ok_or(DiffError::Failed)?;
    let mut fields = records.split(|b| *b == 0);
    while let Some(status) = fields.next() {
        if !status.starts_with(b"R") {
            return Err(DiffError::Failed);
        }
        let source = fields.next().ok_or(DiffError::Failed)?;
        let destination = fields.next().ok_or(DiffError::Failed)?;
        if destination == path.as_bytes() {
            let source = std::str::from_utf8(source).map_err(|_| DiffError::Invalid)?;
            validate_path(source)?;
            return Ok(Some(source));
        }
    }
    Ok(None)
}
