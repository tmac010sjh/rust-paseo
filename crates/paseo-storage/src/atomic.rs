use std::{fs, io::Write, path::Path};

use serde::Serialize;
use tempfile::Builder;

use crate::Result;

/// `tempfile_in` wraps open errors with a path, hiding raw EMFILE/ENFILE.
/// Let Builder handle naming and cleanup, but return the OS open error intact.
pub(crate) fn create_private_file(path: &Path) -> std::io::Result<fs::File> {
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.read(true).write(true).create_new(true).open(path)
}

/// Write in the destination directory, sync, and atomically replace by rename.
/// New files are private (0600 on Unix); RAII removes temporaries on any failure.
/// Synchronous: callers on an async executor must use a blocking worker.
pub fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    replace(path, bytes, true)
}

/// Only for rebuildable hints about data that is already durable.
pub(super) fn publish_hint(path: &Path, bytes: &[u8]) -> Result<()> {
    replace(path, bytes, false)
}

fn replace(path: &Path, bytes: &[u8], durable: bool) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    fs::create_dir_all(parent)?;
    #[cfg(test)]
    let fault = fs::read_to_string(path.with_extension("atomic-fault")).unwrap_or_default();
    #[cfg(test)]
    if fault == "before-temp" {
        return Err(std::io::Error::other("injected pre-temp failure").into());
    }
    let mut temporary = Builder::new()
        .prefix(".paseo-")
        .suffix(".tmp")
        .make_in(parent, create_private_file)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temporary
            .as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(test)]
    let site = |op| crate::io_recovery::atomic_site(path, op);
    storage_write!(site("write"), temporary, bytes)?;
    if durable {
        storage_io!(site("sync"), temporary.as_file().sync_all())?;
    }
    #[cfg(test)]
    if fault == "before-rename" {
        return Err(std::io::Error::other("injected pre-rename failure").into());
    }
    storage_io!(
        site("rename"),
        temporary.persist(path).map_err(|error| error.error)
    )?;
    #[cfg(test)]
    if fault == "after-rename" {
        return Err(std::io::Error::other("injected post-rename failure").into());
    }
    #[cfg(unix)]
    if durable {
        storage_io!(site("dir"), fs::File::open(parent)?.sync_all())?;
    }
    Ok(())
}

pub fn write_json_atomic(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut bytes = serde_json::to_vec_pretty(value)?;
    bytes.push(b'\n');
    write_file_atomic(path, &bytes)
}
