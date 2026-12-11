//! Explicit-home lifecycle ownership and reusable daemon primitives.
//!
//! `service::run_foreground` connects the PID guard and background JSON log worker
//! to the real session server. Blocking filesystem work stays off request tasks.

pub mod creation_cleanup;
pub(crate) mod execution;
pub mod gc;
pub mod log;
pub mod log_worker;
pub mod metrics;
pub mod pid;
pub mod recovery;
pub mod service;
pub mod shutdown;
pub mod supervisor;

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

fn private_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    options
}

fn open_regular(path: &Path, options: &OpenOptions) -> io::Result<File> {
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a regular file",
        ));
    }
    Ok(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    #[test]
    fn non_regular_paths_are_rejected_without_blocking_on_fifo() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("fifo");
        let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path in an isolated temp directory.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let mut options = private_options();
        options.read(true);
        assert_eq!(
            open_regular(&path, &options).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
