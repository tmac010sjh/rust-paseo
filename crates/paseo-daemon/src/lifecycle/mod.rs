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

/// Create the executable's daemon runtime before any worker threads start.
/// Short-lived CLI calls and embedded servers keep their own allocator policy.
pub fn daemon_runtime(workers: usize) -> io::Result<tokio::runtime::Runtime> {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(feature = "mimalloc")))]
    {
        // A stream moves between Tokio and blocking workers. One mostly empty
        // glibc arena per thread otherwise retains pages across those handoffs.
        let tunables = std::env::var_os("GLIBC_TUNABLES");
        let explicit = std::env::var_os("MALLOC_ARENA_MAX").is_some()
            || std::env::var_os("MALLOC_TRIM_THRESHOLD_").is_some()
            || tunables.as_ref().is_some_and(|v| {
                v.to_string_lossy()
                    .split(':')
                    .any(|s| s.starts_with("glibc.malloc."))
            });
        // SAFETY: fixed glibc option and positive integer, no borrowed memory.
        // Both executable entrypoints call this before starting the runtime.
        if !explicit {
            unsafe { libc::mallopt(libc::M_ARENA_MAX, 2) };
        }
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
}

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
