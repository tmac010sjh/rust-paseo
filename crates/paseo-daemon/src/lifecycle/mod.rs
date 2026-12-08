//! Lifecycle contracts for W3.4. All filesystem access requires an explicit home.
//!
//! The daemon/CLI entry points do not use these primitives yet. Blocking disk
//! operations belong on a dedicated worker when the WebSocket core is integrated.

pub mod gc;
pub mod log;
pub mod metrics;
pub mod pid;
pub mod recovery;
pub mod shutdown;

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

fn private_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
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
