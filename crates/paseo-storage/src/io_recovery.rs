//! Faults exist only inside a dedicated libtest process started by the Rust
//! reopen matrix or scripts/io_recovery/verify.py.
//! The process arms one site *after* opening its private home. Tokio blocking
//! workers share this one-shot selector, never the daemon or another test run.
use std::{
    io::{self, Write},
    path::Path,
    sync::{
        OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Deserialize)]
struct Fault {
    site: String,
    mode: String,
    /// Explicit append prefix for a process crash, including zero or a whole batch.
    cut: Option<usize>,
    #[serde(skip)]
    hit: AtomicBool,
}

static FAULT: OnceLock<Fault> = OnceLock::new();

fn emit(value: Value) {
    let mut out = io::stdout().lock();
    writeln!(out, "\nRP12C {value}").unwrap();
    out.flush().unwrap();
}

fn take(site: &str) -> Option<&'static Fault> {
    FAULT
        .get()
        .filter(|f| f.site == site && !f.hit.swap(true, Ordering::Relaxed))
}

impl Fault {
    fn mark(&self, bytes: usize) {
        emit(json!({"hit":self.site,"mode":self.mode,"bytes":bytes}));
    }

    fn kill(&self, bytes: usize) -> ! {
        self.mark(bytes);
        // SAFETY: SIGKILL targets only this test process, with no unwinding.
        unsafe {
            libc::raise(libc::SIGKILL);
        }
        panic!("SIGKILL failed");
    }
}

pub(crate) fn atomic_site(path: &Path, op: &str) -> String {
    let kind = match path.file_name().and_then(|n| n.to_str()) {
        Some("state.json") => "atomic",
        Some("agent.integrity") => "integrity",
        Some("agent.index") => "replace",
        Some("agent.archive.json") => "manifest",
        Some("agent.trim.json") => "receipt",
        Some("agent.trim.wal") => "wal",
        _ => "other",
    };
    format!("{kind}.{op}")
}

pub(crate) fn operation<T>(
    site: impl AsRef<str>,
    run: impl FnOnce() -> io::Result<T>,
) -> io::Result<T> {
    let Some(fault) = take(site.as_ref()) else {
        return run();
    };
    match fault.mode.as_str() {
        "error" => {
            fault.mark(0);
            Err(io::Error::from_raw_os_error(libc::EIO))
        }
        "before" => fault.kill(0),
        "after" => {
            run()?;
            fault.kill(0)
        }
        _ => panic!("invalid operation fault"),
    }
}

pub(crate) fn publish(
    site: &str,
    file: tempfile::NamedTempFile,
    path: &Path,
) -> Result<std::fs::File, tempfile::PersistError> {
    if let Some(fault) = take(site) {
        match fault.mode.as_str() {
            "error" => {
                fault.mark(0);
                return Err(tempfile::PersistError {
                    file,
                    error: io::Error::from_raw_os_error(libc::EIO),
                });
            }
            "before" => fault.kill(0),
            "after" => {
                file.persist_noclobber(path)?;
                fault.kill(0)
            }
            _ => panic!("invalid publication fault"),
        }
    }
    file.persist_noclobber(path)
}

pub(crate) fn writer<W: Write>(site: impl AsRef<str>, inner: W) -> impl Write {
    FaultWriter {
        inner,
        fault: take(site.as_ref()),
        partial: 0,
    }
}

struct FaultWriter<W> {
    inner: W,
    fault: Option<&'static Fault>,
    partial: usize,
}

impl<W: Write> Write for FaultWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let Some(fault) = self.fault.take() else {
            return self.inner.write(data);
        };
        if self.partial != 0 {
            // Require write_all to have actually retried the short write.
            fault.mark(self.partial);
            return if fault.mode == "short" {
                self.inner.write(data)
            } else {
                Err(io::Error::from_raw_os_error(libc::EIO))
            };
        }
        if let Some(cut) = fault.cut {
            assert_eq!(fault.site, "append.write");
            assert_eq!(fault.mode, "torn");
            self.inner.write_all(&data[..cut])?;
            fault.kill(cut);
        }
        match fault.mode.as_str() {
            "error" => {
                fault.mark(0);
                Err(io::Error::from_raw_os_error(libc::EIO))
            }
            "short" | "partial" | "torn" => {
                // Preserve exactly one complete event and part of its successor.
                let cut = if fault.site == "append.write" {
                    data.iter().position(|b| *b == b'\n').unwrap() + 8
                } else {
                    data.len() / 2
                };
                assert!(cut > 0 && cut < data.len());
                self.partial = self.inner.write(&data[..cut])?;
                assert_eq!(self.partial, cut);
                if fault.mode == "torn" {
                    fault.kill(cut);
                }
                self.fault = Some(fault);
                Ok(cut)
            }
            _ => panic!("invalid write fault"),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

#[path = "io_recovery_child.rs"]
mod probe;

#[path = "timeline_wal_reopen_matrix.rs"]
mod timeline_wal_reopen_matrix;
