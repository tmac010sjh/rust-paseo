//! Single-owner JSONL writer; the daemon adapter must use the bounded log worker.

use super::{open_regular, private_options};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

pub const DEFAULT_LOG_MAX_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_LOG_ARCHIVES: usize = 3;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct RotationPolicy {
    pub max_bytes: u64,
    pub archives: usize,
}

impl Default for RotationPolicy {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_LOG_MAX_BYTES,
            archives: DEFAULT_LOG_ARCHIVES,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(into = "u8")]
pub enum LogLevel {
    Trace = 10,
    Debug = 20,
    Info = 30,
    Warn = 40,
    Error = 50,
    Fatal = 60,
}

impl From<LogLevel> for u8 {
    fn from(level: LogLevel) -> Self {
        level as u8
    }
}

/// Events deliberately have static messages and no user text or credentials.
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleEvent {
    Started,
    Recovering,
    RecoveryComplete,
    ShutdownRequested,
    StartupFailed,
    ProviderStartupFailed,
    ShutdownFailed,
    Stopped,
    GcComplete,
    GcFailed,
    SessionFailed,
    AgentStop,
    AgentSendAck,
    AgentSendPending,
    AgentSendFinished,
}

impl LifecycleEvent {
    fn message(self) -> &'static str {
        match self {
            Self::Started => "Daemon started",
            Self::Recovering => "Daemon recovery started",
            Self::RecoveryComplete => "Daemon recovery completed",
            Self::ShutdownRequested => "Daemon shutdown requested",
            Self::StartupFailed => "Daemon initialization failed",
            Self::ProviderStartupFailed => "Provider startup failed",
            Self::ShutdownFailed => "Daemon shutdown failed",
            Self::Stopped => "Daemon stopped",
            Self::GcComplete => "Creations garbage collection completed",
            Self::GcFailed => "Creations garbage collection failed",
            Self::SessionFailed => "Provider session failed",
            Self::AgentStop => "Agent stop phase",
            Self::AgentSendAck => "Agent send acknowledgement deadline",
            Self::AgentSendPending => "Agent send still pending after acknowledgement deadline",
            Self::AgentSendFinished => "Agent send finished after acknowledgement deadline",
        }
    }
}

#[derive(Serialize)]
pub(crate) struct ControlLogRecord {
    pub request_id: String,
    pub agent_id: String,
    pub phase: &'static str,
    pub phase_ms: u64,
    pub elapsed_ms: u64,
    pub outcome: &'static str,
}

#[derive(Serialize)]
#[non_exhaustive]
pub struct LogRecord<'a> {
    pub time: u64,
    pub level: LogLevel,
    pub pid: u32,
    pub hostname: &'a str,
    pub event: LifecycleEvent,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub(crate) startup: Option<&'a crate::provider_runs::startup::StartupDiagnostic>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub(crate) control: Option<&'a ControlLogRecord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_stage: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_os_error: Option<i32>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub(crate) failure: Option<&'a crate::failure_diagnostics::FailureDiagnostic>,
}

impl<'a> LogRecord<'a> {
    pub fn new(time_ms: u64, level: LogLevel, hostname: &'a str, event: LifecycleEvent) -> Self {
        Self {
            time: time_ms,
            level,
            pid: std::process::id(),
            hostname,
            event,
            startup: None,
            control: None,
            failure_stage: None,
            failure_os_error: None,
            failure: None,
        }
    }

    pub fn with_failure_stage(mut self, stage: &'a str) -> Self {
        self.failure_stage = Some(stage);
        self
    }

    pub fn with_failure_os_error(mut self, code: i32) -> Self {
        self.failure_os_error = Some(code);
        self
    }

    pub fn json_line(&self) -> io::Result<Vec<u8>> {
        let mut value = serde_json::to_value(self)?;
        value["msg"] = self.event.message().into();
        let mut line = serde_json::to_vec(&value)?;
        line.push(b'\n');
        Ok(line)
    }
}

pub struct JsonLogWriter {
    path: PathBuf,
    policy: RotationPolicy,
    file: Option<File>,
    size: u64,
    repaired_tail_bytes: u64,
    _guard: File,
}

impl JsonLogWriter {
    /// `home` must already exist; the caller owns the daemon lifecycle lock.
    pub fn open(home: &Path, policy: RotationPolicy) -> io::Result<Self> {
        if policy.max_bytes == 0 || !(1..=128).contains(&policy.archives) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid rotation limits",
            ));
        }
        let mut options = private_options();
        options.read(true).write(true).create(true);
        let guard = open_regular(&home.join("daemon.log.lock"), &options)?;
        guard.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => {
                io::Error::new(io::ErrorKind::AlreadyExists, "log writer is active")
            }
            std::fs::TryLockError::Error(error) => error,
        })?;
        let mut writer = Self {
            path: home.join("daemon.log"),
            policy,
            file: None,
            size: 0,
            repaired_tail_bytes: 0,
            _guard: guard,
        };
        writer.ensure_open()?;
        Ok(writer)
    }

    fn ensure_open(&mut self) -> io::Result<()> {
        if self.file.is_none() {
            let mut options = private_options();
            options.read(true).append(true).create(true);
            let file = open_regular(&self.path, &options)?;
            let original_size = file.metadata()?.len();
            self.size = repair_tail(&file, original_size)?;
            self.repaired_tail_bytes = self
                .repaired_tail_bytes
                .saturating_add(original_size - self.size);
            self.file = Some(file);
        }
        Ok(())
    }

    /// Bytes discarded from incomplete JSONL tails, including any reopen after an I/O error.
    pub fn repaired_tail_bytes(&self) -> u64 {
        self.repaired_tail_bytes
    }

    pub fn write_record(&mut self, record: &LogRecord<'_>) -> io::Result<()> {
        let line = record.json_line()?;
        if line.len() as u64 > self.policy.max_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "log record exceeds rotation limit",
            ));
        }
        self.ensure_open()?;
        if self.size.saturating_add(line.len() as u64) > self.policy.max_bytes {
            self.rotate()?;
        }
        let result = self.file.as_mut().expect("opened log").write_all(&line);
        match result {
            Ok(()) => {
                self.size += line.len() as u64;
                Ok(())
            }
            Err(error) => {
                // A partial disk write invalidates the tail; retry must reopen/repair.
                self.file = None;
                Err(error)
            }
        }
    }

    pub fn sync_all(&self) -> io::Result<()> {
        if let Some(file) = &self.file {
            file.sync_all()?;
            // The active log may have been created during this execution. File
            // fsync alone does not persist its directory entry across power loss.
            File::open(self.path.parent().expect("log parent"))?.sync_all()?;
        }
        Ok(())
    }

    fn archive(&self, number: usize) -> PathBuf {
        self.path.with_file_name(format!("daemon.log.{number}"))
    }

    fn rotate(&mut self) -> io::Result<()> {
        for path in std::iter::once(self.path.clone())
            .chain((1..=self.policy.archives).map(|number| self.archive(number)))
        {
            match fs::symlink_metadata(path) {
                Ok(metadata) if !metadata.is_file() => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "non-regular log path",
                    ));
                }
                Ok(_) => (),
                Err(error) if error.kind() == io::ErrorKind::NotFound => (),
                Err(error) => return Err(error),
            }
        }
        self.sync_all()?;
        self.file = None;
        // rename replaces the oldest archive, keeping exactly `archives` backups.
        for number in (1..self.policy.archives).rev() {
            rename_if_present(&self.archive(number), &self.archive(number + 1))?;
        }
        fs::rename(&self.path, self.archive(1))?;
        self.ensure_open()?;
        File::open(self.path.parent().expect("log parent"))?.sync_all()
    }
}

impl Drop for JsonLogWriter {
    fn drop(&mut self) {
        // A concurrent fork may have inherited the same open file description
        // until exec. Closing only our FD would then retain its flock briefly;
        // explicitly unlock so a joined owner can be restarted immediately.
        let _ = self._guard.unlock();
    }
}

/// A trailing newline is the commit boundary. Never deserialize/rewrite historic
/// records or keep raw torn bytes in another file. Work in constant memory even
/// when an externally supplied log contains an unusually large incomplete tail.
fn repair_tail(file: &File, original_size: u64) -> io::Result<u64> {
    let mut end = original_size;
    let mut buffer = [0_u8; 8192];
    let valid_size = loop {
        if end == 0 {
            break 0;
        }
        let start = end.saturating_sub(buffer.len() as u64);
        let length = (end - start) as usize;
        file.read_exact_at(&mut buffer[..length], start)?;
        if let Some(last_newline) = buffer[..length].iter().rposition(|byte| *byte == b'\n') {
            break start + last_newline as u64 + 1;
        }
        end = start;
    };
    if valid_size != original_size {
        file.set_len(valid_size)?;
        file.sync_all()?;
    }
    Ok(valid_size)
}

fn rename_if_present(from: &Path, to: &Path) -> io::Result<()> {
    match fs::rename(from, to) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writer_drop_unlocks_even_with_an_inherited_open_file_description() {
        let home = tempfile::tempdir().unwrap();
        let writer = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
        // dup, like fork, retains the same lock-bearing open file description.
        let inherited = writer._guard.try_clone().unwrap();
        assert!(JsonLogWriter::open(home.path(), RotationPolicy::default()).is_err());
        drop(writer);
        let replacement = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
        drop(inherited);
        assert!(JsonLogWriter::open(home.path(), RotationPolicy::default()).is_err());
        drop(replacement);
        JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
    }
}

#[cfg(test)]
#[path = "log_retirement_tests.rs"]
mod log_retirement_tests;
