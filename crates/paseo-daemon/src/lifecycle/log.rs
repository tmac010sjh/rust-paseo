//! Synchronous, single-owner JSONL writer. Run on a blocking worker at integration.

use super::{open_regular, private_options};
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, Write};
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
    Stopped,
    GcComplete,
}

impl LifecycleEvent {
    fn message(self) -> &'static str {
        match self {
            Self::Started => "Daemon started",
            Self::Recovering => "Daemon recovery started",
            Self::RecoveryComplete => "Daemon recovery completed",
            Self::ShutdownRequested => "Daemon shutdown requested",
            Self::Stopped => "Daemon stopped",
            Self::GcComplete => "Creations garbage collection completed",
        }
    }
}

#[derive(Serialize)]
pub struct LogRecord<'a> {
    pub time: u64,
    pub level: LogLevel,
    pub pid: u32,
    pub hostname: &'a str,
    pub event: LifecycleEvent,
    #[serde(skip)]
    _private: (),
}

impl<'a> LogRecord<'a> {
    pub fn new(time_ms: u64, level: LogLevel, hostname: &'a str, event: LifecycleEvent) -> Self {
        Self {
            time: time_ms,
            level,
            pid: std::process::id(),
            hostname,
            event,
            _private: (),
        }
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
            _guard: guard,
        };
        writer.ensure_open()?;
        Ok(writer)
    }

    fn ensure_open(&mut self) -> io::Result<()> {
        if self.file.is_none() {
            let mut options = private_options();
            options.append(true).create(true);
            let file = open_regular(&self.path, &options)?;
            self.size = file.metadata()?.len();
            self.file = Some(file);
        }
        Ok(())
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
                // A partial disk write invalidates our size; retry must reopen/stat.
                self.file = None;
                Err(error)
            }
        }
    }

    pub fn sync_all(&self) -> io::Result<()> {
        if let Some(file) = &self.file {
            file.sync_all()?;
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

fn rename_if_present(from: &Path, to: &Path) -> io::Result<()> {
    match fs::rename(from, to) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}
