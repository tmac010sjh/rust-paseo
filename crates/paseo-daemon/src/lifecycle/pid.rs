//! Node-compatible lock metadata with a stable Rust advisory lock.

use super::{open_regular, private_options};
use serde::{Deserialize, Serialize};
use std::fs::{self, DirBuilder, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::{Path, PathBuf};

const MAX_LOCK_BYTES: u64 = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PidLockInfo {
    pub pid: u32,
    pub started_at: String,
    pub hostname: String,
    pub uid: u32,
    #[serde(deserialize_with = "required_listen")]
    pub listen: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unix_socket: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub desktop_managed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heartbeat: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process_start_ticks: Option<String>,
}

fn required_listen<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(deserializer)
}

impl PidLockInfo {
    pub fn validate(&self) -> io::Result<()> {
        if self.pid == 0 || self.pid > i32::MAX as u32 || self.heartbeat == Some(false) {
            return Err(invalid("invalid PID lock fields"));
        }
        if let Some(ticks) = &self.process_start_ticks {
            ticks
                .parse::<u64>()
                .map_err(|_| invalid("invalid process start ticks"))?;
        }
        Ok(())
    }

    pub fn owner_running(&self) -> io::Result<bool> {
        self.validate()?;
        if let Some(boot) = &self.boot_id
            && *boot != boot_id()?
        {
            return Ok(false);
        }
        let observed = match process_identity(self.pid) {
            Ok(identity) => identity,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error), // Unknown ownership never permits takeover.
        };
        Ok(observed.uid == self.uid
            && self
                .process_start_ticks
                .as_ref()
                .is_none_or(|ticks| *ticks == observed.start_ticks))
    }
}

/// Identity observed without scanning unrelated processes or reading cmdline/env.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProcessIdentity {
    pub pid: u32,
    pub uid: u32,
    pub boot_id: String,
    pub start_ticks: String,
    pub process_group: u32,
}

pub fn boot_id() -> io::Result<String> {
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?;
    let boot = boot.trim();
    if boot.is_empty() {
        return Err(invalid("missing boot identity"));
    }
    Ok(boot.to_owned())
}

pub fn process_identity(pid: u32) -> io::Result<ProcessIdentity> {
    if pid == 0 || pid > i32::MAX as u32 {
        return Err(invalid("invalid process identity PID"));
    }
    let path = PathBuf::from(format!("/proc/{pid}"));
    let stat = fs::read_to_string(path.join("stat"))?;
    let (group, ticks) = parse_proc_stat(&stat)?;
    Ok(ProcessIdentity {
        pid,
        uid: fs::metadata(&path)?.uid(),
        boot_id: boot_id()?,
        start_ticks: ticks,
        process_group: group,
    })
}

fn parse_proc_stat(stat: &str) -> io::Result<(u32, String)> {
    // comm may contain spaces and closing parentheses. Fields follow its last ') '.
    let (_, fields) = stat
        .rsplit_once(") ")
        .ok_or_else(|| invalid("invalid proc stat"))?;
    let fields: Vec<_> = fields.split_whitespace().collect();
    if matches!(fields.first(), Some(&"Z" | &"X")) {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "process has exited",
        ));
    }
    let group = fields
        .get(2)
        .ok_or_else(|| invalid("missing process group"))?
        .parse()
        .map_err(|_| invalid("invalid process group"))?;
    let ticks = fields
        .get(19)
        .ok_or_else(|| invalid("missing process start ticks"))?;
    ticks
        .parse::<u64>()
        .map_err(|_| invalid("invalid process start ticks"))?;
    Ok((group, (*ticks).to_owned()))
}

pub fn read_pid_lock(home: &Path) -> io::Result<Option<PidLockInfo>> {
    let path = home.join("paseo.pid");
    let mut options = private_options();
    options.read(true);
    let file = match open_regular(&path, &options) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    read_info(&file).map(Some)
}

fn read_info(file: &File) -> io::Result<PidLockInfo> {
    let mut bytes = Vec::new();
    file.take(MAX_LOCK_BYTES + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_LOCK_BYTES {
        return Err(invalid("PID lock exceeds size limit"));
    }
    let info: PidLockInfo =
        serde_json::from_slice(&bytes).map_err(|_| invalid("invalid PID lock JSON"))?;
    info.validate()?;
    Ok(info)
}

pub struct PidLock {
    home: PathBuf,
    info: PidLockInfo,
    published: File,
    // The sidecar inode is NEVER removed, including on release/crash.
    guard: File,
    released: bool,
}

impl PidLock {
    pub fn acquire(home: &Path, listen: Option<String>) -> io::Result<Self> {
        DirBuilder::new().recursive(true).mode(0o700).create(home)?;
        if !fs::symlink_metadata(home)?.is_dir() {
            return Err(invalid("home must be a directory, not a symlink"));
        }
        let mut options = private_options();
        options.read(true).write(true).create(true);
        let guard = open_regular(&home.join("paseo.pid.lock"), &options)?;
        match guard.try_lock() {
            Ok(()) => (),
            Err(std::fs::TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "daemon lock is held",
                ));
            }
            Err(std::fs::TryLockError::Error(error)) => return Err(error),
        }
        let path = home.join("paseo.pid");
        let mut read_options = private_options();
        read_options.read(true);
        match open_regular(&path, &read_options) {
            Ok(file) => {
                let info = read_info(&file)?;
                if info.owner_running()? {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "daemon owner is running",
                    ));
                }
                if !same_inode(&file, &path)? {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "daemon lock changed",
                    ));
                }
                fs::remove_file(&path)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (),
            Err(error) => return Err(error),
        }
        let identity = process_identity(std::process::id())?;
        let info = PidLockInfo {
            pid: identity.pid,
            started_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            hostname: fs::read_to_string("/etc/hostname")?.trim().to_owned(),
            uid: identity.uid,
            listen,
            unix_socket: None,
            server_id: None,
            desktop_managed: None,
            heartbeat: None, // No heartbeat worker until service integration.
            boot_id: Some(identity.boot_id),
            process_start_ticks: Some(identity.start_ticks),
        };
        let mut staged = tempfile::NamedTempFile::new_in(home)?;
        serde_json::to_writer(&mut staged, &info)?;
        staged.flush()?;
        staged.as_file().sync_all()?;
        // Exclusive hard-link publication exposes complete JSON, never an empty file.
        let published = staged
            .persist_noclobber(&path)
            .map_err(|error| error.error)?;
        let mut lock = Self {
            home: home.to_owned(),
            info,
            published,
            guard,
            released: false,
        };
        if let Err(error) = File::open(home)?.sync_all() {
            let _ = lock.release();
            return Err(error);
        }
        Ok(lock)
    }

    /// Publish the actual endpoint only after the listener is accepting sessions.
    /// Atomic replacement never exposes a half-written PID JSON to Node readers.
    pub fn publish_ready(
        &mut self,
        listen: std::net::SocketAddr,
        server_id: String,
    ) -> io::Result<()> {
        self.publish_ready_with_unix_socket(listen, server_id, None)
    }

    /// Advertise an optional bound Unix listener alongside the compatible TCP endpoint.
    pub fn publish_ready_with_unix_socket(
        &mut self,
        listen: std::net::SocketAddr,
        server_id: String,
        unix_socket: Option<PathBuf>,
    ) -> io::Result<()> {
        if unix_socket.as_ref().is_some_and(|path| !path.is_absolute()) {
            return Err(invalid("ready Unix socket path must be absolute"));
        }
        if self.released || !listen.ip().is_loopback() || listen.port() == 0 || server_id.is_empty()
        {
            return Err(invalid("invalid ready PID metadata"));
        }
        let path = self.home.join("paseo.pid");
        if !same_inode(&self.published, &path)?
            || read_pid_lock(&self.home)?.as_ref() != Some(&self.info)
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "daemon lock changed before readiness",
            ));
        }
        let mut info = self.info.clone();
        info.listen = Some(listen.to_string());
        info.unix_socket = unix_socket;
        info.server_id = Some(server_id);
        let bytes = serde_json::to_vec(&info)?;
        if bytes.len() as u64 > MAX_LOCK_BYTES {
            return Err(invalid("ready PID metadata exceeds size limit"));
        }
        let mut staged = tempfile::NamedTempFile::new_in(&self.home)?;
        staged.write_all(&bytes)?;
        staged.flush()?;
        staged.as_file().sync_all()?;
        // Keep the handle in sync with the published inode even if directory sync
        // fails, so release still removes only our own new metadata.
        self.published = staged.persist(&path).map_err(|error| error.error)?;
        self.info = info;
        File::open(&self.home)?.sync_all()
    }

    pub fn info(&self) -> &PidLockInfo {
        &self.info
    }

    pub fn release(&mut self) -> io::Result<()> {
        if self.released {
            return Ok(());
        }
        let path = self.home.join("paseo.pid");
        if same_inode(&self.published, &path)?
            && read_pid_lock(&self.home)?.as_ref() == Some(&self.info)
        {
            fs::remove_file(path)?;
            File::open(&self.home)?.sync_all()?;
        }
        self.guard.unlock()?;
        self.released = true;
        Ok(())
    }
}

impl Drop for PidLock {
    fn drop(&mut self) {
        let _ = self.release();
    }
}

fn same_inode(file: &File, path: &Path) -> io::Result<bool> {
    let current = match fs::symlink_metadata(path) {
        Ok(current) => current,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let expected = file.metadata()?;
    Ok(current.is_file() && current.ino() == expected.ino() && current.dev() == expected.dev())
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_stat_handles_parentheses_and_zombies() {
        let mut fields = vec!["S"; 20];
        fields[2] = "123";
        fields[19] = "99999";
        let stat = format!("42 (pi worker ) strange) {}", fields.join(" "));
        assert_eq!(parse_proc_stat(&stat).unwrap(), (123, "99999".into()));
        fields[0] = "Z";
        let zombie = format!("42 (worker) {}", fields.join(" "));
        assert_eq!(
            parse_proc_stat(&zombie).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }
}

#[cfg(test)]
#[path = "pid_boundary_tests.rs"]
mod pid_boundary_tests;
