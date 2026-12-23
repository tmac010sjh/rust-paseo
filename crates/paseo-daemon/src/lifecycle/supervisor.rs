//! Linux Provider tree guardian. Runs before either binary creates a Tokio runtime.
//!
//! The guardian journals itself before launching user code and watches the exact
//! daemon through pidfd. It only reaps its own children, including descendants
//! adopted by this private subreaper. No host process-table enumeration is used.
use super::{
    execution::ExecutionOwner,
    open_regular,
    pid::{ProcessIdentity, process_identity},
    private_options,
};
use serde::{Deserialize, Serialize};
use std::{
    ffi::OsString,
    fs::{self, File},
    io::{self, Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{fs::DirBuilderExt, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const MODE: &str = "--internal-provider-supervisor";
const DIRECTORY: &str = "daemon-processes";
const MAX_BYTES: u64 = 16 * 1024;
const GRACE: Duration = Duration::from_millis(250);

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Registration {
    schema_version: u8,
    server_id: String,
    execution_id: String,
    daemon: ProcessIdentity,
    supervisor: ProcessIdentity,
}

pub(crate) fn launcher(
    binary: PathBuf,
    home: &Path,
    owner: &ExecutionOwner,
) -> paseo_providers::ProcessSupervisor {
    paseo_providers::ProcessSupervisor {
        executable: binary,
        args: vec![
            MODE.into(),
            home.as_os_str().into(),
            owner.execution_id.clone().into(),
        ],
    }
}

/// Both CLI and standalone daemon call this before parsing their normal args.
/// Only a verified child of the journal owner is allowed to launch a Provider.
pub fn run_internal() -> Option<i32> {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some(std::ffi::OsStr::new(MODE)) {
        return None;
    }
    let result = (|| {
        let home = PathBuf::from(args.next().ok_or_else(invalid)?);
        let execution = args.next().ok_or_else(invalid)?;
        if !home.is_absolute() || args.next().as_deref() != Some(std::ffi::OsStr::new("--")) {
            return Err(invalid());
        }
        let binary = args.next().ok_or_else(invalid)?;
        supervise(&home, &execution, binary, args.collect())
    })();
    // Do not emit diagnostics containing argv, home, stored records or environment.
    Some(result.unwrap_or(1))
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid process ownership")
}

fn pidfd(pid: u32) -> io::Result<OwnedFd> {
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) as i32 };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn exited(fd: &OwnedFd, timeout: i32) -> io::Result<bool> {
    let mut poll = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let result = unsafe { libc::poll(&mut poll, 1, timeout) };
        if result >= 0 {
            return Ok(result > 0);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn directory(home: &Path) -> io::Result<PathBuf> {
    let path = home.join(DIRECTORY);
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&path)
        .or_else(|error| {
            if error.kind() == io::ErrorKind::AlreadyExists {
                Ok(())
            } else {
                Err(error)
            }
        })?;
    if !fs::symlink_metadata(&path)?.is_dir() {
        return Err(invalid());
    }
    Ok(path)
}

fn publish(home: &Path, record: &Registration) -> io::Result<PathBuf> {
    let directory = directory(home)?;
    let path = directory.join(format!("{}.json", uuid::Uuid::new_v4()));
    let mut staged = tempfile::Builder::new()
        .prefix(".pending-")
        .tempfile_in(&directory)?;
    serde_json::to_writer(&mut staged, record)?;
    staged.write_all(b"\n")?;
    staged.as_file().sync_all()?;
    staged
        .persist_noclobber(&path)
        .map_err(|error| error.error)?;
    File::open(directory)?.sync_all()?;
    File::open(home)?.sync_all()?;
    Ok(path)
}

fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        // Unlink before reporting exit, but do not hold the reaped leader's
        // status behind a journal commit. Recovery fences removals before
        // changing execution owner, even when no registrations remain.
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn supervise(
    home: &Path,
    execution: &std::ffi::OsStr,
    binary: OsString,
    args: Vec<OsString>,
) -> io::Result<i32> {
    let owner = super::execution::read(home)?.ok_or_else(invalid)?;
    let parent = unsafe { libc::getppid() } as u32;
    let self_identity = process_identity(std::process::id())?;
    let parent_fd = pidfd(parent)?;
    if execution != std::ffi::OsStr::new(&owner.execution_id)
        || parent != owner.process.pid
        || process_identity(parent)? != owner.process
        || self_identity.uid != owner.process.uid
        || self_identity.process_group != self_identity.pid
        || exited(&parent_fd, 0)?
    {
        return Err(invalid());
    }
    // Signals stay blocked here and are consumed through signalfd. The exec
    // child resets this mask in pre_exec using only async-signal-safe calls.
    let mut mask: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigemptyset(&mut mask);
        for signal in [libc::SIGTERM, libc::SIGINT, libc::SIGCHLD] {
            libc::sigaddset(&mut mask, signal);
            let mut action: libc::sigaction = std::mem::zeroed();
            libc::sigemptyset(&mut action.sa_mask);
            action.sa_sigaction = libc::SIG_DFL;
            if libc::sigaction(signal, &action, std::ptr::null_mut()) < 0 {
                return Err(io::Error::last_os_error());
            }
        }
        if libc::sigprocmask(libc::SIG_BLOCK, &mask, std::ptr::null_mut()) < 0
            || libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    let raw = unsafe { libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    let signals = unsafe { OwnedFd::from_raw_fd(raw) };
    // Refuse a host where scoped descendant reclamation cannot be performed.
    File::open("/proc/thread-self/children")?;
    let registration = publish(
        home,
        &Registration {
            schema_version: 1,
            server_id: owner.server_id,
            execution_id: owner.execution_id,
            daemon: owner.process,
            supervisor: self_identity,
        },
    )?;
    if exited(&parent_fd, 0)? {
        remove(&registration)?;
        return Ok(0);
    }
    let mut command = Command::new(binary);
    command
        .args(args)
        .stdin(Stdio::inherit())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .process_group(0);
    unsafe {
        command.pre_exec(|| {
            let mut empty: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut empty);
            if libc::sigprocmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut()) < 0 {
                return Err(io::Error::last_os_error());
            }
            libc::signal(libc::SIGPIPE, libc::SIG_DFL);
            Ok(())
        });
    }
    let child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            // A guardian can start successfully while the actual provider cannot
            // exec. Send only an OS number; never print argv, paths or raw errors.
            if let Some(errno) = error.raw_os_error() {
                eprintln!(
                    "{}{errno}",
                    paseo_providers::startup::SUPERVISED_EXEC_ERROR_PREFIX
                );
            }
            remove(&registration)?;
            return Err(error);
        }
    };
    let leader = child.id() as i32;
    // Only the provider owns the inherited protocol pipes after spawn. Keeping
    // the guardian's stdout writer alive would hide provider EOF from the daemon;
    // keeping stdin's reader alive would similarly hide a broken input stream.
    let result = detach_standard_streams().and_then(|()| reap_tree(leader, &parent_fd, &signals));
    // On an I/O failure still clean/reap the private tree before allowing exit.
    if result.is_err() {
        cleanup_tree();
    }
    remove(&registration)?;
    result
}

fn detach_standard_streams() -> io::Result<()> {
    let null = File::options().read(true).write(true).open("/dev/null")?;
    for fd in [libc::STDIN_FILENO, libc::STDOUT_FILENO, libc::STDERR_FILENO] {
        // The provider has already inherited its own copies. Retain valid standard
        // descriptors in the guardian without retaining any provider pipe ends.
        if unsafe { libc::dup2(null.as_raw_fd(), fd) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn signal_children(signal: i32) -> io::Result<()> {
    let children = fs::read_to_string("/proc/thread-self/children")?;
    for child in children.split_whitespace() {
        let pid: i32 = child.parse().map_err(|_| invalid())?;
        if pid <= 1 {
            return Err(invalid());
        }
        // This single-threaded subreaper has not waited these children yet, so
        // their PIDs cannot be reused. Never target a foreign process group.
        unsafe {
            if libc::getpgid(pid) == pid {
                libc::kill(-pid, signal);
            }
            libc::kill(pid, signal);
        }
    }
    Ok(())
}

fn reap_available(leader: i32, status: &mut Option<i32>) -> io::Result<bool> {
    loop {
        let mut observed = 0;
        let pid = unsafe { libc::waitpid(-1, &mut observed, libc::WNOHANG) };
        if pid > 0 {
            if pid == leader {
                *status = Some(observed);
            }
        } else if pid == 0 {
            return Ok(false);
        } else {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return if error.raw_os_error() == Some(libc::ECHILD) {
                Ok(true)
            } else {
                Err(error)
            };
        }
    }
}

fn reap_tree(leader: i32, parent: &OwnedFd, signals: &OwnedFd) -> io::Result<i32> {
    let mut deadline = None;
    let mut status = None;
    loop {
        if reap_available(leader, &mut status)? {
            break;
        }
        if status.is_some() {
            deadline.get_or_insert_with(|| Instant::now() + GRACE);
        }
        if let Some(end) = deadline {
            signal_children(if Instant::now() >= end {
                libc::SIGKILL
            } else {
                libc::SIGTERM
            })?;
        }
        let mut fds = [
            libc::pollfd {
                fd: if deadline.is_none() {
                    parent.as_raw_fd()
                } else {
                    -1
                },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: signals.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let result = unsafe {
            libc::poll(
                fds.as_mut_ptr(),
                fds.len() as _,
                if deadline.is_some() { 10 } else { -1 },
            )
        };
        if result < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if fds[0].revents != 0 {
            deadline.get_or_insert_with(|| Instant::now() + GRACE);
        }
        if fds[1].revents != 0 {
            loop {
                let mut info: libc::signalfd_siginfo = unsafe { std::mem::zeroed() };
                let count = unsafe {
                    libc::read(
                        signals.as_raw_fd(),
                        (&mut info as *mut libc::signalfd_siginfo).cast(),
                        std::mem::size_of_val(&info),
                    )
                };
                if count <= 0 {
                    break;
                }
                if info.ssi_signo != libc::SIGCHLD as u32 {
                    deadline.get_or_insert_with(|| Instant::now() + GRACE);
                }
            }
        }
    }
    Ok(status.map_or(1, |status| {
        if libc::WIFEXITED(status) {
            libc::WEXITSTATUS(status)
        } else {
            128 + libc::WTERMSIG(status)
        }
    }))
}

fn cleanup_tree() {
    let mut status = None;
    loop {
        let _ = signal_children(libc::SIGKILL);
        if reap_available(-1, &mut status).unwrap_or(false) {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Executed while holding the daemon's home lock, before switching execution.
pub(crate) fn recover(home: &Path, owner: &ExecutionOwner) -> io::Result<()> {
    let directory = home.join(DIRECTORY);
    match fs::symlink_metadata(&directory) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
        Ok(metadata) if !metadata.is_dir() => return Err(invalid()),
        Ok(_) => {}
    }
    let mut pending = Vec::new();
    for (index, entry) in fs::read_dir(&directory)?.enumerate() {
        if index >= 1024 {
            return Err(invalid());
        }
        let path = entry?.path();
        // A guardian can die before publication; no user code has run yet.
        if path
            .file_name()
            .is_some_and(|name| name.as_encoded_bytes().starts_with(b".pending-"))
        {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or_else(invalid)?;
        if path.extension().and_then(|extension| extension.to_str()) != Some("json")
            || uuid::Uuid::parse_str(name).is_err()
        {
            return Err(invalid());
        }
        let mut options = private_options();
        options.read(true);
        let mut bytes = Vec::new();
        match open_regular(&path, &options) {
            Ok(file) => {
                file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        }
        if bytes.len() as u64 > MAX_BYTES {
            return Err(invalid());
        }
        // An old guardian may finish and unlink between read_dir and open.
        let record: Registration = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if record.schema_version != 1
            || record.server_id != owner.server_id
            || record.execution_id != owner.execution_id
            || record.daemon != owner.process
        {
            return Err(invalid());
        }
        let observed = match process_identity(record.supervisor.pid) {
            Ok(identity) => identity,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                remove(&path)?;
                continue;
            }
            Err(error) => return Err(error),
        };
        if !super::recovery::may_reap(&record.supervisor, &observed, owner.process.uid) {
            // Stale PID or different boot is never signalled.
            remove(&path)?;
            continue;
        }
        let fd = match pidfd(record.supervisor.pid) {
            Ok(fd) => fd,
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => {
                remove(&path)?;
                continue;
            }
            Err(error) => return Err(error),
        };
        // Verify after pidfd_open, then signal through that immutable handle.
        if process_identity(record.supervisor.pid).ok().as_ref() == Some(&record.supervisor) {
            let result = unsafe {
                libc::syscall(
                    libc::SYS_pidfd_send_signal,
                    fd.as_raw_fd(),
                    libc::SIGTERM,
                    std::ptr::null::<libc::siginfo_t>(),
                    0,
                )
            };
            if result < 0 && io::Error::last_os_error().raw_os_error() != Some(libc::ESRCH) {
                return Err(io::Error::last_os_error());
            }
        }
        pending.push((path, fd));
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    for (path, fd) in pending {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if !exited(&fd, remaining.as_millis().min(i32::MAX as u128) as i32)? {
            // Preserve the guardian's descendant reaper and retry on next startup.
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "process cleanup incomplete",
            ));
        }
        remove(&path)?;
    }
    // Under PidLock, execution::begin cannot replace the old journal until
    // this succeeds. A crash before the fence can restore a stale registration
    // only under its original owner; the identity checks above handle replay.
    File::open(directory)?.sync_all()
}

#[cfg(test)]
#[path = "supervisor_tests.rs"]
mod tests;
