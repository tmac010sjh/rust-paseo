//! Linux syscall boundary. Everything used after fork is prepared in the parent;
//! child branches never allocate, lock a Rust mutex, unwind, or run destructors.

use std::{
    collections::BTreeMap,
    ffi::{CString, OsString},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::ffi::OsStrExt,
    },
    ptr,
    sync::{Arc, Condvar, Mutex},
};

use crate::SessionOptions;

pub(crate) type Control = Arc<Mutex<Option<OwnedFd>>>;

pub(crate) struct Spawned {
    pub master: OwnedFd,
    pub status: OwnedFd,
    pub pidfd: OwnedFd,
    pub shell_pid: u32,
    pub supervisor: Supervisor,
}

pub(crate) struct Supervisor {
    pub pid: libc::pid_t,
    pub control: Control,
    pub completion: Arc<Reaped>,
    reaped: bool,
}

/// Used only by runtime-teardown fallback threads. Normal completion uses pidfd
/// readiness and never waits on this condition variable in the async runtime.
#[derive(Default)]
pub(crate) struct Reaped {
    done: Mutex<bool>,
    changed: Condvar,
}

impl Reaped {
    fn mark_done(&self) {
        *self.done.lock().unwrap() = true;
        self.changed.notify_all();
    }

    pub fn is_done(&self) -> bool {
        *self.done.lock().unwrap()
    }

    pub fn wait(&self) {
        let _done = self
            .changed
            .wait_while(self.done.lock().unwrap(), |done| !*done)
            .unwrap();
    }
}

impl Supervisor {
    /// Called only after pidfd reports exit. This never blocks a Tokio thread.
    pub fn reap(&mut self) -> io::Result<()> {
        let mut status = 0;
        loop {
            // SAFETY: this PID is our unreaped, private direct child.
            let result = unsafe { libc::waitpid(self.pid, &mut status, libc::WNOHANG) };
            if result == self.pid {
                self.reaped = true;
                self.completion.mark_done();
                return if libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0 {
                    Ok(())
                } else {
                    Err(io::Error::other("PTY supervisor terminated unexpectedly"))
                };
            }
            if result < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if error.raw_os_error() == Some(libc::ECHILD) {
                    // SIGCHLD=SIG_IGN / SA_NOCLDWAIT in the host can auto-reap
                    // our child. pidfd already proved that exact process exited;
                    // the private status pipe still supplies the shell result.
                    self.reaped = true;
                    self.completion.mark_done();
                    return Ok(());
                }
                return Err(error);
            }
            return Err(io::Error::other(
                "supervisor not yet waitable after pidfd readiness",
            ));
        }
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.control.lock().unwrap().take();
        if !self.reaped {
            // Exceptional path (e.g. runtime teardown before the async reaper ran).
            // Closing control requests tree cleanup; wait off the runtime thread.
            let pid = self.pid;
            let completion = self.completion.clone();
            std::thread::spawn(move || {
                wait_blocking(pid);
                completion.mark_done();
            });
        }
    }
}

fn wait_blocking(pid: libc::pid_t) {
    loop {
        // SAFETY: only the owner of this unreaped PID calls this helper.
        let result = unsafe { libc::waitpid(pid, ptr::null_mut(), 0) };
        if result >= 0 || io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            break;
        }
    }
}

struct StartupGuard {
    pid: libc::pid_t,
    control: Option<OwnedFd>,
}

impl Drop for StartupGuard {
    fn drop(&mut self) {
        self.control.take();
        if self.pid > 0 {
            wait_blocking(self.pid);
        }
    }
}

struct Exec {
    _args: Vec<CString>,
    argv: Vec<*const libc::c_char>,
    _env: Vec<CString>,
    envp: Vec<*const libc::c_char>,
    candidates: Vec<CString>,
    cwd: CString,
}

fn cstring(bytes: &[u8]) -> io::Result<CString> {
    CString::new(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "NUL in PTY command, cwd, or environment",
        )
    })
}

impl Exec {
    fn prepare(options: &SessionOptions) -> io::Result<Self> {
        let mut env: BTreeMap<OsString, OsString> = if options.inherit_env {
            std::env::vars_os().collect()
        } else {
            BTreeMap::new()
        };
        env.entry("TERM".into())
            .or_insert_with(|| "xterm-256color".into());
        env.extend(options.env.clone());
        let command = options.command.as_os_str().as_bytes();
        if command.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty PTY command",
            ));
        }
        let mut args = vec![cstring(command)?];
        for arg in &options.args {
            args.push(cstring(arg.as_bytes())?);
        }
        let mut argv: Vec<_> = args.iter().map(|s| s.as_ptr()).collect();
        argv.push(ptr::null());
        let mut vars = Vec::with_capacity(env.len());
        for (key, value) in &env {
            if key.is_empty() || key.as_bytes().contains(&b'=') {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid environment key",
                ));
            }
            let mut var = key.as_bytes().to_vec();
            var.push(b'=');
            var.extend_from_slice(value.as_bytes());
            vars.push(cstring(&var)?);
        }
        let mut envp: Vec<_> = vars.iter().map(|s| s.as_ptr()).collect();
        envp.push(ptr::null());
        let candidates = if command.contains(&b'/') {
            vec![cstring(command)?]
        } else {
            let path = env
                .get(std::ffi::OsStr::new("PATH"))
                .map(|s| s.as_bytes())
                .unwrap_or(b"/bin:/usr/bin");
            path.split(|b| *b == b':')
                .map(|directory| {
                    let mut candidate = directory.to_vec();
                    if !candidate.is_empty() {
                        candidate.push(b'/');
                    }
                    candidate.extend_from_slice(command);
                    cstring(&candidate)
                })
                .collect::<io::Result<Vec<_>>>()?
        };
        Ok(Self {
            _args: args,
            argv,
            _env: vars,
            envp,
            candidates,
            cwd: cstring(options.cwd.as_os_str().as_bytes())?,
        })
    }
}

/// Own a newly opened fd and keep it away from stdio, even in a daemon with
/// closed stdin/out/err. All parent descriptors are CLOEXEC from creation.
fn own_fd(fd: RawFd) -> io::Result<OwnedFd> {
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fd was just returned by a successful allocating syscall.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    if fd >= 3 {
        return Ok(owned);
    }
    // SAFETY: fcntl duplicates our open descriptor to an unoccupied fd >= 3.
    let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if duplicate < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duplicate) })
}

fn pipe(control: bool) -> io::Result<(OwnedFd, OwnedFd)> {
    let mut pair = [-1; 2];
    // SAFETY: pair has space for both returned descriptors. Control uses a
    // socketpair so the startup acknowledgement can suppress SIGPIPE locally.
    let result = unsafe {
        if control {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_STREAM | libc::SOCK_CLOEXEC,
                0,
                pair.as_mut_ptr(),
            )
        } else {
            libc::pipe2(pair.as_mut_ptr(), libc::O_CLOEXEC)
        }
    };
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    // Wrap both descriptors before relocation can fail.
    let read = unsafe { OwnedFd::from_raw_fd(pair[0]) };
    let write = unsafe { OwnedFd::from_raw_fd(pair[1]) };
    fn relocate(fd: OwnedFd) -> io::Result<OwnedFd> {
        if fd.as_raw_fd() >= 3 {
            return Ok(fd);
        }
        own_fd(unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 3) })
    }
    Ok((relocate(read)?, relocate(write)?))
}

pub(crate) fn nonblocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: fd is owned by the caller. fcntl changes only file status flags.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        if flags < 0 || libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Runs on Tokio's blocking pool; startup errors close control and synchronously
/// reap the supervisor before returning. A successful startup hands off to pidfd.
pub(crate) fn spawn(options: &SessionOptions) -> io::Result<Spawned> {
    let exec = Exec::prepare(options)?;
    // Refuse a setup where adopted children could not be enumerated for cleanup.
    std::fs::File::open("/proc/thread-self/children")?;
    // SAFETY: Linux PTY allocation; all descriptors are immediately owned.
    let master =
        own_fd(unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) })?;
    unsafe {
        if libc::grantpt(master.as_raw_fd()) < 0 || libc::unlockpt(master.as_raw_fd()) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let slave = own_fd(unsafe {
        libc::ioctl(
            master.as_raw_fd(),
            libc::TIOCGPTPEER,
            libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
        )
    })?;
    resize(master.as_raw_fd(), options.size)?;
    nonblocking(master.as_raw_fd())?;
    let (status_read, status_write) = pipe(false)?;
    let (control_read, control_write) = pipe(true)?;
    let (error_read, error_write) = pipe(false)?;
    let mut keep = [
        slave.as_raw_fd(),
        status_write.as_raw_fd(),
        control_read.as_raw_fd(),
        error_read.as_raw_fd(),
        error_write.as_raw_fd(),
    ];
    keep.sort_unstable();
    let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let max_fd = limit.rlim_cur.min(i32::MAX as _) as RawFd;
    // Block inherited daemon handlers across fork. This changes only the calling
    // blocking-pool thread's mask, restored immediately in the parent branch.
    let mut all: libc::sigset_t = unsafe { std::mem::zeroed() };
    let mut previous: libc::sigset_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::sigfillset(&mut all);
    }
    let mask_error = unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &all, &mut previous) };
    if mask_error != 0 {
        return Err(io::Error::from_raw_os_error(mask_error));
    }
    // SAFETY: child paths below exclusively use async-signal-safe syscalls and
    // immutable preallocated data. They terminate via _exit, never return to Rust.
    let pid = unsafe { libc::fork() };
    let fork_error = errno();
    if pid != 0 {
        unsafe {
            libc::pthread_sigmask(libc::SIG_SETMASK, &previous, ptr::null_mut());
        }
    }
    if pid < 0 {
        return Err(io::Error::from_raw_os_error(fork_error));
    }
    if pid == 0 {
        supervisor_main(
            &exec,
            slave.as_raw_fd(),
            status_write.as_raw_fd(),
            control_read.as_raw_fd(),
            error_read.as_raw_fd(),
            error_write.as_raw_fd(),
            &keep,
            max_fd,
            options.shutdown_grace.as_millis() as i64,
        );
    }
    let mut guard = StartupGuard {
        pid,
        control: Some(control_write),
    };
    drop(slave);
    drop(status_write);
    drop(control_read);
    drop(error_read);
    drop(error_write);
    let mut startup = [0i32; 2];
    read_packet(status_read.as_raw_fd(), &mut startup)?;
    if startup[1] != 0 {
        return Err(io::Error::from_raw_os_error(startup[1]));
    }
    if startup[0] <= 0 {
        return Err(io::Error::other("invalid PTY child PID"));
    }
    let pidfd = own_fd(unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) as RawFd })?;
    nonblocking(status_read.as_raw_fd())?;
    loop {
        // The supervisor stays alive until this ack. pidfd_open therefore cannot
        // race auto-reaping when the embedding host ignores SIGCHLD.
        let result = unsafe {
            libc::send(
                guard.control.as_ref().unwrap().as_raw_fd(),
                [1u8].as_ptr().cast(),
                1,
                libc::MSG_NOSIGNAL,
            )
        };
        if result == 1 {
            break;
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
    let control = Arc::new(Mutex::new(guard.control.take()));
    guard.pid = 0;
    Ok(Spawned {
        master,
        status: status_read,
        pidfd,
        shell_pid: startup[0] as u32,
        supervisor: Supervisor {
            pid,
            control,
            completion: Arc::new(Reaped::default()),
            reaped: false,
        },
    })
}

pub(crate) fn resize(fd: RawFd, size: crate::TerminalSize) -> io::Result<()> {
    let winsize = libc::winsize {
        ws_row: size.rows,
        ws_col: size.cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: winsize is a fully initialized native ioctl payload (also on arm64).
    if unsafe { libc::ioctl(fd, libc::TIOCSWINSZ, &winsize) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn read_packet(fd: RawFd, packet: &mut [i32; 2]) -> io::Result<()> {
    let mut bytes = [0u8; 8];
    let mut offset = 0;
    while offset < bytes.len() {
        // SAFETY: the remaining byte slice is writable and fd belongs to caller.
        let read = unsafe {
            libc::read(
                fd,
                bytes[offset..].as_mut_ptr().cast(),
                bytes.len() - offset,
            )
        };
        if read > 0 {
            offset += read as usize;
        } else if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "PTY supervisor closed its status pipe",
            ));
        } else {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
    packet[0] = i32::from_ne_bytes(bytes[..4].try_into().unwrap());
    packet[1] = i32::from_ne_bytes(bytes[4..].try_into().unwrap());
    Ok(())
}

fn errno() -> i32 {
    // SAFETY: errno is thread-local; this only reads the calling thread's value.
    unsafe { *libc::__errno_location() }
}

fn write_packet(fd: RawFd, packet: [i32; 2]) {
    let mut bytes = [0u8; 8];
    bytes[..4].copy_from_slice(&packet[0].to_ne_bytes());
    bytes[4..].copy_from_slice(&packet[1].to_ne_bytes());
    let mut offset = 0;
    while offset < bytes.len() {
        // SAFETY: bytes is live for the duration of this syscall.
        let written =
            unsafe { libc::write(fd, bytes[offset..].as_ptr().cast(), bytes.len() - offset) };
        if written > 0 {
            offset += written as usize;
        } else if written < 0 && errno() == libc::EINTR {
            continue;
        } else {
            break;
        }
    }
}

fn close_except(keep: &[RawFd], max_fd: RawFd) {
    let mut start = 0u32;
    for end in keep
        .iter()
        .map(|fd| *fd as u32)
        .chain(std::iter::once(u32::MAX))
    {
        if start < end {
            // SAFETY: keep is sorted, and every fd in each range is unneeded by
            // this forked process. close_range does not modify the parent's fds.
            if unsafe { libc::syscall(libc::SYS_close_range, start, end - 1, 0) } < 0 {
                for fd in start..end.min(max_fd as u32) {
                    unsafe {
                        libc::close(fd as RawFd);
                    }
                }
            }
        }
        start = end.saturating_add(1);
    }
}

fn disposition(signal: i32, handler: libc::sighandler_t) {
    // SAFETY: sigaction's mask is initialized, and only this private child is affected.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        libc::sigemptyset(&mut action.sa_mask);
        action.sa_sigaction = handler;
        libc::sigaction(signal, &action, ptr::null_mut());
    }
}

fn child_exec(exec: &Exec, slave: RawFd, error: RawFd, max_fd: RawFd) -> ! {
    // SAFETY: this is the post-fork shell branch. No allocation or Rust cleanup.
    unsafe {
        let mut empty: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut empty);
        for signal in 1..65 {
            if signal != libc::SIGKILL && signal != libc::SIGSTOP {
                disposition(signal, libc::SIG_DFL);
            }
        }
        libc::sigprocmask(libc::SIG_SETMASK, &empty, ptr::null_mut());
        let mut error_code = 0;
        if libc::setsid() < 0 || libc::ioctl(slave, libc::TIOCSCTTY, 0) < 0 {
            error_code = errno();
        }
        for fd in 0..3 {
            if error_code == 0 && libc::dup2(slave, fd) < 0 {
                error_code = errno();
            }
        }
        close_except(&[0, 1, 2, error], max_fd);
        if error_code == 0 && libc::chdir(exec.cwd.as_ptr()) < 0 {
            error_code = errno();
        }
        if error_code == 0 {
            error_code = libc::ENOENT;
            for candidate in &exec.candidates {
                libc::execve(candidate.as_ptr(), exec.argv.as_ptr(), exec.envp.as_ptr());
                let current = errno();
                if current == libc::EACCES {
                    error_code = current;
                } else if current != libc::ENOENT && current != libc::ENOTDIR {
                    error_code = current;
                    break;
                }
            }
        }
        write_packet(error, [0, error_code]);
        libc::_exit(127);
    }
}

fn monotonic_ms() -> i64 {
    let mut now: libc::timespec = unsafe { std::mem::zeroed() };
    unsafe {
        libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now);
    }
    now.tv_sec * 1000 + now.tv_nsec / 1_000_000
}

/// Enumerates only direct children of this isolated subreaper. Never scans the
/// host's process table or signals an unrelated process. Children cannot have
/// their PID reused until this single-threaded supervisor reaps them.
fn signal_children(signal: i32) -> i32 {
    unsafe {
        let fd = libc::open(
            c"/proc/thread-self/children".as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        );
        if fd < 0 {
            return errno();
        }
        let mut buffer = [0u8; 4096];
        let mut pid = 0i32;
        loop {
            let count = libc::read(fd, buffer.as_mut_ptr().cast(), buffer.len());
            if count < 0 {
                let error = errno();
                if error == libc::EINTR {
                    continue;
                }
                // The last PID may span reads. Never signal a partial number.
                libc::close(fd);
                return error;
            }
            if count == 0 {
                break;
            }
            for byte in &buffer[..count as usize] {
                if byte.is_ascii_digit() {
                    pid = pid.saturating_mul(10).saturating_add((byte - b'0') as i32);
                } else if pid > 0 {
                    libc::kill(-pid, signal);
                    libc::kill(pid, signal);
                    pid = 0;
                }
            }
        }
        if pid > 0 {
            libc::kill(-pid, signal);
            libc::kill(pid, signal);
        }
        libc::close(fd);
    }
    0
}

#[allow(clippy::too_many_arguments)]
fn supervisor_main(
    exec: &Exec,
    slave: RawFd,
    status_fd: RawFd,
    control: RawFd,
    error_read: RawFd,
    error_write: RawFd,
    keep: &[RawFd],
    max_fd: RawFd,
    grace_ms: i64,
) -> ! {
    // SAFETY: private, single-threaded post-fork process; syscall-only until _exit.
    unsafe {
        close_except(keep, max_fd);
        disposition(libc::SIGCHLD, libc::SIG_DFL);
        disposition(libc::SIGPIPE, libc::SIG_IGN);
        if libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) < 0 {
            write_packet(status_fd, [0, errno()]);
            libc::_exit(1);
        }
        let mut mask: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut mask);
        libc::sigaddset(&mut mask, libc::SIGCHLD);
        // Keep all inherited handlers blocked. SIGCHLD is consumed explicitly
        // through signalfd; the shell resets dispositions and unblocks at exec.
        let signals = libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK);
        if signals < 0 {
            write_packet(status_fd, [0, errno()]);
            libc::_exit(1);
        }
        let shell = libc::fork();
        if shell < 0 {
            write_packet(status_fd, [0, errno()]);
            libc::_exit(1);
        }
        if shell == 0 {
            child_exec(exec, slave, error_write, max_fd);
        }
        libc::close(slave);
        libc::close(error_write);
        // CLOEXEC gives EOF on successful exec; a failed setup writes errno.
        let mut startup = [0i32; 2];
        let mut bytes = [0u8; 8];
        let mut used = 0;
        loop {
            let count = libc::read(
                error_read,
                bytes[used..].as_mut_ptr().cast(),
                bytes.len() - used,
            );
            if count > 0 {
                used += count as usize;
                if used == bytes.len() {
                    break;
                }
            } else {
                if count < 0 {
                    let error = errno();
                    if error == libc::EINTR {
                        continue;
                    }
                    // Only a clean EOF with no packet confirms exec.
                    startup[1] = error;
                }
                break;
            }
        }
        if used > 0 {
            startup[1] = if used == 8 {
                i32::from_ne_bytes([bytes[4], bytes[5], bytes[6], bytes[7]])
            } else {
                libc::EIO
            };
        }
        libc::close(error_read);
        write_packet(status_fd, [shell, startup[1]]);
        let mut ack = 0u8;
        let connected = loop {
            let count = libc::read(control, (&mut ack as *mut u8).cast(), 1);
            if count < 0 && errno() == libc::EINTR {
                continue;
            }
            break count == 1 && ack == 1;
        };
        let mut pollfds = [
            libc::pollfd {
                fd: control,
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: signals,
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        let mut shell_status = 0;
        let mut shell_done = false;
        let mut deadline = if connected {
            None
        } else {
            Some(monotonic_ms() + grace_ms)
        };
        let mut cleanup_error = 0;
        loop {
            let no_children = loop {
                let mut child_status = 0;
                let child = libc::waitpid(-1, &mut child_status, libc::WNOHANG);
                if child > 0 {
                    if child == shell {
                        shell_status = child_status;
                        shell_done = true;
                    }
                } else if child == 0 {
                    break false;
                } else if errno() == libc::EINTR {
                    continue;
                } else {
                    break errno() == libc::ECHILD;
                }
            };
            if shell_done && no_children {
                break;
            }
            if shell_done && deadline.is_none() {
                deadline = Some(monotonic_ms() + grace_ms);
            }
            if let Some(end) = deadline {
                let signal = if monotonic_ms() >= end {
                    libc::SIGKILL
                } else {
                    libc::SIGTERM
                };
                if !shell_done {
                    libc::kill(-shell, signal);
                }
                let error = signal_children(signal);
                if error != 0 {
                    cleanup_error = error;
                }
            }
            let timeout = if deadline.is_some() { 10 } else { -1 };
            let result = libc::poll(pollfds.as_mut_ptr(), pollfds.len() as _, timeout);
            if result < 0 && errno() == libc::EINTR {
                continue;
            }
            if pollfds[0].revents != 0 {
                // Parent sends only the startup ack. Subsequent EOF means
                // explicit close, last handle dropped, or daemon death.
                libc::close(control);
                pollfds[0].fd = -1;
                if deadline.is_none() {
                    deadline = Some(monotonic_ms() + grace_ms);
                }
            }
            if pollfds[1].revents != 0 {
                let mut info: libc::signalfd_siginfo = std::mem::zeroed();
                while libc::read(
                    signals,
                    (&mut info as *mut libc::signalfd_siginfo).cast(),
                    std::mem::size_of_val(&info),
                ) > 0
                {}
            }
        }
        write_packet(status_fd, [shell_status, cleanup_error]);
        libc::_exit(0);
    }
}

#[cfg(test)]
#[path = "native_tests.rs"]
mod tests;
