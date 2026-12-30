//! Drive the private supervisor protocol with the parent as an additional
//! writer on the exec-status pipe. The harness deliberately leaves one signal
//! unblocked in the supervisor so we can interrupt its blocking operations.
use super::*;
use std::{
    io::Read,
    sync::atomic::{AtomicI32, Ordering},
    time::Instant,
};

// Set in the forked process only. The handler writes one marker between packets.
static MARKER: AtomicI32 = AtomicI32::new(-1);
extern "C" fn interrupted(_: i32) {
    unsafe {
        let saved = *libc::__errno_location();
        libc::write(MARKER.load(Ordering::Relaxed), b"!".as_ptr().cast(), 1);
        *libc::__errno_location() = saved;
    }
}

fn ready(fd: RawFd) {
    let mut p = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    assert_eq!(
        unsafe { libc::poll(&mut p, 1, 5000) },
        1,
        "supervisor stalled"
    );
    assert_ne!(p.revents & libc::POLLIN, 0);
}

fn interrupt(pid: i32, number: libc::c_long, status: &mut fs::File) {
    let file = format!("/proc/{pid}/syscall");
    let until = Instant::now() + Duration::from_secs(5);
    let prefix = format!("{number} ");
    while !fs::read_to_string(&file).unwrap().starts_with(&prefix) {
        assert!(
            Instant::now() < until,
            "supervisor did not block on {number}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // The guard still owns this direct, unreaped child.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGUSR1) }, 0);
    ready(status.as_raw_fd());
    let mut marker = [0];
    status.read_exact(&mut marker).unwrap();
    assert_eq!(&marker, b"!");
}

struct Protocol {
    guard: StartupGuard,
    writer: fs::File,
    status: fs::File,
    master: fs::File,
    _home: tempfile::TempDir,
}

enum Startup {
    Normal,
    UnavailableAck,
    ExhaustDescriptors,
    #[cfg(all(
        target_env = "gnu",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    UnreadableExecStatus,
    #[cfg(all(
        target_env = "gnu",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    DeniedShellFork,
}

fn launch(mode: Startup) -> Protocol {
    let exhaust = matches!(mode, Startup::ExhaustDescriptors);
    let home = tempfile::tempdir().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.command = "/bin/sh".into();
    options.args = vec!["-c".into(), "read line; exit 17".into()];
    let exec = Exec::prepare(&options).unwrap();
    let master =
        own_fd(unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) })
            .unwrap();
    let master = fs::File::from(master);
    let fd = master.as_raw_fd();
    assert_eq!(unsafe { libc::grantpt(fd) }, 0);
    assert_eq!(unsafe { libc::unlockpt(fd) }, 0);
    let slave = own_fd(unsafe {
        libc::ioctl(
            fd,
            libc::TIOCGPTPEER,
            libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
        )
    })
    .unwrap();
    let (rx, tx) = pipe(false).unwrap();
    let (control, ack) = pipe(true).unwrap();
    let (errors, writer) = pipe(false).unwrap();
    if matches!(mode, Startup::UnavailableAck) {
        // A failed control read (EAGAIN, with the writer still open) must
        // initiate cleanup just like a parent that never sent its ack.
        nonblocking(control.as_raw_fd()).unwrap();
    }
    let keep = [
        slave.as_raw_fd(),
        tx.as_raw_fd(),
        control.as_raw_fd(),
        errors.as_raw_fd(),
        writer.as_raw_fd(),
    ];
    let mut sorted = keep.to_vec();
    if exhaust {
        // Retain stdin and stdout in this supervisor. With both low slots
        // occupied, a limit of two allows poll(2 fds) but no new opens.
        for fd in [0, 1] {
            assert!(unsafe { libc::fcntl(fd, libc::F_GETFD) } >= 0);
            sorted.push(fd);
        }
    }
    let grace_ms = if exhaust { 0 } else { 100 };
    sorted.sort_unstable();
    #[cfg(all(
        target_env = "gnu",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    if matches!(mode, Startup::UnreadableExecStatus) {
        // The test forks from a disposable thread. Only the supervisor reads
        // this exact descriptor. Both parent status and control remain usable.
        super::policy::deny(libc::SYS_read, Some(errors.as_raw_fd() as _));
    }
    #[cfg(all(
        target_env = "gnu",
        any(target_arch = "aarch64", target_arch = "x86_64")
    ))]
    let mut deny_fork = matches!(mode, Startup::DeniedShellFork)
        .then(|| super::policy::prepare(libc::SYS_clone, None));
    // SAFETY: only signal setup and an optional preallocated syscall filter
    // precede the same syscall-only supervisor as native::spawn.
    let pid = unsafe { libc::fork() };
    assert!(pid >= 0);
    if pid == 0 {
        #[cfg(all(
            target_env = "gnu",
            any(target_arch = "aarch64", target_arch = "x86_64")
        ))]
        if let Some(filter) = &mut deny_fork
            && !super::policy::install(filter)
        {
            unsafe { libc::_exit(125) };
        }
        MARKER.store(keep[1], Ordering::Relaxed);
        disposition(
            libc::SIGUSR1,
            interrupted as *const () as libc::sighandler_t,
        );
        unsafe {
            let mut mask = std::mem::zeroed();
            libc::sigfillset(&mut mask);
            libc::sigdelset(&mut mask, libc::SIGUSR1);
            libc::sigprocmask(libc::SIG_SETMASK, &mask, ptr::null_mut());
        }
        supervisor_main(
            &exec, keep[0], keep[1], keep[2], keep[3], keep[4], &sorted, 65536, grace_ms,
        );
    }
    // Drop both writers before waiting in the guard, even on test failure.
    let guard = StartupGuard {
        pid,
        control: Some(ack),
    };
    Protocol {
        guard,
        writer: writer.into(),
        status: rx.into(),
        master,
        _home: home,
    }
}

#[cfg(all(
    target_env = "gnu",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(super) fn denied_shell_fork_reports_no_pid() {
    let mut child = launch(Startup::DeniedShellFork);
    let pid = child.guard.pid;
    drop(child.writer);
    // Keep the control socket open. No shell exists to acknowledge or close.
    ready(child.status.as_raw_fd());
    let mut startup = [-1; 2];
    read_packet(child.status.as_raw_fd(), &mut startup).unwrap();
    assert_eq!(startup, [0, libc::EPERM]);
    let mut status = 0;
    assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
    child.guard.pid = 0;
    assert!(libc::WIFEXITED(status));
    assert_eq!(libc::WEXITSTATUS(status), 1);
    assert_eq!(child.status.read(&mut [0; 1]).unwrap(), 0);
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}"))
            .try_exists()
            .unwrap()
    );
}

#[test]
fn interrupted_startup_ack_and_shutdown_preserve_the_status_protocol() {
    for (truncated, unavailable_ack) in [(false, false), (true, false), (false, true)] {
        let Protocol {
            guard,
            mut writer,
            mut status,
            mut master,
            _home,
        } = launch(if unavailable_ack {
            Startup::UnavailableAck
        } else {
            Startup::Normal
        });
        let pid = guard.pid;
        interrupt(pid, libc::SYS_read, &mut status);
        if truncated {
            writer.write_all(&[1, 2, 3]).unwrap();
        }
        drop(writer);
        let mut packet = [0; 2];
        ready(status.as_raw_fd());
        read_packet(status.as_raw_fd(), &mut packet).unwrap();
        assert!(packet[0] > 0);
        assert_eq!(packet[1], if truncated { libc::EIO } else { 0 });
        let shell = packet[0];
        if !unavailable_ack {
            interrupt(pid, libc::SYS_read, &mut status);
            let mut ack = fs::File::from(guard.control.as_ref().unwrap().try_clone().unwrap());
            ack.write_all(&[1]).unwrap();
            drop(ack);
            #[cfg(target_arch = "aarch64")]
            interrupt(pid, libc::SYS_ppoll, &mut status);
            #[cfg(target_arch = "x86_64")]
            interrupt(pid, libc::SYS_poll, &mut status);
            master.write_all(b"end\n").unwrap();
        }
        ready(status.as_raw_fd());
        read_packet(status.as_raw_fd(), &mut packet).unwrap();
        if unavailable_ack {
            assert!(libc::WIFSIGNALED(packet[0]));
            assert!(matches!(
                libc::WTERMSIG(packet[0]),
                libc::SIGTERM | libc::SIGKILL
            ));
            assert_eq!(packet[1], 0);
        } else {
            assert_eq!(packet, [17 << 8, 0]);
        }
        drop(guard);
        for id in [shell, pid] {
            assert!(
                !std::path::Path::new(&format!("/proc/{id}"))
                    .try_exists()
                    .unwrap()
            );
        }
    }
}

#[cfg(target_env = "gnu")]
#[test]
fn cleanup_reports_process_enumeration_failure_after_reaping_the_shell() {
    let Protocol {
        mut guard,
        writer,
        status,
        master: _master,
        _home,
    } = launch(Startup::ExhaustDescriptors);
    let pid = guard.pid;
    drop(writer);
    ready(status.as_raw_fd());
    let mut startup = [-1; 2];
    read_packet(status.as_raw_fd(), &mut startup).unwrap();
    assert!(startup[0] > 0);
    assert_eq!(startup[1], 0);
    let pidfd = own_fd(unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) as RawFd }).unwrap();
    let limit = libc::rlimit {
        rlim_cur: 2,
        rlim_max: 2,
    };
    assert_eq!(
        unsafe { libc::prlimit(pid, libc::RLIMIT_NOFILE, &limit, ptr::null_mut()) },
        0
    );
    let mut ack = fs::File::from(guard.control.take().unwrap());
    ack.write_all(&[1]).unwrap();
    drop(ack);
    ready(pidfd.as_raw_fd());
    let mut result = 0;
    assert_eq!(unsafe { libc::waitpid(pid, &mut result, 0) }, pid);
    guard.pid = 0;
    assert_eq!(result, 0);
    let mut packet = [-1; 2];
    read_packet(status.as_raw_fd(), &mut packet).unwrap();
    assert!(libc::WIFSIGNALED(packet[0]));
    assert_eq!(libc::WTERMSIG(packet[0]), libc::SIGKILL);
    assert_eq!(packet[1], libc::EMFILE);
    for id in [pid, startup[0]] {
        assert!(
            !std::path::Path::new(&format!("/proc/{id}"))
                .try_exists()
                .unwrap()
        );
    }
}

#[cfg(all(
    target_env = "gnu",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(super) fn denied_exec_status_read_reports_failure_and_reaps_without_an_ack() {
    let Protocol {
        mut guard,
        writer,
        status,
        master: _master,
        _home,
    } = std::thread::spawn(|| launch(Startup::UnreadableExecStatus))
        .join()
        .unwrap();
    let pid = guard.pid;
    let mut startup = [-1; 2];
    // Keep our copy of the writer open. EOF is impossible at this point.
    ready(status.as_raw_fd());
    read_packet(status.as_raw_fd(), &mut startup).unwrap();
    drop(writer);
    // Mimic the failed native::spawn caller dropping its control socket.
    drop(guard.control.take());
    let mut exit = [-1; 2];
    ready(status.as_raw_fd());
    read_packet(status.as_raw_fd(), &mut exit).unwrap();
    drop(guard);
    assert!(startup[0] > 0);
    assert_eq!(startup[1], libc::EPERM);
    assert!(libc::WIFSIGNALED(exit[0]));
    assert!(matches!(
        libc::WTERMSIG(exit[0]),
        libc::SIGTERM | libc::SIGKILL
    ));
    assert_eq!(exit[1], 0);
    assert_eq!(
        read_packet(status.as_raw_fd(), &mut exit)
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    for id in [pid, startup[0]] {
        assert!(
            !std::path::Path::new(&format!("/proc/{id}"))
                .try_exists()
                .unwrap()
        );
    }
}

#[cfg(all(
    target_env = "gnu",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
pub(super) fn invalid_ack_reaps_even_with_control_still_open() {
    let Protocol {
        mut guard,
        writer,
        status,
        master: _master,
        _home,
    } = launch(Startup::Normal);
    drop(writer);
    let mut startup = [-1; 2];
    ready(status.as_raw_fd());
    read_packet(status.as_raw_fd(), &mut startup).unwrap();
    let [shell, error] = startup;
    assert!(shell > 0);
    assert_eq!(error, 0);
    let supervisor = guard.pid;
    let mut control = fs::File::from(guard.control.take().unwrap());
    // Neither EOF on control nor the shell's stdin can initiate cleanup.
    // The shell is waiting for input and both descriptors stay open.
    control.write_all(&[2]).unwrap();
    let mut exit = [-1; 2];
    ready(status.as_raw_fd());
    read_packet(status.as_raw_fd(), &mut exit).unwrap();
    drop(control);
    drop(guard);
    assert!(libc::WIFSIGNALED(exit[0]));
    assert!(matches!(
        libc::WTERMSIG(exit[0]),
        libc::SIGTERM | libc::SIGKILL
    ));
    assert_eq!(exit[1], 0);
    assert_eq!(
        read_packet(status.as_raw_fd(), &mut exit)
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    for pid in [shell, supervisor] {
        assert!(
            !std::path::Path::new(&format!("/proc/{pid}"))
                .try_exists()
                .unwrap()
        );
    }
}
