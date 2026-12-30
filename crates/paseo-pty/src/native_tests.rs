use super::*;
use std::{
    fs,
    io::Write,
    os::fd::IntoRawFd,
    process::{Command, Stdio},
    time::Duration,
};

#[test]
fn short_or_would_block_status_never_publishes_half_a_packet() {
    let (input, output) = pipe(false).unwrap();
    let fd = input.as_raw_fd();
    nonblocking(fd).unwrap();
    let mut packet = [-1, -1];
    assert_eq!(
        read_packet(fd, &mut packet).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        resize(fd, crate::TerminalSize::default())
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOTTY)
    );
    let mut output = fs::File::from(output);
    output.write_all(&23_i32.to_ne_bytes()).unwrap();
    drop(output);
    assert_eq!(
        read_packet(fd, &mut packet).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(packet, [-1, -1]);
    let (reader, writer) = pipe(false).unwrap();
    write_packet(writer.as_raw_fd(), [i32::MIN, libc::EACCES]);
    drop(writer);
    read_packet(reader.as_raw_fd(), &mut packet).unwrap();
    assert_eq!(packet, [i32::MIN, libc::EACCES]);
    assert_eq!(
        nonblocking(-1).unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    // O_PATH accepts F_GETFL but cannot be switched into O_NONBLOCK mode.
    use std::os::unix::fs::OpenOptionsExt;
    let home = tempfile::tempdir().unwrap();
    let descriptor = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_PATH)
        .open(home.path())
        .unwrap();
    assert_eq!(
        nonblocking(descriptor.as_raw_fd())
            .unwrap_err()
            .raw_os_error(),
        Some(libc::EBADF)
    );
}

#[test]
fn unexpected_supervisor_exit_is_reported_only_after_reaping() {
    let home = tempfile::tempdir().unwrap();
    for action in ["exit 17", "kill -TERM $$"] {
        let mut child = Command::new("/bin/sh")
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .args(["-c", &format!("read line; {action}")])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        // The Supervisor now owns the only wait. Gate actual exit on stdin EOF.
        let mut supervisor = Supervisor {
            pid: child.id() as i32,
            control: Arc::default(),
            completion: Arc::default(),
            reaped: false,
        };
        assert!(
            supervisor
                .reap()
                .unwrap_err()
                .to_string()
                .contains("not yet waitable")
        );
        assert!(!supervisor.completion.is_done());
        drop(child.stdin.take());
        let start = std::time::Instant::now();
        loop {
            let result = supervisor.reap().unwrap_err();
            if supervisor.completion.is_done() {
                assert_eq!(result.to_string(), "PTY supervisor terminated unexpectedly");
                break;
            }
            assert!(start.elapsed() < Duration::from_secs(5));
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            !std::path::Path::new(&format!("/proc/{}", child.id()))
                .try_exists()
                .unwrap()
        );
        // Only the supervisor may consume the exit status.
        assert_eq!(child.wait().unwrap_err().raw_os_error(), Some(libc::ECHILD));
    }
}

#[test]
fn closed_stdio_and_descriptor_exhaustion_are_isolated() {
    const CHILD: &str = "PTY_TEST_CLOSED_STDIN";
    if std::env::var_os(CHILD).is_none() {
        let home = tempfile::tempdir().unwrap();
        let result = Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .env("HOME", home.path())
            .current_dir(home.path())
            .env(CHILD, "1")
            .args([
                "--exact",
                "native::tests::closed_stdio_and_descriptor_exhaustion_are_isolated",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "isolated low-FD check failed: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        assert!(
            String::from_utf8(result.stdout)
                .unwrap()
                .contains("1 passed")
        );
        return;
    }
    // Only the disposable test process loses stdin. No asynchronous runtime or
    // other tests can allocate fd 0 between close and the tested syscall.
    assert_eq!(unsafe { libc::close(0) }, 0);
    let count = || fs::read_dir("/proc/self/fd").unwrap().count();
    let initial = count();
    for control in [false, true] {
        let (rd, wr) = pipe(control).unwrap();
        for fd in [&rd, &wr] {
            assert!(fd.as_raw_fd() >= 3);
            assert_eq!(
                unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) },
                libc::FD_CLOEXEC
            );
        }
        write_packet(wr.as_raw_fd(), [31, 79]);
        let mut actual = [0, 0];
        read_packet(rd.as_raw_fd(), &mut actual).unwrap();
        assert_eq!(actual, [31, 79]);
    }
    let open = || fs::File::open("/dev/null").unwrap().into_raw_fd();
    let fd = open();
    assert_eq!(fd, 0);
    let moved = own_fd(fd).unwrap();
    assert!(moved.as_raw_fd() >= 3);
    drop(moved);
    assert_eq!(count(), initial);
    let mut original = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut original) },
        0
    );
    let occupied = fs::File::open("/dev/null").unwrap();
    assert_eq!(occupied.as_raw_fd(), 0);
    let next = fs::File::open("/dev/null").unwrap();
    let limited = libc::rlimit {
        rlim_cur: next.as_raw_fd() as libc::rlim_t + 1,
        rlim_max: original.rlim_max,
    };
    drop(occupied);
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limited) }, 0);
    let failed = own_fd(open()).unwrap_err();
    let full = pipe(false).unwrap_err();
    let last = fs::File::open("/dev/null").unwrap();
    // Only this test process has no remaining descriptor slots.
    let enumeration = signal_children(0);
    drop(last);
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &original) },
        0
    );
    assert_eq!(failed.raw_os_error(), Some(libc::EMFILE));
    assert_eq!(full.raw_os_error(), Some(libc::EMFILE));
    assert_eq!(enumeration, libc::EMFILE);
    drop(next);
    assert_eq!(count(), initial);
}

#[cfg(all(
    target_env = "gnu",
    any(target_arch = "aarch64", target_arch = "x86_64")
))]
#[path = "native_policy_tests.rs"]
mod policy;

#[test]
fn interrupted_packet_io_and_wait_resume_without_losing_data() {
    use std::{
        io::Read,
        sync::atomic::{AtomicBool, Ordering},
        time::Instant,
    };
    const CHILD: &str = "PTY_TEST_INTERRUPTED_IO";
    if std::env::var_os(CHILD).is_none() {
        let home = tempfile::tempdir().unwrap();
        let out = Command::new(std::env::current_exe().unwrap())
            .env_clear()
            .current_dir(home.path())
            .env("HOME", home.path())
            .env(CHILD, "1")
            .args([
                "--exact",
                "native::tests::interrupted_packet_io_and_wait_resume_without_losing_data",
                "--nocapture",
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(String::from_utf8(out.stdout).unwrap().contains("1 passed"));
        return;
    }
    static DELIVERED: AtomicBool = AtomicBool::new(false);
    extern "C" fn handled(_: i32) {
        DELIVERED.store(true, Ordering::Release);
    }
    // No SA_RESTART. The helper thread waits for this exact thread to block
    // in the target syscall, sends one signal, then releases the real peer.
    disposition(libc::SIGUSR1, handled as *const () as libc::sighandler_t);
    let target = unsafe { libc::pthread_self() };
    let syscall = format!("/proc/self/task/{}/syscall", unsafe { libc::gettid() });
    let interrupt = move |number: libc::c_long| {
        DELIVERED.store(false, Ordering::Release);
        let until = Instant::now() + Duration::from_secs(4);
        let prefix = format!("{number} ");
        while !fs::read_to_string(&syscall).unwrap().starts_with(&prefix) {
            assert!(Instant::now() < until, "syscall {number} did not block");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(unsafe { libc::pthread_kill(target, libc::SIGUSR1) }, 0);
        while !DELIVERED.load(Ordering::Acquire) {
            assert!(Instant::now() < until, "signal not delivered");
            std::thread::yield_now();
        }
    };
    let packet = [31, 72];
    let (rd, wr) = pipe(false).unwrap();
    std::thread::scope(|scope| {
        let interrupt = &interrupt;
        scope.spawn(move || {
            interrupt(libc::SYS_read);
            write_packet(wr.as_raw_fd(), packet);
        });
        let mut result = [0; 2];
        read_packet(rd.as_raw_fd(), &mut result).unwrap();
        assert_eq!(result, packet);
    });
    let (rd, wr) = pipe(false).unwrap();
    let mut writer = fs::File::from(wr);
    let size = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_GETPIPE_SZ) };
    assert!(size > 0);
    let fill = vec![0x55; size as usize];
    writer.write_all(&fill).unwrap();
    std::thread::scope(|scope| {
        let interrupt = &interrupt;
        let read = scope.spawn(move || {
            interrupt(libc::SYS_write);
            let mut bytes = Vec::new();
            fs::File::from(rd).read_to_end(&mut bytes).unwrap();
            bytes
        });
        write_packet(writer.as_raw_fd(), packet);
        drop(writer);
        let received = read.join().unwrap();
        assert!(received.starts_with(&fill));
        assert_eq!(
            &received[fill.len()..],
            packet.map(i32::to_ne_bytes).concat()
        );
    });
    let mut child = Command::new("/bin/sh")
        .env_clear()
        .args(["-c", "read x"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id() as i32;
    let input = child.stdin.take().unwrap();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            interrupt(libc::SYS_wait4);
            drop(input);
        });
        wait_blocking(pid);
    });
    assert_eq!(
        child.try_wait().unwrap_err().raw_os_error(),
        Some(libc::ECHILD)
    );
    // An already reaped child must also terminate the fallback wait immediately.
    wait_blocking(pid);
}

#[path = "supervisor_tests.rs"]
mod supervisor;

#[test]
fn full_status_pipe_does_not_replace_or_split_a_pending_packet() {
    let (read, write) = pipe(false).unwrap();
    let mut sink = fs::File::from(write);
    let fd = sink.as_raw_fd();
    nonblocking(fd).unwrap();
    let capacity = unsafe { libc::fcntl(fd, libc::F_GETPIPE_SZ) };
    assert!(capacity >= 8);
    let pending = [17_i32, libc::EACCES];
    let bytes = pending.map(i32::to_ne_bytes).concat();
    let packets = capacity as usize / bytes.len();
    sink.write_all(&bytes.repeat(packets)).unwrap();
    assert_eq!(
        sink.write(&bytes).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    write_packet(fd, [31, 0]);
    drop(sink);
    let mut packet = [0; 2];
    for _ in 0..packets {
        read_packet(read.as_raw_fd(), &mut packet).unwrap();
        assert_eq!(packet, pending);
    }
    assert_eq!(
        read_packet(read.as_raw_fd(), &mut packet)
            .unwrap_err()
            .kind(),
        io::ErrorKind::UnexpectedEof
    );
    assert_eq!(packet, pending);
}
