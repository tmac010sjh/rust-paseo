//! Both roles run only in exact-filtered copies of the integration executable.
use std::{
    env,
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::AsFd,
        unix::{fs::OpenOptionsExt, net::UnixDatagram, process::CommandExt},
    },
    process::{self, Command, Stdio},
    ptr,
};

pub const ROLE: &str = "PASEO_BACKGROUND_JOB_ROLE";
pub const DRIVER: &str = "driver";
pub const CONTROLLER: &str = "controller";
pub const JOB: &str = "job";
pub const JOB_STDERR: &str = "job.err";
pub const HANDOFF_FAILED: i32 = 42;
pub const READY: &[u8] = b"\0ready\n";
pub const STOPPED: &[u8] = b"\0stopped\n";
pub const LINE: &[u8] = b"line from master\n";
pub const OUTPUT: &[u8] = b"\0job output\n";
pub const DONE: &[u8] = b"\0foreground restored\n";

#[derive(Clone, Copy, PartialEq)]
pub enum Case {
    Read,
    WriteStop,
    Write,
    CloseStopped,
    LostDriver,
}

impl Case {
    pub fn reads(self) -> bool {
        matches!(self, Self::Read | Self::CloseStopped)
    }

    pub fn stop_signal(self) -> Option<i32> {
        match self {
            Self::Read | Self::CloseStopped => Some(libc::SIGTTIN),
            Self::WriteStop | Self::LostDriver => Some(libc::SIGTTOU),
            Self::Write => None,
        }
    }
}

pub fn args(name: &str) -> [&str; 4] {
    ["--exact", name, "--nocapture", "--test-threads=1"]
}

fn control(path: &str) -> UnixDatagram {
    // A single hard deadline covers even blocking slave I/O and waitpid.
    // SIGALRM has its default action in these isolated execs. On expiry the
    // session supervisor reaps the controller and any adopted job.
    unsafe { libc::alarm(10) };
    UnixDatagram::bind(path).unwrap()
}

fn expect(socket: &UnixDatagram, message: &[u8]) -> io::Result<()> {
    let mut buf = [0; 32];
    let n = socket.recv(&mut buf)?;
    if &buf[..n] != message {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(())
}

fn marker(bytes: &[u8]) {
    let mut stdout = io::stdout().lock();
    stdout.write_all(bytes).unwrap();
    stdout.flush().unwrap();
}

fn configure(case: Case) {
    // SAFETY: fd 0 is the controller's slave. tcgetattr initializes termios.
    unsafe {
        let mut attrs: libc::termios = std::mem::zeroed();
        assert_eq!(libc::tcgetattr(0, &mut attrs), 0);
        attrs.c_iflag = 0;
        attrs.c_oflag = 0;
        attrs.c_lflag = libc::ICANON | libc::ISIG;
        if matches!(case, Case::WriteStop | Case::LostDriver) {
            attrs.c_lflag |= libc::TOSTOP;
        }
        assert_eq!(libc::tcsetattr(0, libc::TCSANOW, &attrs), 0);
        let mut actual = attrs;
        assert_eq!(libc::tcgetattr(0, &mut actual), 0);
        assert_eq!(actual.c_lflag, attrs.c_lflag);
        assert_eq!(actual.c_iflag, 0);
        assert_eq!(actual.c_oflag, 0);
    }
}

fn check_job_signals() {
    // SAFETY: query the calling thread's mask and both process dispositions.
    unsafe {
        let mut mask = std::mem::zeroed();
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_BLOCK, ptr::null(), &mut mask),
            0
        );
        for sig in [libc::SIGTTIN, libc::SIGTTOU] {
            let mut action: libc::sigaction = std::mem::zeroed();
            assert_eq!(libc::sigaction(sig, ptr::null(), &mut action), 0);
            assert_eq!(action.sa_sigaction, libc::SIG_DFL);
            assert_eq!(libc::sigismember(&mask, sig), 0);
        }
    }
}

fn foreground(group: i32) {
    // When reclaiming the foreground, the controller itself is in the
    // background. Block SIGTTOU only on this thread and only for tcsetpgrp.
    // SAFETY: both masks are local and the job was already spawned.
    unsafe {
        let mut set = std::mem::zeroed();
        let mut old = std::mem::zeroed();
        assert_eq!(libc::sigemptyset(&mut set), 0);
        assert_eq!(libc::sigaddset(&mut set, libc::SIGTTOU), 0);
        assert_eq!(libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut old), 0);
        let result = libc::tcsetpgrp(0, group);
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_SETMASK, &old, ptr::null_mut()),
            0
        );
        assert_eq!(result, 0);
        assert_eq!(libc::tcgetpgrp(0), group);
    }
}

fn check_line() {
    // SAFETY: in canonical mode FIONREAD counts committed bytes on this slave.
    let mut bytes: libc::c_int = -1;
    assert_eq!(unsafe { libc::ioctl(0, libc::FIONREAD, &mut bytes) }, 0);
    assert_eq!(bytes as usize, LINE.len());
}

fn wait_event(pid: i32) -> io::Result<i32> {
    let mut status = 0;
    loop {
        // SAFETY: only the controller waits on its own direct child. The
        // fixture alarm bounds the whole loop, including retries.
        if unsafe { libc::waitpid(pid, &mut status, libc::WUNTRACED) } == pid {
            return Ok(status);
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

fn resume(socket: &UnixDatagram, pid: i32) -> io::Result<i32> {
    socket.send_to(&pid.to_ne_bytes(), DRIVER)?;
    expect(socket, b"resume")?;
    // SAFETY: waitpid confirmed this unreaped child is stopped.
    if unsafe { libc::kill(pid, libc::SIGCONT) } != 0 {
        return Err(io::Error::last_os_error());
    }
    wait_event(pid)
}

pub fn controller(name: &str, case: Case) -> ! {
    let leader = process::id() as i32;
    // SAFETY: query this process and its controlling terminal.
    unsafe {
        assert_eq!(libc::getsid(0), leader);
        assert_eq!(libc::getpgrp(), leader);
        assert_eq!(libc::tcgetpgrp(0), leader);
    }
    let socket = control(CONTROLLER);
    configure(case);
    marker(READY);

    // Keep the libtest banner and panic diagnostics off the slave. With
    // TOSTOP even a banner could stop the child before its test body runs.
    let child = Command::new(env::current_exe().unwrap())
        .args(args(name))
        .env_clear()
        .env("HOME", env::current_dir().unwrap())
        .env(ROLE, JOB)
        .process_group(0)
        .stdout(Stdio::null())
        .stderr(
            File::options()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(JOB_STDERR)
                .unwrap(),
        )
        .spawn()
        .unwrap();
    let pid = child.id() as i32;
    expect(&socket, &child.id().to_ne_bytes()).unwrap();
    socket.send_to(&child.id().to_ne_bytes(), DRIVER).unwrap();
    expect(&socket, b"go").unwrap();
    if case.reads() {
        // Master write completion can precede line discipline processing.
        let mut tty = libc::pollfd {
            fd: 0,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one initialized pollfd for the live slave.
        assert_eq!(unsafe { libc::poll(&mut tty, 1, 5000) }, 1);
        assert_eq!(tty.revents, libc::POLLIN);
        check_line();
    }
    socket.send_to(b"go", JOB).unwrap();
    let mut status = wait_event(pid).unwrap();
    if let Some(signal) = case.stop_signal() {
        assert!(libc::WIFSTOPPED(status), "job status {status:#x}");
        let actual = libc::WSTOPSIG(status);
        assert_eq!(actual, signal);
        assert_eq!(unsafe { libc::tcgetpgrp(0) }, leader);
        if case.reads() {
            check_line();
        }
        marker(STOPPED);
        socket.send_to(&actual.to_ne_bytes(), DRIVER).unwrap();
        expect(&socket, b"handoff").unwrap();
        foreground(pid);
        // Defer errors until we own the terminal again. A diagnostic written
        // while backgrounded under TOSTOP could itself trigger job control.
        let result = resume(&socket, pid);
        foreground(leader);
        check_job_signals();
        if case == Case::LostDriver {
            assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::ENOENT));
            marker(DONE);
            process::exit(HANDOFF_FAILED);
        }
        status = result.unwrap();
    }
    assert!(libc::WIFEXITED(status), "job status {status:#x}");
    assert_eq!(libc::WEXITSTATUS(status), 0);
    assert_eq!(unsafe { libc::tcgetpgrp(0) }, leader);
    marker(DONE);
    process::exit(0);
}

pub fn job(case: Case) -> ! {
    let pid = process::id() as i32;
    // SAFETY: a living parent in the same session but outside this group
    // proves the group is not orphaned. The parent waits for this exact PID.
    let parent = unsafe { libc::getppid() };
    unsafe {
        assert_eq!(libc::getsid(0), parent);
        assert_eq!(libc::getpgid(parent), parent);
        assert_eq!(libc::getpgrp(), pid);
        assert_ne!(pid, parent);
        assert_eq!(libc::tcgetpgrp(0), parent);
    }
    check_job_signals();
    let socket = control(JOB);
    socket.connect(CONTROLLER).unwrap();
    socket.send(&pid.to_ne_bytes()).unwrap();
    expect(&socket, b"go").unwrap();

    // fd 0 inherits the same O_RDWR slave as the controller. These are the
    // job's only PTY data operations. A read reports what it actually got.
    let mut tty = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
    if case.reads() {
        let mut buf = [0; 64];
        let count = tty.read(&mut buf).unwrap();
        assert_eq!(&buf[..count], LINE);
        tty.write_all(&buf[..count]).unwrap();
    } else {
        assert_eq!(tty.write(OUTPUT).unwrap(), OUTPUT.len());
    }
    let expected = if case == Case::Write { parent } else { pid };
    assert_eq!(unsafe { libc::tcgetpgrp(0) }, expected);
    process::exit(0);
}
