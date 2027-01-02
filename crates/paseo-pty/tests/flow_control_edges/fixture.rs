//! Only the filtered child touches termios. Its FIFO remains writable while
//! N_TTY has stopped all writes to the slave, including stdout and stderr.
use std::{
    ffi::CString,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, Read, Write},
    os::{
        fd::AsRawFd,
        unix::{
            ffi::OsStrExt,
            fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
        },
    },
    time::{Duration, Instant},
};

use paseo_pty::SessionOptions;
use tempfile::TempDir;
use tokio::net::unix::pipe;

pub const LIMIT: Duration = Duration::from_secs(15);
pub const READY: &[u8] = b"\0flow-edges-ready\n";
pub const STOP: u8 = 0x13;
pub const START: u8 = 0x11;
pub const CUSTOM_STOP: u8 = b']';
pub const CUSTOM_START: u8 = b'[';
const FIFO: &str = "events";
const CHILD: &str = "PASEO_FLOW_EDGES_CHILD";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Standard,
    Any,
    Custom,
    Disabled,
    StopDisabled,
    StartDisabled,
}

fn attributes() -> libc::termios {
    // SAFETY: termios contains integer storage and stdin is the live slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs
}

fn configure(ixany: bool, stop: u8, start: u8) {
    let mut attrs = attributes();
    attrs.c_iflag = libc::IXON;
    if ixany {
        attrs.c_iflag |= libc::IXANY;
    }
    attrs.c_lflag = 0; // No canonical editing, echo or signals.
    attrs.c_oflag = 0;
    attrs.c_cc[libc::VSTOP] = stop;
    attrs.c_cc[libc::VSTART] = start;
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    // SAFETY: attrs came from this descriptor. Do not flush any leaked input.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let actual = attributes();
    assert_eq!(actual.c_iflag, attrs.c_iflag);
    assert_eq!(actual.c_lflag, 0);
    assert_eq!(actual.c_oflag, 0);
    for index in [libc::VSTOP, libc::VSTART, libc::VMIN, libc::VTIME] {
        assert_eq!(actual.c_cc[index], attrs.c_cc[index]);
    }
}

fn wait_for_stop(probe: &File) {
    // The master write can finish before N_TTY processes VSTOP. Do not send
    // a trailing input fence (IXANY) or fill the output queue with retries.
    let deadline = Instant::now() + LIMIT;
    let mut fd = libc::pollfd {
        fd: probe.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    loop {
        // SAFETY: fd describes one live descriptor for the entire poll.
        match unsafe { libc::poll(&mut fd, 1, 0) } {
            0 => return, // Only a cue to try the real nonblocking write.
            1 => assert_eq!(fd.revents, libc::POLLOUT),
            _ => panic!("poll failed: {}", io::Error::last_os_error()),
        }
        assert!(Instant::now() < deadline, "VSTOP never took effect");
        std::thread::yield_now();
    }
}

fn report(probe: &mut File, events: &mut File, bytes: &[u8]) {
    let outcome = match probe.write(bytes) {
        Ok(n) if n == bytes.len() => b'+',
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => b'-',
        other => panic!("unexpected slave write: {other:?}"),
    };
    events.write_all(&[outcome, bytes.len() as u8]).unwrap();
    events.write_all(bytes).unwrap();
}

fn slave(modes: &[Mode]) -> ! {
    // SAFETY: these queries only inspect the child's session and slave fd.
    let disabled = unsafe {
        assert_eq!(libc::getsid(0), libc::getpid());
        assert_eq!(libc::tcgetpgrp(0), libc::getpid());
        u8::try_from(libc::fpathconf(0, libc::_PC_VDISABLE)).expect("slave _PC_VDISABLE")
    };
    let mut events = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(FIFO)
        .unwrap();
    assert!(events.metadata().unwrap().file_type().is_fifo());
    // Independent file description, so stdin remains blocking.
    let mut probe = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/tty")
        .unwrap();
    let mut input = io::stdin().lock();
    for (index, &mode) in modes.iter().enumerate() {
        let (stop, start) = match mode {
            Mode::Standard | Mode::Any => (STOP, START),
            Mode::Custom => (CUSTOM_STOP, CUSTOM_START),
            Mode::Disabled => (disabled, disabled),
            Mode::StopDisabled => (disabled, START),
            Mode::StartDisabled => (STOP, disabled),
        };
        configure(mode == Mode::Any, stop, start);
        if index == 0 {
            probe.write_all(READY).unwrap();
        }
        events.write_all(&[b'R', disabled]).unwrap();
        if stop != disabled {
            // The dot precedes both VSTOPs. Only the parent can supply the
            // first ordinary byte *after* the WouldBlock report.
            let mut prefix = [0];
            input.read_exact(&mut prefix).unwrap();
            wait_for_stop(&probe);
            report(&mut probe, &mut events, &prefix);
        }
        for end in [b'x', b'y'] {
            let mut bytes = Vec::new();
            input.by_ref().take(32).read_until(end, &mut bytes).unwrap();
            assert_eq!(bytes.last(), Some(&end));
            report(&mut probe, &mut events, &bytes);
            if mode == Mode::StartDisabled && end == b'x' {
                // Retry exactly the same bytes after readback, before any
                // master input. This second report acknowledges the switch.
                configure(false, STOP, CUSTOM_START);
                report(&mut probe, &mut events, &bytes);
            }
        }
    }
    std::process::exit(0); // Keep libtest's footer out of the PTY transcript.
}

pub struct Events(pipe::Receiver);

impl Events {
    pub async fn read<const N: usize>(&self) -> [u8; N] {
        let mut buf = [0; N];
        let mut filled = 0;
        while filled < N {
            self.0.readable().await.unwrap();
            match self.0.try_read(&mut buf[filled..]) {
                Ok(0) => panic!("event FIFO closed after {filled} of {N} bytes"),
                Ok(n) => filled += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("event FIFO: {e}"),
            }
        }
        buf
    }
}

pub fn prepare(name: &str, modes: &[Mode]) -> (TempDir, SessionOptions, Events) {
    let args = ["--exact", name, "--nocapture", "--test-threads=1"];
    if std::env::var(CHILD).as_deref() == Ok(name)
        && std::env::args_os().skip(1).eq(args)
        && fs::symlink_metadata(FIFO).is_ok_and(|m| m.file_type().is_fifo())
    {
        slave(modes);
    }

    let home = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = home.path().join(FIFO);
    let fifo = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: fifo is a NUL-terminated path in this test's private cwd.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let events = Events(pipe::OpenOptions::new().open_receiver(path).unwrap());
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = args.map(Into::into).into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), name.into());
    (home, options, events)
}
