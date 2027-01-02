//! Only the re-executed test process touches the slave or installs a handler.
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::{AsFd, AsRawFd},
        unix::net::UnixDatagram,
    },
    sync::atomic::{AtomicI32, Ordering},
};

pub const DRIVER: &str = "driver";
pub const SLAVE: &str = "slave";
pub const READY: &[u8] = b"\0ready\n";
pub const INTR: u8 = 0x03;
pub const ERASE: u8 = 0x7f;

#[derive(Clone, Copy, PartialEq)]
pub enum Action {
    Flush,
    Interrupt,
    InterruptNoFlush,
}

fn configure(action: Action, echo: bool) {
    // SAFETY: termios is integer storage. The child owns the live slave on fd 0.
    let mut attrs: libc::termios = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = libc::ICANON | libc::ISIG;
    if echo {
        attrs.c_lflag |= libc::ECHO | libc::ECHOE;
    }
    if action == Action::InterruptNoFlush {
        attrs.c_lflag |= libc::NOFLSH;
    }
    attrs.c_cc[libc::VINTR] = INTR;
    attrs.c_cc[libc::VERASE] = ERASE;
    // Keep ICANON throughout. TCSANOW changes echo without flushing input.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let mut actual = attrs;
    assert_eq!(unsafe { libc::tcgetattr(0, &mut actual) }, 0);
    assert_eq!(actual.c_iflag, attrs.c_iflag);
    assert_eq!(actual.c_oflag, attrs.c_oflag);
    assert_eq!(actual.c_lflag, attrs.c_lflag);
    assert_eq!(actual.c_cc[libc::VINTR], INTR);
    assert_eq!(actual.c_cc[libc::VERASE], ERASE);
}

fn check_foreground() {
    // SAFETY: these only query the current process and its controlling terminal.
    unsafe {
        let pid = libc::getpid();
        assert_eq!(libc::getsid(0), pid);
        assert_eq!(libc::getpgrp(), pid);
        assert_eq!(libc::tcgetpgrp(0), pid);
    }
}

fn check_no_complete_line() {
    // In canonical mode FIONREAD counts only committed bytes. On Linux this
    // also takes the line discipline's termios lock during signal flushing.
    let mut readable: libc::c_int = -1;
    // SAFETY: FIONREAD fills one integer on the live slave.
    assert_eq!(unsafe { libc::ioctl(0, libc::FIONREAD, &mut readable) }, 0);
    assert_eq!(readable, 0);
}

static SIGNAL_PIPE: AtomicI32 = AtomicI32::new(-1);

extern "C" fn interrupted(signal: libc::c_int) {
    let byte = signal as u8;
    // SAFETY: async-signal-safe, one byte to the child's private, empty pipe.
    unsafe {
        let saved = *libc::__errno_location();
        libc::write(
            SIGNAL_PIPE.load(Ordering::Relaxed),
            (&raw const byte).cast(),
            1,
        );
        *libc::__errno_location() = saved;
    }
}

fn install_interrupt(writer: &io::PipeWriter) {
    SIGNAL_PIPE.store(writer.as_raw_fd(), Ordering::Relaxed);
    // SAFETY: the handler and pipe live until this isolated process exits.
    // A second interrupt would terminate it and fail the exit assertion.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = interrupted as *const () as libc::sighandler_t;
        action.sa_flags = libc::SA_RESTART | libc::SA_RESETHAND;
        libc::sigemptyset(&mut action.sa_mask);
        assert_eq!(
            libc::sigaction(libc::SIGINT, &action, std::ptr::null_mut()),
            0
        );
    }
}

pub fn slave(action: Action) -> ! {
    check_foreground();
    let control = UnixDatagram::bind(SLAVE).unwrap();
    control.connect(DRIVER).unwrap();
    let (mut signals, writer) = io::pipe().unwrap();
    if action != Action::Flush {
        install_interrupt(&writer);
    }
    configure(action, true);
    let mut output = io::stdout().lock();
    output.write_all(READY).unwrap();
    output.flush().unwrap();
    control.send(&std::process::id().to_ne_bytes()).unwrap();

    let mut command = [0; 16];
    let n = control.recv(&mut command).unwrap();
    assert_eq!(&command[..n], b"echoed");
    configure(action, false);
    check_foreground();
    // The driver already observed N_TTY echo and edit this pending line.
    check_no_complete_line();
    control.send(b"pending").unwrap();

    let mut signal = [0];
    let acknowledgement: &[u8] = if action == Action::Flush {
        let n = control.recv(&mut command).unwrap();
        assert_eq!(&command[..n], b"flush");
        // SAFETY: fd 0 is this fixture's foreground slave.
        assert_eq!(unsafe { libc::tcflush(0, libc::TCIFLUSH) }, 0);
        b"flushed"
    } else {
        signals.read_exact(&mut signal).unwrap();
        &signal
    };
    check_foreground();
    check_no_complete_line();
    control.send(acknowledgement).unwrap();

    // One oversized, unbuffered read. Return exactly what N_TTY delivered.
    let mut input = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
    let mut line = [0; 64];
    let n = input.read(&mut line).unwrap();
    assert_ne!(n, 0);
    control.send(&line[..n]).unwrap();
    output.write_all(&line[..n]).unwrap();
    output.flush().unwrap();
    std::process::exit(0); // No libtest footer on the PTY.
}
