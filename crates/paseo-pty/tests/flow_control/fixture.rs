//! A filtered copy of this test binary runs on the slave. Its FIFO remains
//! writable even when the kernel has stopped every output fd on that terminal.
use std::{
    ffi::CString,
    fs::OpenOptions,
    io::{self, Read, Write},
    os::unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    path::Path,
};

use paseo_pty::SessionOptions;
use tokio::net::unix::pipe;

pub const STOP: u8 = 0x13;
pub const START: u8 = 0x11;
pub const READY: &[u8] = b"\0flow-ready\n";
const FIFO: &str = "events";
const MODE: &str = "PASEO_FLOW_IXON";

pub fn prepare(home: &Path, ixon: bool) -> (SessionOptions, pipe::Receiver) {
    let path = home.join(FIFO);
    let name = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: name is a live NUL-terminated path in the private temporary cwd.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let events = pipe::OpenOptions::new().open_receiver(path).unwrap();
    let mut opts = SessionOptions::new(home);
    opts.command = std::env::current_exe().unwrap();
    opts.args = [
        "--exact",
        "fixture::child",
        "--nocapture",
        "--test-threads=1",
    ]
    .map(Into::into)
    .into();
    opts.inherit_env = false;
    opts.env.insert("HOME".into(), home.into());
    opts.env.insert(MODE.into(), ixon.to_string().into());
    (opts, events)
}

fn attributes() -> libc::termios {
    // SAFETY: termios is integer storage and stdin is the live PTY slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs
}

fn configure(ixon: bool) {
    let mut attrs = attributes();
    attrs.c_iflag = if ixon { libc::IXON } else { 0 }; // In particular, no IXANY.
    attrs.c_lflag = 0; // Noncanonical, no echo or signals.
    attrs.c_oflag = 0; // No output translations, even for CR/LF.
    attrs.c_cc[libc::VSTOP] = STOP;
    attrs.c_cc[libc::VSTART] = START;
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    // SAFETY: stdin remains open and attrs came from tcgetattr on that fd.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let actual = attributes();
    assert_eq!(actual.c_iflag, attrs.c_iflag);
    assert_eq!(actual.c_lflag, 0);
    assert_eq!(actual.c_oflag, 0);
    for index in [libc::VSTOP, libc::VSTART, libc::VMIN, libc::VTIME] {
        assert_eq!(actual.c_cc[index], attrs.c_cc[index]);
    }
}

pub fn payload() -> Vec<u8> {
    // Distinguishable positions across multiple PTY reads, including all 256 bytes.
    (0..8192u32).flat_map(u32::to_le_bytes).collect()
}

#[test]
fn child() {
    let Ok(mode) = std::env::var(MODE) else {
        return;
    };
    let mut events = OpenOptions::new().write(true).open(FIFO).unwrap();
    configure(mode.parse().unwrap());
    // Separate open file description: O_NONBLOCK must not affect stdin/stdout.
    let mut probe = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NONBLOCK)
        .open("/dev/tty")
        .unwrap();
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    output.write_all(READY).unwrap();
    output.flush().unwrap();
    events.write_all(b"R").unwrap();

    let data = payload();
    let mut byte = [0];
    loop {
        input.read_exact(&mut byte).unwrap();
        match byte[0] {
            b'!' => std::process::exit(0), // No libtest footer on the PTY.
            b'?' | b'A' => {
                // '?' only samples writability; 'A' retries every unsent byte
                // immediately on blocking stdout, without a userspace resume gate.
                let bytes = if byte[0] == b'?' { &byte[..] } else { &data };
                let n = match probe.write(bytes) {
                    Ok(n) if n > 0 => n,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => 0,
                    result => panic!("unexpected slave write: {result:?}"),
                };
                events.write_all(if n == 0 { b"-" } else { b"+" }).unwrap();
                if byte[0] == b'A' {
                    output.write_all(&bytes[n..]).unwrap();
                }
            }
            _ => output.write_all(&byte).unwrap(),
        }
        output.flush().unwrap();
    }
}
