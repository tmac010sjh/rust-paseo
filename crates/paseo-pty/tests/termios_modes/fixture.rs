//! Filtered child copy of the test binary. Only the slave changes its termios.
use std::io::{self, Read, Write};

fn attributes() -> libc::termios {
    // SAFETY: termios is plain integer storage; stdin is the child's PTY slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(
        unsafe { libc::tcgetattr(libc::STDIN_FILENO, &mut attrs) },
        0,
        "tcgetattr: {}",
        io::Error::last_os_error()
    );
    attrs
}

fn configure(erase: Option<u8>, echo: bool) {
    let mut attrs = attributes();
    // Set the full flag words, notably leaving ECHONL and ECHOCTL off.
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = if echo { libc::ECHO } else { 0 };
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    if let Some(erase) = erase {
        attrs.c_iflag = libc::ICRNL | libc::IUTF8;
        attrs.c_oflag = libc::OPOST | libc::ONLCR;
        attrs.c_lflag |= libc::ICANON | libc::ECHOE;
        attrs.c_cc[libc::VERASE] = erase;
    }
    // TCSANOW never discards unread input. tcsetattr can report partial success,
    // so don't publish readiness until the kernel confirms the settings.
    assert_eq!(
        unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSANOW, &attrs) },
        0,
        "tcsetattr: {}",
        io::Error::last_os_error()
    );
    let actual = attributes();
    assert_eq!(actual.c_iflag, attrs.c_iflag);
    assert_eq!(actual.c_oflag, attrs.c_oflag);
    assert_eq!(actual.c_lflag, attrs.c_lflag);
    assert_eq!(actual.c_cflag & (libc::CSIZE | libc::PARENB), libc::CS8);
    for index in [libc::VERASE, libc::VMIN, libc::VTIME] {
        assert_eq!(actual.c_cc[index], attrs.c_cc[index]);
    }
}

#[test]
fn child() {
    if std::env::var_os("PASEO_TERMIOS_CHILD").is_none() {
        return;
    }
    let mut stdin = io::stdin().lock();
    for (name, erase, echo) in [
        ("canonical", Some(0x7f), true),
        ("quiet", Some(0x7f), false),
        ("raw", None, false),
        ("literal", None, true),
        ("restored", Some(0x08), true),
    ] {
        configure(erase, echo);
        println!("@ready:{name}");
        // One oversized read per canonical line (not read_line, which could
        // mask early delivery); one acknowledgement per byte in raw mode.
        let mut buf = [0; 64];
        let size = if erase.is_some() { buf.len() } else { 1 };
        loop {
            let n = stdin.read(&mut buf[..size]).unwrap();
            assert_ne!(n, 0);
            println!("@read:{:02x?}", &buf[..n]);
            if erase.is_some() || buf[0] == b'\n' {
                break;
            }
        }
    }
    // Suppress the test harness footer so every remaining byte is accountable.
    io::stdout().flush().unwrap();
    std::process::exit(0);
}
