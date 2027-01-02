//! Only the filtered child touches the slave. All synchronization is off-PTY.
use std::{
    fs::File,
    io::{self, Read, Write},
    os::{
        fd::AsFd,
        unix::{fs::FileTypeExt, net::UnixDatagram},
    },
};

pub const DRIVER: &str = "driver";
pub const SLAVE: &str = "slave";
pub const WERASE: u8 = 0x17;

fn attributes() -> libc::termios {
    // SAFETY: termios is integer storage and fd 0 is the child's PTY slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs
}

fn configure(extended: bool) {
    let mut attrs = attributes();
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = libc::ICANON | libc::ECHO | libc::ECHOE | libc::ECHOCTL;
    if extended {
        attrs.c_lflag |= libc::IEXTEN;
    }
    attrs.c_cc[libc::VWERASE] = WERASE;
    // SAFETY: attrs came from this same live slave. TCSANOW preserves input.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let actual = attributes();
    assert_eq!(actual.c_iflag, attrs.c_iflag);
    assert_eq!(actual.c_oflag, attrs.c_oflag);
    assert_eq!(actual.c_lflag, attrs.c_lflag);
    assert_eq!(actual.c_cc[libc::VWERASE], WERASE);
}

pub fn slave() -> ! {
    // SAFETY: these calls only query our session and controlling terminal.
    unsafe {
        let pid = libc::getpid();
        assert_eq!(libc::getsid(0), pid);
        assert_eq!(libc::tcgetpgrp(0), pid);
    }
    assert!(
        std::fs::symlink_metadata(DRIVER)
            .unwrap()
            .file_type()
            .is_socket()
    );
    let control = UnixDatagram::bind(SLAVE).unwrap();
    control.connect(DRIVER).unwrap();
    let mut input = File::from(io::stdin().as_fd().try_clone_to_owned().unwrap());
    for extended in [true, false] {
        configure(extended);
        control.send(&[u8::from(extended)]).unwrap();

        // One oversized, unbuffered canonical read. Keep its payload separate
        // from the kernel echo even when both would fit in one master read.
        let mut line = [0; 64];
        let n = input.read(&mut line).unwrap();
        assert_ne!(n, 0);
        control.send(&[b'R', n as u8]).unwrap();
        let mut ack = [0; 16];
        let len = control.recv(&mut ack).unwrap();
        assert_eq!(&ack[..len], b"echoed");
        let mut output = io::stdout().lock();
        output.write_all(&line[..n]).unwrap();
        output.flush().unwrap();
    }
    std::process::exit(0); // No libtest footer in the PTY transcript.
}
