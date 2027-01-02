//! The child only receives configuration and read requests, never expected data.
use std::{
    fs::{self, File},
    io::{self, Read},
    os::{
        fd::AsFd,
        unix::{fs::FileTypeExt, net::UnixDatagram},
    },
};

use super::{CHILD, DRIVER, READER, args};

pub fn run_child_if_requested(name: &str) {
    if std::env::var(CHILD).as_deref() != Ok(name)
        || !std::env::args_os().skip(1).eq(args(name))
        || !fs::symlink_metadata(DRIVER).is_ok_and(|m| m.file_type().is_socket())
    {
        return;
    }
    let control = UnixDatagram::bind(READER).unwrap();
    control.connect(DRIVER).unwrap();
    if let Err(error) = serve(&control) {
        let _ = control.send(format!("!{error}").as_bytes());
        std::process::exit(1);
    }
    std::process::exit(0);
}

fn attributes() -> io::Result<libc::termios> {
    // SAFETY: termios is integer storage, initialized by tcgetattr on success.
    let mut attrs = unsafe { std::mem::zeroed() };
    if unsafe { libc::tcgetattr(0, &mut attrs) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(attrs)
}

fn configure(extended: u8, eol: u8, eol2: u8) -> io::Result<[u8; 3]> {
    let mut attrs = attributes()?;
    attrs.c_iflag = 0;
    attrs.c_oflag = 0;
    attrs.c_lflag = libc::ICANON;
    if extended != 0 {
        attrs.c_lflag |= libc::IEXTEN;
    }
    attrs.c_cc[libc::VEOL] = eol;
    attrs.c_cc[libc::VEOL2] = eol2;
    // SAFETY: attrs came from this slave. TCSANOW preserves pending input.
    if unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let actual = attributes()?;
    if actual.c_iflag != 0 || actual.c_oflag != 0 || actual.c_lflag != attrs.c_lflag {
        return Err(io::Error::other("termios flag readback mismatch"));
    }
    Ok([
        u8::from(actual.c_lflag & libc::IEXTEN != 0),
        actual.c_cc[libc::VEOL],
        actual.c_cc[libc::VEOL2],
    ])
}

fn serve(control: &UnixDatagram) -> io::Result<()> {
    // SAFETY: these calls query the child's own controlling PTY and session.
    unsafe {
        if libc::getsid(0) != libc::getpid() || libc::tcgetpgrp(0) != libc::getpid() {
            return Err(io::Error::other("expected foreground PTY session leader"));
        }
    }
    // SAFETY: fd 0 is this process's PTY slave. Reject -1 as well as overflow.
    let value = unsafe { libc::fpathconf(0, libc::_PC_VDISABLE) };
    let disabled = u8::try_from(value)
        .map_err(|_| io::Error::other(format!("invalid _PC_VDISABLE: {value}")))?;
    control.send(&[b'V', disabled])?;

    // A File bypasses stdin's buffering. Report exactly one oversized read per
    // request, including zero-length reads and non-UTF-8 data.
    let mut input = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let mut command = [0; 8];
    loop {
        let n = control.recv(&mut command)?;
        match command[..n] {
            [b'C', step, extended, eol, eol2] => {
                let [flag, first, second] = configure(extended, eol, eol2)?;
                control.send(&[b'C', step, flag, first, second])?;
            }
            [b'R', step, index] => {
                let mut report = [0; 3 + 256];
                report[..3].copy_from_slice(&[b'D', step, index]);
                control.send(&[b'R', step, index])?;
                let n = input.read(&mut report[3..])?;
                control.send(&report[..3 + n])?;
            }
            [b'X'] => return Ok(()),
            _ => return Err(io::Error::other("unknown control message")),
        }
    }
}
