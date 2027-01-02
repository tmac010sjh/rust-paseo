//! Linux line discipline setup and a standalone slave-to-master reference.
use std::{
    fs::File,
    io::{self, Read, Write},
    os::fd::{AsRawFd, FromRawFd},
    ptr,
};

use tokio::io::{Interest, unix::AsyncFd};

use super::Stage;

fn attributes(slave: &File) -> libc::termios {
    // SAFETY: termios is integer storage, filled from the borrowed slave fd.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(slave.as_raw_fd(), &mut attrs) }, 0);
    attrs
}

pub fn configure(slave: &File, stage: &Stage) {
    let mut attrs = attributes(slave);
    attrs.c_iflag = 0;
    attrs.c_lflag = 0;
    attrs.c_oflag = stage.flags;
    // SAFETY: attrs came from this descriptor. Preserve the previous column.
    let result = unsafe { libc::tcsetattr(slave.as_raw_fd(), libc::TCSANOW, &attrs) };
    assert_eq!(result, 0, "tcsetattr {}", stage.label);
    let actual = attributes(slave);
    assert_eq!(actual.c_iflag, 0, "{}", stage.label);
    assert_eq!(actual.c_lflag, 0, "{}", stage.label);
    assert_eq!(actual.c_oflag, stage.flags, "{}", stage.label);
}

fn open_pair() -> (File, File) {
    let (mut master, mut slave) = (-1, -1);
    // SAFETY: both fd slots are writable. No name, termios or size is requested.
    let result = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            ptr::null_mut(),
            ptr::null(),
            ptr::null(),
        )
    };
    assert_eq!(result, 0, "openpty: {}", io::Error::last_os_error());
    // SAFETY: each newly allocated descriptor gets exactly one owner.
    let pair = unsafe { (File::from_raw_fd(master), File::from_raw_fd(slave)) };
    for fd in [master, slave] {
        // SAFETY: both descriptors are fresh and still owned by pair.
        assert_eq!(
            unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) },
            0
        );
    }
    pair
}

pub async fn observe(stages: &[Stage]) -> Vec<u8> {
    let (master, mut slave) = open_pair();
    // SAFETY: AsyncFd owns this nonblocking master until deregistration.
    let master = unsafe { AsyncFd::register(master) }.unwrap();
    for stage in stages {
        configure(&slave, stage);
        // All samples together fit in a single PTY buffer.
        slave.write_all(stage.input).unwrap();
    }
    drop(slave);

    // Drain to hangup, without using predicted lengths to choose what to read.
    let mut bytes = Vec::new();
    let mut buf = [0; 128];
    loop {
        match master
            .async_io(Interest::READABLE, |mut fd| fd.read(&mut buf))
            .await
        {
            Ok(0) => break,
            Ok(n) => bytes.extend_from_slice(&buf[..n]),
            Err(e) if e.raw_os_error() == Some(libc::EIO) => break,
            Err(e) => panic!("native PTY read: {e}"),
        }
    }
    bytes
}
