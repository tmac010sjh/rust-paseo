use std::{
    fs::File,
    os::fd::{AsRawFd, FromRawFd},
};

pub fn open() -> (File, File) {
    let mut master = -1;
    let mut slave = -1;
    // SAFETY: openpty initializes both outputs on success. Move each new fd
    // into exactly one owner and do not let exec inherit the originals.
    unsafe {
        assert_eq!(
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null()
            ),
            0
        );
        for fd in [master, slave] {
            assert_eq!(libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC), 0);
        }
        (File::from_raw_fd(master), File::from_raw_fd(slave))
    }
}

pub fn mode(slave: &File) -> libc::termios {
    let mut mode = std::mem::MaybeUninit::<libc::termios>::uninit();
    // SAFETY: slave stays open, and tcgetattr initialized mode on success.
    unsafe {
        assert_eq!(libc::tcgetattr(slave.as_raw_fd(), mode.as_mut_ptr()), 0);
        mode.assume_init()
    }
}
