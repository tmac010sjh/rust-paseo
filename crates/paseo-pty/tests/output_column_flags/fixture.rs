//! The PTY carries only sample bytes. Each FIFO event needs a matching reply.
use std::{
    env,
    ffi::CString,
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::{
        ffi::OsStrExt,
        fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
    },
    sync::Arc,
};

use paseo_pty::{Session, SessionExit, SessionOptions};
use tempfile::TempDir;
use tokio::{net::unix::pipe, task::JoinError, time::timeout};

use super::{LIMIT, Stage, termios};

const CHILD: &str = "PASEO_COLUMN_FLAGS_CHILD";
const EVENTS: &str = "events";
const REPLIES: &str = "replies";

fn args(name: &str) -> [&str; 4] {
    ["--exact", name, "--nocapture", "--test-threads=1"]
}

pub fn is_child(name: &str) -> bool {
    env::var(CHILD).as_deref() == Ok(name) && env::args_os().skip(1).eq(args(name))
}

pub fn slave(stages: &[Stage]) {
    // SAFETY: only the isolated session leader arms a deadline for blocking I/O.
    unsafe {
        assert_eq!(libc::getsid(0), libc::getpid());
        assert_eq!(libc::tcgetpgrp(0), libc::getpid());
        libc::alarm(LIMIT.as_secs() as u32);
    }
    let mut slave = OpenOptions::new().write(true).open("/dev/tty").unwrap();
    let mut events = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(EVENTS)
        .unwrap();
    let mut replies = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(REPLIES)
        .unwrap();
    for fifo in [&events, &replies] {
        let meta = fifo.metadata().unwrap();
        assert!(meta.file_type().is_fifo());
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    }
    let mut sync = |event: [u8; 2]| {
        events.write_all(&event).unwrap();
        let mut reply = [0; 2];
        replies.read_exact(&mut reply).unwrap();
        assert_eq!(reply, event);
    };
    for (i, stage) in stages.iter().enumerate() {
        let tag = u8::try_from(i).unwrap();
        termios::configure(&slave, stage);
        sync([b'R', tag]);
        slave.write_all(stage.input).unwrap();
        sync([b'D', tag]);
    }
}

pub struct Control {
    events: pipe::Receiver,
    replies: File,
}

impl Control {
    pub async fn expect(&self, session: &Session, event: [u8; 2]) -> Result<(), SessionExit> {
        let mut msg = [0; 2];
        let mut offset = 0;
        while offset < msg.len() {
            // No EPOLLHUP if the child exits before ever opening the writer.
            // A normal child must still be waiting for this event's reply.
            tokio::select! {
                ready = self.events.readable() => ready.unwrap(),
                exit = session.wait() => return Err(exit),
            }
            match self.events.try_read(&mut msg[offset..]) {
                Ok(0) => return Err(session.wait().await),
                Ok(n) => offset += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("control FIFO read: {e}"),
            }
        }
        assert_eq!(msg, event);
        Ok(())
    }

    pub fn ack(&self, event: [u8; 2]) {
        (&self.replies).write_all(&event).unwrap();
    }
}

fn prepare(name: &str) -> (TempDir, SessionOptions, Control) {
    let home = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    assert_eq!(
        home.path().metadata().unwrap().permissions().mode() & 0o777,
        0o700
    );
    for file in [EVENTS, REPLIES] {
        let path = CString::new(home.path().join(file).as_os_str().as_bytes()).unwrap();
        // SAFETY: the NUL-terminated path is inside our private temporary cwd.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    }
    let control = Control {
        events: pipe::OpenOptions::new()
            .open_receiver(home.path().join(EVENTS))
            .unwrap(),
        // Linux O_RDWR allows opening the FIFO before the child reader exists.
        replies: OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(home.path().join(REPLIES))
            .unwrap(),
    };
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), name.into());
    // Redirect before libtest starts. Even its initial banner can change the
    // kernel's column counter before the first ONOCR probe.
    options.command = "/bin/sh".into();
    options.args = ["-c", r#"umask 077; exec "$@" >/dev/null 2>child.err"#, "sh"]
        .map(Into::into)
        .into();
    options.args.push(env::current_exe().unwrap().into());
    options
        .args
        .extend(args(name).map(std::ffi::OsString::from));
    (home, options, control)
}

pub async fn drive<F>(
    name: &str,
    interact: impl FnOnce(Session, Arc<Control>) -> F + Send + 'static,
) -> (SessionExit, Result<SessionExit, JoinError>)
where
    F: Future<Output = SessionExit> + Send,
{
    let (home, options, control) = prepare(name);
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timeout")
        .unwrap();

    // Retain both endpoints through close. Otherwise a failed task can make
    // the child panic on a broken pipe or EOF before the supervisor stops it.
    let control = Arc::new(control);
    let driver = control.clone();
    let handle = session.clone();
    let result = tokio::spawn(async move { timeout(LIMIT, interact(handle, driver)).await }).await;
    let exit = timeout(LIMIT, session.close())
        .await
        .expect("PTY cleanup timeout");
    drop(control);
    if !matches!(result, Ok(Ok(_))) {
        let error = fs::read_to_string(home.path().join("child.err")).unwrap_or_default();
        eprintln!("fixture {exit:?} {error}");
    }
    home.close().expect("remove control FIFOs");
    assert_eq!(session.exit_status().as_ref(), Some(&exit));
    (exit, result.map(|r| r.expect("PTY interaction timeout")))
}
