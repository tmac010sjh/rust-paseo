//! A private FIFO carries all stage events independently of the PTY.
use std::{
    ffi::CString,
    fs::{self, OpenOptions},
    io::{self, BufRead, Write},
    os::unix::{
        ffi::OsStrExt,
        fs::{FileTypeExt, OpenOptionsExt, PermissionsExt},
    },
    path::Path,
    time::Duration,
};

use paseo_pty::{Session, SessionExit, SessionOptions};
use tokio::{net::unix::pipe, task::JoinError, time::timeout};

const CHILD: &str = "PASEO_INPUT_TRANSLATIONS_CHILD";
const FIFO: &str = "events";
const LIMIT: Duration = Duration::from_secs(15);
pub const TRAILER: u8 = b'~';

fn attributes() -> libc::termios {
    // SAFETY: termios is integer storage, and stdin is the live slave.
    let mut attrs = unsafe { std::mem::zeroed() };
    assert_eq!(unsafe { libc::tcgetattr(0, &mut attrs) }, 0);
    attrs
}

fn configure(flags: libc::tcflag_t) {
    let mut attrs = attributes();
    attrs.c_iflag = flags;
    attrs.c_lflag = 0; // Noncanonical, no echo, signals or extended editing.
    attrs.c_oflag = 0; // Forward the actual read without output processing.
    attrs.c_cc[libc::VMIN] = 1;
    attrs.c_cc[libc::VTIME] = 0;
    // SAFETY: attrs came from this descriptor. Keep any unread input intact.
    assert_eq!(unsafe { libc::tcsetattr(0, libc::TCSANOW, &attrs) }, 0);
    let actual = attributes();
    assert_eq!(actual.c_iflag, flags);
    assert_eq!(actual.c_lflag, 0);
    assert_eq!(actual.c_oflag, 0);
    assert_eq!(actual.c_cc[libc::VMIN], 1);
    assert_eq!(actual.c_cc[libc::VTIME], 0);
}

fn slave(modes: impl IntoIterator<Item = libc::tcflag_t>) -> ! {
    let mut events = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(FIFO)
        .unwrap();
    let metadata = events.metadata().unwrap();
    assert!(metadata.file_type().is_fifo());
    assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
    for (index, flags) in modes.into_iter().enumerate() {
        let stage = u8::try_from(index).unwrap();
        configure(flags);
        events.write_all(&[b'R', stage]).unwrap();

        // Even if IGNCR removes the entire sample, the trailing printable
        // byte survives. Its arrival orders all earlier bytes on this slave.
        let mut bytes = Vec::new();
        io::stdin().lock().read_until(TRAILER, &mut bytes).unwrap();
        assert_eq!(bytes.last(), Some(&TRAILER));
        {
            let mut output = io::stdout().lock();
            output.write_all(&bytes).unwrap();
            output.flush().unwrap();
        }
        let len = u8::try_from(bytes.len()).unwrap();
        events.write_all(&[b'D', stage, len]).unwrap();
        events.write_all(&bytes).unwrap();
    }
    std::process::exit(0); // Suppress the libtest footer.
}

pub struct Events(pipe::Receiver);

impl Events {
    async fn read(&self, len: usize) -> Vec<u8> {
        let mut bytes = vec![0; len];
        let mut offset = 0;
        while offset < bytes.len() {
            self.0.readable().await.unwrap();
            match self.0.try_read(&mut bytes[offset..]) {
                Ok(0) => panic!("FIFO closed after {offset} of {len} bytes"),
                Ok(n) => offset += n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("FIFO read failed: {e}"),
            }
        }
        bytes
    }

    pub async fn ready(&self, stage: u8) {
        assert_eq!(self.read(2).await, [b'R', stage]);
    }

    pub async fn done(&self, stage: u8, expected: &[u8]) {
        let header = self.read(3).await;
        assert_eq!(&header[..2], &[b'D', stage]);
        let actual = self.read(usize::from(header[2])).await;
        assert_eq!(actual, expected, "slave input at stage {stage}");
    }
}

pub async fn run<F>(
    name: &str,
    modes: impl IntoIterator<Item = libc::tcflag_t>,
    exercise: impl FnOnce(Session, Events) -> F + Send + 'static,
) -> Result<SessionExit, JoinError>
where
    F: Future<Output = ()> + Send + 'static,
{
    if std::env::var(CHILD).as_deref() == Ok(name) {
        slave(modes);
    }
    // Set the creation mode directly. Changing umask would affect parallel tests.
    let home = tempfile::Builder::new()
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let permissions = home.path().metadata().unwrap().permissions();
    assert_eq!(permissions.mode() & 0o777, 0o700);
    let path = home.path().join(FIFO);
    let fifo = CString::new(path.as_os_str().as_bytes()).unwrap();
    // SAFETY: fifo is a live NUL-terminated path in this test's private cwd.
    assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
    let events = Events(pipe::OpenOptions::new().open_receiver(path).unwrap());
    let mut options = SessionOptions::new(home.path());
    options.command = std::env::current_exe().unwrap();
    options.args = ["--exact", name, "--nocapture", "--test-threads=1"]
        .map(Into::into)
        .into();
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert(CHILD.into(), name.into());
    let session = timeout(LIMIT, Session::spawn(options))
        .await
        .expect("PTY startup timed out")
        .unwrap();

    // Record the parent while the child still needs input. Keep ownership
    // here so a panic or timeout in the interaction still goes through close.
    let child = session.pid();
    let status = fs::read_to_string(format!("/proc/{child}/status"));
    let handle = session.clone();
    let result = tokio::spawn(async move { timeout(LIMIT, exercise(handle, events)).await }).await;
    let exit = timeout(LIMIT, session.close()).await.expect("PTY cleanup");
    if !matches!(result, Ok(Ok(()))) {
        eprintln!(
            "fixture exit {exit:?}, PTY bytes {:?}",
            session.replay().data
        );
    }
    let supervisor: u32 = status
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("PPid:"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    for pid in [child, supervisor] {
        assert!(
            !Path::new(&format!("/proc/{pid}")).try_exists().unwrap(),
            "unreaped PID {pid}"
        );
    }
    assert_eq!(session.exit_status().as_ref(), Some(&exit));
    home.close().expect("remove fixture directory and FIFO");
    result?.expect("PTY interaction timed out");
    Ok(exit)
}
