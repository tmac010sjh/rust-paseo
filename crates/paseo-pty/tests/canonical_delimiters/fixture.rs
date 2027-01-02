//! An isolated controller and two independent ways to drive the same reader.
mod slave;

use std::{
    fs::{File, OpenOptions, Permissions},
    io::{self, Write},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        unix::{
            fs::{OpenOptionsExt, PermissionsExt},
            process::CommandExt,
        },
    },
    path::Path,
    process::{Child, Command},
    sync::Arc,
    time::Duration,
};

use paseo_pty::{Session, SessionOptions};
use tempfile::TempDir;
use tokio::{
    io::{Interest, unix::AsyncFd},
    net::UnixDatagram,
    task::JoinSet,
    time::timeout,
};

use super::Mode;
pub use slave::run_child_if_requested;

const CHILD: &str = "PASEO_CANONICAL_DELIMITERS_CHILD";
const DRIVER: &str = "driver";
const READER: &str = "reader";
const LIMIT: Duration = Duration::from_secs(15);

fn args(name: &str) -> [&str; 5] {
    [
        "--exact",
        name,
        "--quiet",
        "--nocapture",
        "--test-threads=1",
    ]
}

#[derive(Debug, Clone, Copy)]
pub enum Backend {
    Native,
    Session,
}

enum Pty {
    Native { master: File, child: Child },
    Session(Session),
}

fn native(name: &str, home: &Path) -> io::Result<Pty> {
    let master = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOCTTY | libc::O_NONBLOCK)
        .open("/dev/ptmx")?;
    let fd = master.as_raw_fd();
    // SAFETY: the master remains open. TIOCGPTPEER returns a new descriptor
    // with atomic CLOEXEC so parallel fixtures cannot inherit this slave.
    let slave = unsafe {
        if libc::grantpt(fd) < 0 || libc::unlockpt(fd) < 0 {
            return Err(io::Error::last_os_error());
        }
        let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
        let peer = libc::ioctl(fd, libc::TIOCGPTPEER, flags);
        if peer < 0 {
            return Err(io::Error::last_os_error());
        }
        File::from_raw_fd(peer)
    };
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(args(name))
        .current_dir(home)
        .env_clear()
        .env("HOME", home)
        .env(CHILD, name)
        .stdout(slave.try_clone()?)
        .stderr(slave.try_clone()?)
        .stdin(slave);
    // SAFETY: only raw session/terminal setup runs between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(Pty::Native {
        master,
        child: command.spawn()?,
    })
}

impl Pty {
    // Return whether the caller still needs to wait for this reader.
    fn request_close(&mut self) -> bool {
        match self {
            // A cancelled driver may still hold its Session clone until Tokio
            // polls the abort. Initiate shutdown when the owner goes away.
            Self::Session(session) => {
                session.request_close();
                true
            }
            Self::Native { child, .. } => {
                // ECHILD can mean the PID is already available for reuse.
                if !matches!(child.try_wait(), Ok(None)) {
                    return false;
                }
                let _ = child.kill();
                true
            }
        }
    }

    async fn wait(&mut self) -> io::Result<()> {
        match self {
            Self::Native { child, .. } => {
                // SAFETY: this direct child is still owned and unreaped. The
                // new pidfd stays registered until readiness or cancellation.
                let pidfd = unsafe {
                    let fd = libc::syscall(libc::SYS_pidfd_open, child.id(), 0) as i32;
                    if fd < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    AsyncFd::register_with_interest(OwnedFd::from_raw_fd(fd), Interest::READABLE)?
                };
                let _ready = pidfd.readable().await?;
                let status = child.wait()?;
                if !status.success() {
                    return Err(io::Error::other(format!("native reader: {status}")));
                }
            }
            Self::Session(session) => {
                let exit = session.wait().await;
                if !exit.success() {
                    return Err(io::Error::other(format!("Session reader: {exit:?}")));
                }
            }
        }
        Ok(())
    }
}

impl Drop for Pty {
    fn drop(&mut self) {
        // Fallback when the outer future is cancelled before the async wait.
        if self.request_close()
            && let Self::Native { child, .. } = self
        {
            let _ = child.wait();
        }
    }
}

pub struct Fixture {
    pty: Pty,
    control: UnixDatagram,
    directory: File,
    home: TempDir,
}

impl Fixture {
    pub async fn spawn(name: &str, backend: Backend) -> io::Result<Self> {
        let home = tempfile::Builder::new()
            .permissions(Permissions::from_mode(0o700))
            .tempdir()?;
        // Short paths even when TMPDIR exceeds the Unix socket path limit.
        let directory = File::open(home.path())?;
        let control =
            UnixDatagram::bind(format!("/proc/self/fd/{}/{DRIVER}", directory.as_raw_fd()))?;
        let pty = match backend {
            Backend::Native => native(name, home.path())?,
            Backend::Session => {
                let mut options = SessionOptions::new(home.path());
                options.command = std::env::current_exe()?;
                options.args = args(name).map(Into::into).into();
                options.inherit_env = false;
                options.env.insert("HOME".into(), home.path().into());
                options.env.insert(CHILD.into(), name.into());
                Pty::Session(timeout(LIMIT, Session::spawn(options)).await??)
            }
        };
        Ok(Self {
            pty,
            control,
            directory,
            home,
        })
    }

    pub fn pid(&self) -> u32 {
        match &self.pty {
            Pty::Native { child, .. } => child.id(),
            Pty::Session(session) => session.pid(),
        }
    }

    pub fn home(&self) -> &Path {
        self.home.path()
    }

    pub fn session(&self) -> Option<Session> {
        match &self.pty {
            Pty::Native { .. } => None,
            Pty::Session(session) => Some(session.clone()),
        }
    }

    pub async fn run<T, F>(
        mut self,
        exercise: impl FnOnce(Probe) -> F + Send + 'static,
    ) -> io::Result<T>
    where
        F: Future<Output = io::Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        // Only pass a writer into the interaction task. Retain both the PTY
        // owner and the temporary directory here, even if the task panics.
        let input = match &self.pty {
            Pty::Native { master, .. } => Input::Native(master.try_clone()?),
            Pty::Session(session) => Input::Session(session.clone()),
        };
        let control = Arc::new(self.control);
        // Dropping a JoinHandle detaches the task. A JoinSet aborts it if
        // the caller cancels run() while the driver is waiting for a read.
        let mut drivers = JoinSet::new();
        drivers.spawn(timeout(LIMIT, async move {
            let hello = event(&control).await?;
            let [b'V', disabled] = hello[..] else {
                return Err(io::Error::other(format!("invalid greeting: {hello:?}")));
            };
            control.connect(format!(
                "/proc/self/fd/{}/{READER}",
                self.directory.as_raw_fd()
            ))?;
            let data = exercise(Probe {
                input,
                control: control.clone(),
                disabled,
            })
            .await?;
            control.send(b"X").await?;
            Ok(data)
        }));

        let result = match drivers.join_next().await.expect("one PTY driver") {
            Ok(Ok(Ok(data))) => timeout(LIMIT, self.pty.wait())
                .await
                .map_err(io::Error::from)
                .and_then(|exit| exit.map(|()| data)),
            Ok(Ok(Err(error))) => Err(error),
            Ok(Err(_)) => Err(io::Error::new(io::ErrorKind::TimedOut, "PTY interaction")),
            Err(error) => Err(io::Error::other(error)),
        };
        // Cleanup runs before the first error is propagated, including on
        // timeout waiting for natural exit. Never replace that error with a
        // secondary shutdown error.
        if result.is_err() && self.pty.request_close() {
            let _ = timeout(LIMIT, self.pty.wait()).await;
        }
        drop(self.pty);
        let removed = self.home.close();
        let data = result?;
        removed?;
        Ok(data)
    }
}

enum Input {
    Native(File),
    Session(Session),
}

pub struct Probe {
    input: Input,
    control: Arc<UnixDatagram>,
    pub disabled: u8,
}

async fn event(control: &UnixDatagram) -> io::Result<Vec<u8>> {
    let mut buf = [0; 512];
    let n = control.recv(&mut buf).await?;
    if let Some(error) = buf[..n].strip_prefix(b"!") {
        return Err(io::Error::other(
            String::from_utf8_lossy(error).into_owned(),
        ));
    }
    Ok(buf[..n].to_vec())
}

impl Probe {
    async fn confirm(&self, request: &[u8]) -> io::Result<()> {
        self.control.send(request).await?;
        let reply = event(&self.control).await?;
        if reply != request {
            return Err(io::Error::other(format!(
                "expected {request:?}, got {reply:?}"
            )));
        }
        Ok(())
    }

    pub async fn configure(&self, step: u8, mode: Mode) -> io::Result<()> {
        let disabled = self.disabled;
        if mode.veol == Some(disabled) || mode.veol2 == Some(disabled) {
            return Err(io::Error::other("active delimiter equals _PC_VDISABLE"));
        }
        self.confirm(&[
            b'C',
            step,
            u8::from(mode.iexten),
            mode.veol.unwrap_or(disabled),
            mode.veol2.unwrap_or(disabled),
        ])
        .await
    }

    pub async fn enter(&self, [step, index]: [u8; 2]) -> io::Result<()> {
        self.confirm(&[b'R', step, index]).await
    }

    pub async fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        match &mut self.input {
            Input::Native(master) => master.write_all(bytes),
            Input::Session(session) => session.write(bytes).await,
        }
    }

    pub async fn returned(&self, [step, index]: [u8; 2]) -> io::Result<Vec<u8>> {
        let reply = event(&self.control).await?;
        reply
            .strip_prefix(&[b'D', step, index])
            .map(<[u8]>::to_vec)
            .ok_or_else(|| io::Error::other(format!("unexpected read event {reply:?}")))
    }
}
