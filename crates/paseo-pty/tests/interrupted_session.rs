//! Interrupt actual nonblocking PTY syscalls in an isolated test process.
//! A seccomp notification provides a rendezvous, never an emulated result.
#![cfg(target_os = "linux")]

#[path = "support/descriptors.rs"]
mod inventory;

use inventory::descriptors;
use paseo_pty::{Session, SessionOptions};
use std::{
    fs, io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::broadcast::error::RecvError;

static SIGNALS: AtomicUsize = AtomicUsize::new(0);

extern "C" fn interrupted(_: i32) {
    SIGNALS.fetch_add(1, Ordering::Relaxed);
}

fn listen(master: i32, supervisor: i32) -> OwnedFd {
    use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};
    let load = |offset| libc::sock_filter {
        code: (BPF_LD | BPF_W | BPF_ABS) as _,
        jt: 0,
        jf: 0,
        k: offset,
    };
    let equal = |value, jt, jf| libc::sock_filter {
        code: (BPF_JMP | BPF_JEQ | BPF_K) as _,
        jt,
        jf,
        k: value,
    };
    let verdict = |k| libc::sock_filter {
        code: (BPF_RET | BPF_K) as _,
        jt: 0,
        jf: 0,
        k,
    };
    // Linux seccomp_data.nr and the low word of args[0] on little-endian Linux.
    let mut instructions = [
        load(0),
        equal(libc::SYS_read as _, 1, 0),
        equal(libc::SYS_write as _, 0, 2),
        load(16),
        equal(master as _, 3, 4),
        equal(libc::SYS_wait4 as _, 0, 3),
        load(16),
        equal(supervisor as _, 0, 1),
        verdict(libc::SECCOMP_RET_USER_NOTIF),
        verdict(libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: instructions.len() as _,
        filter: instructions.as_mut_ptr(),
    };
    // SAFETY: the kernel copies the live filter. Only this test thread opts
    // in, after the shell, supervisor and listener thread have been started.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = interrupted as *const () as libc::sighandler_t;
        libc::sigemptyset(&mut action.sa_mask);
        assert_eq!(
            libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()),
            0
        );
        assert_eq!(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
        let fd = libc::syscall(
            libc::SYS_seccomp,
            libc::SECCOMP_SET_MODE_FILTER,
            libc::SECCOMP_FILTER_FLAG_NEW_LISTENER,
            &program,
        ) as i32;
        assert!(fd >= 0, "seccomp listener: {}", io::Error::last_os_error());
        OwnedFd::from_raw_fd(fd)
    }
}

fn observe(listener: OwnedFd, tid: i32, done: mpsc::Receiver<()>) {
    let fd = listener.as_raw_fd();
    let mut ready = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut attempts = [0; 3];
    let calls = [libc::SYS_write, libc::SYS_read, libc::SYS_wait4];
    let deadline = Instant::now() + Duration::from_secs(12);
    while matches!(done.try_recv(), Err(mpsc::TryRecvError::Empty)) {
        assert!(Instant::now() < deadline, "stalled session: {attempts:?}");
        // SAFETY: there is one reader, and both ioctl buffers use the Linux ABI.
        let mut event: libc::seccomp_notif = unsafe { std::mem::zeroed() };
        let result = unsafe { libc::poll(&mut ready, 1, 20) };
        if result == 0 {
            continue;
        }
        assert_eq!(result, 1);
        assert_eq!(
            unsafe { libc::ioctl(fd, libc::SECCOMP_IOCTL_NOTIF_RECV, &mut event) },
            0
        );
        assert_eq!(event.pid, tid as u32);
        let index = calls
            .iter()
            .position(|&nr| nr == event.data.nr as _)
            .unwrap();
        if calls[index] == libc::SYS_wait4 {
            assert_eq!(event.data.args[2], libc::WNOHANG as u64);
        }
        attempts[index] += 1;
        if attempts[index] == 1 {
            // No SA_RESTART. Delivery cancels this notification in the kernel.
            // The caller must handle EINTR and issue a new syscall.
            assert_eq!(
                unsafe { libc::syscall(libc::SYS_tgkill, libc::getpid(), tid, libc::SIGUSR1) },
                0
            );
            continue;
        }
        // CONTINUE asks Linux to perform the original syscall, including
        // any real short I/O or EAGAIN. Neither val nor error is supplied.
        let response = libc::seccomp_notif_resp {
            id: event.id,
            val: 0,
            error: 0,
            flags: libc::SECCOMP_USER_NOTIF_FLAG_CONTINUE as _,
        };
        assert_eq!(
            unsafe { libc::ioctl(fd, libc::SECCOMP_IOCTL_NOTIF_SEND, &response) },
            0
        );
    }
    assert!(
        attempts.iter().all(|&n| n >= 2),
        "missing retry: {attempts:?}"
    );
    assert_eq!(SIGNALS.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn interrupted_master_io_and_supervisor_wait_retry_without_losing_bytes() {
    let home = tempfile::tempdir().unwrap();
    let mut options = SessionOptions::new(home.path());
    options.inherit_env = false;
    options.env.insert("HOME".into(), home.path().into());
    options.env.insert("PATH".into(), "/usr/bin:/bin".into());
    options.args = vec![
        "-ec".into(),
        r#"
        stty -echo -opost icanon
        printf 'ready\n'
        IFS= read -r first
        IFS= read -r second
        printf '<%s>|<%s>\n' "$first" "$second"
        exit 29
    "#
        .into(),
    ];
    let before = descriptors();
    tokio::time::timeout(Duration::from_secs(15), async {
        let session = Session::spawn(options).await.unwrap();
        let mut sub = session.attach();
        let mut output = sub.replay.data.clone();
        while output.len() < b"ready\n".len() {
            output.extend_from_slice(&sub.recv().await.unwrap().data);
        }
        assert_eq!(output, b"ready\n");
        let status = fs::read_to_string(format!("/proc/{}/status", session.pid())).unwrap();
        let supervisor: i32 = status
            .lines()
            .find_map(|s| s.strip_prefix("PPid:"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(supervisor > 1);
        let masters: Vec<_> = descriptors()
            .into_iter()
            .filter(|(fd, path)| !before.contains_key(fd) && path.ends_with("ptmx"))
            .map(|(fd, _)| fd)
            .collect();
        let [master] = masters[..] else {
            panic!("expected one PTY master")
        };
        let flags = unsafe { libc::fcntl(master, libc::F_GETFL) };
        assert!(flags >= 0 && flags & libc::O_NONBLOCK != 0);

        let tid = unsafe { libc::gettid() };
        let (tx, rx) = mpsc::channel();
        let (stop, done) = mpsc::channel();
        let observer = thread::spawn(move || observe(rx.recv().unwrap(), tid, done));
        tx.send(listen(master, supervisor)).unwrap();
        session.write(b"one\n").await.unwrap();
        session.write(b"two\n").await.unwrap();
        let exit = session.wait().await;
        stop.send(()).unwrap();
        observer.join().unwrap();
        assert_eq!((exit.code, exit.signal, exit.error), (Some(29), None, None));
        loop {
            match sub.recv().await {
                Ok(chunk) => {
                    assert_eq!(chunk.offset, output.len() as u64);
                    output.extend_from_slice(&chunk.data);
                }
                Err(RecvError::Closed) => break,
                Err(e) => panic!("lost PTY output: {e}"),
            }
        }
        assert_eq!(output, b"ready\n<one>|<two>\n");
        assert_eq!(session.replay().data, output);
        for pid in [session.pid(), supervisor as u32] {
            assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
        }
    })
    .await
    .expect("PTY exchange or reaping stalled");
    assert_eq!(descriptors(), before);
}
