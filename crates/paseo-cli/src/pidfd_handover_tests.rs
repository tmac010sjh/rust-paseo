//! Stop must recheck the journal after pinning a PID. Pause only pidfd_open
//! on the stopping thread so a real replacement can publish in that window.
use super::*;
use std::{fs, os::fd::OwnedFd, sync::mpsc, thread};

fn listen_for_pin() -> OwnedFd {
    use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};
    let op = |code: u32, jf, k| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    };
    let mut filter = [
        op(BPF_LD | BPF_W | BPF_ABS, 0, 0),
        op(BPF_JMP | BPF_JEQ | BPF_K, 1, libc::SYS_pidfd_open as _),
        op(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_USER_NOTIF),
        op(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_ALLOW),
    ];
    let program = libc::sock_fprog {
        len: filter.len() as _,
        filter: filter.as_mut_ptr(),
    };
    // SAFETY: kernel copies the live instruction array on this disposable thread.
    unsafe {
        assert_eq!(libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), 0);
        let fd = libc::syscall(
            libc::SYS_seccomp,
            libc::SECCOMP_SET_MODE_FILTER,
            libc::SECCOMP_FILTER_FLAG_NEW_LISTENER,
            &program,
        ) as i32;
        assert!(fd >= 0, "pidfd listener: {}", io::Error::last_os_error());
        OwnedFd::from_raw_fd(fd)
    }
}

#[tokio::test]
async fn stop_refuses_a_journal_handover_during_pidfd_open() {
    let home = tempfile::tempdir().unwrap();
    let path = home.path().join("paseo.pid");
    let target = local_home(home.path());
    let mut first = sleeping_child(false);
    let mut second = sleeping_child(false);
    write_owned_child(home.path(), &second);
    let replacement = fs::read(&path).unwrap();
    let pending = home.path().join("pending");
    fs::rename(&path, &pending).unwrap();
    write_owned_child(home.path(), &first);

    let (tx, rx) = mpsc::channel();
    let result = thread::scope(|scope| {
        let target = &target;
        let stopping = scope.spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            tx.send(listen_for_pin()).unwrap();
            rt.block_on(stop(target, 1.0, true, false, 1.0))
        });
        let listener = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let fd = listener.as_raw_fd();
        let mut ready = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: poll and ioctl borrow live Linux ABI structures. CONTINUE
        // makes the kernel open the original pidfd without emulating a return.
        unsafe {
            assert_eq!(libc::poll(&mut ready, 1, 5000), 1);
            assert_ne!(ready.revents & libc::POLLIN, 0);
            let mut event: libc::seccomp_notif = std::mem::zeroed();
            assert_eq!(
                libc::ioctl(fd, libc::SECCOMP_IOCTL_NOTIF_RECV, &mut event),
                0
            );
            assert_eq!(event.data.args[0], first.id() as u64);
            fs::rename(&pending, &path).unwrap();
            let response = libc::seccomp_notif_resp {
                id: event.id,
                val: 0,
                error: 0,
                flags: libc::SECCOMP_USER_NOTIF_FLAG_CONTINUE as _,
            };
            assert_eq!(
                libc::ioctl(fd, libc::SECCOMP_IOCTL_NOTIF_SEND, &response),
                0
            );
        }
        drop(listener);
        stopping.join().unwrap()
    });
    assert_eq!(
        result.unwrap_err(),
        CliError::new(
            "DAEMON_REPLACED",
            "Daemon identity changed; refusing to signal it"
        )
    );
    assert_eq!(fs::read(&path).unwrap(), replacement);
    for child in [&mut first, &mut second] {
        assert!(child.0.as_mut().unwrap().try_wait().unwrap().is_none());
    }
    let stopped = stop(&target, 2.0, false, false, 1.0).await.unwrap();
    assert_eq!(
        stopped,
        json!({"action":"stopped","pid":second.id(),"forced":false,"usedLifecycleRpc":false})
    );
    use std::os::unix::process::ExitStatusExt;
    assert_eq!(
        second.0.as_mut().unwrap().wait().unwrap().signal(),
        Some(libc::SIGTERM)
    );
    assert!(first.0.as_mut().unwrap().try_wait().unwrap().is_none());
    assert_eq!(fs::read(&path).unwrap(), replacement);
}
