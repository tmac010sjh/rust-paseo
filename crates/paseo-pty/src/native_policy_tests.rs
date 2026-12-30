//! Exercise startup under restrictive Linux service profiles. Filters are
//! installed only in a fresh test subprocess, never in the parent harness.
use super::*;

#[path = "resize_tests.rs"]
mod resize;

// Refuse a syscall or constrain it to a specific descriptor, request or wait mode.
pub(super) fn deny(call: libc::c_long, argument: Option<libc::c_ulong>) {
    assert!(install(&mut prepare(call, argument)));
}

pub(super) fn prepare(
    call: libc::c_long,
    argument: Option<libc::c_ulong>,
) -> Vec<libc::sock_filter> {
    use libc::{BPF_ABS, BPF_JEQ, BPF_JMP, BPF_K, BPF_LD, BPF_RET, BPF_W};
    let op = |code: u32, jf, k| libc::sock_filter {
        code: code as u16,
        jt: 0,
        jf,
        k,
    };
    let mut filter = vec![
        op(BPF_LD | BPF_W | BPF_ABS, 0, 0), // seccomp_data.nr
        op(
            BPF_JMP | BPF_JEQ | BPF_K,
            if argument.is_some() { 3 } else { 1 },
            call as u32,
        ),
    ];
    if let Some(request) = argument {
        // Low word of seccomp_data.args[0], [1] and [2] respectively.
        let offset = match call {
            libc::SYS_read => 16,
            libc::SYS_ioctl => 24,
            libc::SYS_wait4 => 32,
            _ => unreachable!(),
        };
        filter.push(op(BPF_LD | BPF_W | BPF_ABS, 0, offset));
        filter.push(op(BPF_JMP | BPF_JEQ | BPF_K, 1, request as u32));
    }
    filter.push(op(
        BPF_RET | BPF_K,
        0,
        libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
    ));
    filter.push(op(BPF_RET | BPF_K, 0, libc::SECCOMP_RET_ALLOW));
    filter
}

// The supervisor can install the preallocated program after fork, before
// launching the shell. Do not allocate or unwind on the post-fork path.
pub(super) fn install(filter: &mut [libc::sock_filter]) -> bool {
    let program = libc::sock_fprog {
        len: filter.len() as u16,
        filter: filter.as_mut_ptr(),
    };
    // SAFETY: the kernel copies the live instruction array during prctl. This
    // irreversible policy applies only to this thread and children it creates.
    unsafe {
        libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
            && libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) == 0
    }
}

#[test]
fn restricted_startup_reaps_and_releases_all_descriptors() {
    const CHILD: &str = "PTY_TEST_DENIED_OPERATION";
    let cases = [
        ("grant", libc::SYS_ioctl, Some(libc::TIOCGPTN)),
        ("unlock", libc::SYS_ioctl, Some(libc::TIOCSPTLCK)),
        ("slave", libc::SYS_ioctl, Some(libc::TIOCGPTPEER)),
        ("resize", libc::SYS_ioctl, Some(libc::TIOCSWINSZ)),
        ("live-resize", libc::SYS_ioctl, Some(libc::TIOCSWINSZ)),
        ("limit", libc::SYS_prlimit64, None),
        ("mask", libc::SYS_rt_sigprocmask, None),
        ("fork", libc::SYS_clone, None),
        ("shell-fork", libc::SYS_clone, None),
        ("subreaper", libc::SYS_prctl, None),
        ("signals", libc::SYS_signalfd4, None),
        ("session", libc::SYS_setsid, None),
        ("terminal", libc::SYS_ioctl, Some(libc::TIOCSCTTY)),
        #[cfg(target_arch = "x86_64")]
        ("stdio", libc::SYS_dup2, None),
        #[cfg(target_arch = "aarch64")]
        ("stdio", libc::SYS_dup3, None),
        ("pidfd", libc::SYS_pidfd_open, None),
        ("ack", libc::SYS_sendto, None),
        ("fallback", libc::SYS_close_range, None),
        ("wait", libc::SYS_wait4, None),
        ("async-wait", libc::SYS_wait4, Some(libc::WNOHANG as _)),
        ("exec-read", libc::SYS_read, None),
        ("enumeration-read", libc::SYS_read, None),
        ("master", libc::SYS_read, None),
        ("master-and-status", libc::SYS_read, None),
    ];
    let Ok(name) = std::env::var(CHILD) else {
        let home = tempfile::tempdir().unwrap();
        for (name, ..) in cases {
            let result = Command::new(std::env::current_exe().unwrap())
                .env_clear()
                .env("HOME", home.path())
                .env("PATH", "/usr/bin:/bin")
                .env(CHILD, name)
                .current_dir(home.path())
                .args([
                    "--exact",
                    "native::tests::policy::restricted_startup_reaps_and_releases_all_descriptors",
                    "--nocapture",
                ])
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{name}: {}",
                String::from_utf8_lossy(&result.stderr)
            );
            assert!(
                String::from_utf8(result.stdout)
                    .unwrap()
                    .contains("1 passed")
            );
        }
        return;
    };
    let (_, call, ioctl) = cases.into_iter().find(|c| c.0 == name).unwrap();
    let mut options = SessionOptions::new(std::env::current_dir().unwrap());
    options.command = "sh".into();
    options.args = vec!["-c".into(), "test -n \"$HOME\" && exit 31".into()];
    // This is the env_clear child. Its only inherited inputs are fixture values.
    if name == "live-resize" {
        resize::denied_resize_keeps_the_terminal_usable(options);
        return;
    }
    if name == "exec-read" {
        let before = descriptors();
        super::supervisor::denied_exec_status_read_reports_failure_and_reaps_without_an_ack();
        assert_eq!(descriptors(), before);
        return;
    }
    if name == "shell-fork" {
        let before = descriptors();
        super::supervisor::denied_shell_fork_reports_no_pid();
        assert_eq!(descriptors(), before);
        return;
    }
    if name == "enumeration-read" {
        let before = descriptors();
        // The new thread has no children. Opening procfs succeeds but the
        // subsequent read fails, which must not look like a complete scan.
        let result = std::thread::spawn(move || {
            assert!(
                fs::read_to_string("/proc/thread-self/children")
                    .unwrap()
                    .is_empty()
            );
            deny(call, None);
            signal_children(0)
        })
        .join()
        .unwrap();
        assert_eq!(descriptors(), before);
        assert_eq!(result, libc::EPERM, "failed enumeration was treated as EOF");
        return;
    }
    if call == libc::SYS_read || name == "async-wait" {
        denied_after_startup(options, name, call, ioctl);
        return;
    }
    let before = descriptors();
    if name == "ack" {
        // Separately check a successful send of the wrong byte, before
        // disabling sendto for the regular failed-send case below.
        super::supervisor::invalid_ack_reaps_even_with_control_still_open();
        assert_eq!(descriptors(), before);
    }
    if name == "wait" {
        let mut child = spawn(&options).unwrap();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    deny(call, ioctl);
                    assert_eq!(
                        child.supervisor.reap().unwrap_err().raw_os_error(),
                        Some(libc::EPERM)
                    );
                    assert!(!child.supervisor.completion.is_done());
                })
                .join()
                .unwrap();
        });
        let reaped = child.supervisor.completion.clone();
        drop(child);
        reaped.wait();
    } else {
        if name == "fallback" {
            // Bound the per-fd fallback on machines with a very high soft limit.
            let limit = libc::rlimit {
                rlim_cur: 256,
                rlim_max: 256,
            };
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) }, 0);
        }
        deny(call, ioctl);
        let result = spawn(&options);
        if name == "fallback" {
            let mut child = result.unwrap();
            let mut ready = libc::pollfd {
                fd: child.pidfd.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            assert_eq!(unsafe { libc::poll(&mut ready, 1, 5000) }, 1);
            child.supervisor.reap().unwrap();
            let mut status = [0, 0];
            read_packet(child.status.as_raw_fd(), &mut status).unwrap();
            assert_eq!(status, [31 << 8, 0]);
        } else {
            let error = result
                .err()
                .expect("denied operation unexpectedly succeeded");
            assert_eq!(error.raw_os_error(), Some(libc::EPERM), "{name}");
        }
    }
    assert_eq!(descriptors(), before);
    assert!(
        fs::read_to_string("/proc/thread-self/children")
            .unwrap()
            .trim()
            .is_empty()
    );
}

fn descriptors() -> BTreeMap<i32, std::path::PathBuf> {
    let mut result = BTreeMap::new();
    let entries = fs::read_dir("/proc/self/fd").unwrap();
    let directory = fs::read_link("/proc/self").unwrap();
    let inventory = std::path::Path::new("/proc").join(directory).join("fd");
    for entry in entries {
        let entry = entry.unwrap();
        let fd = entry.file_name().to_str().unwrap().parse().unwrap();
        let target = fs::read_link(entry.path()).unwrap();
        if target != inventory {
            result.insert(fd, target);
        }
    }
    result
}

fn denied_after_startup(
    mut options: SessionOptions,
    name: String,
    call: libc::c_long,
    arg: Option<libc::c_ulong>,
) {
    options.args = vec!["-c".into(), "exit 0".into()];
    // The current-thread runtime cannot poll the new I/O task before the
    // first await after spawn. Apply the restriction to the reader only.
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            // Tokio's process-wide signal socket pair lives beyond the first
            // runtime. Compare the full FD inventory within that same runtime.
            let before = descriptors();
            let session = crate::Session::spawn(options).await.unwrap();
            let mut supervisor = None;
            for (fd, target) in descriptors() {
                if target.as_os_str() == "anon_inode:[pidfd]" {
                    let info = fs::read_to_string(format!("/proc/self/fdinfo/{fd}")).unwrap();
                    let pid = info.lines().find_map(|s| s.strip_prefix("Pid:")).unwrap();
                    supervisor = Some(pid.trim().parse::<i32>().unwrap());
                }
            }
            let pid = supervisor.unwrap();
            assert!(pid > 0);
            if name == "async-wait" {
                // Only WNOHANG is denied. The fallback thread can still use a
                // blocking wait and must complete before the exit is published.
                deny(call, arg);
            } else {
                let mut denied = Vec::new();
                for (fd, target) in descriptors() {
                    if before.contains_key(&fd) {
                        continue;
                    }
                    if target.ends_with("ptmx")
                        || (name == "master-and-status"
                            && target.as_os_str().as_bytes().starts_with(b"pipe:["))
                    {
                        deny(call, Some(fd as _));
                        denied.push(target);
                    }
                }
                assert!(denied.iter().any(|target| target.ends_with("ptmx")));
                assert_eq!(denied.len(), if name == "master" { 1 } else { 2 });
            }
            let result = tokio::time::timeout(Duration::from_secs(5), session.wait())
                .await
                .unwrap();
            assert!(!result.success());
            assert_eq!(result.code, (name == "master").then_some(0));
            assert_eq!(
                result.error,
                Some(io::Error::from_raw_os_error(libc::EPERM).to_string())
            );
            assert!(session.replay().data.is_empty());
            assert!(
                !std::path::Path::new(&format!("/proc/{}", session.pid()))
                    .try_exists()
                    .unwrap()
            );
            assert_eq!(descriptors(), before);
            assert!(
                !std::path::Path::new(&format!("/proc/{pid}"))
                    .try_exists()
                    .unwrap()
            );
        });
    })
    .join()
    .unwrap();
}
