//! Exercise the real Linux poll error and the fallback reaper. Both the
//! descriptor limit and waitpid(-1) must be private to the test subprocess.
use super::*;

#[test]
fn failed_poll_preserves_errno_and_fallback_reaps_the_private_tree() {
    const CHILD: &str = "PASEO_POLL_FAILURE_CHILD";
    if std::env::var(CHILD)
        .ok()
        .and_then(|v| v.parse::<i32>().ok())
        != Some(unsafe { libc::getppid() })
    {
        let home = tempfile::tempdir().unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .arg("poll_failure_tests::failed_poll_preserves_errno")
            .arg("--test-threads=1")
            .env(CHILD, std::process::id().to_string())
            .env("HOME", home.path())
            .env("PASEO_HOME", home.path())
            .current_dir(home.path())
            .output()
            .unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
        return;
    }
    let parent = pidfd(std::process::id()).unwrap();
    let signals = parent.try_clone().unwrap();
    let mut leader = Command::new("/bin/sleep")
        .arg("20")
        .process_group(0)
        .spawn()
        .unwrap();
    let pid = leader.id();
    let fd = pidfd(pid).unwrap();
    assert!(!exited(&fd, 0).unwrap());

    // Linux returns EINVAL when nfds exceeds this soft limit. Restore it
    // before the cleanup pass opens /proc/thread-self/children.
    let mut original = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    assert_eq!(
        unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut original) },
        0
    );
    let limited = libc::rlimit {
        rlim_cur: 0,
        ..original
    };
    assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limited) }, 0);
    let probe = exited(&fd, 0);
    let wait = reap_tree(pid as i32, &parent, &signals);
    let metrics = crate::lifecycle::metrics::RuntimeMetrics::default().prometheus_text();
    assert_eq!(
        unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &original) },
        0
    );
    assert!(!metrics.contains("paseo_daemon_process_rss_bytes"));
    assert!(!metrics.contains("paseo_daemon_process_open_fds"));
    assert!(metrics.contains("paseo_daemon_queue_depth 0"));
    assert_eq!(probe.unwrap_err().raw_os_error(), Some(libc::EINVAL));
    assert_eq!(wait.unwrap_err().raw_os_error(), Some(libc::EINVAL));

    cleanup_tree();
    assert!(exited(&fd, 0).unwrap());
    assert_eq!(
        leader.try_wait().unwrap_err().raw_os_error(),
        Some(libc::ECHILD)
    );
    assert_eq!(
        process_identity(pid).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert!(reap_available(pid as i32, &mut None).unwrap());
    cleanup_tree();
}
