//! Extra ownership assertions for the three intentional CLI daemon deaths.
//! Included only from the disposable copy of the CLI integration target.
use paseo_daemon::lifecycle::pid::process_identity;
use serde_json::Value;
use std::{
    fs,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::ExitStatus,
    time::{Duration, Instant},
};

pub fn adopt() {
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
}

fn wait(pid: u32) -> ExitStatus {
    assert!((2..=i32::MAX as u32).contains(&pid));
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let mut status = 0;
        let child = unsafe { libc::waitpid(pid as i32, &mut status, libc::WNOHANG) };
        if child == pid as i32 {
            return ExitStatus::from_raw(status);
        }
        assert_eq!(child, 0, "not an adopted child");
        assert!(Instant::now() < deadline, "adopted child did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
}

pub fn capture(home: &Path, pid: u32, has_peer: bool) -> impl FnOnce() {
    let journal: Value =
        serde_json::from_slice(&fs::read(home.join("daemon-execution.json")).unwrap()).unwrap();
    let daemon = process_identity(pid).unwrap();
    assert!(journal["process"] == serde_json::to_value(&daemon).unwrap());
    let guardian = has_peer.then(|| {
        let mut registrations = fs::read_dir(home.join("daemon-processes"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "json"));
        let record: Value =
            serde_json::from_slice(&fs::read(registrations.next().unwrap()).unwrap()).unwrap();
        assert!(registrations.next().is_none());
        assert!(record["daemon"] == journal["process"]);
        for key in ["serverId", "executionId"] {
            assert!(journal[key].is_string() && record[key] == journal[key]);
        }
        let child = u32::try_from(record["supervisor"]["pid"].as_u64().unwrap()).unwrap();
        let identity = process_identity(child).unwrap();
        assert_ne!(child, pid);
        assert_eq!(identity.uid, daemon.uid);
        assert_eq!(identity.process_group, child);
        assert!(record["supervisor"] == serde_json::to_value(identity).unwrap());
        child
    });

    // Wait only after the test's original recovery and history assertions.
    move || {
        assert_eq!(wait(pid).signal(), Some(libc::SIGKILL));
        if let Some(child) = guardian {
            // reap_tree returns 128 + signal when it terminates the peer on
            // parent death. The peer can also finish normally on stdin EOF.
            let code = wait(child).code();
            assert!(code == Some(0) || code == Some(128 + libc::SIGTERM));
        }
    }
}
