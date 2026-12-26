use std::{
    collections::BTreeMap,
    fs, io,
    os::fd::FromRawFd,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use paseo_pty::SessionExit;

// Only skip an independently established missing prerequisite. In particular,
// permission failures, descriptor exhaustion and PTY startup errors must fail.
pub fn unavailable() -> Option<&'static str> {
    for path in [
        "/proc/thread-self/children",
        "/proc/self/fd",
        "/dev/ptmx",
        "/bin/sh",
        "/bin/stty",
    ] {
        if !Path::new(path).try_exists().unwrap() {
            return Some(path);
        }
    }
    // SAFETY: open a pidfd for the current process, transferring ownership once.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, std::process::id(), 0) };
    if fd < 0 {
        let error = io::Error::last_os_error();
        if error.raw_os_error() == Some(libc::ENOSYS) {
            return Some("pidfd_open");
        }
        panic!("pidfd_open probe failed: {error}");
    }
    drop(unsafe { fs::File::from_raw_fd(fd as _) });
    None
}

pub fn missing_tree_tool() -> Option<&'static str> {
    ["/bin/sleep", "/usr/bin/setsid"]
        .into_iter()
        .find(|tool| !Path::new(tool).try_exists().unwrap())
}

// Linux /proc/<pid>/stat after the parenthesized comm: state, ppid, pgrp, sid.
fn identity(pid: u32) -> (u32, u32) {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let mut fields = stat.rsplit_once(") ").unwrap().1.split_whitespace();
    assert_ne!(fields.next(), Some("Z"));
    (
        fields.next().unwrap().parse().unwrap(),
        fields.nth(1).unwrap().parse().unwrap(),
    )
}

pub fn session_pids(root: u32) -> Vec<u32> {
    let (supervisor, sid) = identity(root);
    assert_eq!(sid, root);
    assert_eq!(identity(supervisor).0, std::process::id());
    vec![supervisor, root]
}

pub async fn marker(home: &Path, file: &str) {
    while !home.join(file).try_exists().unwrap() {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub async fn tree(home: &Path) -> Vec<u32> {
    marker(home, "ready").await;
    let chain = fs::read_to_string(home.join("chain")).unwrap();
    let [root, child, leaf]: [u32; 3] = chain
        .split_whitespace()
        .map(|p| p.parse().unwrap())
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    let mut pids = session_pids(root);
    assert_eq!(identity(child), (root, root));
    assert_eq!(identity(leaf), (child, leaf));
    pids.extend([child, leaf]);
    pids
}

pub fn remaining(pids: &[u32]) -> usize {
    pids.iter()
        .filter(|pid| Path::new(&format!("/proc/{pid}")).try_exists().unwrap())
        .count()
}

fn children() -> usize {
    let mut count = 0;
    for task in fs::read_dir("/proc/self/task").unwrap() {
        let path = task.unwrap().path().join("children");
        match fs::read_to_string(&path) {
            Ok(pids) => count += pids.split_whitespace().count(),
            // A fallback reaper thread can exit during enumeration.
            Err(_) if !path.parent().unwrap().try_exists().unwrap() => continue,
            Err(error) => panic!("could not audit child processes: {error}"),
        }
    }
    count
}

// Compare both descriptor numbers and targets, without logging host paths.
pub type Fds = BTreeMap<PathBuf, PathBuf>;

pub fn fds() -> Fds {
    let dir = PathBuf::from(format!("/proc/{}/fd", std::process::id()));
    fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            let target = fs::read_link(&path).unwrap();
            (target != dir).then_some((path, target)) // omit the audit's own directory handle
        })
        .collect()
}

pub async fn wait_for_cleanup(pids: &[u32], before: &Fds) {
    while remaining(pids) != 0 || children() != 0 || &fds() != before {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

pub enum Outcome<'a> {
    Exit(&'a SessionExit),
    Rejected(io::ErrorKind),
    Unclaimed,
}

pub fn report(name: &str, before: &Fds, pids: &[u32], start: Instant, outcome: Outcome<'_>) {
    let elapsed = start.elapsed().as_micros();
    let left = remaining(pids);
    let children = children();
    let after = fds();
    let status = match outcome {
        Outcome::Exit(exit) => format!(
            "code={:?} signal={:?} error={} success={}",
            exit.code,
            exit.signal,
            exit.error.is_some(),
            exit.success()
        ),
        Outcome::Rejected(error) => format!("status=rejected reason={error:?}"),
        Outcome::Unclaimed => "status=unclaimed".into(),
    };
    println!(
        "PTY_MATRIX {name} {status} elapsed_us={elapsed} tracked={} remaining={left} children={children} fds={}->{}",
        pids.len(),
        before.len(),
        after.len()
    );
    assert_eq!((left, children), (0, 0), "{name}");
    assert!(&after == before, "{name}: descriptor set changed");
}
