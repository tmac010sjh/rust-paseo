//! Linux-only support for real EMFILE tests. RLIMIT_NOFILE is process-wide.
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use std::fs::File;
use std::process::{Command, Output};

const CHILD: &str = "PASEO_NOFILE_TEST_CHILD";
const READY: &str = "private NOFILE limit installed";

/// Return the completed child's output to the parent; only the child continues.
pub fn reexec(test: &str) -> Option<Output> {
    if std::env::var(CHILD).as_deref() == Ok(test) {
        return None;
    }
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CHILD, test)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    // libtest exits successfully even if a renamed test no longer matches --exact.
    assert!(
        output.status.success() && stderr.lines().any(|line| line == READY),
        "{test} did not complete under a private limit: {stderr}"
    );
    Some(output)
}

pub struct Limit {
    old: Rlimit,
    soft: usize,
}

impl Limit {
    pub fn lower(cap: u64) -> Self {
        assert!(std::env::var_os(CHILD).is_some());
        let old = getrlimit(Resource::Nofile);
        let soft = old.current.unwrap_or(cap).min(cap);
        let low = Rlimit {
            current: Some(soft),
            ..old
        };
        setrlimit(Resource::Nofile, low).unwrap();
        assert_eq!(getrlimit(Resource::Nofile), low);
        eprintln!("{READY}");
        Self {
            old,
            soft: soft as usize,
        }
    }

    pub fn leave_free(&self, free: usize) -> Vec<File> {
        // read_dir includes the descriptor it opened for /proc/self/fd.
        let open = std::fs::read_dir("/proc/self/fd").unwrap().count() - 1;
        assert!(self.soft > open + free, "not enough FDs for test setup");
        (open + free..self.soft)
            .map(|_| File::open("/dev/null").unwrap())
            .collect()
    }
}

impl Drop for Limit {
    fn drop(&mut self) {
        setrlimit(Resource::Nofile, self.old).unwrap();
    }
}
