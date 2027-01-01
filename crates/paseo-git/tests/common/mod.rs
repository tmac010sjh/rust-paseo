#![allow(dead_code)]

use std::{
    ffi::{OsStr, OsString},
    path::{Path, PathBuf},
    process::{Command, Output},
};
use tempfile::TempDir;

pub struct Repo {
    pub temp: TempDir,
    pub path: PathBuf,
}

impl Repo {
    pub fn unborn() -> Self {
        let temp = tempfile::Builder::new()
            .prefix("paseo-git-test-")
            .tempdir()
            .unwrap();
        let path = temp.path().join("仓库 空格\nroot");
        std::fs::create_dir(&path).unwrap();
        let repo = Self { temp, path };
        repo.git(["init", "-b", "main"]);
        repo.git(["config", "user.name", "Isolated Git Test"]);
        repo.git(["config", "user.email", "test@example.invalid"]);
        repo
    }

    pub fn new() -> Self {
        let repo = Self::unborn();
        repo.write("tracked.txt", "one\ntwo\nthree\n");
        repo.git(["add", "--", "tracked.txt"]);
        repo.git(["commit", "-m", "initial"]);
        repo
    }

    pub fn write(&self, relative: impl AsRef<Path>, bytes: impl AsRef<[u8]>) {
        std::fs::write(self.path.join(relative), bytes).unwrap();
    }

    pub fn git<I, S>(&self, args: I) -> Output
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        git_at(&self.path, self.temp.path(), args)
    }

    pub fn destination(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }
}

pub fn git_at<I, S>(cwd: &Path, home: &Path, args: I) -> Output
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let output = git_at_unchecked(cwd, home, args);
    assert!(
        output.status.success(),
        "isolated git failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

pub fn git_at_unchecked<I, S>(cwd: &Path, home: &Path, args: I) -> Output
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let mut command = Command::new("git");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    command
        .args([
            "--no-pager",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(cwd)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("LC_ALL", "C")
        .output()
        .unwrap()
}

#[cfg(unix)]
pub fn script(repo: &Repo, name: &str, body: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let path = repo.temp.path().join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    path
}

pub fn os(values: &[&str]) -> Vec<OsString> {
    values.iter().map(OsString::from).collect()
}

// Subreaper state is process-wide. Run only this fixture in a fresh copy of
// the test binary so parallel tests keep their own child ownership.
#[cfg(target_os = "linux")]
pub fn in_subreaper(name: &str) -> bool {
    const MARKER: &str = "PASEO_GIT_TEST_SUBREAPER";
    if std::env::var(MARKER).as_deref() == Ok(name) {
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        return true;
    }
    let run = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--test-threads=1"])
        .env(MARKER, name)
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&run.stdout);
    assert!(
        run.status.success() && text.contains("test result: ok. 1 passed;"),
        "{name}: {text}"
    );
    false
}

#[cfg(target_os = "linux")]
pub async fn wait_for_helper(pid_file: &Path) -> Option<std::process::ExitStatus> {
    use std::{os::unix::process::ExitStatusExt, time::Duration};
    let pid: i32 = std::fs::read_to_string(pid_file).unwrap().parse().unwrap();
    assert!(pid > 1);
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let mut status = 0;
            match unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) } {
                0 => tokio::time::sleep(Duration::from_millis(2)).await,
                -1 => {
                    let error = std::io::Error::last_os_error();
                    if error.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    assert_eq!(error.raw_os_error(), Some(libc::ECHILD));
                    assert!(!Path::new(&format!("/proc/{pid}")).try_exists().unwrap());
                    return None;
                }
                reaped => {
                    assert_eq!(reaped, pid);
                    return Some(std::process::ExitStatus::from_raw(status));
                }
            }
        }
    })
    .await
    .expect("Git helper survived the fixture")
}
