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
        // Keep repository fixtures off the shared build disk where possible.
        // This also makes the sub-20ms small-repository latency gate reproducible.
        let mut builder = tempfile::Builder::new();
        builder.prefix("paseo-git-test-");
        let temp = if Path::new("/dev/shm").is_dir() {
            builder.tempdir_in("/dev/shm").unwrap()
        } else {
            builder.tempdir().unwrap()
        };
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
