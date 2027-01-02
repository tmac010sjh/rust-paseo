//! RP-17E: tracked type and executable-bit changes in sibling worktrees.
#![cfg(target_os = "linux")]

mod common;
#[path = "typechange_views/oracle.rs"]
mod oracle;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{DiffTarget, GitService, GitServiceOptions};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    time::Duration,
};

const ENTRY: &str = "src/入口 文件\t一";
const ORIGINAL: &[u8] = b"ordinary file\nsecond line\n";
const SCRIPT: &str = "src/run.sh";
const TARGET: &str = "run.sh";
const BODY: &[u8] = b"#!/bin/sh\nexit 0\n";

fn git(root: &Path, args: &[&str]) -> String {
    // All three roots are siblings in Repo's isolated temporary HOME.
    String::from_utf8(git_at(root, root.parent().unwrap(), args).stdout).unwrap()
}

fn replace_entry(root: &Path, contents: Option<&[u8]>) {
    let path = root.join(ENTRY);
    fs::remove_file(&path).unwrap();
    match contents {
        Some(bytes) => fs::write(path, bytes).unwrap(),
        None => symlink(TARGET, path).unwrap(),
    }
}

fn set_execute_bits(root: &Path, bits: u32) {
    let path = root.join(SCRIPT);
    let meta = fs::symlink_metadata(&path).unwrap();
    assert!(meta.is_file());
    assert_eq!(bits & !0o111, 0);
    // Git tracks only the owner's execute bit. A checkout can be 0600 or
    // 0640 under a restrictive umask, even for a 100644 index entry.
    let mode = (meta.mode() & 0o7777 & !0o111) | bits;
    fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
    assert_eq!(fs::symlink_metadata(&path).unwrap().mode() & 0o7777, mode);
    assert_eq!(fs::read(path).unwrap(), BODY);
}

#[test]
fn execute_changes_preserve_restrictive_checkout_permissions() {
    let root = tempfile::tempdir().unwrap();
    let script = root.path().join(SCRIPT);
    fs::create_dir(script.parent().unwrap()).unwrap();
    fs::write(&script, BODY).unwrap();
    for initial in [0o600, 0o640, 0o644] {
        fs::set_permissions(&script, fs::Permissions::from_mode(initial)).unwrap();
        for bits in [0o011, 0o100, 0] {
            set_execute_bits(root.path(), bits);
            assert_eq!(
                fs::metadata(&script).unwrap().mode() & 0o7777,
                initial | bits
            );
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Node {
    File { bytes: Vec<u8>, mode: u32 },
    Link(PathBuf),
}

fn disk(root: &Path) -> [Node; 2] {
    [ENTRY, SCRIPT].map(|name| {
        let path = root.join(name);
        let meta = fs::symlink_metadata(&path).unwrap();
        if meta.is_symlink() {
            let target = fs::read_link(path).unwrap();
            assert_eq!(name, ENTRY);
            assert_eq!(target.as_os_str(), TARGET);
            Node::Link(target)
        } else {
            assert!(meta.is_file());
            Node::File {
                bytes: fs::read(path).unwrap(),
                mode: meta.mode() & 0o7777,
            }
        }
    })
}

enum Changed {
    Left,
    Right,
    Both,
}
use Changed::{Both, Left, Right};

struct Views<'a> {
    roots: [&'a Path; 2],
    service: GitService,
}

impl Views<'_> {
    fn verify_config(&self, key: &str, expected: &str) {
        for root in self.roots {
            let value = git(root, &["config", "--bool", "--get", key]);
            assert_eq!(value.trim_end(), expected, "{key} in {root:?}");
        }
    }

    async fn check(&self, step: &str, change: Changed, path: &str, codes: [&str; 2]) {
        let before = self.roots.map(disk);
        let changed = match change {
            Left => [true, false],
            Right => [false, true],
            Both => [true, true],
        };
        for (root, refresh) in self.roots.into_iter().zip(changed) {
            if refresh {
                self.service.invalidate(root.join("src")).await.unwrap();
            }
        }

        // Only this pair uses the service. Count loads after both futures
        // finish so the order of concurrent reads cannot skew the assertion.
        let [left, right] = self.roots;
        let loads = changed.into_iter().filter(|refresh| *refresh).count() as u64;
        let expected = self.roots.map(oracle::status);
        let commands = self.service.metrics().git_commands;
        let (a, b) = tokio::join!(self.service.status(left), self.service.status(right));
        assert_eq!(
            self.service.metrics().git_commands - commands,
            loads,
            "{step}: status"
        );
        for (i, actual) in [a.unwrap(), b.unwrap()].into_iter().enumerate() {
            let root = self.roots[i];
            assert_eq!(*actual, expected[i], "{step}: status in {root:?}");
            let xy = match actual.entries.as_slice() {
                [] => "..".to_owned(),
                [entry] => {
                    assert_eq!(entry.path, Path::new(path), "{step}: {root:?}");
                    format!("{}{}", entry.index_status, entry.worktree_status)
                }
                entries => panic!("{step}: unexpected entries in {root:?}: {entries:?}"),
            };
            assert_eq!(xy, codes[i], "{step}: {root:?}");
        }
        for target in [DiffTarget::WorkingTree, DiffTarget::Index, DiffTarget::Head] {
            let expected = self.roots.map(|root| oracle::diff(root, target));
            let commands = self.service.metrics().git_commands;
            let (a, b) = tokio::join!(
                self.service.diff_summary(left, target),
                self.service.diff_summary(right, target),
            );
            assert_eq!(*a.unwrap(), expected[0], "{step}: {target:?} in {left:?}");
            assert_eq!(*b.unwrap(), expected[1], "{step}: {target:?} in {right:?}");
            assert_eq!(
                self.service.metrics().git_commands - commands,
                loads,
                "{step}: {target:?}"
            );
        }
        assert_eq!(self.service.metrics().active_commands, 0, "{step}");
        assert_eq!(
            self.roots.map(disk),
            before,
            "{step}: files changed during reads"
        );
    }

    async fn type_changes(&self, left_git_dir: &Path) {
        let [left, right] = self.roots;
        self.check("clean baselines", Both, ENTRY, ["..", ".."])
            .await;
        replace_entry(left, None);
        self.check("file to link", Left, ENTRY, [".T", ".."]).await;
        replace_entry(right, Some(b"binary\0replacement"));
        self.check("link to file", Right, ENTRY, [".T", ".T"]).await;

        // A failed external write must leave the link unstaged. Hold our own
        // lock through the reads, and verify its identity before removing it.
        let lock = left_git_dir.join("index.lock");
        let owner = fs::File::create_new(&lock).unwrap();
        let blocked = git_at_unchecked(left, left.parent().unwrap(), ["add", "--", ENTRY]);
        assert!(!blocked.status.success());
        assert!(String::from_utf8_lossy(&blocked.stderr).contains("index.lock"));
        self.check("blocked stage", Both, ENTRY, [".T", ".T"]).await;
        let owned = owner.metadata().unwrap();
        let current = fs::symlink_metadata(&lock).unwrap();
        assert_eq!((current.dev(), current.ino()), (owned.dev(), owned.ino()));
        fs::remove_file(&lock).unwrap();
        drop(owner);
        git(left, &["add", "--", ENTRY]);
        assert!(!lock.try_exists().unwrap());
        self.check("stage link", Left, ENTRY, ["T.", ".T"]).await;
        git(right, &["add", "--", ENTRY]);
        self.check("stage file", Right, ENTRY, ["T.", "T."]).await;

        // Return the working files to HEAD while leaving both indexes changed.
        replace_entry(left, Some(ORIGINAL));
        self.check("back to file", Left, ENTRY, ["TT", "T."]).await;
        replace_entry(right, None);
        self.check("back to link", Right, ENTRY, ["TT", "TT"]).await;
        git(right, &["add", "--", ENTRY]);
        self.check("restage link", Right, ENTRY, ["TT", ".."]).await;
        git(left, &["add", "--", ENTRY]);
        self.check("restage file", Left, ENTRY, ["..", ".."]).await;
    }

    async fn executable_bits(&self) {
        let [left, right] = self.roots;
        let baseline = self.roots.map(disk);
        // A real content edit on the same path must survive both config flips.
        fs::write(right.join(SCRIPT), b"#!/bin/sh\necho right\nexit 1\n").unwrap();
        self.check("edit sibling", Right, SCRIPT, ["..", ".M"])
            .await;
        set_execute_bits(left, 0o011);
        self.check("non-owner execute", Left, SCRIPT, ["..", ".M"])
            .await;
        set_execute_bits(left, 0o100);
        self.check("enable execute", Left, SCRIPT, [".M", ".M"])
            .await;
        git(left, &["add", "--", SCRIPT]);
        self.check("stage execute", Left, SCRIPT, ["M.", ".M"])
            .await;
        set_execute_bits(left, 0);
        self.check("disable after staging", Left, SCRIPT, ["MM", ".M"])
            .await;
        git(left, &["add", "--", SCRIPT]);
        self.check("restage mode", Left, SCRIPT, ["..", ".M"]).await;

        set_execute_bits(left, 0o100);
        self.check("before config flip", Left, SCRIPT, [".M", ".M"])
            .await;
        git(left, &["config", "--local", "core.filemode", "false"]);
        self.verify_config("core.filemode", "false");
        self.check("ignore execute", Both, SCRIPT, ["..", ".M"])
            .await;
        git(left, &["config", "--local", "core.filemode", "true"]);
        self.verify_config("core.filemode", "true");
        self.check("observe same mode", Both, SCRIPT, [".M", ".M"])
            .await;
        set_execute_bits(left, 0);
        self.check("restore mode", Left, SCRIPT, ["..", ".M"]).await;
        git(right, &["restore", "--", SCRIPT]);
        self.check("restore sibling", Right, SCRIPT, ["..", ".."])
            .await;
        assert_eq!(
            self.roots.map(disk),
            baseline,
            "restore checkout permissions"
        );
    }
}

#[tokio::test]
async fn tracked_types_and_executable_bits_stay_local_to_each_linked_worktree() {
    let repo = Repo::unborn();
    repo.git(["config", "--local", "core.symlinks", "true"]);
    repo.git(["config", "--local", "core.filemode", "true"]);
    fs::create_dir(repo.path.join("src")).unwrap();
    repo.write(ENTRY, ORIGINAL);
    repo.write(SCRIPT, BODY);
    repo.git(["add", "--", ENTRY, SCRIPT]);
    repo.git(["commit", "-m", "regular files"]);

    let [left, right] = ["left", "right"].map(|branch| {
        let root = repo.destination(branch);
        repo.git(["worktree", "add", "-b", branch, root.to_str().unwrap()]);
        root
    });
    let views = Views {
        roots: [&left, &right],
        service: GitService::new(GitServiceOptions {
            cache_ttl: Duration::from_secs(300),
            ..Default::default()
        })
        .unwrap(),
    };
    views.verify_config("core.symlinks", "true");
    views.verify_config("core.filemode", "true");
    replace_entry(&right, None);
    git(&right, &["add", "--", ENTRY]);
    git(&right, &["commit", "-m", "tracked symlink baseline"]);

    let a = views.service.probe(&left).await.unwrap();
    let b = views.service.probe(&right).await.unwrap();
    assert!(a.is_linked_worktree && b.is_linked_worktree);
    assert_eq!(a.common_dir, b.common_dir);
    assert_ne!(a.git_dir, b.git_dir);
    assert_eq!(
        a.git_dir.parent().unwrap(),
        repo.path.join(".git/worktrees").canonicalize().unwrap()
    );
    views.type_changes(&a.git_dir).await;
    views.executable_bits().await;
}
