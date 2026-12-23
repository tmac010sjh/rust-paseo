mod common;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{DiffTarget, GitError, GitService, GitServiceOptions};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

struct Pair {
    repo: Repo,
    side: PathBuf,
    service: GitService,
}

impl Pair {
    fn new() -> Self {
        let repo = Repo::new();
        repo.write(".git/info/exclude", "ignored\n");
        let side = repo.destination("linked tree");
        repo.git(["worktree", "add", "-b", "side", side.to_str().unwrap()]);
        repo.write("tracked.txt", "ordinary stash\n");
        repo.git(["stash", "push", "-m", "ordinary"]);
        let service = GitService::new(GitServiceOptions {
            cache_ttl: Duration::from_secs(60),
            // Set HOME per process without mutating Tokio's environment.
            #[cfg(unix)]
            git_program: common::script(
                &repo,
                "isolated-git",
                "export HOME=\"${0%/*}\" XDG_CONFIG_HOME=\"${0%/*}\"\nexec git \"$@\"",
            ),
            ..Default::default()
        })
        .unwrap();
        Self {
            repo,
            side,
            service,
        }
    }

    fn git(&self, cwd: &Path, args: &[&str]) -> Vec<u8> {
        git_at(cwd, self.repo.temp.path(), args).stdout
    }

    fn oid(&self, rev: &str) -> String {
        String::from_utf8(self.repo.git(["rev-parse", "--verify", rev]).stdout)
            .unwrap()
            .trim_end()
            .to_owned()
    }

    fn assert_stack(&self, expected: &[&str]) {
        for cwd in [&self.repo.path, &self.side] {
            let ids = self.git(cwd, &["stash", "list", "--format=%H"]);
            assert_eq!(
                String::from_utf8(ids).unwrap().lines().collect::<Vec<_>>(),
                expected
            );
        }
    }

    fn dirty(&self, cwd: &Path) {
        fs::write(cwd.join("tracked.txt"), b"staged\ntwo\nthree\n").unwrap();
        self.git(cwd, &["add", "--", "tracked.txt"]);
        fs::write(cwd.join("tracked.txt"), b"staged\ntwo\nunstaged\n").unwrap();
        fs::write(cwd.join("new file"), b"\0new\xff").unwrap();
        fs::write(cwd.join("ignored"), b"keep").unwrap();
    }

    fn dirty_snapshot(&self, cwd: &Path) -> [Vec<u8>; 5] {
        [
            self.git(cwd, &["status", "--porcelain=v2", "--branch", "-z"]),
            self.git(cwd, &["ls-files", "--stage", "-z"]),
            fs::read(cwd.join("tracked.txt")).unwrap(),
            fs::read(cwd.join("new file")).unwrap(),
            fs::read(cwd.join("ignored")).unwrap(),
        ]
    }
}

#[tokio::test]
async fn partial_save_preserves_all_three_trees_and_shared_stack_order() {
    let pair = Pair::new();
    let main = &pair.repo.path;
    let side = &pair.side;
    let git = &pair.service;
    let seed = pair.oid("refs/stash");
    let base = pair.oid("HEAD");
    pair.dirty(main);
    pair.dirty(side);
    let untouched = pair.dirty_snapshot(main);
    let targets = [DiffTarget::Index, DiffTarget::WorkingTree, DiffTarget::Head];
    assert!(git.status(side).await.unwrap().is_dirty());
    for target in targets {
        assert!(
            !git.diff_summary(side, target)
                .await
                .unwrap()
                .files
                .is_empty()
        );
    }

    git.stash_save(side, Some("\u{feff}  --标签 topic/一\t\n"))
        .await
        .unwrap();
    let first = pair.oid("refs/stash");
    pair.assert_stack(&[&first, &seed]);
    assert_eq!(pair.oid("refs/stash^1"), base);
    assert_eq!(
        pair.git(side, &["log", "-1", "--format=%s", &first]),
        "On side: paseo-auto-stash: --标签 topic/一\n".as_bytes()
    );
    assert_eq!(
        pair.git(side, &["show", "refs/stash:tracked.txt"]),
        b"staged\ntwo\nunstaged\n"
    );
    assert_eq!(
        pair.git(side, &["show", "refs/stash^2:tracked.txt"]),
        b"staged\ntwo\nthree\n"
    );
    assert_eq!(
        pair.git(side, &["ls-tree", "-rz", "--name-only", "refs/stash^3"]),
        b"new file\0"
    );
    assert_eq!(
        pair.git(side, &["show", "refs/stash^3:new file"]),
        b"\0new\xff"
    );
    assert!(!side.join("new file").exists());
    assert_eq!(fs::read(side.join("ignored")).unwrap(), b"keep");
    assert_eq!(pair.dirty_snapshot(main), untouched);
    let clean = git.status(side).await.unwrap();
    assert!(!clean.is_dirty());
    assert_eq!(clean.branch.as_deref(), Some("side"));
    assert_eq!(clean.head.as_ref(), Some(&base));
    for target in targets {
        assert!(
            git.diff_summary(side, target)
                .await
                .unwrap()
                .files
                .is_empty()
        );
    }

    git.stash_save(side, None).await.unwrap();
    pair.assert_stack(&[&first, &seed]);
    assert_eq!(pair.dirty_snapshot(main), untouched);
    git.stash_save(main, None).await.unwrap();
    let second = pair.oid("refs/stash");
    pair.assert_stack(&[&second, &first, &seed]);
    assert_eq!(
        pair.git(main, &["log", "-1", "--format=%s", &second]),
        b"On main: paseo-auto-stash: unnamed\n"
    );
    assert!(!git.status(main).await.unwrap().is_dirty());
    assert_eq!(git.status(side).await.unwrap(), clean);
    assert_eq!(fs::read(side.join("ignored")).unwrap(), b"keep");
}

#[tokio::test]
async fn untracked_only_and_blank_label_use_the_current_cwd() {
    let pair = Pair::new();
    let main = &pair.repo.path;
    let seed = pair.oid("refs/stash");
    pair.dirty(main);
    let untouched = pair.dirty_snapshot(main);
    fs::write(pair.side.join("only"), b"new").unwrap();
    #[cfg(unix)]
    let cwd = {
        use std::os::unix::fs::symlink;
        let alias = pair.repo.destination("current");
        symlink(main, &alias).unwrap();
        assert_eq!(pair.service.probe(&alias).await.unwrap().root, *main);
        fs::remove_file(&alias).unwrap();
        symlink(&pair.side, &alias).unwrap();
        alias
    };
    #[cfg(not(unix))]
    let cwd = pair.side.clone();
    pair.service
        .stash_save(&cwd, Some(" \t\u{3000}"))
        .await
        .unwrap();
    let saved = pair.oid("refs/stash");
    pair.assert_stack(&[&saved, &seed]);
    assert_eq!(
        pair.git(main, &["log", "-1", "--format=%s", &saved]),
        b"On side: paseo-auto-stash: unnamed\n"
    );
    assert_eq!(pair.git(main, &["show", "refs/stash^3:only"]), b"new");
    assert!(!pair.side.join("only").exists());
    assert_eq!(pair.dirty_snapshot(main), untouched);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_saves_keep_both_objects_above_the_existing_stash() {
    let pair = Pair::new();
    let main = &pair.repo.path;
    let side = &pair.side;
    let seed = pair.oid("refs/stash");
    pair.repo.write("tracked.txt", b"main");
    fs::write(side.join("tracked.txt"), b"side").unwrap();

    let (a, b) = tokio::join!(
        pair.service.stash_save(main, None),
        pair.service.stash_save(side, None),
    );
    a.unwrap();
    b.unwrap();

    // Either writer can acquire the common-dir lock first. Both worktrees
    // must agree on the resulting object order, even with identical labels.
    let newest = pair.oid("refs/stash");
    let older = pair.oid("stash@{1}");
    pair.assert_stack(&[&newest, &older, &seed]);
    let mut contents =
        [newest, older].map(|id| pair.git(main, &["show", &format!("{id}:tracked.txt")]));
    contents.sort();
    assert_eq!(contents, [b"main".to_vec(), b"side".to_vec()]);
    for cwd in [main, side] {
        assert!(!pair.service.status(cwd).await.unwrap().is_dirty());
    }
}

#[tokio::test]
async fn ref_lock_failure_matches_native_git_and_allows_retry() {
    let pair = Pair::new();
    let main = &pair.repo.path;
    let seed = pair.oid("refs/stash");
    assert!(!pair.service.status(main).await.unwrap().is_dirty());
    pair.dirty(main);
    pair.dirty(&pair.side);
    let before = pair.dirty_snapshot(main);
    let untouched = pair.dirty_snapshot(&pair.side);
    let lock = main.join(".git/refs/stash.lock");
    fs::write(&lock, b"held").unwrap();
    let native = git_at_unchecked(
        main,
        pair.repo.temp.path(),
        [
            "stash",
            "push",
            "--include-untracked",
            "-m",
            "paseo-auto-stash: busy",
        ],
    );
    assert!(!native.status.success());
    assert_eq!(pair.dirty_snapshot(main), before);
    pair.assert_stack(&[&seed]);

    let error = pair
        .service
        .stash_save(main, Some("busy"))
        .await
        .unwrap_err();
    assert!(
        matches!(error, GitError::CommandFailed { operation: "stash push", code, .. }
        if code == native.status.code())
    );
    assert_eq!(fs::read(&lock).unwrap(), b"held");
    assert_eq!(pair.dirty_snapshot(main), before);
    assert_eq!(pair.dirty_snapshot(&pair.side), untouched);
    pair.assert_stack(&[&seed]);
    assert!(pair.service.status(main).await.unwrap().is_dirty());

    fs::remove_file(lock).unwrap();
    pair.service.stash_save(main, Some("retry")).await.unwrap();
    pair.assert_stack(&[&pair.oid("refs/stash"), &seed]);
    assert!(!pair.service.status(main).await.unwrap().is_dirty());
    assert_eq!(pair.dirty_snapshot(&pair.side), untouched);
}
