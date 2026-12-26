//! RP-16A: both generations share the service, repository and destination paths.
#![cfg(unix)]
mod common;
#[path = "worktree_scale_100/recovery.rs"]
mod recovery;
#[path = "worktree_scale_100/report.rs"]
mod report;

use common::{Repo, git_at};
use paseo_git::{DiffTarget, GitService, GitServiceOptions, Worktree, WorktreeCheckout};
use report::Report;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

const COUNT: usize = 100;
const BASE: &str = "one\ntwo\nthree\n";

#[derive(Clone)]
struct Tree {
    path: PathBuf,
    branch: String,
    tip: String,
}

impl Tree {
    fn marker(&self) -> String {
        format!("{}.txt", self.branch)
    }

    fn check_row(&self, row: &Worktree) {
        assert_eq!(row.path, self.path);
        assert_eq!(row.head.as_ref(), Some(&self.tip));
        assert_eq!(row.branch, Some(format!("refs/heads/{}", self.branch)));
        assert!(!row.bare && !row.detached && row.locked.is_none() && row.prunable.is_none());
    }

    async fn create(&self, git: &GitService, main: &Path, existing: bool) {
        let name = self.branch.clone();
        let checkout = if existing {
            WorktreeCheckout::ExistingBranch { name }
        } else {
            WorktreeCheckout::NewBranch {
                name,
                start_point: Some("origin/main".into()),
            }
        };
        let row = git
            .create_worktree(main, &self.path, checkout)
            .await
            .unwrap();
        self.check_row(&row);
    }

    fn check_files(&self) {
        assert_eq!(
            fs::read_to_string(self.path.join("tracked.txt")).unwrap(),
            self.branch
        );
        assert_eq!(
            fs::read_to_string(self.path.join(self.marker())).unwrap(),
            self.branch
        );
        // Include ignored and hidden files. Only .git and two payloads belong here.
        assert!(self.path.join(".git").is_file());
        assert_eq!(
            fs::read_dir(&self.path).unwrap().count(),
            3,
            "{:?}",
            self.path
        );
    }

    async fn check(&self, git: &GitService, staged: bool) {
        self.check_files();
        let status = git.status(&self.path).await.unwrap();
        assert_eq!(status.branch.as_ref(), Some(&self.branch));
        assert_eq!(status.head.as_ref(), Some(&self.tip));
        assert!(!status.detached);
        if staged {
            let entries: BTreeMap<_, _> = status
                .entries
                .iter()
                .map(|e| (e.path.clone(), (e.index_status, e.worktree_status)))
                .collect();
            assert_eq!(status.entries.len(), 2);
            assert_eq!(entries[Path::new("tracked.txt")], ('M', '.'));
            assert_eq!(entries[Path::new(&self.marker())], ('A', '.'));
            let diff = git
                .diff_summary(&self.path, DiffTarget::Index)
                .await
                .unwrap();
            assert_eq!(
                (diff.files.len(), diff.additions, diff.deletions),
                (2, 2, 3)
            );
            let counts: BTreeMap<_, _> = diff
                .files
                .iter()
                .map(|e| (e.path.as_path(), (e.additions, e.deletions)))
                .collect();
            assert_eq!(counts[Path::new("tracked.txt")], (Some(1), Some(3)));
            assert_eq!(counts[Path::new(&self.marker())], (Some(1), Some(0)));
        } else {
            assert!(status.entries.is_empty());
        }
    }
}

async fn registry(report: &mut Report, repo: &Repo, git: &GitService, main: &Tree, trees: &[Tree]) {
    report.begin("list_and_compare");
    let rows = git.list_worktrees(&repo.path).await.unwrap();
    assert_eq!(rows.len(), trees.len() + 1);
    let by_path: BTreeMap<_, _> = rows.iter().map(|row| (&row.path, row)).collect();
    assert_eq!(by_path.len(), rows.len());
    let mut expected = Vec::new();
    for tree in std::iter::once(main).chain(trees) {
        tree.check_row(by_path[&tree.path]);
        expected.push(format!(
            "worktree {}\0HEAD {}\0branch refs/heads/{}",
            tree.path.display(),
            tree.tip,
            tree.branch
        ));
    }
    // NUL records keep the newline in the main repository's path intact.
    let output = repo.git(["worktree", "list", "--porcelain", "-z"]);
    let text = String::from_utf8(output.stdout).unwrap();
    let mut native: Vec<_> = text.split_terminator("\0\0").collect();
    native.sort_unstable();
    expected.sort_unstable();
    assert_eq!(native, expected);
    assert_eq!(
        fs::read_to_string(repo.path.join("tracked.txt")).unwrap(),
        BASE
    );
    assert!(repo.git(["status", "--porcelain"]).stdout.is_empty());
    assert_eq!(fs::read_dir(&repo.path).unwrap().count(), 2);
    report.passed(rows.len());
}

async fn recycle(report: &mut Report, repo: &Repo, git: &GitService, main: &Tree, trees: &[Tree]) {
    report
        .batch("archive", git, repo, trees, |tree, git, root| async move {
            git.archive_worktree(&root, &tree.path).await.unwrap();
            assert!(!tree.path.try_exists().unwrap());
        })
        .await;
    registry(report, repo, git, main, &[]).await;
    report.begin("verify_recycle");
    assert_eq!(fs::read_dir(repo.destination("trees")).unwrap().count(), 0);
    let admin = repo.path.join(".git/worktrees");
    assert!(!admin.try_exists().unwrap());
    recovery::assert_no_locks(repo.temp.path());
    let refs = git.branches(&repo.path).await.unwrap();
    let heads: BTreeMap<_, _> = refs
        .iter()
        .filter(|r| !r.is_remote)
        .map(|r| (&r.name, &r.head))
        .collect();
    assert_eq!(heads.len(), COUNT + 1);
    for tree in std::iter::once(main).chain(trees) {
        assert_eq!(heads[&tree.branch], &tree.tip);
    }
    assert_eq!(git.metrics().active_commands, 0);
    report.completed_recycles += 1;
    report.passed(1);
}

#[test]
fn hundred_worktrees_survive_interruption_and_reuse() {
    Report::run(lifecycle);
}

async fn lifecycle(report: &mut Report) {
    let repo = Repo::new();
    report.temp_root = Some(repo.temp.path().to_owned());
    let version = String::from_utf8(repo.git(["--version"]).stdout).unwrap();
    report.git_version = Some(version.trim().into());
    let bare = repo.destination("origin.git");
    repo.git(["init", "--bare", "-b", "main", bare.to_str().unwrap()]);
    repo.git(["remote", "add", "origin", bare.to_str().unwrap()]);
    repo.git(["push", "origin", "main"]);
    let seed = repo.git(["rev-parse", "main"]).stdout;
    assert_eq!(
        git_at(&bare, repo.temp.path(), ["rev-parse", "main"]).stdout,
        seed
    );
    let main = Tree {
        path: repo.path.clone(),
        branch: "main".into(),
        tip: String::from_utf8(seed.clone()).unwrap().trim().into(),
    };
    let options = GitServiceOptions {
        // Leave room for uneven cache shard distribution during a 100-key burst.
        max_cache_entries: 8192,
        git_program: common::script(
            &repo,
            "isolated-git",
            r#"export HOME="${0%/*}" XDG_CONFIG_HOME="${0%/*}"
exec git "$@""#,
        ),
        ..Default::default()
    };
    let git = GitService::new(options.clone()).unwrap();
    report.service = Some((git.clone(), options.clone()));
    let parent = repo.destination("trees");
    let destination = |i: usize| parent.join(format!("关联 树-{i:03}"));
    fs::create_dir(&parent).unwrap();
    let mut trees: Vec<_> = (0..COUNT)
        .map(|i| Tree {
            path: destination(i),
            branch: format!("topic-{i:03}"),
            tip: main.tip.clone(),
        })
        .collect();
    report.passed(1);
    report
        .batch(
            "create",
            &git,
            &repo,
            &trees,
            |tree, git, root| async move {
                tree.create(&git, &root, false).await;
                assert_eq!(
                    fs::read_to_string(tree.path.join("tracked.txt")).unwrap(),
                    BASE
                );
            },
        )
        .await;
    registry(report, &repo, &git, &main, &trees).await;

    report.native("stage", &repo, &trees, |repo, tree| {
        for name in ["tracked.txt", &tree.marker()] {
            fs::write(tree.path.join(name), &tree.branch).unwrap();
        }
        git_at(
            &tree.path,
            repo.temp.path(),
            ["add", "--", "tracked.txt", &tree.marker()],
        );
        assert_eq!(
            git_at(&tree.path, repo.temp.path(), ["show", ":tracked.txt"]).stdout,
            tree.branch.as_bytes()
        );
    });
    report
        .batch(
            "check_staged",
            &git,
            &repo,
            &trees,
            |tree, git, _| async move {
                tree.check(&git, true).await;
            },
        )
        .await;
    registry(report, &repo, &git, &main, &trees).await;
    report.native("commit", &repo, &trees, |repo, tree| {
        git_at(
            &tree.path,
            repo.temp.path(),
            ["commit", "-qm", &tree.branch],
        );
    });
    report.begin("verify_commit_tips");
    let output = repo.git([
        "for-each-ref",
        "--format=%(refname:short) %(objectname)",
        "refs/heads/topic-*",
    ]);
    let text = String::from_utf8(output.stdout).unwrap();
    let tips: BTreeMap<_, _> = text
        .lines()
        .map(|line| line.split_once(' ').unwrap())
        .collect();
    assert_eq!(tips.values().collect::<BTreeSet<_>>().len(), COUNT);
    for tree in &mut trees {
        tree.tip = tips[tree.branch.as_str()].into();
        git.invalidate(&tree.path).await.unwrap();
    }
    report.passed(tips.len());
    report
        .batch(
            "check_commit",
            &git,
            &repo,
            &trees,
            |tree, git, _| async move {
                tree.check(&git, false).await;
            },
        )
        .await;
    registry(report, &repo, &git, &main, &trees).await;
    report.begin("recover_index_lock");
    report.locked_checkout_exit =
        Some(recovery::interrupted_index(&repo, &git, &trees[0], &trees[1]).await);
    report.passed(1);
    report.begin("prune_preserve_locked_and_recreate");
    recovery::missing_tree(&repo, &git, &trees[2], &trees[3]).await;
    report.passed(1);
    registry(report, &repo, &git, &main, &trees).await;
    recycle(report, &repo, &git, &main, &trees).await;

    // Every path now belongs to a different branch. A stale path cache must fail here.
    for (i, tree) in trees.iter_mut().enumerate() {
        tree.path = destination((i + 1) % COUNT);
    }
    report
        .batch(
            "checkout",
            &git,
            &repo,
            &trees,
            |tree, git, root| async move {
                tree.create(&git, &root, true).await;
            },
        )
        .await;
    registry(report, &repo, &git, &main, &trees).await;
    report
        .batch(
            "check_checkout",
            &git,
            &repo,
            &trees,
            |tree, git, _| async move {
                tree.check(&git, false).await;
            },
        )
        .await;
    recycle(report, &repo, &git, &main, &trees).await;
    report.begin("teardown");
    assert_eq!(report.completed_recycles, 2);
    assert_eq!(
        git_at(&bare, repo.temp.path(), ["rev-parse", "main"]).stdout,
        seed
    );
    let metrics = git.metrics();
    assert!((2..=options.max_concurrency).contains(&metrics.peak_commands));
    assert!(metrics.cache_entries <= options.max_cache_entries);
    assert!(metrics.path_cache_entries <= options.max_cache_entries);
    let home = repo.temp.path().to_owned();
    repo.temp.close().unwrap();
    assert!(!home.try_exists().unwrap());
    report.passed(1);
}
