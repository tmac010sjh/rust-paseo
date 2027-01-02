use super::{
    common::{Repo, git_at},
    oracle,
};
use paseo_git::{DiffSummary, DiffTarget, GitService, GitServiceOptions, Status, StatusKind};
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

pub(super) const TRACKED: &str = "nested/已跟踪 文件.log";

pub(super) struct Fixture {
    repo: Repo,
    pub left: PathBuf,
    pub right: PathBuf,
    pub info: PathBuf,
    pub excludes: PathBuf,
    pub service: GitService,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Views {
    status: Arc<Status>,
    pub working: Arc<DiffSummary>,
    pub index: Arc<DiffSummary>,
    pub head: Arc<DiffSummary>,
}

impl Views {
    async fn read(service: &GitService, root: &Path) -> paseo_git::Result<Self> {
        let (status, working, index, head) = tokio::join!(
            service.status(root),
            service.diff_summary(root, DiffTarget::WorkingTree),
            service.diff_summary(root, DiffTarget::Index),
            service.diff_summary(root, DiffTarget::Head),
        );
        // Even in the status overflow case, all three diffs must succeed.
        Ok(Self {
            working: working?,
            index: index?,
            head: head?,
            status: status?,
        })
    }

    pub fn assert_xy(&self, path: &str, expected: &str) {
        let xy = self
            .status
            .entries
            .iter()
            .find(|e| e.path == Path::new(path))
            .map(|e| format!("{}{}", e.index_status, e.worktree_status));
        assert_eq!(xy.as_deref(), Some(expected), "{path:?}");
    }

    fn assert_visible(&self, root: &Path, step: &str, visible: &[&str]) {
        let untracked: BTreeSet<_> = self
            .status
            .entries
            .iter()
            .filter(|e| e.kind == StatusKind::Untracked)
            .map(|e| e.path.as_path())
            .collect();
        assert_eq!(
            untracked,
            visible.iter().map(Path::new).collect(),
            "{step} in {root:?}"
        );
    }

    fn verify_native(&self, root: &Path, step: &str) {
        assert_eq!(*self.status, oracle::status(root), "{step} in {root:?}");
        for (target, actual) in [
            (DiffTarget::WorkingTree, &self.working),
            (DiffTarget::Index, &self.index),
            (DiffTarget::Head, &self.head),
        ] {
            assert_eq!(
                **actual,
                oracle::diff(root, target),
                "{step} {target:?} in {root:?}"
            );
        }
    }

    fn assert_cached(&self, previous: &Self, step: &str) {
        assert!(
            Arc::ptr_eq(&self.status, &previous.status),
            "{step}: status"
        );
        assert!(
            Arc::ptr_eq(&self.working, &previous.working),
            "{step}: working tree"
        );
        assert!(Arc::ptr_eq(&self.index, &previous.index), "{step}: index");
        assert!(Arc::ptr_eq(&self.head, &previous.head), "{step}: HEAD");
    }
}

impl Fixture {
    pub fn new(options: GitServiceOptions) -> Self {
        let repo = Repo::unborn();
        let home = repo.temp.path().canonicalize().unwrap();
        let excludes = home.join("fixture excludes");
        fs::write(&excludes, "").unwrap();
        repo.git([
            "config",
            "--local",
            "core.excludesFile",
            excludes.to_str().unwrap(),
        ]);
        repo.git(["config", "--local", "core.attributesFile", "/dev/null"]);
        fs::create_dir(repo.path.join("nested")).unwrap();
        repo.write(".gitignore", "");
        repo.write("nested/.gitignore", "");
        repo.write(TRACKED, "base\n");
        repo.git(["add", "--", "."]);
        repo.git(["commit", "-m", "baseline"]);

        let [left, right] = ["left", "right"].map(|branch| {
            let root = home.join(branch);
            repo.git([
                "worktree",
                "add",
                "-b",
                branch,
                root.to_str().unwrap(),
                "HEAD",
            ]);
            root
        });
        // Resolve from each linked root before touching the shared file.
        // The seed repository's path contains an embedded newline.
        let [info, peer_info] = [&left, &right].map(|root| {
            let configured = git_at(
                root,
                &home,
                ["config", "--local", "--path", "--get", "core.excludesFile"],
            );
            assert_eq!(
                String::from_utf8(configured.stdout).unwrap().trim_end(),
                excludes.to_str().unwrap()
            );
            let output = git_at(root, &home, ["rev-parse", "--git-path", "info/exclude"]);
            let path = String::from_utf8(output.stdout).unwrap();
            root.join(path.trim_end())
        });
        assert_eq!(info, peer_info);
        assert_eq!(
            info,
            repo.path.canonicalize().unwrap().join(".git/info/exclude")
        );
        fs::create_dir_all(info.parent().unwrap()).unwrap();
        fs::write(&info, "").unwrap();

        let service = GitService::new(GitServiceOptions {
            cache_ttl: Duration::from_secs(300),
            ..options
        })
        .unwrap();
        Self {
            repo,
            left,
            right,
            info,
            excludes,
            service,
        }
    }

    pub fn stage_left(&self, path: &str) {
        git_at(&self.left, self.repo.temp.path(), ["add", "--", path]);
    }

    pub fn populate(&self, paths: &[&str]) {
        for root in [&self.left, &self.right] {
            for path in paths {
                fs::write(root.join(path), "untracked\n").unwrap();
            }
        }
        fs::write(self.left.join(TRACKED), "base\nstaged\n").unwrap();
        self.stage_left(TRACKED);
        fs::write(self.left.join(TRACKED), "base\nstaged\nmore\nagain\n").unwrap();
        fs::write(self.right.join(TRACKED), "base\nright\n").unwrap();
    }

    async fn read_pair(&self, step: &str, commands: u64) -> [paseo_git::Result<Views>; 2] {
        let before = self.service.metrics().git_commands;
        // Counters belong to the service. Drain both trees before inspecting
        // any result or dropping a lock held by the caller.
        let (left, right) = tokio::join!(
            Views::read(&self.service, &self.left),
            Views::read(&self.service, &self.right),
        );
        let after = self.service.metrics();
        assert_eq!(after.active_commands, 0, "{step}");
        assert_eq!(after.git_commands - before, commands, "{step}");
        [left, right]
    }

    async fn check_pair(&self, step: &str, commands: u64) -> [paseo_git::Result<Views>; 2] {
        let views = self.read_pair(step, commands).await;
        assert_eq!(self.read_pair(step, 0).await, views, "hot {step}");
        views
    }

    pub async fn refresh_both(&self, step: &str, visible: &[&str]) -> [Views; 2] {
        self.service.invalidate(&self.left).await.unwrap();
        self.service.invalidate(&self.right).await.unwrap();
        let views = self.check_pair(step, 8).await.map(Result::unwrap);
        for (root, view) in [&self.left, &self.right].into_iter().zip(&views) {
            view.verify_native(root, step);
            view.assert_visible(root, step, visible);
        }
        views
    }

    pub async fn after_left_change(&self, step: &str, sibling: &Views) -> paseo_git::Result<Views> {
        self.service.invalidate(&self.left).await.unwrap();
        let [changed, cached] = self.check_pair(step, 4).await;
        let cached = cached.unwrap();
        cached.assert_cached(sibling, step);
        cached.verify_native(&self.right, step);
        changed
    }

    pub async fn refresh_left(&self, step: &str, visible: &[&str], sibling: &Views) -> Views {
        let changed = self.after_left_change(step, sibling).await.unwrap();
        changed.verify_native(&self.left, step);
        changed.assert_visible(&self.left, step, visible);
        changed
    }
}
