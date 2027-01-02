//! RP-17B: intent-to-add and assume-unchanged belong to one linked index.
mod common;
#[path = "index_intent/oracle.rs"]
mod oracle;

use common::Repo;
use oracle::{Snapshot, expect_fatal, git};
use paseo_git::{DiffSummary, GitService, GitServiceOptions};
use std::{fs, io::Write, path::PathBuf, time::Duration};

const NEW: &str = "intent\t新增 文件\n.txt";
const TRACKED: &str = "tracked.txt";

struct Tree<'a> {
    service: &'a GitService,
    root: PathBuf,
    last: Snapshot,
}

impl<'a> Tree<'a> {
    async fn linked(repo: &Repo, service: &'a GitService, branch: &str, text: &str) -> Self {
        let root = repo.destination(branch);
        git(
            &repo.path,
            &[
                "worktree",
                "add",
                "-b",
                branch,
                root.to_str().unwrap(),
                "HEAD",
            ],
        );
        fs::write(root.join(NEW), text).unwrap();
        let last = Snapshot::native(&root);
        assert_eq!(last.xy(NEW), Some(('?', '?')));
        service.invalidate(&root).await.unwrap();
        let status = service.status(&root).await.unwrap();
        last.check(service, &root, &status, "untracked").await;
        assert_eq!(last, Snapshot::native(&root));
        Self {
            service,
            root,
            last,
        }
    }

    async fn check_pair(&self, sibling: &Tree<'_>, expected: &Snapshot, step: &str) {
        self.service.invalidate(&self.root).await.unwrap();
        let before = self.service.metrics().git_commands;
        // Wait for both reads before checking either result or releasing a held lock.
        let (fresh, cached) = tokio::join!(
            self.service.status(&self.root),
            self.service.status(&sibling.root),
        );
        let (fresh, cached) = (fresh.unwrap(), cached.unwrap());
        assert_eq!(
            self.service.metrics().git_commands - before,
            1,
            "{step}: status"
        );
        expected.check(self.service, &self.root, &fresh, step).await;

        // A sibling reload could return the same values and mask a broad eviction.
        let commands = self.service.metrics().git_commands;
        sibling
            .last
            .check(self.service, &sibling.root, &cached, step)
            .await;
        assert_eq!(self.service.metrics().git_commands, commands, "{step}");
        assert_eq!(self.service.metrics().active_commands, 0, "{step}");
        assert_eq!(
            sibling.last,
            Snapshot::native(&sibling.root),
            "{step}: sibling"
        );
        assert_eq!(
            expected,
            &Snapshot::native(&self.root),
            "{step}: changed tree"
        );
    }

    async fn refresh(&mut self, sibling: &Tree<'_>, step: &str) -> &Snapshot {
        let next = Snapshot::native(&self.root);
        self.check_pair(sibling, &next, step).await;
        self.last = next;
        &self.last
    }

    async fn rejected(&self, sibling: &Tree<'_>, args: &[&str], reason: &str) {
        expect_fatal(&self.root, args, reason);
        assert_eq!(
            self.last,
            Snapshot::native(&self.root),
            "git {args:?} rollback"
        );
        self.check_pair(sibling, &self.last, reason).await;
    }
}

async fn locked_intent(left: &Tree<'_>, right: &Tree<'_>) {
    let repo = left.service.probe(&left.root).await.unwrap();
    let home = left.root.parent().unwrap().canonicalize().unwrap();
    assert!(repo.is_linked_worktree && repo.git_dir.starts_with(home));
    // Exclusive creation, automatic cleanup on unwind. Never remove a pre-existing lock.
    let mut lock = tempfile::Builder::new()
        .prefix("index.lock")
        .rand_bytes(0)
        .tempfile_in(&repo.git_dir)
        .unwrap();
    lock.write_all(b"held").unwrap();
    left.rejected(right, &["add", "--", NEW], "index.lock")
        .await;
    assert_eq!(fs::read(lock.path()).unwrap(), b"held");
    lock.close().unwrap();
}

fn assert_intent(snapshot: &Snapshot, lines: u64) {
    assert_eq!(snapshot.xy(NEW), Some(('.', 'A')));
    assert_eq!(snapshot.staged, DiffSummary::default());
    assert_eq!(snapshot.unstaged.additions, lines);
    assert_eq!(snapshot.head, snapshot.unstaged);
}

async fn intent_to_add(left: &mut Tree<'_>, right: &mut Tree<'_>) {
    git(&left.root, &["add", "-N", "--", NEW]);
    assert_intent(left.refresh(right, "left intent").await, 1);
    git(&right.root, &["add", "-N", "--", NEW]);
    assert_intent(right.refresh(left, "right intent").await, 3);

    let edited = "left\nsecond line\n";
    fs::write(left.root.join(NEW), edited).unwrap();
    assert_intent(left.refresh(right, "edit intent").await, 2);
    let blob = format!(":{NEW}");
    assert_eq!(git(&left.root, &["cat-file", "blob", &blob]), "");

    locked_intent(left, right).await;
    git(&left.root, &["add", "--", NEW]);
    let staged = left.refresh(right, "stage real contents").await;
    assert_eq!(staged.xy(NEW), Some(('A', '.')));
    assert_eq!(staged.staged.additions, 2);
    assert_eq!(staged.unstaged, DiffSummary::default());
    assert_eq!(staged.head, staged.staged);
    assert_eq!(git(&left.root, &["cat-file", "blob", &blob]), edited);

    git(&right.root, &["restore", "--staged", "--", NEW]);
    let withdrawn = right.refresh(left, "withdraw intent").await;
    assert_eq!(withdrawn.xy(NEW), Some(('?', '?')));
    assert_eq!(withdrawn.staged, DiffSummary::default());
    assert_eq!(withdrawn.unstaged, DiffSummary::default());
    assert_eq!(withdrawn.head, DiffSummary::default());
}

async fn assume_unchanged(left: &mut Tree<'_>, right: &mut Tree<'_>) {
    // A failure on the second path must not leave the first one marked.
    left.rejected(
        right,
        &[
            "update-index",
            "--assume-unchanged",
            "--",
            TRACKED,
            "missing.txt",
        ],
        "missing.txt",
    )
    .await;

    // Keep the staged addition on the left so HEAD and both partial diffs
    // diverge once the previously hidden edit becomes visible.
    git(
        &left.root,
        &["update-index", "--assume-unchanged", "--", TRACKED],
    );
    let marked = left.refresh(right, "mark tracked file").await;
    assert_eq!(marked.tracked_tag(), 'h');
    assert_eq!(marked.xy(TRACKED), None);

    fs::write(left.root.join(TRACKED), "left replacement\n").unwrap();
    let hidden = left.refresh(right, "edit marked file").await;
    assert_eq!(hidden.tracked_tag(), 'h');
    assert_eq!(hidden.xy(TRACKED), None);
    assert_eq!(hidden.unstaged, DiffSummary::default());
    assert_eq!(hidden.head, hidden.staged);

    fs::write(right.root.join(TRACKED), "one\ntwo\nthree\nright\n").unwrap();
    let visible = right.refresh(left, "edit unmarked sibling").await;
    assert_eq!(visible.tracked_tag(), 'H');
    assert_eq!(visible.xy(TRACKED), Some(('.', 'M')));
    assert_eq!(visible.unstaged.additions, 1);
    assert_eq!(visible.head, visible.unstaged);

    git(
        &left.root,
        &["update-index", "--no-assume-unchanged", "--", TRACKED],
    );
    let revealed = left.refresh(right, "clear mark without rewriting").await;
    assert_eq!(revealed.tracked_tag(), 'H');
    assert_eq!(revealed.xy(TRACKED), Some(('.', 'M')));
    assert_eq!(revealed.unstaged.additions, 1);
    assert_eq!(revealed.unstaged.deletions, 3);
    assert_eq!(revealed.staged.additions, 2);
    assert_eq!(revealed.head.files.len(), 2);
}

#[tokio::test]
async fn special_index_states_stay_local_to_linked_worktrees() {
    let repo = Repo::new();
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        ..Default::default()
    })
    .unwrap();
    let mut left = Tree::linked(&repo, &service, "left", "left\n").await;
    let mut right = Tree::linked(&repo, &service, "right", "right\nhas\nthree\n").await;
    intent_to_add(&mut left, &mut right).await;
    assume_unchanged(&mut left, &mut right).await;
}
