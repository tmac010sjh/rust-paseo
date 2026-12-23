//! Differential checks against native Git in three worktrees sharing one HEAD.
mod common;

use common::{Repo, git_at};
use paseo_git::{
    DiffEntry, DiffSummary, DiffTarget, GitService, GitServiceOptions, Status, StatusEntry,
    StatusKind,
};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::Barrier,
    thread,
    time::Duration,
};

const OLD: &str = "旧 名\n原件\t.txt";
const EDIT: &str = "中文\t暂存\n再编辑.txt";
const BINARY: &str = "数据\n二进制.bin";
const ORIGINAL: &[u8] = b"base\0bytes";
const EXTRA: &str = " 新增\t文件\n";

// Use porcelain v1, not the service's v2 format. In -z mode the destination
// comes first and neither whitespace nor newlines delimit paths.
fn porcelain(output: &str, head: &str) -> Status {
    let mut records = output.split_terminator('\0');
    let branch = records.next().unwrap().strip_prefix("## ").unwrap();
    let mut status = Status {
        branch: Some(branch.into()),
        head: Some(head.trim_end().into()),
        ..Status::default()
    };
    while let Some(record) = records.next() {
        let (xy, rest) = record.split_at(2);
        let path = rest.strip_prefix(' ').unwrap();
        let code = |c: u8| if c == b' ' { '.' } else { char::from(c) };
        let (kind, original_path) = match xy {
            "??" => (StatusKind::Untracked, None),
            xy if xy.starts_with('R') => {
                (StatusKind::Renamed, Some(records.next().unwrap().into()))
            }
            _ => (StatusKind::Tracked, None),
        };
        status.entries.push(StatusEntry {
            path: path.into(),
            original_path,
            index_status: code(xy.as_bytes()[0]),
            worktree_status: code(xy.as_bytes()[1]),
            kind,
            submodule: "N...".into(),
        });
    }
    status
}

fn numstat(output: &str) -> DiffSummary {
    let mut records = output.split_terminator('\0');
    let mut summary = DiffSummary::default();
    while let Some(record) = records.next() {
        let (added, rest) = record.split_once('\t').unwrap();
        let (removed, path) = rest.split_once('\t').unwrap();
        // Unlike status, a rename has an empty field, then source and destination.
        let (original_path, path) = if path.is_empty() {
            (
                Some(records.next().unwrap().into()),
                records.next().unwrap(),
            )
        } else {
            (None, path)
        };
        let (additions, deletions) = if (added, removed) == ("-", "-") {
            summary.binary_files += 1;
            (None, None)
        } else {
            let added = added.parse::<u64>().unwrap();
            let removed = removed.parse::<u64>().unwrap();
            summary.additions += added;
            summary.deletions += removed;
            (Some(added), Some(removed))
        };
        summary.files.push(DiffEntry {
            path: path.into(),
            original_path,
            additions,
            deletions,
        });
    }
    summary
}

struct Expected {
    status: Status,
    working: DiffSummary,
    index: DiffSummary,
    head: DiffSummary,
}

impl Expected {
    fn from_git(tree: &Path, home: &Path) -> Self {
        let git = |args: &[&str]| String::from_utf8(git_at(tree, home, args).stdout).unwrap();
        let status = porcelain(
            &git(&["status", "--porcelain=v1", "-z", "-b", "-uall", "--renames"]),
            &git(&["rev-parse", "HEAD"]),
        );
        assert!(
            status
                .entries
                .iter()
                .any(|e| e.original_path.as_deref() == Some(Path::new(OLD)))
        );
        assert!(status.entries.iter().any(
            |e| e.path == Path::new(EDIT) && (e.index_status, e.worktree_status) == ('M', 'M')
        ));
        let diff = |command, args: &[&str]| {
            let mut argv = vec![command, "--numstat", "-z", "-M"];
            argv.extend_from_slice(args);
            argv.push("--");
            numstat(&git(&argv))
        };
        Self {
            status,
            working: diff("diff-files", &[]),
            index: diff("diff-index", &["--cached", "HEAD"]),
            // Uncached diff-index can report a stat-only change even when the
            // working binary is byte-for-byte identical to the HEAD blob.
            head: diff("diff", &["HEAD"]),
        }
    }

    async fn check(&self, service: &GitService, tree: &Path) {
        let (status, working, index, head) = tokio::try_join!(
            service.status(tree),
            service.diff_summary(tree, DiffTarget::WorkingTree),
            service.diff_summary(tree, DiffTarget::Index),
            service.diff_summary(tree, DiffTarget::Head),
        )
        .unwrap();
        assert_eq!(*status, self.status, "status {tree:?}");
        assert_eq!(*working, self.working, "working tree {tree:?}");
        assert_eq!(*index, self.index, "index {tree:?}");
        assert_eq!(*head, self.head, "HEAD {tree:?}");
    }
}

fn edit_all(trees: &[PathBuf], edit: impl Fn(&Path, usize) + Sync) {
    let start = Barrier::new(trees.len());
    thread::scope(|scope| {
        for (i, tree) in trees.iter().enumerate() {
            let (start, edit) = (&start, &edit);
            scope.spawn(move || {
                start.wait();
                edit(tree, i);
            });
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn special_paths_across_linked_worktrees_and_targeted_invalidation() {
    let repo = Repo::unborn();
    let home = repo.temp.path();
    repo.write(OLD, "rename only\n");
    repo.write(EDIT, "original line\n");
    repo.write(BINARY, ORIGINAL);
    repo.git(["add", "--all"]);
    repo.git(["commit", "-m", "shared base"]);
    let linked = |branch: &str| {
        let tree = repo.destination(&format!("工作树 {branch}"));
        repo.git([
            "worktree",
            "add",
            "-b",
            branch,
            tree.to_str().unwrap(),
            "HEAD",
        ]);
        tree
    };
    let trees = [repo.path.clone(), linked("left"), linked("right")];
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        max_cache_entries: 1024,
        ..Default::default()
    })
    .unwrap();

    // Distinct destinations and line counts expose cross-tree cache keys even
    // when all branches start at the same commit and edit the same files.
    edit_all(&trees, |tree, i| {
        git_at(tree, home, ["mv", "--", OLD, &format!("新\t名 {i}\n.txt")]);
        fs::write(tree.join(EDIT), "stage\n".repeat(i + 2)).unwrap();
        git_at(tree, home, ["add", "--", EDIT]);
        fs::write(tree.join(EDIT), "second\n".repeat(i + 3)).unwrap();
        fs::write(tree.join(BINARY), b"changed\0bytes").unwrap();
        fs::write(tree.join(EXTRA), "untracked\n").unwrap();
    });
    let before = trees.each_ref().map(|tree| Expected::from_git(tree, home));
    let prime = |i: usize| before[i].check(&service, &trees[i]);
    tokio::join!(prime(0), prime(1), prime(2));

    // Promote the old working copy (including the untracked path) to the index.
    // Restoring just the binary cancels it against HEAD but not against the index.
    edit_all(&trees, |tree, i| {
        git_at(tree, home, ["add", "--all"]);
        fs::write(tree.join(EDIT), "third edit\n".repeat(i + 4)).unwrap();
        fs::write(tree.join(BINARY), ORIGINAL).unwrap();
    });
    for (tree, old) in trees.iter().zip(before) {
        let new = Expected::from_git(tree, home);
        assert_ne!(old.status, new.status);
        assert_ne!(old.working, new.working);
        assert_ne!(old.index, new.index);
        assert_ne!(old.head, new.head);
        assert_eq!((old.head.binary_files, new.head.binary_files), (1, 0));

        // Invalidating an earlier sibling must not have evicted this tree.
        let commands = service.metrics().git_commands;
        old.check(&service, tree).await;
        assert_eq!(service.metrics().git_commands, commands, "cache {tree:?}");
        service.invalidate(tree).await.unwrap();
        new.check(&service, tree).await;
    }
}
