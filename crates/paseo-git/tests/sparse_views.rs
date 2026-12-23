//! RP-7Q: real sparse-checkout changes must stay local to one linked worktree.
use paseo_git::{
    DiffEntry, DiffSummary, DiffTarget, GitService, GitServiceOptions, Status, StatusEntry,
    StatusKind,
};
use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{process::Command, time::timeout};

const CONES: [&str; 4] = ["alpha", "beta", "gamma", "omitted"];
const TRACKED: &str = "nested/tracked.txt";
const COMMAND_LIMIT: Duration = Duration::from_secs(5);

// Run only at sibling roots under the temporary HOME. Unlike a timeout around
// spawn_blocking, dropping this future also stops a stalled worktree removal.
async fn git(root: &Path, args: &[&str]) -> String {
    let output = timeout(
        COMMAND_LIMIT,
        Command::new(GitServiceOptions::default().git_program)
            .current_dir(root)
            .env_clear()
            .env("HOME", root.parent().unwrap())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("LC_ALL", "C")
            .args(["-c", "core.hooksPath=/dev/null"])
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .unwrap_or_else(|_| panic!("git {args:?} timed out in {root:?}"))
    .unwrap();
    assert!(
        output.status.success(),
        "git {args:?} in {root:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
    status: Status,
    working: DiffSummary,
    index: DiffSummary,
    head: DiffSummary,
}

async fn read(service: &GitService, cwd: &Path) -> Snapshot {
    let (status, working, index, head) = tokio::try_join!(
        service.status(cwd),
        service.diff_summary(cwd, DiffTarget::WorkingTree),
        service.diff_summary(cwd, DiffTarget::Index),
        service.diff_summary(cwd, DiffTarget::Head),
    )
    .unwrap();
    Snapshot {
        status: (*status).clone(),
        working: (*working).clone(),
        index: (*index).clone(),
        head: (*head).clone(),
    }
}

// The fixture has only text edits, no renames or submodules. Read porcelain v1
// rather than sharing the service's porcelain v2 parser.
async fn native_status(root: &Path) -> Status {
    let output = git(root, &["status", "--porcelain=v1", "-b", "-z", "-uall"]).await;
    let mut records = output.split_terminator('\0');
    let branch = records.next().unwrap().strip_prefix("## ").unwrap();
    let head = git(root, &["rev-parse", "HEAD"]).await;
    let mut status = Status {
        branch: Some(branch.into()),
        head: Some(head.trim_end().into()),
        ..Status::default()
    };
    for record in records {
        let (xy, rest) = record.split_at(2);
        let code = |c: u8| if c == b' ' { '.' } else { char::from(c) };
        status.entries.push(StatusEntry {
            path: rest.strip_prefix(' ').unwrap().into(),
            original_path: None,
            index_status: code(xy.as_bytes()[0]),
            worktree_status: code(xy.as_bytes()[1]),
            kind: if xy == "??" {
                StatusKind::Untracked
            } else {
                StatusKind::Tracked
            },
            submodule: "N...".into(),
        });
    }
    status
}

fn numstat(output: &str) -> DiffSummary {
    let mut summary = DiffSummary::default();
    for record in output.split_terminator('\0') {
        let (added, rest) = record.split_once('\t').unwrap();
        let (removed, path) = rest.split_once('\t').unwrap();
        let additions = added.parse::<u64>().unwrap();
        let deletions = removed.parse::<u64>().unwrap();
        summary.additions += additions;
        summary.deletions += deletions;
        summary.files.push(DiffEntry {
            path: path.into(),
            original_path: None,
            additions: Some(additions),
            deletions: Some(deletions),
        });
    }
    summary
}

struct View<'a> {
    service: &'a GitService,
    root: PathBuf,
    cone: &'static str,
    cached: Snapshot,
}

impl<'a> View<'a> {
    async fn linked(
        service: &'a GitService,
        main: &Path,
        branch: &str,
        cone: &'static str,
    ) -> Self {
        let root = main.with_file_name(format!("sparse {branch}"));
        git(
            main,
            &[
                "worktree",
                "add",
                "-b",
                branch,
                root.to_str().unwrap(),
                "HEAD",
            ],
        )
        .await;
        git(&root, &["sparse-checkout", "set", "--cone", cone]).await;
        let cached = read(service, &root).await;
        let view = Self {
            service,
            root,
            cone,
            cached,
        };
        assert_eq!(view.cached, view.native().await);
        assert!(!view.cached.status.is_dirty());
        view
    }

    async fn native(&self) -> Snapshot {
        let root = &self.root;
        assert_eq!(
            git(root, &["sparse-checkout", "list"]).await.trim_end(),
            self.cone
        );
        for dir in CONES {
            let file = root.join(dir).join(TRACKED);
            assert_eq!(file.try_exists().unwrap(), dir == self.cone, "{file:?}");
        }
        let snapshot = Snapshot {
            status: native_status(root).await,
            working: numstat(&git(root, &["diff-files", "--numstat", "-z", "--"]).await),
            index: numstat(
                &git(
                    root,
                    &["diff-index", "--cached", "--numstat", "-z", "HEAD", "--"],
                )
                .await,
            ),
            head: numstat(&git(root, &["diff", "--numstat", "-z", "HEAD", "--"]).await),
        };
        // Missing skip-worktree paths are not deletions in *any* view.
        for entry in &snapshot.status.entries {
            assert!(entry.path.starts_with(self.cone), "{root:?}: {entry:?}");
        }
        for diff in [&snapshot.working, &snapshot.index, &snapshot.head] {
            for file in &diff.files {
                assert!(file.path.starts_with(self.cone), "{root:?}: {file:?}");
            }
        }
        snapshot
    }

    async fn assert_cached(&self) {
        let commands = self.service.metrics().git_commands;
        let actual = read(self.service, &self.root.join(self.cone)).await;
        assert_eq!(actual, self.cached, "cached view of {:?}", self.root);
        assert_eq!(self.service.metrics().git_commands, commands);
    }

    async fn refresh(&mut self, neighbor: &Self) {
        let expected = self.native().await;
        // The CLI sees external changes immediately. The service should still
        // serve the previous root snapshot even from a newly materialized cone.
        self.assert_cached().await;
        self.service
            .invalidate(self.root.join(self.cone))
            .await
            .unwrap();
        let commands = self.service.metrics().git_commands;
        self.cached = read(self.service, &self.root).await;
        assert!(self.service.metrics().git_commands > commands);
        assert_eq!(self.cached, expected, "refreshed view of {:?}", self.root);

        // Check disk and cache independently: a sibling reload with identical
        // contents would otherwise hide an overly broad invalidation.
        neighbor.assert_cached().await;
        assert_eq!(
            neighbor.native().await,
            neighbor.cached,
            "neighbor {:?}",
            neighbor.root
        );
    }

    async fn switch_and_stage(&mut self, cone: &'static str, neighbor: &Self) {
        git(&self.root, &["sparse-checkout", "set", "--cone", cone]).await;
        self.cone = cone;
        self.refresh(neighbor).await;
        assert!(!self.cached.status.is_dirty());

        let path = format!("{cone}/{TRACKED}");
        fs::write(self.root.join(&path), "staged\n").unwrap();
        git(&self.root, &["add", "--", &path]).await;
        self.refresh(neighbor).await;
        assert_eq!(self.cached.status.entries.len(), 1);
        let entry = &self.cached.status.entries[0];
        assert_eq!((entry.index_status, entry.worktree_status), ('M', '.'));
        assert!(self.cached.working.files.is_empty());
        assert_eq!(self.cached.index.files.len(), 1);
        assert_eq!(self.cached.head, self.cached.index);
    }

    async fn edit(&mut self, neighbor: &Self) {
        let dir = self.root.join(self.cone);
        fs::write(dir.join(TRACKED), "staged\nworking\nmore\n").unwrap();
        fs::write(dir.join("new.txt"), "untracked\n").unwrap();
        self.refresh(neighbor).await;
        let entries = &self.cached.status.entries;
        assert_eq!(entries.len(), 2);
        assert_eq!(
            (entries[0].index_status, entries[0].worktree_status),
            ('M', 'M')
        );
        assert_eq!(entries[1].kind, StatusKind::Untracked);
        assert_eq!(self.cached.working.additions, 2);
        assert_eq!(self.cached.index.additions, 1);
        assert_eq!(self.cached.head.additions, 3);
    }
}

#[tokio::test]
async fn sparse_linked_worktrees_keep_status_and_diff_isolated() {
    let home = tempfile::tempdir().unwrap();
    let main = home.path().join("main");
    fs::create_dir(&main).unwrap();
    git(&main, &["init", "-b", "main"]).await;
    for cone in CONES {
        let file = main.join(cone).join(TRACKED);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(file, format!("{cone} base\n")).unwrap();
    }
    git(&main, &["add", "--all"]).await;
    git(
        &main,
        &[
            "-c",
            "user.name=Sparse Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-m",
            "base",
        ],
    )
    .await;
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        command_timeout: COMMAND_LIMIT,
        ..Default::default()
    })
    .unwrap();
    let mut left = View::linked(&service, &main, "left", "alpha").await;
    let mut right = View::linked(&service, &main, "right", "beta").await;
    left.switch_and_stage("gamma", &right).await;
    right.switch_and_stage("alpha", &left).await;
    left.edit(&right).await;
    right.edit(&left).await;
    assert_eq!(service.metrics().active_commands, 0);

    // Serialize writes to the shared registry, including cleanup of dirty trees.
    for view in [left, right] {
        git(
            &main,
            &[
                "worktree",
                "remove",
                "--force",
                "--",
                view.root.to_str().unwrap(),
            ],
        )
        .await;
        assert!(!view.root.try_exists().unwrap());
    }
    home.close().unwrap();
}
