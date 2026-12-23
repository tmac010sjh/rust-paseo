use crate::{git, run};
use paseo_git::{
    DiffEntry, DiffSummary, DiffTarget, GitError, GitService, Repository, Status, StatusEntry,
    StatusKind,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};

// Keep fields separate so a stale diff cannot hide behind a fresh branch or
// a root path that (by design) never changes. Keys are ordered for diagnostics.
pub type View = BTreeMap<&'static str, Value>;

fn view(
    repo: &Repository,
    branch: Option<&str>,
    index: &Path,
    status: &Status,
    diffs: [&DiffSummary; 3],
) -> View {
    BTreeMap::from([
        ("root", json!(repo.root)),
        ("git_dir", json!(repo.git_dir)),
        ("common_dir", json!(repo.common_dir)),
        ("linked", json!(repo.is_linked_worktree)),
        ("branch", json!(branch)),
        ("head", json!(status.head)),
        ("status.branch", json!(status.branch)),
        ("status.detached", json!(status.detached)),
        ("status.entries", json!(status.entries)),
        ("index", json!(index)),
        ("diff.index", json!(diffs[0])),
        ("diff.worktree", json!(diffs[1])),
        ("diff.head", json!(diffs[2])),
    ])
}

pub async fn read(service: &GitService, path: &Path) -> paseo_git::Result<View> {
    let repo = service.probe(path).await?;
    let branch = service.current_branch(path).await?;
    let status = service.status(path).await?;
    let staged = service.diff_summary(path, DiffTarget::Index).await?;
    let unstaged = service.diff_summary(path, DiffTarget::WorkingTree).await?;
    let head = service.diff_summary(path, DiffTarget::Head).await?;
    Ok(view(
        &repo,
        branch.as_deref(),
        &repo.git_dir.join("index"),
        &status,
        [&staged, &unstaged, &head],
    ))
}

// This fixture has zero or one changed tracked text file. Compare per-file
// names and counts as well as all totals, not just the number of files.
async fn diff(path: &Path, target: &[&str]) -> DiffSummary {
    let mut args = vec!["diff", "--numstat", "-z"];
    args.extend_from_slice(target);
    args.push("--");
    let raw = git(path, &args).await;
    let mut summary = DiffSummary::default();
    for record in raw.split_terminator('\0') {
        let mut fields = record.splitn(3, '\t');
        let added: u64 = fields.next().unwrap().parse().unwrap();
        let deleted: u64 = fields.next().unwrap().parse().unwrap();
        summary.additions += added;
        summary.deletions += deleted;
        summary.files.push(DiffEntry {
            path: fields.next().unwrap().into(),
            original_path: None,
            additions: Some(added),
            deletions: Some(deleted),
        });
    }
    summary
}

pub async fn native(path: &Path, branch: &str, lines: usize, main: &Path) -> View {
    let raw = git(
        path,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--absolute-git-dir",
            "--git-common-dir",
            "--git-path",
            "index",
            "HEAD",
        ],
    )
    .await;
    let fields: Vec<_> = raw.lines().collect();
    let [root, dir, common, index, head] = fields.as_slice() else {
        panic!("{path:?}: {raw:?}")
    };
    let repo = Repository {
        root: root.into(),
        git_dir: dir.into(),
        common_dir: common.into(),
        is_linked_worktree: dir != common,
    };
    assert_eq!(repo.root, path);
    assert_eq!(repo.common_dir, main.join(".git"));
    assert_eq!(repo.is_linked_worktree, path != main);
    assert!(Path::new(index).is_file());
    let current = git(path, &["branch", "--show-current"]).await;
    assert_eq!(current.trim_end(), branch, "{path:?}");

    // GitService exposes the per-tree git_dir and index-relative status/diff,
    // not raw index entries. Verify the actual staged files independently.
    assert_eq!(
        git(path, &["show", ":base.txt"]).await,
        std::fs::read_to_string(path.join("base.txt")).unwrap(),
        "{path:?}"
    );
    let mut files = String::from("base.txt\0");
    if lines != 0 {
        let name = format!("z-{branch}.txt");
        files.push_str(&format!("{name}\0"));
        assert_eq!(
            git(path, &["show", &format!(":{name}")]).await,
            format!("{branch}\n").repeat(lines),
            "{path:?}"
        );
    }
    assert_eq!(git(path, &["ls-files", "-z"]).await, files, "{path:?}");

    // Porcelain v1 is independent of the service's v2 parser. Only AM and ??
    // can occur here, so neither rename records nor blank columns are valid.
    let mut status = Status {
        branch: Some(branch.into()),
        head: Some((*head).into()),
        ..Status::default()
    };
    let raw = git(path, &["status", "--porcelain=v1", "-z", "-uall"]).await;
    for row in raw.split_terminator('\0') {
        let kind = match &row[..3] {
            "AM " => StatusKind::Tracked,
            "?? " => StatusKind::Untracked,
            _ => panic!("{path:?}: unexpected status {row:?}"),
        };
        status.entries.push(StatusEntry {
            path: row[3..].into(),
            original_path: None,
            index_status: row.as_bytes()[0] as char,
            worktree_status: row.as_bytes()[1] as char,
            kind,
            submodule: "N...".into(),
        });
    }
    assert_eq!(
        status.entries.len(),
        if lines == 0 { 0 } else { 2 },
        "{path:?}"
    );
    view(
        &repo,
        Some(current.trim_end()),
        Path::new(index),
        &status,
        [
            &diff(path, &["--cached"]).await,
            &diff(path, &[]).await,
            &diff(path, &["HEAD"]).await,
        ],
    )
}

#[derive(Debug, Default)]
pub struct Report {
    round: &'static str,
    checked: usize,
    mismatched_fields: usize,
    stale_views: usize,
    stale_fields: usize,
    first_diff: Option<String>,
}

impl Report {
    pub fn new(round: &'static str) -> Self {
        Self {
            round,
            ..Self::default()
        }
    }

    pub fn compare(
        &mut self,
        path: &Path,
        expected: &View,
        actual: &View,
        history: &[(&str, &View)],
    ) {
        self.checked += 1;
        let previous = self.stale_fields;
        for (field, want) in expected {
            let got = &actual[field];
            if got == want {
                continue;
            }
            self.mismatched_fields += 1;
            let old = history
                .iter()
                .find(|(_, prior)| prior[field] == *got)
                .map(|(name, _)| name);
            self.stale_fields += usize::from(old.is_some());
            self.first_diff.get_or_insert_with(|| {
                format!("{path:?} {field}: native={want} service={got} matches={old:?}")
            });
        }
        self.stale_views += usize::from(self.stale_fields != previous);
    }
}

pub async fn check(
    service: &GitService,
    path: &Path,
    expected: &View,
    history: &[(&str, &View)],
    report: &mut Report,
) {
    let round = report.round;
    let query = async || {
        read(service, path)
            .await
            .unwrap_or_else(|e| panic!("{round} {path:?}: {e}"))
    };
    let actual = query().await;
    report.compare(path, expected, &actual, history);
    assert_eq!(report.mismatched_fields, 0, "{report:?}");
    let before = service.metrics();
    assert_eq!(query().await, actual, "warm {} {path:?}", report.round);
    let after = service.metrics();
    assert_eq!(after.cache_hits - before.cache_hits, 6, "{path:?}");
    assert_eq!(after.git_commands, before.git_commands);
    assert_eq!(after.path_resolutions, before.path_resolutions);
}

pub async fn missing(main: &Path, path: &Path, service: &GitService) {
    assert!(!path.try_exists().unwrap());
    assert!(
        !run(main, &["-C", path.to_str().unwrap(), "rev-parse", "HEAD"])
            .await
            .status
            .success()
    );
    let before = service.metrics();
    fn absent<T: std::fmt::Debug>(path: &Path, field: &str, result: paseo_git::Result<T>) {
        assert!(
            matches!(
                result,
                Err(GitError::Io {
                    operation: "resolve working directory",
                    ..
                } | GitError::NotWorkingTree(_))
            ),
            "after archive {path:?} {field}: native=missing service={result:?}"
        );
    }
    absent(path, "probe", service.probe(path).await);
    absent(path, "branch", service.current_branch(path).await);
    absent(path, "status", service.status(path).await);
    for target in [DiffTarget::Index, DiffTarget::WorkingTree, DiffTarget::Head] {
        absent(
            path,
            &format!("diff.{target:?}"),
            service.diff_summary(path, target).await,
        );
    }
    let after = service.metrics();
    assert_eq!(
        after.path_resolutions - before.path_resolutions,
        1,
        "negative cache {path:?}"
    );
    assert_eq!(after.git_commands, before.git_commands);
}
