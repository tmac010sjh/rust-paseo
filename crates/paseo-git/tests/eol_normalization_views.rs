//! RP-17H: Git compares normalized content while the worktree keeps its own bytes.
mod common;
#[path = "eol_normalization_views/oracle.rs"]
mod oracle;

use common::{Repo, git_at, git_at_unchecked};
use paseo_git::{GitService, GitServiceOptions};
use std::{fs, io::Write, path::Path, time::Duration};

const ATTRS: &str = ".gitattributes";
const LF: &[u8] = b"one\ntwo\n";
const CRLF: &[u8] = b"one\r\ntwo\r\n";

struct Fixture {
    repo: Repo,
    service: GitService,
}

impl Fixture {
    fn new(attributes: &str, files: &[(&str, &[u8])]) -> Self {
        let repo = Repo::unborn();
        repo.git(["config", "--local", "core.autocrlf", "false"]);
        repo.git(["config", "--local", "core.attributesFile", "/dev/null"]);
        repo.write(ATTRS, attributes);
        for (path, bytes) in files {
            repo.write(path, bytes);
        }
        repo.git(["add", "--", "."]);
        repo.git(["commit", "-m", "baseline"]);
        let service = GitService::new(GitServiceOptions {
            cache_ttl: Duration::from_secs(300),
            ..Default::default()
        })
        .unwrap();
        Self { repo, service }
    }

    fn assert_index(&self, path: &str, bytes: &[u8]) {
        self.assert_index_at(&self.repo.path, path, bytes);
    }

    fn assert_index_at(&self, root: &Path, path: &str, bytes: &[u8]) {
        let blob = git_at(
            root,
            self.repo.temp.path(),
            [
                "--no-optional-locks",
                "cat-file",
                "blob",
                &format!(":{path}"),
            ],
        );
        assert_eq!(blob.stdout, bytes, "index blob for {path:?} in {root:?}");
    }
}

#[tokio::test]
async fn normalized_edits_and_cancellation_across_diff_targets() {
    const UNIX: &str = "换行 示例.lf";
    const WINDOWS: &str = "other file.crlf";
    let fixture = Fixture::new(
        "*.lf text eol=lf\n*.crlf text eol=crlf\n",
        &[(UNIX, LF), (WINDOWS, CRLF)],
    );
    let repo = &fixture.repo;
    fixture.assert_index(UNIX, LF);
    fixture.assert_index(WINDOWS, LF);
    fixture.check("baseline").await.assert_clean();

    repo.write(UNIX, CRLF);
    repo.write(WINDOWS, LF);
    // Git can report a changed worktree size even when normalized content matches.
    fixture
        .check("opposite line endings")
        .await
        .assert_empty_diffs();

    repo.git(["add", "--", UNIX, WINDOWS]);
    fixture.assert_index(UNIX, LF);
    fixture.assert_index(WINDOWS, LF);
    fixture
        .check("stage only line endings")
        .await
        .assert_clean();

    repo.write(WINDOWS, b"one\r\ninserted\ntwo\r\n");
    let edited = fixture.check("mixed endings with one insertion").await;
    edited.assert_xy(WINDOWS, ".M");
    assert_eq!(edited.unstaged.additions, 1);
    assert_eq!(edited.unstaged.deletions, 0);
    assert_eq!(edited.head, edited.unstaged);

    repo.git(["add", "--", WINDOWS]);
    fixture.assert_index(WINDOWS, b"one\ninserted\ntwo\n");
    let staged = fixture.check("stage normalized insertion").await;
    staged.assert_xy(WINDOWS, "M.");
    assert_eq!(staged.staged, edited.unstaged);
    assert!(staged.unstaged.files.is_empty());

    // Undo just the staged insertion on disk. HEAD should see only the other file.
    repo.write(WINDOWS, b"one\ntwo\r\n");
    repo.write(UNIX, b"one\r\ntwo\r\nextra\r\n");
    let split = fixture.check("cancel insertion and edit second path").await;
    split.assert_xy(WINDOWS, "MM");
    split.assert_xy(UNIX, ".M");
    assert_eq!(split.staged, staged.staged);
    assert_eq!(split.unstaged.files.len(), 2);
    assert_eq!(split.head.files.len(), 1);
    assert_eq!(split.head.files[0].path.to_str(), Some(UNIX));
    assert_eq!((split.head.additions, split.head.deletions), (1, 0));
}

#[tokio::test]
async fn literal_text_counts_lines_while_auto_binary_has_unknown_counts() {
    const RAW: &str = "literal.raw";
    const BINARY: &str = "with nul.auto";
    let fixture = Fixture::new(
        "*.raw -text\n*.auto text=auto\n",
        &[(RAW, CRLF), (BINARY, b"one\0two\r\n")],
    );
    fixture.assert_index(RAW, CRLF);
    fixture.assert_index(BINARY, b"one\0two\r\n");
    fixture.repo.write(RAW, LF);
    fixture.repo.write(BINARY, b"one\0two\n");
    let edited = fixture.check("literal and binary EOL changes").await;
    edited.assert_xy(RAW, ".M");
    edited.assert_xy(BINARY, ".M");
    assert_eq!(edited.unstaged.binary_files, 1);
    assert_eq!(
        (edited.unstaged.additions, edited.unstaged.deletions),
        (2, 2)
    );

    fixture.repo.git(["add", "--", RAW, BINARY]);
    fixture.assert_index(RAW, LF);
    fixture.assert_index(BINARY, b"one\0two\n");
    let staged = fixture.check("stage literal and binary bytes").await;
    assert_eq!(staged.staged, edited.unstaged);
    assert_eq!(staged.head, staged.staged);
    assert!(staged.unstaged.files.is_empty());
}

#[tokio::test]
async fn changing_attributes_and_renormalizing_are_separate_writes() {
    const LEGACY: &str = "legacy text.raw";
    let fixture = Fixture::new("*.raw -text\n", &[(LEGACY, CRLF)]);
    let repo = &fixture.repo;
    fixture.assert_index(LEGACY, CRLF);
    fixture.check("legacy baseline").await.assert_clean();

    repo.write(ATTRS, "*.raw text eol=lf\n");
    let edited = fixture.check("edit attributes only").await;
    edited.assert_xy(ATTRS, ".M");
    assert!(edited.staged.files.is_empty());
    fixture.assert_index(LEGACY, CRLF);

    repo.git(["add", "--", ATTRS]);
    let rules = fixture.check("stage attributes only").await;
    rules.assert_xy(ATTRS, "M.");
    assert_eq!(rules.staged.files.len(), 1);
    fixture.assert_index(LEGACY, CRLF);

    repo.git(["add", "--renormalize", "--", LEGACY]);
    fixture.assert_index(LEGACY, LF);
    let normalized = fixture.check("renormalize tracked content").await;
    normalized.assert_xy(LEGACY, "M.");
    assert_eq!(normalized.staged.files.len(), 2);
    assert_eq!(normalized.head, normalized.staged);
    assert!(normalized.unstaged.files.is_empty());
    assert_eq!(fs::read(repo.path.join(LEGACY)).unwrap(), CRLF);

    repo.git(["commit", "-m", "normalize legacy text"]);
    fixture.check("commit normalization").await.assert_clean();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_normalization_and_retry_are_local_to_one_linked_index() {
    const FILE: &str = "shared text.raw";
    const ADD: [&str; 4] = ["add", "--", ATTRS, FILE];
    const RIGHT_STAGED: &[u8] = b"one\r\ntwo\r\nright\r\n";
    const RIGHT_EDITED: &[u8] = b"one\ntwo\r\nright\r\nagain\n";
    let fixture = Fixture::new("*.raw -text\n", &[(FILE, CRLF)]);
    let repo = &fixture.repo;
    let home = repo.temp.path();
    let [left, right] = ["normalize", "literal"].map(|branch| {
        let root = repo.destination(branch);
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
    let target = fixture.service.probe(&left).await.unwrap();
    let sibling = fixture.service.probe(&right).await.unwrap();
    let common = repo.path.join(".git").canonicalize().unwrap();
    for tree in [&target, &sibling] {
        assert!(tree.is_linked_worktree);
        assert_eq!(tree.common_dir, common);
        assert_eq!(tree.git_dir.parent().unwrap(), common.join("worktrees"));
    }
    assert_ne!(target.git_dir, sibling.git_dir);

    fs::write(left.join(ATTRS), "*.raw text eol=lf\n").unwrap();
    fs::write(left.join(FILE), b"one\r\ntwo\r\nleft\r\n").unwrap();
    fs::write(right.join(FILE), RIGHT_STAGED).unwrap();
    git_at(&right, home, ["add", "--", FILE]);
    fs::write(right.join(FILE), RIGHT_EDITED).unwrap();
    fixture.service.invalidate(&right).await.unwrap();
    let (pending, literal) = fixture.check_pair(&left, &right, "different rules").await;
    pending.views.assert_xy(ATTRS, ".M");
    pending.views.assert_xy(FILE, ".M");
    literal.views.assert_xy(FILE, "MM");
    fixture.assert_index_at(&left, FILE, CRLF);
    fixture.assert_index_at(&right, FILE, RIGHT_STAGED);

    let rejected = async |args: &[&str], reason: &str, detail: &str| {
        let output = git_at_unchecked(&left, home, args);
        let error = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(128), "git {args:?}: {error}");
        assert!(
            error.contains(reason) && error.contains(detail),
            "git {args:?}: {error}"
        );

        // A cache hit on the failed side would hide read failures under lock.
        let commands = fixture.service.metrics().git_commands;
        let (after, cached) = fixture.check_pair(&left, &right, reason).await;
        assert_eq!(
            fixture.service.metrics().git_commands - commands,
            4,
            "{reason}"
        );
        assert_eq!(after, pending, "partial change after git {args:?}");
        assert_eq!(cached, literal, "sibling changed after git {args:?}");
        cached.views.assert_cached(&literal.views);
    };

    // Create exclusively in the linked index's private directory. Keep ownership
    // through the failed add and all concurrent readers, including on unwind.
    let mut lock = tempfile::Builder::new()
        .prefix("index.lock")
        .rand_bytes(0)
        .tempfile_in(&target.git_dir)
        .unwrap();
    lock.write_all(b"held").unwrap();
    rejected(&ADD, "index.lock", "File exists").await;
    assert_eq!(fs::read(lock.path()).unwrap(), b"held");
    lock.close().unwrap();

    // This time Git owns the lock and must discard both the lock and the
    // pending attribute change when conversion of the second path fails.
    let strict = ["-c", "core.safecrlf=true", "add", "--", ATTRS, FILE];
    rejected(&strict, "CRLF would be replaced by LF", FILE).await;
    assert!(!target.git_dir.join("index.lock").try_exists().unwrap());

    git_at(&left, home, ADD);
    let (staged, cached) = fixture.check_pair(&left, &right, "retry add").await;
    staged.views.assert_xy(ATTRS, "M.");
    staged.views.assert_xy(FILE, "M.");
    assert_eq!(staged.views.staged, pending.views.unstaged);
    assert!(staged.views.unstaged.files.is_empty());
    fixture.assert_index_at(&left, FILE, b"one\ntwo\nleft\n");
    assert_eq!(cached, literal);
    cached.views.assert_cached(&literal.views);

    git_at(&right, home, ["add", "--", FILE]);
    let (restaged, cached) = fixture
        .check_pair(&right, &left, "restage literal bytes")
        .await;
    restaged.views.assert_xy(FILE, "M.");
    fixture.assert_index_at(&right, FILE, RIGHT_EDITED);
    assert_eq!(cached, staged);
    cached.views.assert_cached(&staged.views);
}
