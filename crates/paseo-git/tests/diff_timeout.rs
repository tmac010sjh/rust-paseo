#![cfg(target_os = "linux")]
//! Isolate subreaping and the process-wide descriptor inventory in one harness.
mod common;
use common::{Repo, script};
use paseo_git::{DiffTarget, GitError, GitService, GitServiceOptions};
use std::{fs, path::Path, time::Duration};

#[tokio::test]
async fn real_diff_timeout_reaps_git_and_leaves_index_and_worktree_intact() {
    let repo = Repo::new();
    // Own any orphaned filter children in this test process only. The service
    // must itself wait for Git, so only the filter may remain for us to reap.
    assert_eq!(
        unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
        0
    );
    let program = script(
        &repo,
        "record-git",
        r#"
case " $* " in
    *" diff "*) printf '%s' "$$" > .git/diff.pid ;;
esac
exec /usr/bin/git "$@""#,
    );
    let service = GitService::new(GitServiceOptions {
        max_concurrency: 1,
        command_timeout: Duration::from_secs(2),
        git_program: program,
        ..Default::default()
    })
    .unwrap();
    service.probe(&repo.path).await.unwrap();
    let initial = repo.git(["rev-parse", "HEAD"]).stdout;
    let index = repo.git(["ls-files", "--stage"]).stdout;
    let fds = || fs::read_dir("/proc/self/fd").unwrap().count();
    let before = fds();
    repo.write("tracked.txt", "one\ntwo\nfour\nfive\n");
    repo.write(".git/info/attributes", "tracked.txt filter=delayed\n");
    // A foreground filter can be reaped by Git during group shutdown, before
    // this subreaper can inspect its status. Let the launcher exit first.
    // The worker keeps the clean filter's stdout open, so Git still blocks on
    // the real diff while we own the worker's eventual wait status.
    repo.git([
        "config",
        "filter.delayed.clean",
        r#"/bin/sleep 30 & printf '%s' "$!" > .git/filter.pid"#,
    ]);
    let diff = || service.diff_summary(&repo.path, DiffTarget::WorkingTree);
    assert_eq!(
        diff().await.unwrap_err(),
        GitError::Timeout { operation: "diff" }
    );
    let pid = |name: &str| {
        fs::read_to_string(repo.path.join(name))
            .unwrap()
            .parse::<i32>()
            .unwrap()
    };
    let git = pid(".git/diff.pid");
    let filter = pid(".git/filter.pid");
    assert_ne!(git, filter);
    let absent = |pid| !Path::new(&format!("/proc/{pid}")).try_exists().unwrap();
    assert!(absent(git), "the service did not reap Git");
    // Linux retains the process group until we reap the worker.
    assert_eq!(unsafe { libc::getpgid(filter) }, git);
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut status = 0;
        loop {
            let result = unsafe { libc::waitpid(filter, &mut status, libc::WNOHANG) };
            if result == filter {
                break;
            }
            assert_eq!(result, 0, "waitpid: {}", std::io::Error::last_os_error());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(libc::WIFSIGNALED(status));
        assert_eq!(libc::WTERMSIG(status), libc::SIGKILL);
    })
    .await
    .expect("filter survived Git's deadline");
    assert!(absent(filter));
    assert_eq!(service.metrics().active_commands, 0);
    assert_eq!(fds(), before);
    fs::remove_file(repo.path.join(".git/info/attributes")).unwrap();
    assert_eq!(repo.git(["rev-parse", "HEAD"]).stdout, initial);
    assert_eq!(repo.git(["ls-files", "--stage"]).stdout, index);
    assert_eq!(
        fs::read(repo.path.join("tracked.txt")).unwrap(),
        b"one\ntwo\nfour\nfive\n"
    );
    assert!(!repo.path.join(".git/index.lock").try_exists().unwrap());
    service.invalidate(&repo.path).await.unwrap();
    let actual = diff().await.unwrap();
    assert_eq!(
        (actual.additions, actual.deletions, actual.files.len()),
        (2, 1, 1)
    );
    assert_eq!(actual.files[0].path, Path::new("tracked.txt"));
    assert_eq!(service.metrics().active_commands, 0);
    assert_eq!(fds(), before);
}
