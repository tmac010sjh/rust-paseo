mod common;

use common::Repo;
use paseo_git::{GitService, GitServiceOptions, StatusKind};
use std::{fs, path::Path, time::Duration};

const MODULE: &str = "modules/child repo";

async fn assert_status(service: &GitService, parent: &Repo, expected: &[(&str, &str, &str)]) {
    service.invalidate(&parent.path).await.unwrap();
    let status = service.status(&parent.path).await.unwrap();
    let git = parent.git(["status", "--porcelain=v2", "-z", "--ignore-submodules=none"]);
    let porcelain = std::str::from_utf8(&git.stdout).unwrap();
    let entries: Vec<_> = porcelain
        .split_terminator('\0')
        .map(|record| {
            // Only the gitlink can change. Keep spaces in the final path field.
            let fields: Vec<_> = record.splitn(9, ' ').collect();
            let ["1", xy, sub, "160000", "160000", "160000", _, _, path] = fields.as_slice() else {
                panic!("unexpected gitlink record {record:?}");
            };
            (*path, *xy, *sub)
        })
        .collect();
    assert_eq!(
        entries, expected,
        "unexpected state in the parent repository"
    );
    assert_eq!(status.entries.len(), entries.len(), "{expected:?}");
    for (entry, (path, xy, sub)) in status.entries.iter().zip(entries) {
        assert_eq!(entry.kind, StatusKind::Tracked);
        assert_eq!(entry.path, Path::new(path));
        assert_eq!(
            format!("{}{}", entry.index_status, entry.worktree_status),
            xy
        );
        assert_eq!(entry.submodule, sub);
    }
}

#[tokio::test]
async fn invalidate_refreshes_the_same_gitlink_through_submodule_changes() {
    let parent = Repo::new();
    let source = Repo::new();
    parent.git([
        "-c",
        "protocol.file.allow=always",
        "submodule",
        "add",
        "--",
        source.path.to_str().unwrap(),
        MODULE,
    ]);
    parent.git(["commit", "-m", "add submodule"]);
    // Require --ignore-submodules=none to expose the child's working tree edits.
    parent.git(["config", &format!("submodule.{MODULE}.ignore"), "dirty"]);

    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(60),
        ..Default::default()
    })
    .unwrap();
    assert_status(&service, &parent, &[]).await;

    let child = parent.path.join(MODULE);
    let untracked = child.join("untracked.txt");
    fs::write(&untracked, "new file\n").unwrap();
    assert_status(&service, &parent, &[(MODULE, ".M", "S..U")]).await;

    fs::write(child.join("tracked.txt"), "updated\n").unwrap();
    assert_status(&service, &parent, &[(MODULE, ".M", "S.MU")]).await;
    fs::remove_file(untracked).unwrap();
    assert_status(&service, &parent, &[(MODULE, ".M", "S.M.")]).await;

    parent.git([
        "-C",
        MODULE,
        "-c",
        "user.name=Submodule Test",
        "-c",
        "user.email=test@example.invalid",
        "commit",
        "-am",
        "advance child HEAD",
    ]);
    assert_status(&service, &parent, &[(MODULE, ".M", "SC..")]).await;

    parent.git(["add", "--", MODULE]);
    assert_status(&service, &parent, &[(MODULE, "M.", "S...")]).await;

    parent.git(["commit", "-m", "record updated gitlink"]);
    assert_status(&service, &parent, &[]).await;
}
