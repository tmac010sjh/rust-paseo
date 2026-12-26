//! The first branch suggestion read must see external writes to shared refs.
mod common;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions};
use std::{fmt::Write, fs, path::Path, process::Command, time::Duration};

fn packed_oid(git_dir: &Path, name: &str) -> Option<String> {
    fs::read_to_string(git_dir.join("packed-refs"))
        .unwrap()
        .lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(_, reference)| *reference == name)
        .map(|(oid, _)| oid.to_owned())
}

async fn check_roots(service: &GitService, home: &Path, roots: [&Path; 2], step: &[&str]) {
    for root in roots {
        for all_remotes in [false, true] {
            let refs = service.branch_refs(root, all_remotes).await.unwrap();
            let mut actual = String::new();
            for row in refs.iter() {
                writeln!(
                    actual,
                    "{} {} {}",
                    row.reference, row.head, row.committer_date
                )
                .unwrap();
            }

            let remote = if all_remotes {
                "refs/remotes/"
            } else {
                "refs/remotes/origin/"
            };
            let expected = git_at(
                root,
                home,
                [
                    "for-each-ref",
                    "--sort=-committerdate",
                    "--format=%(refname) %(objectname) %(committerdate:unix)",
                    "refs/heads/",
                    remote,
                ],
            );
            assert_eq!(
                actual,
                String::from_utf8(expected.stdout).unwrap(),
                "after {step:?}, root={root:?}, all_remotes={all_remotes}"
            );
        }
    }
}

#[tokio::test]
async fn packed_refs_refresh_after_overrides_deletion_and_recreation_from_either_tree() {
    check_ref_refresh(true).await;
}

#[tokio::test]
async fn deleting_a_loose_override_does_not_revive_the_packed_ref() {
    check_ref_refresh(false).await;
}

async fn check_ref_refresh(repack_before_delete: bool) {
    let repo = Repo::unborn();
    let home = repo.temp.path();
    // Distinct committer dates make changes in ordering observable without sleeping.
    for day in 1..=3 {
        let date = format!("2024-01-0{day}T12:00:00Z");
        let output = Command::new("git")
            .current_dir(&repo.path)
            .env_clear()
            .env("HOME", home)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_COMMITTER_DATE", &date)
            .args(["commit", "--allow-empty", "-m", &date])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let linked = repo.destination("关联 tree");
    repo.git(["worktree", "add", "-b", "sibling", linked.to_str().unwrap()]);
    let targets = [
        "refs/heads/topic/刷新",
        "refs/remotes/origin/topic/刷新",
        "refs/remotes/upstream/topic/刷新",
    ];
    for name in targets {
        repo.git(["update-ref", name, "main~2"]);
    }
    repo.git(["tag", "topic/刷新"]);

    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(120),
        ..Default::default()
    })
    .unwrap();
    let mut roots = [repo.path.as_path(), linked.as_path()];
    check_roots(&service, home, roots, &["warm up"]).await;

    let mut mutate = async |args: [&str; 3]| {
        git_at(roots[0], home, args);
        // Read the non-writing tree first, then use it for the next mutation.
        roots.swap(0, 1);
        check_roots(&service, home, roots, &args).await;
    };
    let git_dir = repo.path.join(".git");
    for name in targets {
        let loose = git_dir.join(name);
        mutate(["pack-refs", "--all", "--prune"]).await;
        let original = packed_oid(&git_dir, name).unwrap();
        assert!(!loose.exists());

        mutate(["update-ref", name, "main~1"]).await;
        let updated = fs::read_to_string(&loose).unwrap();
        assert_ne!(updated.trim(), original);
        assert_eq!(packed_oid(&git_dir, name).unwrap(), original);

        // Without a repack, deletion must remove both the loose override
        // and the older packed value it hides.
        if repack_before_delete {
            mutate(["pack-refs", "--all", "--prune"]).await;
            assert_eq!(packed_oid(&git_dir, name).unwrap(), updated.trim());
            assert!(!loose.exists());
        }

        mutate(["update-ref", "-d", name]).await;
        assert!(packed_oid(&git_dir, name).is_none());
        assert!(!loose.exists());

        mutate(["update-ref", name, "main"]).await;
        assert!(loose.is_file());
    }
}
