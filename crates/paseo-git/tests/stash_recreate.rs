mod common;

use common::{Repo, git_at};
use paseo_git::{GitService, GitServiceOptions, StashEntry};
use std::{fs, path::Path, time::Duration};

#[derive(Clone, Copy)]
enum Note {
    Manual(&'static str),
    Paseo(&'static str),
}

impl Note {
    fn message(self) -> String {
        match self {
            Self::Manual(text) => text.to_owned(),
            Self::Paseo(label) => format!("paseo-auto-stash: {label}"),
        }
    }
}

fn dirty_state(tree: &Path, home: &Path) -> [Vec<u8>; 4] {
    // stash create may refresh index metadata. Compare the actual staged blobs
    // across mutations, and check raw index bytes separately around reads.
    [
        git_at(
            tree,
            home,
            [
                "--no-optional-locks",
                "status",
                "--porcelain=v2",
                "--branch",
                "-z",
            ],
        )
        .stdout,
        git_at(tree, home, ["ls-files", "--stage", "-z"]).stdout,
        fs::read(tree.join("tracked.txt")).unwrap(),
        fs::read(tree.join("local.bin")).unwrap(),
    ]
}

async fn check_pair(
    service: &GitService,
    home: &Path,
    trees: [&Path; 2],
    branch: &str,
    pushes: &[Note],
) {
    let stack = |tree: &Path| {
        git_at(
            tree,
            home,
            ["stash", "list", "-z", "--format=%gD%x00%H%x00%s"],
        )
        .stdout
    };
    let index = |tree: &Path| {
        let path = git_at(tree, home, ["rev-parse", "--git-path", "index"]).stdout;
        fs::read(tree.join(std::str::from_utf8(&path).unwrap().trim_end())).unwrap()
    };
    let before = trees.map(index);
    let native = stack(trees[0]);
    assert_eq!(stack(trees[1]), native);
    let mut fields = std::str::from_utf8(&native).unwrap().split_terminator('\0');
    let mut expected = Vec::new();
    for (index, note) in pushes.iter().rev().enumerate() {
        assert_eq!(fields.next().unwrap(), format!("refs/stash@{{{index}}}"));
        assert!(!fields.next().unwrap().is_empty()); // object ID
        let message = fields.next().unwrap();
        assert_eq!(message, format!("On {branch}: {}", note.message()));
        let label = match note {
            Note::Manual(_) => None,
            Note::Paseo(label) => Some((*label).to_owned()),
        };
        expected.push(StashEntry {
            index,
            message: message.to_owned(),
            is_paseo: label.is_some(),
            branch: label,
        });
    }
    assert_eq!(fields.next(), None, "unexpected extra stash");
    for tree in trees {
        let all = service.list_stashes(tree, Some(false)).await.unwrap();
        assert_eq!(all, expected, "full stack at {tree:?}");
    }
    expected.retain(|entry| entry.is_paseo);
    for tree in trees {
        for filter in [None, Some(true)] {
            let actual = service.list_stashes(tree, filter).await.unwrap();
            assert_eq!(actual, expected, "{tree:?}, filter {filter:?}");
        }
    }
    assert_eq!(trees.map(index), before);
    for tree in trees {
        assert_eq!(stack(tree), native);
    }
}

#[tokio::test]
async fn linked_trees_see_clear_and_same_length_replacement_immediately() {
    use Note::{Manual, Paseo};
    let repo = Repo::new();
    let home = repo.temp.path();
    let left = repo.destination("linked left");
    let right = repo.destination("linked right");
    repo.git(["worktree", "add", "-b", "left", left.to_str().unwrap()]);
    repo.git(["worktree", "add", "-b", "right", right.to_str().unwrap()]);
    let trees = [left.as_path(), right.as_path()];
    let service = GitService::new(GitServiceOptions {
        cache_ttl: Duration::from_secs(300),
        #[cfg(unix)]
        git_program: common::script(
            &repo,
            "isolated-git",
            r#"export HOME="${0%/*}" XDG_CONFIG_HOME="${0%/*}"
exec git "$@""#,
        ),
        ..Default::default()
    })
    .unwrap();

    // Oldest first. Filtering keeps [1, 3] in the old stack and [0, 2] in the new.
    let old = [
        Paseo("old/甲"),
        Manual("old draft"),
        Paseo("old/乙"),
        Manual("old top"),
    ];
    let new = [
        Manual("new base"),
        Paseo("new/丙"),
        Manual("new draft"),
        Paseo("new/丁"),
    ];
    assert_eq!(old.len(), new.len());
    check_pair(&service, home, trees, "left", &[]).await;
    for (i, note) in old.iter().enumerate() {
        fs::write(left.join("tracked.txt"), note.message()).unwrap();
        match note {
            Manual(text) => {
                git_at(&left, home, ["stash", "push", "-m", text]);
            }
            Paseo(label) => service.stash_save(&left, Some(label)).await.unwrap(),
        }
        check_pair(&service, home, trees, "left", &old[..=i]).await;
    }

    for (i, tree) in trees.iter().enumerate() {
        fs::write(tree.join("tracked.txt"), format!("staged {i}\n")).unwrap();
        git_at(tree, home, ["add", "--", "tracked.txt"]);
        fs::write(tree.join("tracked.txt"), format!("unstaged {i}\n")).unwrap();
        fs::write(tree.join("local.bin"), [0, i as u8, 255]).unwrap();
        assert_eq!(
            git_at(tree, home, ["status", "--porcelain=v1", "-z"]).stdout,
            b"MM tracked.txt\0?? local.bin\0",
            "expected staged, unstaged and untracked changes at {tree:?}"
        );
    }
    let snapshot = || trees.map(|tree| dirty_state(tree, home));
    let dirty = snapshot();
    check_pair(&service, home, trees, "left", &old).await;
    assert_eq!(snapshot(), dirty);

    let clear = || {
        git_at(&left, home, ["stash", "clear"]);
        assert_eq!(snapshot(), dirty, "after clearing from the left tree");
    };
    let store = |note: Note| {
        // Create without cleaning the right tree. The reflog text deliberately
        // differs from the commit subject exposed by list_stashes.
        let oid = git_at(&right, home, ["stash", "create", &note.message()]).stdout;
        let oid = std::str::from_utf8(&oid).unwrap().trim();
        assert!(!oid.is_empty());
        git_at(&right, home, ["stash", "store", "-m", "reflog only", oid]);
        assert_eq!(snapshot(), dirty, "after storing {}", note.message());
    };

    clear();
    check_pair(&service, home, trees, "right", &[]).await;
    assert_eq!(snapshot(), dirty, "after reading the empty stack");
    for (i, &note) in new.iter().enumerate() {
        store(note);
        check_pair(&service, home, trees, "right", &new[..=i]).await;
        assert_eq!(snapshot(), dirty, "after rebuilding entry {i}");
    }

    // A reader can miss the clear entirely. Keep the branch, stack length and
    // filtered indices identical across consecutive reads, changing every subject.
    let replacement = [
        Manual("alt base"),
        Paseo("alt/戊"),
        Manual("alt draft"),
        Paseo("alt/己"),
    ];
    assert_eq!(replacement.len(), new.len());
    clear();
    for note in replacement {
        store(note);
    }
    check_pair(&service, home, trees, "right", &replacement).await;
    assert_eq!(snapshot(), dirty, "after replacement between reads");
}
