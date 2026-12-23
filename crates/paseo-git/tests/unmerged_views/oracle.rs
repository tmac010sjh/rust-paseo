//! Independent, fixture-specific Git oracle. Never split paths on whitespace.
use super::LIMIT;
use paseo_git::{GitServiceOptions, Status, StatusEntry, StatusKind};
use std::path::Path;
use tokio::{process::Command, time::timeout};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Snapshot {
    pub status: Status,
    stages: String,
}

#[derive(Default)]
pub(super) struct Git {
    pub commands: usize,
}

impl Git {
    async fn expect_exit(&mut self, root: &Path, args: &[&str], code: i32) -> String {
        // The seed and all linked roots are siblings under the temporary HOME.
        let home = root.parent().unwrap();
        let output = timeout(
            LIMIT,
            Command::new(GitServiceOptions::default().git_program)
                .current_dir(root)
                .env_clear()
                .env("HOME", home)
                .env("XDG_CONFIG_HOME", home)
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_TERMINAL_PROMPT", "0")
                .env("LC_ALL", "C")
                .args([
                    "-c",
                    "core.hooksPath=/dev/null",
                    "-c",
                    "user.name=Unmerged Test",
                    "-c",
                    "user.email=test@example.invalid",
                ])
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .unwrap_or_else(|_| panic!("git {args:?} timed out in {root:?}"))
        .unwrap();
        self.commands += 1;
        assert_eq!(
            output.status.code(),
            Some(code),
            "git {args:?} in {root:?}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    pub async fn run(&mut self, root: &Path, args: &[&str]) -> String {
        self.expect_exit(root, args, 0).await
    }

    pub async fn conflict(&mut self, root: &Path) {
        self.expect_exit(root, &["merge", "--no-edit", "incoming"], 1)
            .await;
    }

    pub async fn snapshot(&mut self, root: &Path) -> Snapshot {
        let raw = self
            .run(root, &["status", "--porcelain=v2", "--branch", "-z"])
            .await;
        let stages = self.run(root, &["ls-files", "-u", "-z"]).await;
        let mut status = Status::default();
        let mut expected = Vec::new();
        for record in raw.split_terminator('\0') {
            if let Some(oid) = record.strip_prefix("# branch.oid ") {
                status.head = Some(oid.into());
            } else if let Some(branch) = record.strip_prefix("# branch.head ") {
                status.branch = Some(branch.into());
            } else {
                status.entries.push(entry(record, &mut expected));
            }
        }
        // Compare complete stage records, not just the number of conflicts.
        // Reconstruct the ls-files format so tabs in a path remain literal.
        let mut actual: Vec<_> = stages.split_terminator('\0').collect();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected, "unmerged index in {root:?}");
        Snapshot { status, stages }
    }
}

fn fields<const N: usize>(record: &str) -> [&str; N] {
    record
        .splitn(N, ' ')
        .collect::<Vec<_>>()
        .try_into()
        .unwrap()
}

fn entry(record: &str, stages: &mut Vec<String>) -> StatusEntry {
    let (kind, xy, sub, path) = if let Some(row) = record.strip_prefix("u ") {
        let [xy, sub, m1, m2, m3, _, h1, h2, h3, path] = fields(row);
        // Stages: 1 = merge base, 2 = ours, 3 = theirs.
        let present = match xy {
            "UU" => [true, true, true],
            "AA" => [false, true, true],
            "DU" => [true, false, true],
            "UD" => [true, true, false],
            _ => panic!("unexpected conflict: {record:?}"),
        };
        for (i, (mode, oid)) in [(m1, h1), (m2, h2), (m3, h3)].into_iter().enumerate() {
            if present[i] {
                assert_eq!(mode, "100644", "{record:?}");
                stages.push(format!("{mode} {oid} {}\t{path}", i + 1));
            } else {
                assert_eq!(mode, "000000", "{record:?}");
                assert!(oid.bytes().all(|b| b == b'0'), "{record:?}");
            }
        }
        (StatusKind::Unmerged, xy, sub, path)
    } else if let Some(row) = record.strip_prefix("1 ") {
        let [xy, sub, _, _, _, _, _, path] = fields(row);
        (StatusKind::Tracked, xy, sub, path)
    } else {
        panic!("unexpected porcelain record: {record:?}");
    };
    let [x, y] = xy.as_bytes() else {
        panic!("bad XY: {record:?}")
    };
    StatusEntry {
        path: path.into(),
        original_path: None,
        index_status: char::from(*x),
        worktree_status: char::from(*y),
        kind,
        submodule: sub.into(),
    }
}
