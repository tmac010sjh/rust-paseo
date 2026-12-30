use super::*;

fn rejected<T>(result: Result<T>, operation: &str, why: &str) {
    let Err(GitError::Parse {
        operation: actual,
        message,
    }) = result
    else {
        panic!("expected a {operation} parse error: {why}");
    };
    assert_eq!(actual, operation);
    assert_eq!(message, why);
}

#[test]
fn ref_records_must_not_smuggle_extra_paths_or_object_names() {
    rejected(
        line_path("probe", b"/tree"),
        "probe",
        "missing final newline",
    );
    rejected(
        line_path("probe", b"a\0b\n"),
        "probe",
        "empty path or embedded NUL",
    );
    rejected(head_branch(b"main"), "head branch", "missing final newline");
    for line in ["\n", "main\nextra\n", "bad\0name\n"] {
        rejected(
            head_branch(line.as_bytes()),
            "head branch",
            "invalid branch name",
        );
    }
    rejected(
        branches(b"truncated"),
        "branches",
        "unterminated branch record",
    );
    rejected(
        branches(b"refs/tags/x\0abc\0 \0\n"),
        "branches",
        "unexpected ref namespace",
    );
    for line in [
        "refs/heads/\0abc\0*\0\n",
        "refs/heads/x\0\0 \0\n",
        "refs/remotes/o/x\0abc\0?\0\n",
    ] {
        rejected(
            branches(line.as_bytes()),
            "branches",
            "invalid branch fields",
        );
    }
    for line in [
        "x",
        "refs/heads/x\0date",
        "refs/heads/x\0\0",
        "refs/remotes/o/x\0\0a\0b",
        "refs/tags/x\0\0a",
        "refs/heads/x\0bad\0a",
    ] {
        rejected(
            branch_refs(line.as_bytes()),
            "branch refs",
            "invalid suggestion record",
        );
    }
    let refs = branch_refs(b"refs/heads/x\0\0abc\nrefs/remotes/origin/x\0\x31\0def\n").unwrap();
    assert_eq!(refs.len(), 2);
    assert_eq!(refs[0].committer_date, 0);
    assert_eq!(refs[1].committer_date, 1);
    assert_eq!(refs[1].head, "def");
}

#[test]
fn worktree_records_distinguish_bare_detached_and_empty_reasons() {
    let rows = worktrees(
        b"worktree /main\0bare\0\0worktree /linked\0HEAD abc\0detached\0locked\0prunable\0\0",
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].bare && rows[0].head.is_none());
    assert!(rows[1].detached && !rows[1].bare);
    assert_eq!(rows[1].locked.as_deref(), Some(""));
    assert_eq!(rows[1].prunable.as_deref(), Some(""));
    for (input, reason) in [
        ("worktree /x\0worktree /y\0", "missing worktree separator"),
        ("worktree /x\0HEAD abc\0\0", "incomplete worktree"),
        ("worktree /x\0future\0", "unknown field"),
        ("\0", "unexpected separator"),
    ] {
        rejected(worktrees(input.as_bytes()), "worktrees", reason);
    }
}

#[test]
fn status_checks_fixed_fields_and_signed_counts_before_publishing() {
    for record in ["11 MM N...", "1 M N...", "1 M. N.."] {
        rejected(
            status(format!("{record} a b c d e file\0").as_bytes()),
            "status",
            "incomplete tracked record",
        );
    }
    rejected(
        status(b"1 Z. N... a b c d e name\0"),
        "status",
        "invalid change code",
    );
    rejected(
        status(b"2 R. N... a b c d e R100 name\0"),
        "status",
        "missing rename source",
    );
    for (ab, reason) in [
        ("+4", "invalid ahead/behind"),
        ("4 -2", "missing +"),
        ("+4 2", "missing -"),
        ("+ -2", "invalid unsigned number"),
        ("+1 -18446744073709551616", "number overflow"),
    ] {
        rejected(
            status(format!("# branch.ab {ab}\0").as_bytes()),
            "status",
            reason,
        );
    }
    let good = status(b"# branch.oid abc\0# future extra\0# branch.head main\0# branch.upstream origin/main\0# branch.ab +2 -3\0").unwrap();
    assert_eq!((good.ahead, good.behind), (2, 3));
    assert_eq!(good.upstream.as_deref(), Some("origin/main"));
    assert!(!good.is_dirty());
}

#[test]
fn damaged_numstat_is_never_a_partial_success() {
    for (record, reason) in [
        ("1\t3\0", "expected numstat fields"),
        ("-\t1\tname\0", "invalid unsigned number"),
        ("0\t18446744073709551615\ta\x000\t1\tb\0", "total overflow"),
    ] {
        rejected(diff(record.as_bytes(), 2), "diff", reason);
    }
}
