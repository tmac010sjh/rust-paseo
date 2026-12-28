use super::*;

fn comparison(mode: &str, base: Option<&str>) -> DiffSpec {
    DiffSpec::Checkout {
        mode: mode.to_owned(),
        base_ref: base.map(String::from),
        ignore_whitespace: true,
    }
}

#[tokio::test]
async fn invalid_comparisons_are_rejected_before_starting_any_git_loader() {
    let service = tokio::task::spawn_blocking(GitService::default)
        .await
        .unwrap();
    let execution = GitExecution::new(service);
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_str().unwrap();
    let file = |sha: &str, path: &str| DiffSpec::CommitFile {
        sha: sha.into(),
        path: path.into(),
    };
    for invalid in ["", "a\0b", &"x".repeat(4097)] {
        assert_eq!(
            execution.read(invalid, comparison("all", None)).await,
            Err(DiffError::Invalid)
        );
        assert_eq!(
            execution.read(cwd, file("HEAD", invalid)).await,
            Err(DiffError::Invalid)
        );
    }
    for invalid in ["", "-bad", "line\nbreak", &"x".repeat(513)] {
        for spec in [file(invalid, "src/file"), comparison("base", Some(invalid))] {
            assert_eq!(execution.read(cwd, spec).await, Err(DiffError::Invalid));
        }
    }
    let error = execution
        .read(cwd, comparison("unknown", None))
        .await
        .unwrap_err();
    assert_eq!(
        error.payload(),
        json!({"code":"NOT_ALLOWED","message":"Invalid diff path or comparison"})
    );
    assert_eq!(execution.metrics(), (0, 0, 0));
    assert_eq!(execution.0.permits.available_permits(), CAPACITY);
    assert!(execution.0.flights.lock().unwrap().is_empty());
    assert!(
        tokio::process::Command::new("/usr/bin/git")
            .args(["init", "-q"])
            .arg(root.path())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .status()
            .await
            .unwrap()
            .success()
    );
    let files = execution
        .read(cwd, comparison("uncommitted", None))
        .await
        .unwrap();
    assert!(files.is_empty());
    assert_eq!(execution.metrics(), (0, 1, 1));
    assert_eq!(execution.0.permits.available_permits(), CAPACITY);
    execution.shutdown().await;
}

#[test]
fn quoted_git_headers_are_decoded_once_and_invalid_paths_never_become_partial_results() {
    assert_eq!(
        patch_path(br#"diff --git "a/a\"b\tc" "b/a\"b\tc""#).unwrap(),
        "a\"b\tc"
    );
    assert_eq!(
        unquote(br#""\n\r\t\b\f\v\a\\\"\101""#).unwrap(),
        b"\n\r\t\x08\x0c\x0b\x07\\\"A"
    );
    for header in [
        r#"diff --git "a/unfinished"#,
        r#"diff --git "a/\1" "b/\1""#,
        r#"diff --git "a/\1z4" "b/\1z4""#,
        "diff --git a/old b/new",
        "diff --git a/old b/new\nrename to \"broken",
    ] {
        assert_eq!(patch_path(header.as_bytes()), Err(DiffError::Failed));
    }
    assert_eq!(parse_range("-4,2", '-'), Ok((4, 2)));
    for range in ["-x", "-2,x"] {
        assert_eq!(parse_range(range, '-'), Err(DiffError::Failed));
    }
}
