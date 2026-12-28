use super::*;
use std::os::unix::{ffi::OsStrExt, fs::symlink};

#[tokio::test]
async fn invalid_names_are_not_projected_or_confused_with_replacement_characters() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_str().unwrap();
    for input in ["broken\0name", &"x".repeat(4097)] {
        let error = list_directory(cwd, Some(input), |_| false)
            .await
            .unwrap_err();
        assert_eq!(error.code, "INVALID_REQUEST");
        assert_eq!(error.message, "Invalid directory path");
    }
    let home = std::env::home_dir().unwrap();
    assert_eq!(resolve(root.path(), "~").unwrap(), home);
    assert_eq!(resolve(root.path(), "~/a/../b").unwrap(), home.join("b"));
    fs::write(
        root.path().join(std::ffi::OsStr::from_bytes(b"\xff")),
        b"invisible",
    )
    .await
    .unwrap();
    fs::write(root.path().join("�"), b"visible").await.unwrap();
    let result = list_directory(cwd, None, |_| false).await.unwrap();
    assert_eq!(result.entries.len(), 1);
    assert_eq!(result.entries[0].name, "�");
    assert_eq!(result.entries[0].size, 7);
}

#[tokio::test]
async fn replaced_directory_at_policy_check_is_not_followed_and_can_be_retried() {
    let root = tempfile::tempdir().unwrap();
    let cwd = root.path().to_str().unwrap();
    let dir = root.path().join("child");
    let old = root.path().join("old");
    fs::create_dir(&dir).await.unwrap();
    let error = list_directory(cwd, Some("child"), |path| {
        assert_eq!(path, dir);
        std::fs::rename(&dir, &old).unwrap();
        symlink(&old, &dir).unwrap();
        false
    })
    .await
    .unwrap_err();
    assert_eq!(error.code, "NOT_FOUND");
    assert_eq!(error.message, "Directory entry changed");
    fs::remove_file(&dir).await.unwrap();
    fs::rename(&old, &dir).await.unwrap();
    let result = list_directory(cwd, Some("child"), |_| false).await.unwrap();
    assert_eq!(result.path, "child");
    assert!(result.entries.is_empty());
}
