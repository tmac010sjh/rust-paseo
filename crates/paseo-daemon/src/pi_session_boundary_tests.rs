use super::*;
use std::{fs, os::unix::fs::symlink};

fn rejected<T>(result: Result<T>) {
    let error = result.err().expect("accepted inconsistent session");
    assert_eq!(error.code, "INTERNAL_ERROR");
    assert_eq!(error.message, "Invalid Pi session persistence");
}

#[tokio::test]
async fn recovery_rejects_invalid_handles_and_headers_without_rewriting_the_reserved_file() {
    let home = tempfile::tempdir().unwrap();
    let root = home.path();
    let path = default_file(root, "agent");
    let legacy =
        json!({"nativeHandle":path,"provider":"pi","sessionId":"s","metadata":{"cwd":"/repo"}});
    for (field, bad) in [
        ("native_id", json!("")),
        ("native_id", json!("a".repeat(1025))),
        ("provider", json!("other")),
        ("cwd", json!("/different")),
    ] {
        let mut handle = legacy.clone();
        handle[field] = bad;
        rejected(normalize_resume(root, "agent", "/repo", &handle));
    }
    let handle = normalize_resume(root, "agent", "/repo", &legacy).unwrap();
    assert_eq!(
        handle,
        json!({"nativeHandle":path,"provider":"pi","native_id":"s","cwd":"/repo"})
    );
    rejected(validate_resume_file(&handle).await);
    assert!(!path.exists());
    let header = "{\"type\":\"session\",\"id\":\"s\",\"cwd\":\"/repo\"}\n";
    for data in [
        format!("{}{}", " ".repeat(16384), header),
        header.trim_end().to_string(),
        header.replace("session", "event"),
        header.replace("/repo", "/other"),
    ] {
        fs::write(&path, &data).unwrap();
        rejected(validate_resume_file(&handle).await);
        assert_eq!(fs::read_to_string(&path).unwrap(), data);
    }
    fs::write(&path, header).unwrap();
    validate_resume_file(&handle).await.unwrap();
    assert_eq!(
        fs::metadata(&path).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(fs::read_to_string(path).unwrap(), header);
}

#[tokio::test]
async fn a_linked_parent_never_receives_a_reservation_and_repair_allows_one_create() {
    let home = tempfile::tempdir().unwrap();
    let path = default_file(home.path(), "agent");
    let parent = path.parent().unwrap();
    let other = home.path().join("unrelated");
    fs::create_dir(&other).unwrap();
    symlink(&other, parent).unwrap();
    rejected(prepare_file(path.clone(), true, false).await);
    assert_eq!(fs::read_dir(&other).unwrap().count(), 0);
    fs::remove_file(parent).unwrap();
    prepare_file(path.clone(), true, false).await.unwrap();
    fs::write(&path, b"existing").unwrap();
    rejected(prepare_file(path.clone(), true, false).await);
    assert_eq!(fs::read(&path).unwrap(), b"existing");
}
