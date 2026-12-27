use super::*;
use std::os::unix::fs::{PermissionsExt, symlink};

#[test]
fn nested_redaction_and_data_uri_publication_are_idempotent() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("private");
    let mut row = json!({
        "content":[{"type":"image","data":""},{"type":"image","data":"data:image/webp;base64, +/ _-x"}],
        "structuredContent":[{"type":"image","data":"copy"},{"type":"image"},{"type":"other","data":"unchanged"}]
    });
    let mut images = split_images(&mut row);
    assert_eq!(images.len(), 1);
    assert_eq!(row["content"][1], json!({"type":"text","text":"[image]"}));
    assert_eq!(
        row["structuredContent"],
        json!([{"type":"image","data":"[image]"},{"type":"image"},{"type":"other","data":"unchanged"}])
    );
    assert!(split_images(&mut row).is_empty());
    let path = materialize(&dir, images.pop().unwrap()).unwrap();
    assert_eq!(path.extension().unwrap(), "webp");
    assert_eq!(fs::read(&path).unwrap(), [251, 255, 254]);
    assert_eq!(path.metadata().unwrap().mode() & 0o777, 0o600);
    let image = || Image {
        mime: "image/webp".into(),
        data: "+//+".into(),
    };
    let inode = path.metadata().unwrap().ino();
    assert_eq!(materialize(&dir, image()).unwrap(), path);
    assert_eq!(path.metadata().unwrap().ino(), inode);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(
        matches!(materialize(&dir,image()),Err(ProviderError::Config(msg)) if msg=="private attachment file unavailable")
    );
    let alias = home.path().join("alias");
    symlink(&dir, &alias).unwrap();
    assert!(
        matches!(materialize(&alias,image()),Err(ProviderError::Config(msg)) if msg=="private attachment directory unavailable")
    );
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        matches!(materialize(&dir,image()),Err(ProviderError::Config(msg)) if msg=="private attachment directory unavailable")
    );
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
    assert_eq!(encode_path(Path::new("a (b)/#")), r"a%20(b\)/%23");
}

#[test]
fn invalid_payload_and_non_file_destination_leave_no_temporary() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("images");
    let image = |data: &str| Image {
        mime: "application/octet-stream".into(),
        data: data.into(),
    };
    assert!(matches!(
        materialize(&dir, image("AB")),
        Err(ProviderError::InvalidFrame)
    ));
    assert!(!dir.exists());
    let path = materialize(&dir, image("data:")).unwrap();
    assert_eq!(path.extension().unwrap(), "bin");
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(
        matches!(materialize(&dir,image("data:")),Err(ProviderError::Config(msg)) if msg=="private attachment file unavailable")
    );
    assert!(path.is_dir());
    assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
}
