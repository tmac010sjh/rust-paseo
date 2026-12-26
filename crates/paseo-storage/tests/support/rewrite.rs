use std::{fs, os::unix::fs::MetadataExt, path::Path, time::UNIX_EPOCH};

/// Two writes can share a filesystem clock tick. Give this edit a distinct
/// version while keeping the inode and length used by the cache unchanged.
#[track_caller]
pub fn rewrite_same_len(path: &Path, bytes: &[u8]) {
    let before = path.metadata().unwrap();
    assert_eq!(before.len(), bytes.len() as u64);
    assert_ne!(fs::read(path).unwrap(), bytes);
    fs::write(path, bytes).unwrap();
    let file = fs::File::open(path).unwrap();
    file.set_modified(UNIX_EPOCH).unwrap();
    let after = file.metadata().unwrap();
    assert_eq!(after.ino(), before.ino());
    assert_eq!(after.len(), before.len());
    assert_ne!(after.modified().unwrap(), before.modified().unwrap());
}
