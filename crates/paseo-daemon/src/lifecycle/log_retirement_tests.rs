use super::*;

#[test]
fn failed_archive_rename_preserves_records_and_retry_rotates_exactly_once() {
    let home = tempfile::tempdir().unwrap();
    let first = LogRecord::new(1, LogLevel::Info, "test", LifecycleEvent::Started);
    let last = LogRecord::new(2, LogLevel::Info, "test", LifecycleEvent::Stopped);
    let start = first.json_line().unwrap();
    let stop = last.json_line().unwrap();
    let mut writer = JsonLogWriter::open(
        home.path(),
        RotationPolicy {
            max_bytes: start.len().max(stop.len()) as u64,
            archives: 2,
        },
    )
    .unwrap();
    writer.write_record(&first).unwrap();
    writer.sync_all().unwrap();
    let archive = home.path().join("daemon.log.1");
    fs::write(&archive, b"earlier\n").unwrap();
    // Read-only directory allows sync but denies the archive rename.
    use std::os::unix::fs::PermissionsExt;
    let original = fs::metadata(home.path()).unwrap().permissions();
    fs::set_permissions(home.path(), fs::Permissions::from_mode(0o500)).unwrap();
    let failed = writer.write_record(&last);
    fs::set_permissions(home.path(), original).unwrap();
    assert_eq!(failed.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
    assert!(writer.file.is_none());
    writer.sync_all().unwrap();
    assert_eq!(fs::read(&archive).unwrap(), b"earlier\n");
    assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), start);
    writer.write_record(&last).unwrap();
    writer.sync_all().unwrap();
    drop(writer);
    assert_eq!(
        fs::read(home.path().join("daemon.log.2")).unwrap(),
        b"earlier\n"
    );
    assert_eq!(fs::read(&archive).unwrap(), start);
    assert_eq!(fs::read(home.path().join("daemon.log")).unwrap(), stop);
    let reopened = JsonLogWriter::open(home.path(), RotationPolicy::default()).unwrap();
    assert_eq!(reopened.repaired_tail_bytes(), 0);
}
