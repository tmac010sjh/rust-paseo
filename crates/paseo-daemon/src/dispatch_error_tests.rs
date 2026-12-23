use super::DispatchError;
use paseo_storage::StorageError;

#[test]
fn descriptor_exhaustion_is_not_reported_as_generic_or_startup_failure() {
    for errno in [libc::ENFILE, libc::EMFILE] {
        let error = DispatchError::from(StorageError::Io(std::io::Error::from_raw_os_error(errno)));
        assert_eq!(error.code, "LOCAL_RESOURCE_EXHAUSTED");
        assert!(error.message.contains("file descriptor"));

        let projection_error = crate::timeline_projection::error(StorageError::Io(
            std::io::Error::from_raw_os_error(errno),
        ));
        assert_eq!(projection_error.code, "LOCAL_RESOURCE_EXHAUSTED");
        assert!(projection_error.message.contains("file descriptor"));
    }
}
