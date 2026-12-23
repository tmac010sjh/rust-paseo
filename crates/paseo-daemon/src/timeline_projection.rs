//! Storage owns normalization, admission, folding, retirement and selection.
pub(crate) use paseo_storage::timeline_reduce::Projection;

pub(crate) fn error(error: paseo_storage::StorageError) -> crate::dispatch::DispatchError {
    match error {
        paseo_storage::StorageError::Invalid(message) => {
            crate::dispatch::DispatchError::internal(message)
        }
        error => {
            crate::dispatch::DispatchError::storage_failure(error, "Timeline reduction failed")
        }
    }
}
