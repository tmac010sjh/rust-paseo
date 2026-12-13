//! Live management RPCs only exist when admission and revocation share one store.
use serde_json::{Value, json};

use crate::{
    daemon_password::{DaemonPasswordStore, PasswordError},
    dispatch::{DispatchError, Result, reply},
    session_context::SessionContext,
};

pub(crate) async fn set(
    store: Option<&DaemonPasswordStore>,
    context: Option<&SessionContext>,
    request: &Value,
) -> Result<Value> {
    let store = store.filter(|store| store.persistent()).ok_or_else(|| {
        DispatchError::unsupported(
            "Daemon password management is unavailable for this admission mode",
        )
    })?;
    let context = context.ok_or_else(|| {
        DispatchError::unsupported("Password management requires an authenticated session")
    })?;
    let session_id = context
        .client_id
        .get()
        .ok_or_else(|| DispatchError::internal("Missing authenticated session identity"))?;
    let local = context.auth_method.get() == Some(&"local_credential");
    // The strict protocol has already distinguished null (clear) from missing.
    let password = request["password"].as_str().map(str::to_owned);
    let current = request["currentPassword"].as_str().map(str::to_owned);
    let result = store
        .set_password_for_session(password, current, local, Some(session_id.clone()))
        .await
        .map_err(public_error)?;
    Ok(reply(
        "daemon.auth.password.set.response",
        json!({
            "requestId":request["requestId"],
            "passwordConfigured":result.password_configured,
            "disconnectedSessionCount":result.disconnected_session_count,
        }),
    ))
}

fn public_error(error: PasswordError) -> DispatchError {
    let message = match error {
        PasswordError::ManagedByEnv => "Daemon password is controlled by PASEO_PASSWORD",
        PasswordError::Empty => "Password cannot be empty",
        PasswordError::TooLong => "Password must be 72 bytes or fewer",
        PasswordError::CurrentRequired => "Current password is required",
        PasswordError::Incorrect => "Current password is incorrect",
        PasswordError::Changed => "Daemon password changed while request was in progress",
        PasswordError::Capacity => "Daemon password update capacity exceeded",
        PasswordError::Persistence => "Failed to persist daemon password",
        PasswordError::Worker => "Failed to update daemon password",
    };
    DispatchError::coded(error.code(), message)
}
