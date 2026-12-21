//! Local password administration. Credential values never enter output or argv.
use std::{
    io::{IsTerminal, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use paseo_daemon::daemon_password::{DaemonPasswordStore, PasswordError};
use paseo_storage::HomeStorage;
use serde_json::{Value, json};

use crate::{
    CliError,
    client::{Client, RPC_TIMEOUT, read_instance},
    target::DaemonTarget,
};

pub async fn execute(
    target: &DaemonTarget,
    auth_home: &Path,
    remove: bool,
) -> Result<Value, CliError> {
    let DaemonTarget::Local { home } = target else {
        return Err(CliError::new(
            "LOCAL_OPERATION",
            "This is a local operation; use --home. --host is not supported.",
        ));
    };
    let password = if remove {
        None
    } else {
        Some(read_confirmed().await?)
    };
    let running = read_instance(home)?.is_some();
    if running {
        // Connection errors and RPC rejections never fall through to a disk edit.
        let mut client = Client::connect_with_preference(target, auth_home, true).await?;
        if client.info["features"]["daemonPasswordManagement"] == true {
            let mut request =
                json!({"type":"daemon.auth.password.set.request","password":password});
            if client.info["localCredentialAuth"] != true
                && let Ok(current) = std::env::var("PASEO_PASSWORD")
                && !current.is_empty()
            {
                request["currentPassword"] = json!(current);
            }
            let result = client
                .request(request, RPC_TIMEOUT)
                .await
                .map_err(|error| {
                    // Only fixed, public diagnostics are forwarded. Never trust a
                    // remote daemon to return a credential-free error message.
                    let (code, message) = match error.code.as_str() {
                        "managed_by_env" => (
                            "PASSWORD_MANAGED_BY_ENV",
                            "Daemon password is controlled by PASEO_PASSWORD",
                        ),
                        "current_password_required" => {
                            ("CURRENT_PASSWORD_REQUIRED", "Current password is required")
                        }
                        "incorrect_password" => {
                            ("INCORRECT_PASSWORD", "Current password is incorrect")
                        }
                        "invalid_password" => ("INVALID_PASSWORD", "Invalid daemon password"),
                        "DAEMON_REQUEST_TIMEOUT" => (
                            "DAEMON_REQUEST_TIMEOUT",
                            "Daemon request timed out; mutation outcome may be unknown",
                        ),
                        "DAEMON_CONNECTION_LOST" => (
                            "DAEMON_CONNECTION_LOST",
                            "Daemon connection closed; mutation outcome may be unknown",
                        ),
                        _ => ("PASSWORD_UPDATE_FAILED", "Failed to update daemon password"),
                    };
                    CliError::new(code, message)
                })?;
            let configured = result["passwordConfigured"].as_bool().ok_or_else(|| {
                CliError::new("PROTOCOL_ERROR", "Invalid daemon password response")
            })?;
            let disconnected = result["disconnectedSessionCount"].as_u64().ok_or_else(|| {
                CliError::new("PROTOCOL_ERROR", "Invalid daemon password response")
            })?;
            return Ok(json!({
                "action":if remove {"password_removed"} else {"password_set"},
                "appliedLive":true,
                "passwordConfigured":configured,
                "disconnectedSessionCount":disconnected,
                "configPath":home.join("config.json"),
                "message":if remove {"Daemon password removed."} else {"Daemon password updated."},
            }));
        }
    }
    let storage = HomeStorage::new(home);
    let document = storage
        .read_config()
        .await
        .map_err(|_| persistence_error())?;
    let hash = document
        .as_ref()
        .and_then(|config| config["daemon"]["auth"]["password"].as_str())
        .map(str::to_owned);
    let password_mode = document
        .as_ref()
        .is_some_and(|config| config["daemon"]["auth"]["mode"] == "nodeCompatible");
    let configured = if remove {
        // Offline removal edits the persisted key, even if it is empty or stale.
        // The live store's "already clear" no-op applies to runtime state only.
        storage
            .update_config(|config| {
                let invalid =
                    || paseo_storage::StorageError::Invalid("invalid daemon auth configuration");
                if let Some(daemon) = config.get_mut("daemon") {
                    let daemon = daemon.as_object_mut().ok_or_else(invalid)?;
                    if let Some(auth) = daemon.get_mut("auth") {
                        let auth = auth.as_object_mut().ok_or_else(invalid)?;
                        auth.remove("password");
                        if auth.is_empty() {
                            daemon.remove("auth");
                        }
                    }
                }
                Ok(())
            })
            .await
            .map_err(|_| persistence_error())?;
        false
    } else {
        DaemonPasswordStore::new(hash, false, Some(storage))
            .set_password(password, None, true)
            .await
            .map_err(|error| match error {
                PasswordError::Empty => {
                    CliError::new("PASSWORD_REQUIRED", "Password cannot be empty")
                }
                PasswordError::TooLong => {
                    CliError::new("INVALID_PASSWORD", "Password must be 72 bytes or fewer")
                }
                _ => persistence_error(),
            })?
            .password_configured
    };
    Ok(json!({
        "action":if remove {"password_removed"} else {"password_set"},
        "appliedLive":false,
        "passwordConfigured":configured,
        "disconnectedSessionCount":0,
        "configPath":home.join("config.json"),
        "restartRequired":running,
        "message":if !password_mode {
            "Password configuration saved; the configured localCredential admission mode does not use passwords."
        } else if running {
            "Password configuration saved; restart the selected daemon to apply it."
        } else {
            "Password configuration saved; it applies when the selected daemon starts."
        },
    }))
}

fn persistence_error() -> CliError {
    CliError::new("PASSWORD_SAVE_FAILED", "Failed to persist daemon password")
}

async fn read_confirmed() -> Result<String, CliError> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut interrupt = signal(SignalKind::interrupt()).map_err(|_| input_error())?;
    let mut terminate = signal(SignalKind::terminate()).map_err(|_| input_error())?;
    let cancel = Arc::new(AtomicBool::new(false));
    let reader_cancel = cancel.clone();
    let mut reader = tokio::task::spawn_blocking(move || prompt_confirmed(&reader_cancel));
    let result = tokio::select! {
        result = &mut reader => result,
        _ = async { tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} } } => {
            cancel.store(true, Ordering::Release);
            reader.await
        }
    };
    result.map_err(|_| input_error())?
}

fn prompt_confirmed(cancel: &AtomicBool) -> Result<String, CliError> {
    if !std::io::stdin().is_terminal() {
        return Err(CliError::new(
            "PASSWORD_TTY_REQUIRED",
            "daemon set-password needs a terminal to read the password",
        ));
    }
    let _terminal = HiddenTerminal::new()?;
    let password = prompt("New daemon password: ", cancel)?;
    let confirm = prompt("Confirm daemon password: ", cancel)?;
    if password != confirm {
        return Err(CliError::new("PASSWORD_MISMATCH", "Passwords do not match"));
    }
    Ok(password)
}

/// Keep ISIG off while reading: Ctrl-C is handled as a byte so cancellation also
/// runs the restoration guard. Canonical editing is implemented without echo.
fn prompt(label: &str, cancel: &AtomicBool) -> Result<String, CliError> {
    let mut output = std::io::stderr().lock();
    output
        .write_all(label.as_bytes())
        .and_then(|_| output.flush())
        .map_err(|_| input_error())?;
    let mut input = PasswordBuffer::default();
    let result = loop {
        if cancel.load(Ordering::Acquire) {
            break Err(CliError::new(
                "PASSWORD_CANCELLED",
                "Password update cancelled",
            ));
        }
        let mut poll = libc::pollfd {
            fd: libc::STDIN_FILENO,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: one initialized pollfd and a bounded timeout; no ownership transfer.
        let ready = unsafe { libc::poll(&mut poll, 1, 100) };
        if ready == 0 {
            continue;
        }
        if ready < 0 {
            if std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            break Err(input_error());
        }
        let mut byte = [0_u8];
        // SAFETY: byte is writable for the requested one byte; stdin is borrowed.
        if unsafe { libc::read(libc::STDIN_FILENO, byte.as_mut_ptr().cast(), 1) } != 1 {
            break Err(input_error());
        }
        match input.push(byte[0]) {
            PasswordInput::Continue => {}
            PasswordInput::Complete => break Ok(()),
            PasswordInput::Cancel => {
                break Err(CliError::new(
                    "PASSWORD_CANCELLED",
                    "Password update cancelled",
                ));
            }
        }
    };
    let _ = writeln!(output);
    result?;
    input.finish()
}

#[derive(Default)]
struct PasswordBuffer {
    bytes: Vec<u8>,
    overlong: bool,
}

enum PasswordInput {
    Continue,
    Complete,
    Cancel,
}

impl PasswordBuffer {
    fn push(&mut self, value: u8) -> PasswordInput {
        match value {
            b'\n' | b'\r' => PasswordInput::Complete,
            3 | 4 | 26 => PasswordInput::Cancel,
            8 | 127 => {
                // Delete one complete UTF-8 character, not one byte.
                if let Some(last) = self.bytes.pop()
                    && last & 0xc0 == 0x80
                {
                    while self.bytes.last().is_some_and(|byte| byte & 0xc0 == 0x80) {
                        self.bytes.pop();
                    }
                    self.bytes.pop();
                }
                PasswordInput::Continue
            }
            21 => {
                self.bytes.clear();
                self.overlong = false;
                PasswordInput::Continue
            }
            value => {
                // Keep one byte beyond the limit so finish can reject the entry.
                if self.bytes.len() < 73 {
                    self.bytes.push(value);
                }
                self.overlong |= self.bytes.len() > 72;
                PasswordInput::Continue
            }
        }
    }

    fn finish(self) -> Result<String, CliError> {
        if self.bytes.is_empty() {
            return Err(CliError::new(
                "PASSWORD_REQUIRED",
                "Password cannot be empty",
            ));
        }
        if self.overlong || self.bytes.len() > 72 {
            return Err(CliError::new(
                "INVALID_PASSWORD",
                "Password must be 72 bytes or fewer",
            ));
        }
        String::from_utf8(self.bytes).map_err(|_| input_error())
    }
}

fn input_error() -> CliError {
    CliError::new("PASSWORD_INPUT_FAILED", "Cannot read daemon password")
}

struct HiddenTerminal(libc::termios);
impl HiddenTerminal {
    fn new() -> Result<Self, CliError> {
        let mut state = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: tcgetattr initializes termios on success; fd 0 is borrowed.
        if unsafe { libc::tcgetattr(libc::STDIN_FILENO, state.as_mut_ptr()) } != 0 {
            return Err(input_error());
        }
        // SAFETY: success above initialized every termios field.
        let previous = unsafe { state.assume_init() };
        let mut hidden = previous;
        hidden.c_lflag &= !(libc::ECHO | libc::ECHONL | libc::ICANON | libc::ISIG);
        hidden.c_cc[libc::VMIN] = 1;
        hidden.c_cc[libc::VTIME] = 0;
        // SAFETY: points to a valid termios; the guard restores the borrowed fd.
        if unsafe { libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, &hidden) } != 0 {
            return Err(input_error());
        }
        Ok(Self(previous))
    }
}
impl Drop for HiddenTerminal {
    fn drop(&mut self) {
        // SAFETY: restore the exact termios obtained for this process's stdin.
        unsafe {
            libc::tcsetattr(libc::STDIN_FILENO, libc::TCSAFLUSH, &self.0);
        }
    }
}

#[cfg(test)]
#[path = "password_tests.rs"]
mod password_tests;
