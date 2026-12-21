use super::*;
use crate::target::DaemonTarget;
use serde_json::json;
use std::sync::atomic::{AtomicBool, Ordering};

#[test]
fn password_errors_and_cancelled_prompt_are_public_and_credential_free() {
    let _lock = PTY_LOCK.lock().unwrap();
    assert_eq!(persistence_error().code, "PASSWORD_SAVE_FAILED");
    assert_eq!(
        input_error().to_string(),
        "PASSWORD_INPUT_FAILED: Cannot read daemon password"
    );
    let cancel = AtomicBool::new(true);
    let error = prompt("ignored: ", &cancel).unwrap_err();
    assert_eq!(error.code, "PASSWORD_CANCELLED");
    assert!(!error.message.contains("ignored"));
    assert!(cancel.load(Ordering::Acquire));
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "PASSWORD_TTY_REQUIRED"
    );
    assert_eq!(
        HiddenTerminal::new().err().unwrap().code,
        "PASSWORD_INPUT_FAILED"
    );
}

#[test]
fn password_input_state_machine_preserves_utf8_controls_and_limits() {
    let mut input = PasswordBuffer::default();
    for byte in "old界".bytes() {
        assert!(matches!(input.push(byte), PasswordInput::Continue));
    }
    assert!(matches!(input.push(127), PasswordInput::Continue));
    assert_eq!(input.bytes.as_slice(), &b"old"[..]);
    assert!(matches!(input.push(21), PasswordInput::Continue));
    assert!(input.bytes.is_empty());
    for byte in b"new" {
        assert!(matches!(input.push(*byte), PasswordInput::Continue));
    }
    assert!(matches!(input.push(b'\r'), PasswordInput::Complete));
    assert_eq!(input.finish().unwrap(), "new");

    let mut exact_limit = PasswordBuffer::default();
    for _ in 0..72 {
        exact_limit.push(b'x');
    }
    assert_eq!(exact_limit.finish().unwrap().len(), 72);

    let mut too_long = PasswordBuffer::default();
    for _ in 0..1_000 {
        too_long.push(b'x');
    }
    assert_eq!(too_long.bytes.len(), 73);
    assert_eq!(too_long.finish().unwrap_err().code, "INVALID_PASSWORD");

    let mut cleared_overflow = PasswordBuffer::default();
    for _ in 0..73 {
        cleared_overflow.push(b'x');
    }
    cleared_overflow.push(21);
    cleared_overflow.push(b'y');
    assert_eq!(cleared_overflow.finish().unwrap(), "y");

    let mut empty = PasswordBuffer::default();
    assert!(matches!(empty.push(b'\n'), PasswordInput::Complete));
    assert_eq!(empty.finish().unwrap_err().code, "PASSWORD_REQUIRED");
    let mut invalid_utf8 = PasswordBuffer::default();
    invalid_utf8.push(0xff);
    assert_eq!(
        invalid_utf8.finish().unwrap_err().code,
        "PASSWORD_INPUT_FAILED"
    );
    let mut cancelled = PasswordBuffer::default();
    assert!(matches!(cancelled.push(3), PasswordInput::Cancel));
}

#[tokio::test]
async fn password_execute_rejects_remote_and_removes_offline_configuration() {
    let remote = DaemonTarget::Endpoint {
        address: "ws://user:secret@example.invalid".into(),
    };
    let home = tempfile::tempdir().unwrap();
    assert_eq!(
        execute(&remote, home.path(), true).await.unwrap_err().code,
        "LOCAL_OPERATION"
    );

    let storage = HomeStorage::new(home.path());
    storage
        .write_config(json!({
            "future": true,
            "daemon": {"auth": {"mode": "localCredential", "password": "stale"}}
        }))
        .await
        .unwrap();
    let result = execute(
        &DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home.path(),
        true,
    )
    .await
    .unwrap();
    assert_eq!(result["action"], "password_removed");
    assert_eq!(result["appliedLive"], false);
    assert_eq!(result["passwordConfigured"], false);
    let config = storage.read_config().await.unwrap().unwrap();
    assert_eq!(config["future"], true);
    assert_eq!(config["daemon"]["auth"]["mode"], "localCredential");
    assert!(config["daemon"]["auth"].get("password").is_none());
}

#[tokio::test]
async fn password_execute_offline_remove_cleans_empty_auth_container() {
    let home = tempfile::tempdir().unwrap();
    let storage = HomeStorage::new(home.path());
    storage
        .write_config(json!({"daemon":{"auth":{"password":"stale"}},"untouched":1}))
        .await
        .unwrap();
    let target = DaemonTarget::Local {
        home: home.path().to_path_buf(),
    };
    let result = execute(&target, home.path(), true).await.unwrap();
    assert_eq!(result["restartRequired"], false);
    let config = storage.read_config().await.unwrap().unwrap();
    assert!(config["daemon"].get("auth").is_none());
    assert_eq!(config["untouched"], 1);
}

struct Pty {
    master: Option<i32>,
    saved: i32,
}

impl Pty {
    fn new() -> Self {
        let mut master = 0;
        let mut slave = 0;
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null(),
                std::ptr::null(),
            )
        };
        assert_eq!(rc, 0);
        let saved = unsafe { libc::dup(0) };
        assert!(saved >= 0);
        assert_eq!(unsafe { libc::dup2(slave, 0) }, 0);
        unsafe { libc::close(slave) };
        Self {
            master: Some(master),
            saved,
        }
    }

    fn feed_after(&self, delay_ms: u64, data: Vec<u8>) {
        let master = self.master.unwrap();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            let mut offset = 0;
            while offset < data.len() {
                let written = unsafe {
                    libc::write(master, data[offset..].as_ptr().cast(), data.len() - offset)
                };
                if written <= 0 {
                    break;
                }
                offset += written as usize;
            }
        });
    }

    fn close_master_after(&mut self, delay_ms: u64) {
        let master = self.master.take().unwrap();
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(delay_ms));
            unsafe { libc::close(master) };
        });
    }
}

impl Drop for Pty {
    fn drop(&mut self) {
        unsafe {
            libc::dup2(self.saved, 0);
            libc::close(self.saved);
            if let Some(master) = self.master {
                libc::close(master);
            }
        }
    }
}

static PTY_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn prompt_confirmed_covers_terminal_success_and_error_paths() {
    let _lock = PTY_LOCK.lock().unwrap();
    let pty = Pty::new();
    pty.feed_after(120, b"secret\nsecret\n".to_vec());
    assert_eq!(prompt_confirmed(&AtomicBool::new(false)).unwrap(), "secret");
    pty.feed_after(120, b"one\ntwo\n".to_vec());
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "PASSWORD_MISMATCH"
    );
    pty.feed_after(120, vec![3]);
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "PASSWORD_CANCELLED"
    );
    pty.feed_after(120, b"\n".to_vec());
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "PASSWORD_REQUIRED"
    );
    pty.feed_after(120, {
        let mut bytes = vec![b'x'; 73];
        bytes.push(b'\n');
        bytes
    });
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "INVALID_PASSWORD"
    );
    let mut eof = Pty::new();
    eof.close_master_after(120);
    assert_eq!(
        prompt_confirmed(&AtomicBool::new(false)).unwrap_err().code,
        "PASSWORD_INPUT_FAILED"
    );
}

async fn local_password_peer(
    info: serde_json::Value,
    script: Vec<(&'static str, &'static str, serde_json::Value)>,
) -> (
    DaemonTarget,
    tempfile::TempDir,
    tokio::task::JoinHandle<Vec<serde_json::Value>>,
) {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::Message};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        let hello: serde_json::Value =
            serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap()).unwrap();
        assert_eq!(hello["type"], "hello");
        socket
            .send(Message::text(
                json!({"type":"session","message":{"type":"status","payload":info}}).to_string(),
            ))
            .await
            .unwrap();
        let mut observed = Vec::new();
        for (expected, response_type, mut payload) in script {
            let request: serde_json::Value =
                serde_json::from_str(socket.next().await.unwrap().unwrap().to_text().unwrap())
                    .unwrap();
            assert_eq!(request["message"]["type"], expected);
            payload["requestId"] = request["message"]["requestId"].clone();
            socket
                .send(Message::text(
                    json!({"type":"session","message":{"type":response_type,"payload":payload}})
                        .to_string(),
                ))
                .await
                .unwrap();
            observed.push(request["message"].clone());
        }
        observed
    });
    let home = tempfile::tempdir().unwrap();
    std::fs::write(
        home.path().join("paseo.pid"),
        json!({"listen":format!("ws://{address}/ws")}).to_string(),
    )
    .unwrap();
    (
        DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home,
        task,
    )
}

#[tokio::test]
async fn password_execute_live_management_covers_success_and_error_maps() {
    let info = json!({
        "status":"server_info",
        "features":{"daemonPasswordManagement":true},
        "localCredentialAuth":true
    });
    let (target, home, peer) = local_password_peer(
        info.clone(),
        vec![(
            "daemon.auth.password.set.request",
            "daemon.auth.password.set.response",
            json!({"passwordConfigured":false,"disconnectedSessionCount":3}),
        )],
    )
    .await;
    let result = execute(&target, home.path(), true).await.unwrap();
    assert_eq!(result["action"], "password_removed");
    assert_eq!(result["appliedLive"], true);
    assert_eq!(result["passwordConfigured"], false);
    assert_eq!(result["disconnectedSessionCount"], 3);
    assert_eq!(result["message"], "Daemon password removed.");
    let observed = peer.await.unwrap();
    assert!(observed[0]["password"].is_null());
    assert!(observed[0].get("currentPassword").is_none());

    for (remote_code, expected_code, expected_message) in [
        (
            "managed_by_env",
            "PASSWORD_MANAGED_BY_ENV",
            "Daemon password is controlled by PASEO_PASSWORD",
        ),
        (
            "current_password_required",
            "CURRENT_PASSWORD_REQUIRED",
            "Current password is required",
        ),
        (
            "incorrect_password",
            "INCORRECT_PASSWORD",
            "Current password is incorrect",
        ),
        (
            "invalid_password",
            "INVALID_PASSWORD",
            "Invalid daemon password",
        ),
        (
            "DAEMON_REQUEST_TIMEOUT",
            "DAEMON_REQUEST_TIMEOUT",
            "Daemon request timed out; mutation outcome may be unknown",
        ),
        (
            "DAEMON_CONNECTION_LOST",
            "DAEMON_CONNECTION_LOST",
            "Daemon connection closed; mutation outcome may be unknown",
        ),
        (
            "other",
            "PASSWORD_UPDATE_FAILED",
            "Failed to update daemon password",
        ),
    ] {
        let (target, home, peer) = local_password_peer(
            info.clone(),
            vec![(
                "daemon.auth.password.set.request",
                "daemon.auth.password.set.response",
                json!({"code":remote_code,"error":"remote message"}),
            )],
        )
        .await;
        let error = execute(&target, home.path(), true).await.unwrap_err();
        assert_eq!(error.code, expected_code, "{remote_code}");
        assert_eq!(error.message, expected_message, "{remote_code}");
        peer.await.unwrap();
    }

    for payload in [
        json!({"passwordConfigured":"yes","disconnectedSessionCount":1}),
        json!({"passwordConfigured":true}),
    ] {
        let (target, home, peer) = local_password_peer(
            info.clone(),
            vec![(
                "daemon.auth.password.set.request",
                "daemon.auth.password.set.response",
                payload,
            )],
        )
        .await;
        assert_eq!(
            execute(&target, home.path(), true).await.unwrap_err().code,
            "PROTOCOL_ERROR"
        );
        peer.await.unwrap();
    }

    // Running daemon without live password management saves offline and asks for restart.
    let (target, home2, peer) = local_password_peer(
        json!({
            "status":"server_info",
            "features":{"daemonPasswordManagement":false}
        }),
        vec![],
    )
    .await;
    let storage = HomeStorage::new(home2.path());
    storage
        .write_config(json!({
            "daemon":{"auth":{"mode":"nodeCompatible","password":"stale"}}
        }))
        .await
        .unwrap();
    let result = execute(&target, home2.path(), true).await.unwrap();
    assert_eq!(result["appliedLive"], false);
    assert_eq!(result["restartRequired"], true);
    assert_eq!(
        result["message"],
        "Password configuration saved; restart the selected daemon to apply it."
    );
    peer.await.unwrap();
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn password_execute_terminal_set_and_offline_errors_cover_remaining_paths() {
    let _lock = PTY_LOCK.lock().unwrap();
    let _env_guard = crate::TEST_ENV_LOCK.lock().await;
    unsafe {
        std::env::remove_var("PASEO_PASSWORD");
    }
    let home = tempfile::tempdir().unwrap();
    let pty = Pty::new();
    pty.feed_after(120, b"secret\nsecret\n".to_vec());
    let target = DaemonTarget::Local {
        home: home.path().to_path_buf(),
    };
    let result = execute(&target, home.path(), false).await.unwrap();
    assert_eq!(result["action"], "password_set");
    assert_eq!(result["appliedLive"], false);
    assert_eq!(result["passwordConfigured"], true);
    assert_eq!(
        result["message"],
        "Password configuration saved; the configured localCredential admission mode does not use passwords."
    );
    drop(pty);

    // nodeCompatible mode with no running daemon uses the apply-on-start message.
    let home = tempfile::tempdir().unwrap();
    let storage = HomeStorage::new(home.path());
    storage
        .write_config(json!({"daemon":{"auth":{"mode":"nodeCompatible"}}}))
        .await
        .unwrap();
    let pty = Pty::new();
    pty.feed_after(120, b"secret\nsecret\n".to_vec());
    let result = execute(
        &DaemonTarget::Local {
            home: home.path().to_path_buf(),
        },
        home.path(),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        result["message"],
        "Password configuration saved; it applies when the selected daemon starts."
    );
    drop(pty);

    // Live set-password prompts on the terminal and forwards PASEO_PASSWORD as current password.
    let (target, home, peer) = local_password_peer(
        json!({
            "status":"server_info",
            "features":{"daemonPasswordManagement":true},
            "localCredentialAuth":false
        }),
        vec![(
            "daemon.auth.password.set.request",
            "daemon.auth.password.set.response",
            json!({"passwordConfigured":true,"disconnectedSessionCount":1}),
        )],
    )
    .await;
    unsafe {
        std::env::set_var("PASEO_PASSWORD", "old-secret");
    }
    let pty = Pty::new();
    pty.feed_after(120, b"new-secret\nnew-secret\n".to_vec());
    let result = execute(&target, home.path(), false).await.unwrap();
    unsafe {
        std::env::remove_var("PASEO_PASSWORD");
    }
    assert_eq!(result["action"], "password_set");
    assert_eq!(result["appliedLive"], true);
    assert_eq!(result["passwordConfigured"], true);
    assert_eq!(result["message"], "Daemon password updated.");
    let observed = peer.await.unwrap();
    assert_eq!(observed[0]["password"], "new-secret");
    assert_eq!(observed[0]["currentPassword"], "old-secret");
    drop(pty);

    // Malformed persisted config reports a persistence error.
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.json"), "not json").unwrap();
    assert_eq!(
        execute(
            &DaemonTarget::Local {
                home: home.path().to_path_buf()
            },
            home.path(),
            true,
        )
        .await
        .unwrap_err()
        .code,
        "PASSWORD_SAVE_FAILED"
    );
    let home = tempfile::tempdir().unwrap();
    std::fs::write(home.path().join("config.json"), r#"{"daemon":"bad"}"#).unwrap();
    assert_eq!(
        execute(
            &DaemonTarget::Local {
                home: home.path().to_path_buf()
            },
            home.path(),
            true,
        )
        .await
        .unwrap_err()
        .code,
        "PASSWORD_SAVE_FAILED"
    );
}
