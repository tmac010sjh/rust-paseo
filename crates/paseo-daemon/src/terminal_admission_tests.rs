//! Rejections must not consume a workspace lock, terminal slot or PTY.
use super::*;
use crate::resource_locks::ResourceLocks;

#[tokio::test]
async fn invalid_terminal_creation_releases_capacity_and_leaves_no_record() {
    let home = tempfile::tempdir().unwrap();
    let service = TerminalService::new(home.path());
    let locks = ResourceLocks::default();
    let mut changes = service.subscribe_changes();
    let name_error = "Terminal name must contain 1 to 200 bytes";
    let invalid_cmd = "Invalid terminal command";
    let invalid_arg = "Invalid terminal argument";
    for (request, message) in [
        (
            json!({"defaultColors":true}),
            "Invalid terminal defaultColors",
        ),
        (json!({"name":"  "}), name_error),
        (json!({"name":"é".repeat(101)}), name_error),
        (json!({"command":true}), invalid_cmd),
        (json!({"command":""}), invalid_cmd),
        (json!({"command":"x".repeat(4097)}), invalid_cmd),
        (json!({"command":"x\0y"}), invalid_cmd),
        (json!({"args":vec!["x";129]}), "Too many terminal arguments"),
        (json!({"args":[null]}), invalid_arg),
        (json!({"args":["x".repeat(4097)]}), invalid_arg),
        (json!({"args":["x\0"]}), invalid_arg),
        (
            json!({"size":{"rows":1.5,"cols":2}}),
            "Terminal dimensions must be positive 16-bit integers",
        ),
    ] {
        let guard = locks.lock("ws".into()).await;
        let error = service
            .create(&request, home.path().into(), "ws".into(), guard)
            .await
            .unwrap_err();
        assert_eq!(
            (error.code, error.message.as_ref()),
            ("INVALID_REQUEST", message)
        );
        assert_eq!(service.capacity.available_permits(), MAX_TERMINALS);
        assert!(service.list().await.is_empty());
    }
    assert!(changes.try_recv().is_err());
    assert!(!service.home.exists());
    service.shutdown().await;
}

#[tokio::test]
async fn script_pty_stays_read_only_and_rejected_input_never_changes_the_size_owner() {
    let home = tempfile::tempdir().unwrap();
    let service = TerminalService::new(home.path());
    for script in [true, false] {
        let mut options = SessionOptions::new(home.path());
        options.inherit_env = false;
        options.command = "/bin/cat".into();
        let size = options.size;
        let terminal = service
            .launch(
                options,
                home.path().into(),
                "ws".into(),
                "cat".into(),
                script,
            )
            .await
            .unwrap();
        let before = terminal.info();
        let mut changes = service.subscribe_changes();
        for title in [" ".to_owned(), "a".repeat(201)] {
            let err = service
                .rename(&json!({"terminalId":terminal.id,"title":title}))
                .await
                .unwrap_err();
            assert_eq!(
                err.message.as_ref(),
                "Terminal title must contain 1 to 200 bytes"
            );
        }
        let error = terminal
            .write(&vec![0; MAX_TERMINAL_INPUT_BYTES + 1])
            .await
            .unwrap_err();
        assert_eq!(error.code, "INVALID_REQUEST");
        if script {
            assert_eq!(error.message.as_ref(), "Service terminals are read-only");
            let err = service
                .rename(&json!({"terminalId":terminal.id,"title":"rename"}))
                .await
                .unwrap_err();
            assert_eq!(err.message.as_ref(), "Service terminals are read-only");
            terminal
                .resize(SizeSource::Socket(Weak::new()), &json!({"rows":4,"cols":7}))
                .await
                .unwrap();
            assert!(!service.kill(&terminal.id).await);
        } else {
            assert_eq!(error.message.as_ref(), "Terminal input exceeds chunk limit");
        }
        assert_eq!(terminal.info(), before);
        assert!(changes.try_recv().is_err());
        {
            let state = terminal.input.lock().await;
            assert!(state.owner.is_none());
            assert_eq!(state.size, Some(size));
        }
        service.close_record(&terminal).await;
        terminal.session.wait().await;
        assert!(service.list().await.is_empty());
        drop(terminal);
        assert_eq!(service.capacity.available_permits(), MAX_TERMINALS);
    }
    service.shutdown().await;
}
