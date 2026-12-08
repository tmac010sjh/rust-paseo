use super::*;

fn size(rows: u16, cols: u16) -> TerminalSize {
    TerminalSize { rows, cols }
}
fn request(start: Option<i64>, end: Option<i64>) -> Value {
    let mut value = json!({"terminalId":"test","requestId":"capture","stripAnsi":true});
    if let Some(start) = start {
        value["start"] = json!(start);
    }
    if let Some(end) = end {
        value["end"] = json!(end);
    }
    value
}
fn assert_roundtrip(input: &[u8], rows: u16, cols: u16) {
    let mut original = parser(size(rows, cols));
    // Split ANSI and UTF-8 across arbitrary PTY chunk boundaries.
    for byte in input {
        original.process(&[*byte]);
    }
    let replay = serialize(original.screen(), SCROLLBACK).unwrap();
    let mut restored = parser(size(rows, cols));
    restored.process(&replay.data);
    assert_eq!(
        capture(restored.screen(), &request(None, None)).unwrap(),
        capture(original.screen(), &request(None, None)).unwrap()
    );
    assert_eq!(
        restored.screen().cursor_position(),
        original.screen().cursor_position()
    );
    assert_eq!(
        restored.screen().alternate_screen(),
        original.screen().alternate_screen()
    );
    assert_eq!(
        restored.screen().hide_cursor(),
        original.screen().hide_cursor()
    );
    assert_eq!(
        restored.screen().bracketed_paste(),
        original.screen().bracketed_paste()
    );
    assert_eq!(
        restored.screen().application_cursor(),
        original.screen().application_cursor()
    );
    assert_eq!(
        restored.screen().application_keypad(),
        original.screen().application_keypad()
    );
    assert_eq!(
        restored.screen().cursor_style(),
        original.screen().cursor_style()
    );
    for row in 0..rows {
        assert_eq!(
            restored.screen().row_wrapped(row),
            original.screen().row_wrapped(row),
            "wrap at {row}"
        );
        for col in 0..cols {
            let a = restored.screen().cell(row, col).unwrap();
            let b = original.screen().cell(row, col).unwrap();
            assert_eq!(
                a.contents().trim_end(),
                b.contents().trim_end(),
                "cell ({row}, {col})"
            );
            assert_eq!(style(a), style(b), "cell style ({row}, {col})");
        }
    }
    // Later live bytes must continue from the exact restored cursor state.
    original.process(b"+\r\nNEXT");
    restored.process(b"+\r\nNEXT");
    assert_eq!(
        capture(restored.screen(), &request(None, None)).unwrap(),
        capture(original.screen(), &request(None, None)).unwrap()
    );
}

#[test]
fn restore_policy_matches_node_legacy_full_and_chunked_history_selection() {
    let request = json!({"restore":{"mode":"full-snapshot","scrollbackLines":0}});
    assert!(matches!(
        Restore::from_request(&request, true).unwrap(),
        Restore::Snapshot { scrollback: 0 }
    ));
    assert!(matches!(
        Restore::from_request(&request, false).unwrap(),
        Restore::Snapshot {
            scrollback: SCROLLBACK
        }
    ));
    assert!(matches!(
        Restore::from_request(&json!({}), true).unwrap(),
        Restore::Snapshot {
            scrollback: SCROLLBACK
        }
    ));
    assert!(matches!(
        Restore::from_request(&json!({"restore":{"mode":"visible-snapshot"}}), true).unwrap(),
        Restore::Snapshot { scrollback: 200 }
    ));
    assert!(matches!(
        Restore::from_request(&json!({"restore":{"mode":"live"}}), true).unwrap(),
        Restore::Live
    ));
}

#[test]
fn ansi_snapshot_reconstructs_overwrites_colors_wide_text_wrap_and_pending_cursor() {
    for input in [
        &b"old\rNEW\x1b[31;1m red\x1b[0m\r\nline2\x1b[1A\x1b[2C!"[..],
        "one\r\ntwo\r\nthree\r\nfour\r\nfive\r\n六e\u{301}".as_bytes(),
        &b"12345678"[..],
        "1234567六a".as_bytes(),
        &b"123456789\x1b[2;1H\x1b[2K"[..],
        &b"123456789\x1b[1;1H\x1b[7X"[..],
        &b"\x1b[48;5;22m\x1b[2J\x1b[2;5H\x1b[38;2;7;19;103mRGB\x1b[?1h\x1b=\x1b[5 q"[..],
        &b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[Kz\x1b[?25l\x1b[?2004h"[..],
    ] {
        assert_roundtrip(input, 3, 8);
    }
}

#[test]
fn alternate_screen_snapshot_keeps_saved_normal_screen_when_application_exits() {
    let input = b"normal\r\nretained\x1b[?1049h\x1b[2J\x1b[H\x1b[32mALT\x1b[2;2H!";
    assert_roundtrip(input, 4, 12);
    let mut original = parser(size(4, 12));
    original.process(input);
    let replay = serialize(original.screen(), SCROLLBACK).unwrap();
    let mut restored = parser(size(4, 12));
    restored.process(&replay.data);
    original.process(b"\x1b[?1049l");
    restored.process(b"\x1b[?1049l");
    assert_eq!(restored.screen().contents(), original.screen().contents());
    assert_eq!(
        restored.screen().cursor_position(),
        original.screen().cursor_position()
    );
}

#[test]
fn capture_has_inclusive_negative_and_clamped_ranges_and_rendered_text_for_both_strip_modes() {
    let mut model = parser(size(3, 8));
    model.process(b"a\r\nb\r\nc\r\nd\r\n\x1b[31me  ");
    let all = capture(model.screen(), &request(None, None)).unwrap();
    assert_eq!(all["lines"], json!(["a", "b", "c", "d", "e"]));
    assert_eq!(all["totalLines"], 5);
    assert_eq!(
        capture(model.screen(), &request(Some(-2), Some(-1))).unwrap()["lines"],
        json!(["d", "e"])
    );
    assert_eq!(
        capture(model.screen(), &request(Some(-100), Some(100))).unwrap()["lines"],
        all["lines"]
    );
    assert_eq!(
        capture(model.screen(), &request(Some(4), Some(2))).unwrap()["lines"],
        json!([])
    );
    let mut no_strip = request(None, None);
    no_strip["stripAnsi"] = json!(false);
    assert_eq!(capture(model.screen(), &no_strip).unwrap(), all);
    let limited = serialize(model.screen(), 1).unwrap();
    let mut restored = parser(size(3, 8));
    restored.process(&limited.data);
    assert_eq!(
        capture(restored.screen(), &request(None, None)).unwrap()["lines"],
        json!(["b", "c", "d", "e"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_initial_replay_fails_restore_and_capture_without_stopping_the_pty() {
    let home = tempfile::tempdir().unwrap();
    let mut options = paseo_pty::SessionOptions::new(home.path());
    options.command = "/bin/cat".into();
    options.inherit_env = false;
    let session = Session::spawn(options).await.unwrap();
    let mut subscription = session.attach();
    // Simulate TerminalManager returning after its retained prefix was evicted.
    subscription.replay.start_offset = 1;
    let (commands, receiver) = mpsc::channel(COMMANDS);
    let screen = TerminalScreen {
        commands,
        task: tokio::spawn(run(
            session.clone(),
            TerminalSize::default(),
            subscription,
            receiver,
        )),
    };
    let result = screen
        .attach(Restore::Snapshot {
            scrollback: SCROLLBACK,
        })
        .await;
    assert!(matches!(
        result,
        Err(DispatchError {
            code: "CONFLICT",
            ..
        })
    ));
    assert_eq!(
        screen.capture(&request(None, None)).await.unwrap_err().code,
        "CONFLICT"
    );
    assert!(!session.is_closing());
    session.close().await;
}

#[test]
fn bounded_scrollback_and_large_alternating_styles_reject_oversized_responses_explicitly() {
    let mut model = parser(size(128, 256));
    for _ in 0..SCROLLBACK + 128 {
        for _ in 0..128 {
            model.process(b"\x1b[31ma\x1b[32mb");
        }
        model.process(b"\r\n");
    }
    assert_eq!(model.screen().scrollback_len(), SCROLLBACK);
    assert!(capture(model.screen(), &request(None, None)).is_err());
    assert!(serialize(model.screen(), SCROLLBACK).is_err());
    assert!(capture(model.screen(), &request(Some(-1), Some(-1))).is_ok());
    assert!(serialize(model.screen(), 0).is_ok());
}
