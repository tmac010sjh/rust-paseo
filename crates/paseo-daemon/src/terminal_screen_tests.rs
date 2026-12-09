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
    let replay = serialize(original.screen(), SCROLLBACK, &original.wraps()).unwrap();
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
    assert_eq!(restored.wraps().normal, original.wraps().normal);
    assert_eq!(restored.wraps().alternate, original.wraps().alternate);
    for row in 0..rows {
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
fn snapshot_preserves_decsc_cursor_and_rendition_for_later_decrc() {
    let mut original = parser(size(3, 8));
    original.process(b"\x1b[31;44m\x1b[3G\x1b7\x1b[0m\x1b[6G");
    let replay = serialize_with_saved(
        original.screen(),
        SCROLLBACK,
        &original.wraps(),
        &original.saved_cursors(),
    )
    .unwrap();
    let mut restored = parser(size(3, 8));
    restored.process(&replay.data);

    original.process(b"\x1b8!");
    restored.process(b"\x1b8!");
    assert_eq!(
        restored.screen().cursor_position(),
        original.screen().cursor_position()
    );
    for row in 0..3 {
        for col in 0..8 {
            let actual = restored.screen().cell(row, col).unwrap();
            let expected = original.screen().cell(row, col).unwrap();
            assert_eq!(
                actual.contents(),
                expected.contents(),
                "cell ({row}, {col}) contents"
            );
            assert_eq!(style(actual), style(expected), "cell ({row}, {col}) style");
        }
    }
}

#[test]
fn visible_history_replay_preserves_scrolled_background_cells() {
    let input = b"\x1b[1;3H\x1b7\x1b[2;1H\x1b[1;3;31;44mA\r\nB\x1b8!";
    let suffix = b"+\r\nLIVE";
    let mut original = parser(size(2, 8));
    original.process(input);
    original.process(suffix);
    original.process(suffix);
    // In this chain, ESC 8 restores the default rendition. The source VT
    // therefore leaves the newest row's untouched BCE tail at the default
    // background; v0.18.2's replay serializer colors that tail blue instead.
    assert_eq!(
        original.screen().cell(1, 4).unwrap().bgcolor(),
        vt100::Color::Default
    );
    let replay = serialize(original.screen(), 1, &original.wraps()).unwrap();
    let mut restored = parser(size(2, 8));
    restored.process(&replay.data);
    let history = original.screen().scrollback_len();
    let total = 1 + usize::from(original.screen().size().0.get());
    let start = history.saturating_sub(1);
    let mut expected = original.screen().clone();
    let mut actual = restored.screen().clone();
    for offset in 0..total {
        let index = start + offset;
        expected.set_scrollback(history.saturating_sub(index));
        actual.set_scrollback(1usize.saturating_sub(offset));
        let expected_row = if index < history {
            0
        } else {
            (index - history) as u16
        };
        let actual_row = if offset == 0 { 0 } else { (offset - 1) as u16 };
        for col in 0..8 {
            let a = actual.cell(actual_row, col).unwrap();
            let b = expected.cell(expected_row, col).unwrap();
            assert_eq!(
                a.contents(),
                b.contents(),
                "cell ({offset}, {col}) contents"
            );
            assert_eq!(style(a), style(b), "cell ({offset}, {col}) style");
        }
    }

    // Repeatedly capture the continuously advancing source, restore into a new
    // parser, and consume the same live suffix on both sides. This checks the
    // third and later cuts rather than only a standalone snapshot.
    for round in 0..6 {
        let replay = serialize(original.screen(), 1, &original.wraps()).unwrap();
        let mut restored = parser(size(2, 8));
        restored.process(&replay.data);
        for row in 0..2 {
            for col in 0..8 {
                let actual = restored.screen().cell(row, col).unwrap();
                let expected = original.screen().cell(row, col).unwrap();
                assert_eq!(
                    actual.contents(),
                    expected.contents(),
                    "round {round}, cell ({row}, {col})"
                );
                assert_eq!(
                    style(actual),
                    style(expected),
                    "round {round}, cell ({row}, {col})"
                );
            }
        }
        original.process(suffix);
        restored.process(suffix);
        for row in 0..2 {
            for col in 0..8 {
                let actual = restored.screen().cell(row, col).unwrap();
                let expected = original.screen().cell(row, col).unwrap();
                assert_eq!(
                    actual.contents(),
                    expected.contents(),
                    "round {round}, live cell ({row}, {col})"
                );
                assert_eq!(
                    style(actual),
                    style(expected),
                    "round {round}, live cell ({row}, {col})"
                );
            }
        }
    }
}

fn assert_region_state(actual: &TerminalModel, expected: &TerminalModel) {
    let actual = actual.screen();
    let expected = expected.screen();
    assert_eq!(actual.scroll_region(), expected.scroll_region());
    assert_eq!(actual.origin_mode(), expected.origin_mode());
    assert_eq!(actual.cursor_position(), expected.cursor_position());
    assert_eq!(
        actual.attributes_formatted(),
        expected.attributes_formatted()
    );
    assert_eq!(actual.alternate_screen(), expected.alternate_screen());
    assert_eq!(actual.scrollback_len(), expected.scrollback_len());
    assert_eq!(actual.tab_stops(), expected.tab_stops());
    for alternate in [false, true] {
        let a = actual.saved_cursor(alternate);
        let b = expected.saved_cursor(alternate);
        assert_eq!(
            a.as_ref().map(|s| (s.row, s.col, s.origin, &s.attributes)),
            b.as_ref().map(|s| (s.row, s.col, s.origin, &s.attributes))
        );
    }
    let (rows, cols) = expected.size();
    for row in 0..rows.get() {
        for col in 0..cols.get() {
            assert_eq!(
                actual.cell(row, col),
                expected.cell(row, col),
                "cell ({row}, {col})"
            );
        }
    }
}

#[test]
fn snapshot_restores_scroll_region_and_origin_before_live_scrolling() {
    for input in [
        &b"HEAD\r\nregion\r\nbody\r\nFOOT\x1b[2;3r\x1b[3;1H\x1b[44m"[..],
        &b"HEAD\r\nregion\r\nbody\r\nFOOT\x1b[2;3r\x1b[?6h\x1b[44m"[..],
    ] {
        let mut original = parser(size(4, 8));
        for byte in input {
            original.process(&[*byte]);
        }
        for _ in 0..6 {
            let replay = serialize_with_saved(
                original.screen(),
                SCROLLBACK,
                &original.wraps(),
                &original.saved_cursors(),
            )
            .unwrap();
            let mut restored = parser(size(4, 8));
            restored.process(&replay.data);
            assert_region_state(&restored, &original);
            for suffix in [&b"\x1b[2;1HX\r\nY\r\nZ"[..], &b"\x1b[1;1H\x1bM!"[..]] {
                original.process(suffix);
                restored.process(suffix);
                assert_region_state(&restored, &original);
            }
            assert_eq!(original.screen().scrollback_len(), 0);
            assert_eq!(original.screen().cell(3, 0).unwrap().contents(), "F");
        }
    }
}

#[test]
fn origin_snapshot_preserves_narrow_and_wide_pending_wrap() {
    for tail in ["12345678", "123456六"] {
        let mut original = parser(size(4, 8));
        original.process(b"HEAD\x1b[4;1HFOOT\x1b[2;3r\x1b[?6h\x1b[31;44m");
        original.process(tail.as_bytes());
        assert_eq!(original.screen().cursor_position(), (1, 8));
        let replay = serialize(original.screen(), 0, &original.wraps()).unwrap();
        let mut restored = parser(size(4, 8));
        restored.process(&replay.data);
        assert_region_state(&restored, &original);
        original.process(b"+\r\nNEXT");
        restored.process(b"+\r\nNEXT");
        assert_region_state(&restored, &original);
    }
}

#[test]
fn snapshot_preserves_saved_origin_independent_of_current_margins() {
    for input in [
        &b"HEAD\x1b[4;1HFOOT\x1b[2;3r\x1b[?6h\x1b[2;3H\x1b[31;44m\x1b7\x1b[?6l\x1b[3;4r\x1b[0m\x1b[4;6H"[..],
        &b"HEAD\x1b[4;1HFOOT\x1b[2;3H\x1b7\x1b[2;3r\x1b[?6h\x1b[44m"[..],
    ] {
        let mut original = parser(size(4, 8));
        original.process(input);
        let replay = serialize_with_saved(
            original.screen(),
            SCROLLBACK,
            &original.wraps(),
            &original.saved_cursors(),
        )
        .unwrap();
        let mut restored = parser(size(4, 8));
        restored.process(&replay.data);
        assert_region_state(&restored, &original);
        for suffix in [b"\x1b8!".as_slice(), b"\r\nX\r\nY\x1b[1;1H+"] {
            original.process(suffix);
            restored.process(suffix);
            assert_region_state(&restored, &original);
        }
    }
}

#[test]
fn restored_origin_cursor_clamps_to_current_margins_but_keeps_saved_row() {
    for (saved_row, expected_row) in [(1, 1), (4, 2)] {
        let mut model = parser(size(4, 8));
        model.process(format!("\x1b[?6h\x1b[{saved_row};3H\x1b7\x1b[2;3r\x1b8").as_bytes());
        assert_eq!(model.screen().cursor_position(), (expected_row, 2));
        assert_eq!(
            model.saved_cursors().normal.as_ref().unwrap().row,
            saved_row - 1
        );
        let replay = serialize(model.screen(), 0, &model.wraps()).unwrap();
        let mut restored = parser(size(4, 8));
        restored.process(&replay.data);
        assert_region_state(&restored, &model);
        for suffix in [b"!\r\n+".as_slice(), b"\x1b[1;4r\x1b8@"] {
            model.process(suffix);
            restored.process(suffix);
            assert_region_state(&restored, &model);
        }
    }
}

#[test]
fn empty_origin_pending_wrap_cut_fails_instead_of_silently_changing_cells() {
    for (input, message) in [(
        &b"\x1b[2;3r\x1b[?6h12345678\x1b[2K"[..],
        "empty pending-wrap cell",
    )] {
        let mut model = parser(size(4, 8));
        model.process(input);
        let error = serialize_with_saved(
            model.screen(),
            SCROLLBACK,
            &model.wraps(),
            &model.saved_cursors(),
        )
        .err()
        .expect("unsupported origin cursor must not produce an incorrect replay");
        assert_eq!(error.code, "CONFLICT");
        assert!(error.message.contains(message), "{}", error.message);
        model.process(b"\x1b[?6l\x1b[H");
        assert!(
            serialize_with_saved(
                model.screen(),
                SCROLLBACK,
                &model.wraps(),
                &model.saved_cursors(),
            )
            .is_ok(),
            "the next valid cut must still be restorable"
        );
    }
}

#[test]
fn normal_and_alternate_saved_slots_are_independent_across_exit_and_reentry() {
    let mut original = parser(size(4, 16));
    original.process(b"\x1b[3g\x1b[5G\x1bH\x1b[2;3H\x1b[31;44m\x1b7\x1b[?1049h\x1b[3g\x1b[11G\x1bH\x1b[3;5H\x1b[32;45m\x1b7\x1b[0m\x1b[1;2H");
    for suffix in [
        b"\t!\x1b8+".as_slice(),
        b"\x1b[?1049l\x1b8@",
        b"\x1b[?47h\x1b8#",
        b"\x1b[?47l\x1b[?47h\r\t!",
    ] {
        let replay = serialize(original.screen(), SCROLLBACK, &original.wraps()).unwrap();
        let mut restored = parser(size(4, 16));
        // Deliberately split every control and UTF-8 boundary in replay too.
        for byte in replay.data {
            restored.process(&[byte]);
        }
        assert_region_state(&restored, &original);
        original.process(suffix);
        restored.process(suffix);
        assert_region_state(&restored, &original);
    }
    original.process(b"\x1bc");
    assert!(original.saved_cursors().normal.is_none());
    assert!(original.saved_cursors().alternate.is_none());
    assert_eq!(original.screen().tab_stops(), vec![0, 8]);
}

#[test]
fn saved_pending_wrap_survives_redrawn_erased_and_inactive_alternate_rows() {
    for tail in ["12345678", "123456六"] {
        for alternate in [false, true] {
            for erase in [false, true] {
                let mut original = parser(size(4, 8));
                original.process(b"\x1b[2;3r\x1b[?6h\x1b[31;44m");
                if alternate {
                    original.process(b"\x1b[?1049h");
                }
                original.process(b"\x1b[2;1H");
                original.process(tail.as_bytes());
                original.process(b"\x1b7\x1b[?6l\x1b[0m\x1b[H");
                if erase {
                    original.process(b"\x1b[2J");
                }
                // Exit clears the alternate viewport, but not its saved X.
                for exit in [false, true] {
                    if alternate && exit {
                        original.process(b"\x1b[?1049l");
                    }
                    let replay = serialize(original.screen(), 0, &original.wraps()).unwrap();
                    let mut restored = parser(size(4, 8));
                    for byte in replay.data {
                        restored.process(&[byte]);
                    }
                    assert_region_state(&restored, &original);
                    if alternate && exit {
                        original.process(b"\x1b[?47h");
                        restored.process(b"\x1b[?47h");
                    }
                    original.process(b"\x1b8!\r\n+");
                    restored.process(b"\x1b8!\r\n+");
                    assert_region_state(&restored, &original);
                }
            }
        }
    }
}

#[test]
fn styled_null_runs_preserve_exact_cells_and_wrap_through_history_windows() {
    let left = "\x1b[31;1m六\x1b[2G \x1b[2G六\x1b[3G ";
    let right = "\x1b[5G\x1b[32;3m六\x1b[5G \x1b[4G六\x1b[4G ";
    for (rows, prefix) in [(3, ""), (2, "history\r\n")] {
        for input in [
            left.to_owned(),
            right.to_owned(),
            format!("{left}\r\n{right}"),
        ] {
            let mut original = parser(size(rows, 6));
            original.process(prefix.as_bytes());
            original.process(input.as_bytes());
            original.process(b"\x1b[0m\r\nTAIL");
            for scrollback in [0, 1, SCROLLBACK] {
                let replay = serialize(original.screen(), scrollback, &original.wraps()).unwrap();
                let mut restored = parser(size(rows, 6));
                restored.process(&replay.data);
                // The requested history window may omit older lines, but
                // every retained cell must keep null vs space and rendition.
                let mut expected = original.screen().clone();
                let mut actual = restored.screen().clone();
                for offset in 0..=original.screen().scrollback_len().min(scrollback) {
                    expected.set_scrollback(offset);
                    actual.set_scrollback(offset);
                    for row in 0..rows {
                        for col in 0..6 {
                            assert_eq!(
                                actual.cell(row, col),
                                expected.cell(row, col),
                                "offset={offset}, row={row}, col={col}, input={input:?}"
                            );
                        }
                    }
                }
                original.process(b"\x1b[H+\t!");
                restored.process(b"\x1b[H+\t!");
                for row in 0..rows {
                    for col in 0..6 {
                        assert_eq!(
                            restored.screen().cell(row, col),
                            original.screen().cell(row, col)
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn implicit_cursor_saves_share_the_kernel_slot_and_follow_resize() {
    for (save, restore) in [
        (b"\x1b7".as_slice(), b"\x1b8".as_slice()),
        (b"\x1b[s", b"\x1b[u"),
        (b"\x1b[?1048h", b"\x1b[?1048l"),
    ] {
        let mut model = parser(size(4, 16));
        model.process(b"\x1b[31;44m\x1b[4;12H");
        model.process(save);
        model.process(b"\x1b[0m\x1b[H");
        model.set_size(3.try_into().unwrap(), 8.try_into().unwrap());
        let saved = model.saved_cursors().normal.unwrap();
        assert_eq!((saved.row, saved.col), (2, 7));
        // Shrinking preserves the out-of-viewport stop until it is cleared.
        model.process(b"\x1b[3g");
        let replay = serialize(model.screen(), 0, &model.wraps()).unwrap();
        let mut restored = parser(size(3, 8));
        restored.process(&replay.data);
        model.process(restore);
        restored.process(restore);
        model.process(b"!");
        restored.process(b"!");
        assert_region_state(&restored, &model);
        assert_eq!(
            model.screen().cell(2, 7).unwrap().fgcolor(),
            vt100::Color::Idx(1)
        );
    }
}

#[test]
fn custom_tab_controls_use_stops_without_drawing_or_breaking_pending_wrap() {
    let mut model = parser(size(3, 16));
    for byte in b"\x1b[3g\x1b[4G\x1bH\x1b[8G\x1bH\x1b[13G\x1bH\x1b[8G\x1b[g\r" {
        model.process(&[*byte]);
    }
    assert_eq!(model.screen().tab_stops(), vec![3, 12]);
    for (control, expected) in [
        (b"\t".as_slice(), 3),
        (b"\x1b[I", 12),
        (b"\x1b[Z", 3),
        (b"\x1b[65535Z", 0),
        (b"\x1b[65535I", 15),
    ] {
        model.process(control);
        assert_eq!(model.screen().cursor_position(), (0, expected));
        assert!(model.screen().contents().is_empty());
    }
    model.process(b"\r123456789abcdefg\t\x1b[I\x1b[Z");
    assert_eq!(model.screen().cursor_position(), (0, 16));
    let replay = serialize(model.screen(), 0, &model.wraps()).unwrap();
    let mut restored = parser(size(3, 16));
    restored.process(&replay.data);
    model.process(b"!\r\n\t+");
    restored.process(b"!\r\n\t+");
    assert_region_state(&restored, &model);
}

#[test]
fn tab_resize_uses_last_stop_and_rejects_hidden_stops_until_representable() {
    let mut model = parser(size(3, 16));
    model.process(b"\x1b[3g\x1b[5G\x1bH\r");
    model.set_size(3.try_into().unwrap(), 24.try_into().unwrap());
    assert_eq!(model.screen().tab_stops(), vec![4, 12, 20]);
    model.set_size(3.try_into().unwrap(), 8.try_into().unwrap());
    assert_eq!(model.screen().tab_stops(), vec![4, 12, 20]);
    model.set_size(3.try_into().unwrap(), 8.try_into().unwrap());
    assert_eq!(model.screen().tab_stops(), vec![4, 12, 20]);
    let error = serialize(model.screen(), 0, &model.wraps()).err().unwrap();
    assert_eq!(error.code, "CONFLICT");
    model.process(b"\x1b[3g");
    model.set_size(3.try_into().unwrap(), 8.try_into().unwrap());
    assert!(
        model.screen().tab_stops().is_empty(),
        "unchanged dimensions do not reinitialize tabs"
    );
    assert!(serialize(model.screen(), 0, &model.wraps()).is_ok());
}

#[test]
fn snapshot_cut_waits_for_split_utf8_and_control_sequences_without_retaining_tails() {
    let mut model = parser(size(3, 8));
    for (prefix, suffix) in [
        (&b"text\xf0\x9f"[..], &b"\x98\x80"[..]),
        (&b"\x1b[31;"[..], &b"1mred"[..]),
        (&b"\x1b]2;title"[..], &b"\x07"[..]),
        (&b"\x1bP1;2qpayload\x1b"[..], &b"\\"[..]),
        (&b"\x1b "[..], &b"F"[..]),
    ] {
        model.process(prefix);
        assert!(!model.safe_cut(), "unsafe cut after {prefix:?}");
        model.process(suffix);
        assert!(model.safe_cut(), "safe cut after {suffix:?}");
    }

    model.process(b"\x1b]");
    model.process(&vec![b'x'; 64 * 1024]);
    assert!(
        !model.safe_cut(),
        "unterminated string remains unsafe at a bounded cut"
    );
    model.process(b"\x1b\\");
    assert!(model.safe_cut());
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
        &b"\x1b[1;3H\x1b7\x1b[2;1H\x1b[1;3;31;44mA\r\nB\x1b8!"[..],
        &b"\x1b[48;5;22m\x1b[2J\x1b[2;5H\x1b[38;2;7;19;103mRGB\x1b[?1h\x1b=\x1b[5 q"[..],
        &b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[Kz\x1b[?25l\x1b[?2004h"[..],
    ] {
        assert_roundtrip(input, 3, 8);
    }
    for input in [
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[Kz\x1b[?25l\x1b[?2004h\x1b[?1h\x1b[5 q"
            .as_slice(),
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[0Kz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[1Kz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[2Kz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[Xz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[0Jz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[1Jz",
        b"123456789abcdefghijABCDEFGHIJ\x1b[2;3H\x1b[2Jz",
    ] {
        assert_roundtrip(input, 3, 8);
    }
}

#[test]
fn incoming_wrap_tracks_erase_modes_without_erasing_neighbor_rows() {
    let source = b"123456789abcdefghij";
    let cases: &[(&[u8], &[bool])] = &[
        (b"\x1b[2;3H\x1b[K", &[false, true, true]),
        (b"\x1b[2;3H\x1b[2K", &[false, false, true]),
        (b"\x1b[2;1H\x1b[K", &[false, false, true]),
        (b"\x1b[2;3H\x1b[X", &[false, true, true]),
        (b"\x1b[1;1H\x1b[J", &[false, false, false]),
        (b"\x1b[2;3H\x1b[1J", &[false, false, true]),
    ];
    for (suffix, expected) in cases {
        let mut model = parser(size(3, 8));
        model.process(source);
        assert_eq!(&model.wraps().normal[..3], &[false, true, true]);
        model.process(suffix);
        assert_eq!(&model.wraps().normal[..3], *expected, "{suffix:?}");
    }
}

#[test]
fn wide_character_at_last_column_is_a_soft_wrap_but_explicit_newline_is_not() {
    for input in [
        "1234567六a",
        "\x1b[31;44m1234567六a",
        "12345678\r\x1b[7C\x1b[32m六a",
        "\x1b[7C六a",
    ] {
        let mut model = parser(size(3, 8));
        for &byte in input.as_bytes() {
            model.process(&[byte]);
        }
        assert!(model.screen().row_wrapped(0), "{input:?}");
        assert_eq!(model.screen().cell(1, 0).unwrap().contents(), "六");
        assert_eq!(model.screen().cursor_position(), (1, 3));
        assert_roundtrip(input.as_bytes(), 3, 8);
    }
    let mut hard = parser(size(3, 8));
    hard.process("1234567\r\n六a".as_bytes());
    assert!(!hard.screen().row_wrapped(0));
    // A pending wrap after a full row must not be mistaken for the gap case.
    assert_roundtrip("12345678六a".as_bytes(), 3, 8);
    assert_roundtrip("1234567六abcdef六abcdef六abcdef".as_bytes(), 2, 8);
}

#[test]
fn colored_scroll_and_erase_keep_only_background_without_changing_active_or_saved_state() {
    let mut model = parser(size(2, 8));
    model.process(b"\x1b[1;3H\x1b7\x1b[2;1H\x1b[1;3;31;44mA\r\nB");
    let screen = model.screen();
    assert_eq!(screen.cursor_position(), (1, 1));
    assert_eq!(screen.fgcolor(), vt100::Color::Idx(1));
    assert!(screen.bold() && screen.italic());
    for col in 1..8 {
        let cell = screen.cell(1, col).unwrap();
        assert!(!cell.has_contents() && !cell.bold() && !cell.italic());
        assert_eq!(cell.fgcolor(), vt100::Color::Default);
        assert_eq!(cell.bgcolor(), vt100::Color::Idx(4));
    }
    model.process(b"\x1b8");
    assert_eq!(model.screen().cursor_position(), (0, 2));
    model.process(b"\x1b[1;3;31;44m\x1b[K");
    let cell = model.screen().cell(0, 2).unwrap();
    assert!(!cell.has_contents() && !cell.bold() && !cell.italic());
    assert_eq!(cell.fgcolor(), vt100::Color::Default);
    assert_eq!(cell.bgcolor(), vt100::Color::Idx(4));
    assert_eq!(model.screen().fgcolor(), vt100::Color::Idx(1));
    assert!(model.screen().bold() && model.screen().italic());
    for input in [
        &b"\x1b[1;31;44m123456789abcdefghij"[..],
        &b"\x1b[38;2;7;19;103mRGB\x1b[48;5;22m\x1b[K"[..],
        &b"\x1b[31;44mA\r\nB\r\nC\x1b[1;3H\x1b[X"[..],
    ] {
        assert_roundtrip(input, 2, 8);
    }
}

#[test]
fn model_adapter_preserves_split_controls_csi_subparameters_and_ignored_strings() {
    let input = b"\x1b]2;title text\x1b\\abc\x1bP1;2qignored payload\x1b\\\r\n\x1b[38:2::7:19:103mRGB\x1b[0m\x1b[2;4H!\x1b[?1h\x1b[?2004h\x1b=\x1b[5 q\x1b[?25l\x1b[3\x08C?\x1b[123\x18x\x1b[2;3H\x1b7X\x1b8+\x1b[1K\x1b[3@z\x1b[2P";
    let mut native = vt100::Parser::new(
        NonZeroU16::new(4).unwrap(),
        NonZeroU16::new(20).unwrap(),
        SCROLLBACK,
    );
    native.process(input);
    for chunk in [1, 2, 3, 7, input.len()] {
        let mut model = parser(size(4, 20));
        for part in input.chunks(chunk) {
            model.process(part);
        }
        assert_eq!(
            model.screen().state_formatted(),
            native.screen().state_formatted()
        );
        assert_eq!(
            capture(model.screen(), &request(None, None)).unwrap(),
            capture(native.screen(), &request(None, None)).unwrap()
        );
    }
}

#[test]
fn alternate_screen_snapshot_keeps_saved_normal_screen_when_application_exits() {
    let input = b"normal\r\nretained\x1b[?1049h\x1b[2J\x1b[H\x1b[32mALT\x1b[2;2H!";
    assert_roundtrip(input, 4, 12);
    let mut original = parser(size(4, 12));
    original.process(input);
    let replay = serialize(original.screen(), SCROLLBACK, &original.wraps()).unwrap();
    let mut restored = parser(size(4, 12));
    restored.process(&replay.data);
    assert_eq!(restored.screen().fgcolor(), original.screen().fgcolor());
    assert_eq!(
        restored.screen().attributes_formatted(),
        original.screen().attributes_formatted()
    );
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
    let limited = serialize(model.screen(), 1, &model.wraps()).unwrap();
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
    assert!(serialize(model.screen(), SCROLLBACK, &model.wraps()).is_err());
    assert!(capture(model.screen(), &request(Some(-1), Some(-1))).is_ok());
    assert!(serialize(model.screen(), 0, &model.wraps()).is_ok());
}
