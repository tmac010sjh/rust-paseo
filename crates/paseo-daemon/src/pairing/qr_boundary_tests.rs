use super::*;

#[test]
fn missing_app_setting_and_malformed_terminal_sequences_do_not_hide_text() {
    let config = parse_config(&json!({"app":{}})).unwrap();
    assert_eq!(config.app_base_url, DEFAULT_APP_BASE_URL);
    assert!(!config.relay_enabled);
    assert_eq!(strip_sgr("\x1b[0;31mred\x1b[m"), "red");
    assert_eq!(strip_sgr("\x1b!\x1b[2Kleft\x1b[1"), "\x1b!�left�");
    assert_eq!(qr_visible_width("\x1b[2Kleft"), 5);
}

#[test]
fn broken_module_dimensions_or_quiet_zones_are_not_pairing_offers() {
    let row = |width| format!("{QR_SGR_START}{}{QR_SGR_END}", " ".repeat(width));
    for width in [0, 8, 28, 30] {
        assert_eq!(decode_qr_payload(&row(width)), None);
    }
    assert!(qr_module_grid(&format!("{}\n{}", row(29), row(30))).is_none());
    let qr = render_qr("hello").unwrap();
    assert_eq!(decode_qr_payload(&qr).as_deref(), Some("hello"));
    let mut lines = qr.lines().map(str::to_string).collect::<Vec<_>>();
    lines[QR_MARGIN / 2] = lines[QR_MARGIN / 2].replacen(' ', "▀", 1);
    assert_eq!(decode_qr_payload(&lines.join("\n")), None);
}

#[test]
fn corrupted_format_and_segment_lengths_fail_without_a_partial_payload() {
    let qr = render_qr("hello").unwrap();
    let grid = qr_module_grid(&qr).unwrap();
    let size = grid[0].len() - 2 * QR_MARGIN;
    assert_eq!(size, 21);
    let change = |points: &[(usize, usize)]| {
        let mut broken = grid.clone();
        for &(x, y) in points {
            broken[y + QR_MARGIN][x + QR_MARGIN] ^= true;
        }
        broken
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[top, bottom]| {
                let body: String = top
                    .iter()
                    .zip(bottom)
                    .map(|(&a, &b)| match (a, b) {
                        (true, true) => '█',
                        (true, false) => '▀',
                        (false, true) => '▄',
                        _ => ' ',
                    })
                    .collect();
                format!("{QR_SGR_START}{body}{QR_SGR_END}")
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    // Format bit 0 in either copy, then both. The first data column pair
    // holds the mode and byte count in upward zigzag order for version 1.
    assert_eq!(change(&[]), qr);
    for broken in [
        change(&[(8, 0)]),
        change(&[(8, 0), (20, 8)]),
        change(&[(20, 20)]),
        change(&[(20, 18)]),
    ] {
        assert_eq!(decode_qr_payload(&broken), None);
    }
    let mut offset = 6;
    assert_eq!(qr_read_field(&[0xff], &mut offset, 3), None);
    assert_eq!(offset, 6);
    assert_eq!(qr_alignment_positions(32), [6, 34, 60, 86, 112, 138]);
}
