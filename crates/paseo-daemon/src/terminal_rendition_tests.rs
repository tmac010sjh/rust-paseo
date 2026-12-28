use super::*;

#[test]
fn styled_partial_wide_overwrites_keep_rendition_and_pending_wrap() {
    for sgr in ["1", "2", "3", "4", "7", "91;104"] {
        let input = format!("\x1b[{sgr}m六\x1b[2Gxabc六!");
        assert_roundtrip(input.as_bytes(), 4, 7);
    }
    assert_roundtrip(b"\x1b[1;3r\x1b[?6h\x1b[?25l\x1b[2;1Hhidden", 4, 9);
}

#[test]
fn repainting_the_second_cell_restores_both_halves_and_erases_empty_cells() {
    let mut model = parser(size(3, 8));
    model.process("六".as_bytes());
    let mut output = String::new();
    repaint_cell(&mut output, model.screen(), 0, 1, 0).unwrap();
    repaint_cell(&mut output, model.screen(), 0, 2, 0).unwrap();
    let mut target = parser(size(3, 8));
    target.process(b"old");
    target.process(output.as_bytes());
    for col in 0..3 {
        assert_eq!(target.screen().cell(0, col), model.screen().cell(0, col));
    }
    let mut invalid = String::new();
    let err = buffer(&mut invalid, model.screen(), SCROLLBACK, &[], None).unwrap_err();
    assert_eq!(
        (err.code, err.message.as_ref()),
        (
            "INTERNAL_ERROR",
            "Terminal wrap metadata does not match screen history"
        )
    );
    assert!(invalid.is_empty());
}
