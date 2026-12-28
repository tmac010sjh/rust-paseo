use super::*;
use crate::terminal_model::TerminalModel;

#[test]
fn observed_modes_choose_modified_enter_without_altering_plain_keys() {
    let mut model = TerminalModel::new(4.try_into().unwrap(), 20.try_into().unwrap(), 0);
    for (input, expected) in [
        ("\x1b[=1;0u", "\r"),
        ("\x1b[=1u", "\x1b[13;5u"),
        ("\x1b[?9001h", "\x1b[13;28;13;1;8;1_"),
        ("\x1b[?9001l", "\x1b[13;5u"),
        ("\x1b[=0u", "\r"),
        ("\x1b[?9999h", "\r"),
        ("\x1b[>1 u", "\r"),
    ] {
        model.process(input.as_bytes());
        let mode = model.input_mode();
        assert_eq!(encode("C-Enter", mode), expected, "{input:?}");
        assert_eq!(encode("Enter", mode), "\r");
    }
    model.process(b"\x18\x1a");
    assert!(model.safe_cut());
    for (key, expected) in [
        ("Tab", "\t"),
        ("M-Tab", "\x1b\t"),
        ("S-Tab", "\x1b[Z"),
        ("C-S-ß", "SS"),
        ("C-Space", "\0"),
        ("M-BSpace", "\x1b\x7f"),
        ("Home", "\x1b[H"),
        ("End", "\x1b[F"),
        ("Insert", "\x1b[2~"),
        ("PageUp", "\x1b[5~"),
        ("PageDown", "\x1b[6~"),
        ("F1", "\x1bOP"),
        ("F2", "\x1bOQ"),
        ("F3", "\x1bOR"),
        ("F4", "\x1bOS"),
        ("F5", "\x1b[15~"),
        ("F6", "\x1b[17~"),
        ("F7", "\x1b[18~"),
        ("F8", "\x1b[19~"),
        ("F9", "\x1b[20~"),
        ("F10", "\x1b[21~"),
        ("F11", "\x1b[23~"),
        ("F12", "\x1b[24~"),
    ] {
        assert_eq!(encode(key, model.input_mode()), expected);
    }
}
