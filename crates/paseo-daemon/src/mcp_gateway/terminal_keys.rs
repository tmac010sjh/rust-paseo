//! v0.21.0 send_terminal_keys: one literal chunk or one key token per call.
use std::{borrow::Cow, sync::Arc};

use serde_json::json;

use super::{Tool, ToolError};
use crate::{
    dispatch::SessionDispatcher, terminal_model::TerminalInputMode,
    terminal_service::MAX_TERMINAL_INPUT_BYTES,
};

pub(super) fn tool(dispatcher: Arc<SessionDispatcher>) -> Tool {
    Tool::new(
        "send_terminal_keys",
        "Send text (up to 64 KiB UTF-8) or a key: Enter, Tab, Escape, Space, BSpace, Up, Down, Left, Right, Home, End, Insert, Delete, PageUp, PageDown or F1-F12. Combine C-/M-/S- for Ctrl/Alt/Shift. Set literal=true to send text unchanged.",
        json!({"type":"object","properties":{
            "terminalId":{"type":"string","minLength":1,"maxLength":200},
            "keys":{"type":"string","minLength":1,"maxLength":MAX_TERMINAL_INPUT_BYTES,
                    "x-maxUtf8Bytes":MAX_TERMINAL_INPUT_BYTES},
            "literal":{"type":"boolean"}
        },"required":["terminalId","keys"],"additionalProperties":false}),
        move |args| {
            let dispatcher = dispatcher.clone();
            async move {
                let id = args["terminalId"].as_str().expect("validated terminalId");
                let keys = args["keys"].as_str().expect("validated keys");
                let terminal = dispatcher
                    .terminal_for_input(id)
                    .await
                    .map_err(|_| ToolError::new("TERMINAL_NOT_FOUND", "Terminal was not found"))?;
                let input = if args["literal"] == true {
                    Cow::Borrowed(keys)
                } else {
                    // Only unmodified arrows and modified Enter depend on output
                    // modes. Never capture or replay the screen for ordinary text.
                    let mode = if matches!(
                        keys,
                        "Up" | "Down"
                            | "Left"
                            | "Right"
                            | "ArrowUp"
                            | "ArrowDown"
                            | "ArrowLeft"
                            | "ArrowRight"
                    ) || keys.ends_with("-Enter")
                    {
                        terminal.screen.input_mode().await.map_err(|_| {
                            ToolError::new(
                                "TERMINAL_INPUT_FAILED",
                                "Terminal input mode is unavailable",
                            )
                        })?
                    } else {
                        TerminalInputMode::default()
                    };
                    encode(keys, mode)
                };
                terminal.write(input.as_bytes()).await.map_err(|_| {
                    ToolError::new("TERMINAL_INPUT_FAILED", "Terminal did not accept input")
                })?;
                Ok(json!({"success":true}))
            }
        },
    )
}

fn encode(keys: &str, mode: TerminalInputMode) -> Cow<'_, str> {
    let mut token = keys;
    let (mut ctrl, mut alt, mut shift) = (false, false, false);
    while token.len() > 2 {
        match token.as_bytes() {
            [b'C', b'-', ..] => ctrl = true,
            [b'M', b'-', ..] => alt = true,
            [b'S', b'-', ..] => shift = true,
            _ => break,
        }
        token = &token[2..];
    }
    let modifier = 1 + u8::from(shift) + 2 * u8::from(alt) + 4 * u8::from(ctrl);
    let cursor = |suffix: char, ss3: bool| match modifier {
        1 if ss3 => format!("\x1bO{suffix}"),
        1 => format!("\x1b[{suffix}"),
        _ => format!("\x1b[1;{modifier}{suffix}"),
    };
    let tilde = |n| match modifier {
        1 => format!("\x1b[{n}~"),
        _ => format!("\x1b[{n};{modifier}~"),
    };
    let meta = if alt { "\x1b" } else { "" };
    let sequence = match token {
        "Enter" if modifier > 1 && mode.win32 => {
            let state = 16 * u8::from(shift) + 8 * u8::from(ctrl) + 2 * u8::from(alt);
            format!("\x1b[13;28;13;1;{state};1_")
        }
        "Enter" if modifier > 1 && mode.kitty => format!("\x1b[13;{modifier}u"),
        "Enter" => return Cow::Borrowed("\r"),
        "Tab" if modifier == 2 => return Cow::Borrowed("\x1b[Z"),
        "Tab" => format!("{meta}\t"),
        "BSpace" | "Backspace" => format!("{meta}\x7f"),
        "Escape" => return Cow::Borrowed("\x1b"),
        "Up" | "ArrowUp" => cursor('A', mode.application_cursor),
        "Down" | "ArrowDown" => cursor('B', mode.application_cursor),
        "Right" | "ArrowRight" => cursor('C', mode.application_cursor),
        "Left" | "ArrowLeft" => cursor('D', mode.application_cursor),
        "Home" => cursor('H', false),
        "End" => cursor('F', false),
        "Insert" => tilde(2),
        "Delete" => tilde(3),
        "PageUp" => tilde(5),
        "PageDown" => tilde(6),
        "F1" => cursor('P', true),
        "F2" => cursor('Q', true),
        "F3" => cursor('R', true),
        "F4" => cursor('S', true),
        "F5" => tilde(15),
        "F6" => tilde(17),
        "F7" => tilde(18),
        "F8" => tilde(19),
        "F9" => tilde(20),
        "F10" => tilde(21),
        "F11" => tilde(23),
        "F12" => tilde(24),
        _ => {
            let token = if token == "Space" { " " } else { token };
            // The upstream printable key contract is one UTF-16 unit. Unknown
            // tokens (including multiline text) retain the original prefixes.
            if modifier == 1
                || token.encode_utf16().take(2).count() != 1
                || token.contains(['\r', '\n', '\u{2028}', '\u{2029}'])
            {
                return Cow::Borrowed(if modifier == 1 { token } else { keys });
            }
            let mut text = if shift {
                token.to_uppercase()
            } else {
                token.to_owned()
            };
            if ctrl && text.chars().count() == 1 {
                let code = match text.chars().next().unwrap() {
                    ' ' | '@' | '2' => 0,
                    '[' | '3' => 27,
                    '\\' | '4' => 28,
                    ']' | '5' => 29,
                    '^' | '6' => 30,
                    '_' | '/' | '7' => 31,
                    '8' | '?' => 127,
                    ch => ch as u32 & 31,
                };
                text = char::from_u32(code).unwrap().to_string();
            }
            format!("{meta}{text}")
        }
    };
    Cow::Owned(sequence)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::terminal_model::TerminalModel;
    use std::num::NonZeroU16;

    #[test]
    fn key_tokens_preserve_text_and_apply_modifiers() {
        for (key, expected) in [
            ("C-r", "\x12"),
            ("C-Space", "\0"),
            ("C-M-?", "\x1b\x7f"),
            ("Space", " "),
            ("M-S-q", "\x1bQ"),
            ("BSpace", "\x7f"),
            ("S-Tab", "\x1b[Z"),
            ("S-Enter", "\r"),
            ("Up", "\x1b[A"),
            ("C-M-Left", "\x1b[1;7D"),
            ("M-Home", "\x1b[1;3H"),
            ("Delete", "\x1b[3~"),
            ("F1", "\x1bOP"),
            ("S-F12", "\x1b[24;2~"),
            ("C-unknown", "C-unknown"),
            ("C-\n", "C-\n"),
            ("多行\n文本", "多行\n文本"),
        ] {
            assert_eq!(encode(key, TerminalInputMode::default()), expected, "{key}");
        }
    }

    #[test]
    fn keys_follow_terminal_specific_modes_across_split_output_and_nested_restores() {
        let size = NonZeroU16::new(10).unwrap();
        let mut model = TerminalModel::new(size, size, 0);
        model.process(b"\x1b[?1h\x1b[>1");
        model.process(b"u");
        assert_eq!(encode("ArrowUp", model.input_mode()), "\x1bOA");
        assert_eq!(encode("S-Enter", model.input_mode()), "\x1b[13;2u");
        model.process(b"\x1b[>2u\x1b[=0;1u\x1b[?1l");
        assert_eq!(encode("Up", model.input_mode()), "\x1b[A");
        assert_eq!(encode("S-Enter", model.input_mode()), "\r");
        model.process(b"\x1b[<u\x1b[?9001h");
        assert_eq!(
            encode("C-M-Enter", model.input_mode()),
            "\x1b[13;28;13;1;10;1_"
        );
        model.process(b"\x1b[?9001l");
        assert_eq!(encode("C-Enter", model.input_mode()), "\x1b[13;5u");
        model.process(b"\x1b[<65535u");
        assert_eq!(encode("C-Enter", model.input_mode()), "\r");
    }
}

#[cfg(test)]
#[path = "keyboard_boundary_tests.rs"]
mod keyboard_boundary_tests;
