//! Bounded ANSI event adapter for the daemon's xterm-facing screen model.
//!
//! vt100 intentionally uses tmux's wrap policy for a wide character with only
//! one column left. Normalize that boundary and xterm's erase/background rules
//! in the model; live PTY bytes are never changed. VTE owns UTF-8/ANSI framing
//! across arbitrary PTY chunks.
use std::{fmt::Write as _, num::NonZeroU16};
use unicode_width::UnicodeWidthChar as _;

pub(crate) struct TerminalModel {
    ansi: vte::Parser,
    model: ModelEvents,
}

impl TerminalModel {
    pub fn new(rows: NonZeroU16, cols: NonZeroU16, scrollback: usize) -> Self {
        Self {
            ansi: vte::Parser::new(),
            model: ModelEvents {
                terminal: vt100::Parser::new(rows, cols, scrollback),
                full_region: true,
            },
        }
    }

    pub fn process(&mut self, bytes: &[u8]) {
        self.ansi.advance(&mut self.model, bytes);
    }

    pub fn screen(&self) -> &vt100::Screen {
        self.model.terminal.screen()
    }

    pub fn set_size(&mut self, rows: NonZeroU16, cols: NonZeroU16) {
        self.model.terminal.set_size(rows, cols);
    }
}

struct ModelEvents {
    terminal: vt100::Parser,
    // Region/origin restoration is outside the current compatibility claim.
    // Leave such streams to vt100 without applying absolute-position fixups.
    full_region: bool,
}

impl ModelEvents {
    fn erase_attributes(&self) -> String {
        let mut attributes = String::from("\x1b[0m");
        let code = match self.terminal.screen().bgcolor() {
            vt100::Color::Default => return attributes,
            vt100::Color::Idx(index) if index < 16 => {
                (40 + u16::from(index % 8) + if index >= 8 { 60 } else { 0 }).to_string()
            }
            vt100::Color::Idx(index) => format!("48;5;{index}"),
            vt100::Color::Rgb(r, g, b) => format!("48;2;{r};{g};{b}"),
        };
        write!(&mut attributes, "\x1b[{code}m").expect("writing to String");
        attributes
    }

    /// Paint only the untouched part of a newly scrolled-in blank row. Absolute
    /// positions avoid modifying the independent DECSC save slot. A pending
    /// wrap cursor cannot be restored that way, so that boundary stays excluded.
    fn new_row_background(&mut self, start: u16) {
        let screen = self.terminal.screen();
        let (row, col) = screen.cursor_position();
        let cols = screen.size().1.get();
        if start >= cols || col >= cols || screen.bgcolor() == vt100::Color::Default {
            return;
        }
        let attributes = screen.attributes_formatted();
        let erase = self.erase_attributes();
        self.terminal.process(
            format!(
                "{erase}\x1b[{};{}H\x1b[{}X\x1b[{};{}H{attributes}",
                row + 1,
                start + 1,
                cols - start,
                row + 1,
                col + 1
            )
            .as_bytes(),
        );
    }
}

impl vte::Perform for ModelEvents {
    fn print(&mut self, character: char) {
        let screen = self.terminal.screen();
        let (rows, cols) = screen.size();
        let (row, col) = screen.cursor_position();
        let width = character.width().unwrap_or(1) as u16;
        let scrolls = self.full_region
            && row == rows.get() - 1
            && width > 0
            && width <= cols.get()
            && col + width > cols.get();
        let cols = cols.get();
        if cols > 1 && col == cols - 1 && width == 2 {
            // xterm clears the unused last cell and joins the next row. Drawing
            // a space in the current attributes gives vt100 both that cell and
            // the wrap marker without moving the original cursor position.
            self.terminal.process(b" \x08");
        }
        let mut encoded = [0; 4];
        self.terminal
            .process(character.encode_utf8(&mut encoded).as_bytes());
        if scrolls {
            self.new_row_background(self.terminal.screen().cursor_position().1);
        }
    }

    fn execute(&mut self, byte: u8) {
        let screen = self.terminal.screen();
        let scrolls = self.full_region
            && matches!(byte, 10..=12)
            && screen.cursor_position().0 == screen.size().0.get() - 1;
        self.terminal.process(&[byte]);
        if scrolls {
            self.new_row_background(0);
        }
    }

    fn esc_dispatch(&mut self, intermediates: &[u8], _ignore: bool, byte: u8) {
        if intermediates.is_empty() && byte == b'c' {
            self.full_region = true;
        }
        self.terminal.process(b"\x1b");
        self.terminal.process(intermediates);
        self.terminal.process(&[byte]);
    }

    fn csi_dispatch(
        &mut self,
        params: &vte::Params,
        intermediates: &[u8],
        _ignore: bool,
        character: char,
    ) {
        // VTE bounds parameters and intermediates. Reconstruct a complete CSI,
        // including private prefixes and colon subparameters, before handing it
        // to vt100. C0 events embedded in a CSI have already run in order.
        let mut sequence = String::from("\x1b[");
        for &byte in intermediates.iter().filter(|&&byte| byte >= 0x3c) {
            sequence.push(char::from(byte));
        }
        for (index, parameter) in params.iter().enumerate() {
            if index != 0 {
                sequence.push(';');
            }
            for (index, value) in parameter.iter().enumerate() {
                if index != 0 {
                    sequence.push(':');
                }
                write!(&mut sequence, "{value}").expect("writing to String");
            }
        }
        for &byte in intermediates.iter().filter(|&&byte| byte < 0x3c) {
            sequence.push(char::from(byte));
        }
        sequence.push(character);
        if (character == 'r' && intermediates.is_empty())
            || (matches!(character, 'h' | 'l')
                && intermediates == b"?"
                && params.iter().any(|parameter| parameter == [6]))
        {
            self.full_region = false;
        }
        if matches!(character, 'J' | 'K' | 'X')
            && (intermediates.is_empty() || intermediates == b"?")
        {
            let attributes = self.terminal.screen().attributes_formatted();
            let erase = self.erase_attributes();
            self.terminal.process(erase.as_bytes());
            self.terminal.process(sequence.as_bytes());
            self.terminal.process(attributes.as_bytes());
        } else {
            self.terminal.process(sequence.as_bytes());
        }
    }

    // OSC callbacks and DCS are intentionally inert in this screen-only model,
    // as they were with vt100's default callbacks. In particular, no clipboard,
    // terminal reply, palette or host side effect is emitted by the adapter.
}
