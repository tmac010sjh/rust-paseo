//! Bounded ANSI event adapter for the daemon's xterm-facing screen model.
//!
//! vt100 intentionally uses tmux's wrap policy for a wide character with only
//! one column left. Normalize that one boundary in the model; live PTY bytes
//! are never changed. VTE owns UTF-8/ANSI framing across arbitrary PTY chunks.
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
            model: ModelEvents(vt100::Parser::new(rows, cols, scrollback)),
        }
    }

    pub fn process(&mut self, bytes: &[u8]) {
        self.ansi.advance(&mut self.model, bytes);
    }

    pub fn screen(&self) -> &vt100::Screen {
        self.model.0.screen()
    }

    pub fn set_size(&mut self, rows: NonZeroU16, cols: NonZeroU16) {
        self.model.0.set_size(rows, cols);
    }
}

struct ModelEvents(vt100::Parser);
impl vte::Perform for ModelEvents {
    fn print(&mut self, character: char) {
        let screen = self.0.screen();
        let cols = screen.size().1.get();
        let (_, col) = screen.cursor_position();
        if cols > 1 && col == cols - 1 && character.width() == Some(2) {
            // xterm clears the unused last cell and joins the next row. Drawing
            // a space in the current attributes gives vt100 both that cell and
            // the wrap marker without moving the original cursor position.
            self.0.process(b" \x08");
        }
        let mut encoded = [0; 4];
        self.0
            .process(character.encode_utf8(&mut encoded).as_bytes());
    }

    fn execute(&mut self, byte: u8) {
        self.0.process(&[byte]);
    }

    fn esc_dispatch(&mut self, intermediates: &[u8], _ignore: bool, byte: u8) {
        self.0.process(b"\x1b");
        self.0.process(intermediates);
        self.0.process(&[byte]);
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
        self.0.process(sequence.as_bytes());
    }

    // OSC callbacks and DCS are intentionally inert in this screen-only model,
    // as they were with vt100's default callbacks. In particular, no clipboard,
    // terminal reply, palette or host side effect is emitted by the adapter.
}
