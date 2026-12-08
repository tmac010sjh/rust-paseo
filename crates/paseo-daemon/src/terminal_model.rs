//! Bounded ANSI event adapter for the daemon's xterm-facing screen model.
//!
//! vt100 intentionally uses tmux's wrap policy for a wide character with only
//! one column left. Normalize that boundary and xterm's erase/background rules
//! in the model; live PTY bytes are never changed. VTE owns UTF-8/ANSI framing
//! across arbitrary PTY chunks.
use crate::terminal_wrap::TerminalWrap;
use std::{fmt::Write as _, num::NonZeroU16};
use unicode_width::UnicodeWidthChar as _;

pub(crate) struct TerminalModel {
    ansi: vte::Parser,
    model: ModelEvents,
    cut: ParserCut,
}

impl TerminalModel {
    pub fn new(rows: NonZeroU16, cols: NonZeroU16, scrollback: usize) -> Self {
        Self {
            ansi: vte::Parser::new(),
            model: ModelEvents {
                terminal: vt100::Parser::new(rows, cols, scrollback),
                full_region: true,
                wraps: TerminalWrap::new(rows.get(), scrollback),
            },
            cut: ParserCut::default(),
        }
    }

    pub fn process(&mut self, bytes: &[u8]) {
        self.ansi.advance(&mut self.model, bytes);
        self.cut.advance(bytes);
    }

    pub fn safe_cut(&self) -> bool {
        self.cut.is_safe()
    }

    pub fn screen(&self) -> &vt100::Screen {
        self.model.terminal.screen()
    }

    pub fn wraps(&self) -> &TerminalWrap {
        &self.model.wraps
    }

    pub fn set_size(&mut self, rows: NonZeroU16, cols: NonZeroU16) {
        let old_cols = self.screen().size().1.get();
        let before = buffer_screens(self.screen());
        self.model.terminal.set_size(rows, cols);
        let after = buffer_screens(self.screen());
        self.model.wraps.resize(&before, &after, old_cols);
    }
}

/// Snapshot each buffer without changing the live parser or its saved slots.
pub(crate) fn buffer_screens(screen: &vt100::Screen) -> [vt100::Screen; 2] {
    let mut temporary = vt100::Parser::new(screen.size().0, screen.size().1, 0);
    *temporary.screen_mut() = screen.clone();
    if screen.alternate_screen() {
        temporary.process(b"\x1b[?47l");
        [temporary.screen().clone(), screen.clone()]
    } else {
        temporary.process(b"\x1b[?47h");
        [screen.clone(), temporary.screen().clone()]
    }
}

struct ParserCut {
    state: CutState,
    utf8_remaining: u8,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum CutState {
    #[default]
    Ground,
    Escape,
    EscapeIntermediate,
    Csi,
    Osc,
    OscEscape,
    ControlString,
    ControlStringEscape,
}

impl Default for ParserCut {
    fn default() -> Self {
        Self {
            state: CutState::Ground,
            utf8_remaining: 0,
        }
    }
}

impl ParserCut {
    fn advance(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            if matches!(byte, 0x18 | 0x1a) && self.state != CutState::Ground {
                self.finish();
                continue;
            }
            match self.state {
                CutState::Ground => {
                    if self.utf8_remaining != 0 {
                        if (0x80..=0xbf).contains(&byte) {
                            self.utf8_remaining -= 1;
                            continue;
                        }
                        self.utf8_remaining = 0;
                    }
                    match byte {
                        0x1b => self.begin(CutState::Escape),
                        0x90 | 0x98 | 0x9e | 0x9f => self.begin(CutState::ControlString),
                        0x9b => self.begin(CutState::Csi),
                        0x9d => self.begin(CutState::Osc),
                        0xc2..=0xdf => self.utf8_remaining = 1,
                        0xe0..=0xef => self.utf8_remaining = 2,
                        0xf0..=0xf4 => self.utf8_remaining = 3,
                        _ => {}
                    }
                }
                CutState::Escape => match byte {
                    b'[' => self.state = CutState::Csi,
                    b']' => self.state = CutState::Osc,
                    b'P' | b'X' | b'^' | b'_' => self.state = CutState::ControlString,
                    0x20..=0x2f => self.state = CutState::EscapeIntermediate,
                    0x30..=0x7e | 0x18 | 0x1a => self.finish(),
                    0x1b => self.state = CutState::Escape,
                    _ => {}
                },
                CutState::EscapeIntermediate => match byte {
                    0x20..=0x2f => {}
                    0x30..=0x7e | 0x18 | 0x1a => self.finish(),
                    0x1b => self.state = CutState::Escape,
                    _ => {}
                },
                CutState::Csi => match byte {
                    0x40..=0x7e | 0x18 | 0x1a => self.finish(),
                    0x1b => self.state = CutState::Escape,
                    _ => {}
                },
                CutState::Osc => match byte {
                    0x07 | 0x9c => self.finish(),
                    0x1b => self.state = CutState::OscEscape,
                    _ => {}
                },
                CutState::OscEscape => match byte {
                    b'\\' => self.finish(),
                    0x1b => {}
                    0x07 | 0x9c => self.finish(),
                    _ => self.state = CutState::Osc,
                },
                CutState::ControlString => match byte {
                    0x9c => self.finish(),
                    0x1b => self.state = CutState::ControlStringEscape,
                    _ => {}
                },
                CutState::ControlStringEscape => match byte {
                    b'\\' => self.finish(),
                    0x1b => {}
                    _ => self.state = CutState::ControlString,
                },
            }
        }
    }

    fn begin(&mut self, state: CutState) {
        self.state = state;
    }

    fn finish(&mut self) {
        self.state = CutState::Ground;
    }

    fn is_safe(&self) -> bool {
        self.state == CutState::Ground && self.utf8_remaining == 0
    }
}

struct ModelEvents {
    terminal: vt100::Parser,
    wraps: TerminalWrap,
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
        if width > 0 && width <= cols && col + width > cols {
            self.wraps.advance_row(screen, true);
        }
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
        if matches!(byte, 10..=12) {
            self.wraps.advance_row(screen, false);
        }
        self.terminal.process(&[byte]);
        if scrolls {
            self.new_row_background(0);
        }
    }

    fn esc_dispatch(&mut self, intermediates: &[u8], _ignore: bool, byte: u8) {
        if intermediates.is_empty() {
            match byte {
                b'c' => {
                    self.full_region = true;
                    self.wraps = TerminalWrap::new(
                        self.terminal.screen().size().0.get(),
                        self.wraps.capacity(),
                    );
                }
                b'M' => self.wraps.reverse_index(self.terminal.screen()),
                _ => {}
            }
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
        self.wraps
            .csi(self.terminal.screen(), params, intermediates, character);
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
