//! Authoritative vt100 screen kernel plus a bounded snapshot-cut observer.
//! The kernel owns BCE, incoming wrap, pending wrap and DEC cursor saves.
use crate::terminal_wrap::TerminalWrap;
use std::num::NonZeroU16;

#[derive(Clone, Debug)]
pub(crate) struct SavedCursor {
    pub row: u16,
    pub col: u16,
    pub attributes: String,
    pub origin: bool,
}

#[derive(Default)]
pub(crate) struct SavedCursors {
    pub normal: Option<SavedCursor>,
    pub alternate: Option<SavedCursor>,
}

impl SavedCursors {
    fn set(&mut self, alternate: bool, cursor: SavedCursor) {
        if alternate {
            self.alternate = Some(cursor);
        } else {
            self.normal = Some(cursor);
        }
    }

    fn clear(&mut self) {
        self.normal = None;
        self.alternate = None;
    }
}

pub(crate) struct TerminalModel {
    terminal: vt100::Parser,
    cut: ParserCut,
    saved: SavedCursors,
}

impl TerminalModel {
    pub fn new(rows: NonZeroU16, cols: NonZeroU16, scrollback: usize) -> Self {
        Self {
            terminal: vt100::Parser::new(rows, cols, scrollback),
            cut: ParserCut::default(),
            saved: SavedCursors::default(),
        }
    }

    pub fn process(&mut self, bytes: &[u8]) {
        let mut start = 0;
        for (index, &byte) in bytes.iter().enumerate() {
            if self.cut.is_decsc(byte) {
                self.terminal.process(&bytes[start..index]);
                let screen = self.terminal.screen();
                let (row, col) = screen.cursor_position();
                let saved = SavedCursor {
                    row,
                    col,
                    attributes: screen.attributes_formatted(),
                    origin: screen.origin_mode(),
                };
                self.saved.set(screen.alternate_screen(), saved);
                self.terminal.process(&bytes[index..index + 1]);
                start = index + 1;
            } else if self.cut.is_ris(byte) {
                self.terminal.process(&bytes[start..index]);
                self.saved.clear();
                self.terminal.process(&bytes[index..index + 1]);
                start = index + 1;
            }
            self.cut.advance(&[byte]);
        }
        self.terminal.process(&bytes[start..]);
    }

    pub fn saved_cursors(&self) -> &SavedCursors {
        &self.saved
    }

    pub fn safe_cut(&self) -> bool {
        self.cut.is_safe()
    }

    pub fn screen(&self) -> &vt100::Screen {
        self.terminal.screen()
    }

    pub fn wraps(&self) -> TerminalWrap {
        TerminalWrap::from_screen(self.screen())
    }

    pub fn set_size(&mut self, rows: NonZeroU16, cols: NonZeroU16) {
        self.terminal.set_size(rows, cols);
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
    fn is_decsc(&self, byte: u8) -> bool {
        self.state == CutState::Escape && byte == b'7'
    }

    fn is_ris(&self, byte: u8) -> bool {
        self.state == CutState::Escape && byte == b'c'
    }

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
