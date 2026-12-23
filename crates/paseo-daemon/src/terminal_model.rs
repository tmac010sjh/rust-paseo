//! Authoritative vt100 screen kernel plus a bounded snapshot-cut observer.
//! The kernel owns BCE, incoming wrap, pending wrap and DEC cursor saves.
use crate::terminal_wrap::TerminalWrap;
use std::num::NonZeroU16;

pub(crate) use vt100::SavedCursor;

#[derive(Default)]
pub(crate) struct SavedCursors {
    pub normal: Option<SavedCursor>,
    pub alternate: Option<SavedCursor>,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct TerminalInputMode {
    pub application_cursor: bool,
    pub kitty: bool,
    pub win32: bool,
}

// Only modified Enter needs keyboard extensions. Observe the already parsed
// CSI commands; don't retain PTY output or run another escape parser.
#[derive(Default)]
struct KeyboardModes {
    kitty: bool,
    win32: bool,
    // One bit per saved enabled state, newest at bit 0. Excess pops disable.
    stack: u32,
}

impl vt100::Callbacks for KeyboardModes {
    fn unhandled_csi(
        &mut self,
        _: &mut vt100::Screen,
        prefix: Option<u8>,
        second: Option<u8>,
        params: &[&[u16]],
        action: char,
    ) {
        if second.is_some() {
            return;
        }
        let first = params.first().and_then(|p| p.first()).copied();
        match (prefix, action) {
            (Some(b'?'), 'h' | 'l') if params.iter().any(|p| *p == [9001]) => {
                self.win32 = action == 'h';
            }
            (Some(b'>'), 'u') => {
                self.stack = (self.stack << 1) | u32::from(self.kitty);
                self.kitty = first != Some(0);
            }
            (Some(b'='), 'u') => {
                self.kitty = first.unwrap_or(0) != 0 && params.get(1).copied() != Some(&[0]);
            }
            (Some(b'<'), 'u') => {
                let count = u32::from(first.unwrap_or(1).max(1));
                self.kitty = self.stack.checked_shr(count - 1).unwrap_or(0) & 1 != 0;
                self.stack = self.stack.checked_shr(count).unwrap_or(0);
            }
            _ => {}
        }
    }
}

pub(crate) struct TerminalModel {
    terminal: vt100::Parser<KeyboardModes>,
    cut: ParserCut,
}

impl TerminalModel {
    pub fn new(rows: NonZeroU16, cols: NonZeroU16, scrollback: usize) -> Self {
        Self {
            terminal: vt100::Parser::new_with_callbacks(
                rows,
                cols,
                scrollback,
                KeyboardModes::default(),
            ),
            cut: ParserCut::default(),
        }
    }

    pub fn process(&mut self, bytes: &[u8]) {
        self.terminal.process(bytes);
        self.cut.advance(bytes);
    }

    pub fn input_mode(&self) -> TerminalInputMode {
        let keyboard = self.terminal.callbacks();
        TerminalInputMode {
            application_cursor: self.screen().application_cursor(),
            kitty: keyboard.kitty,
            win32: keyboard.win32,
        }
    }

    pub fn saved_cursors(&self) -> SavedCursors {
        SavedCursors {
            normal: self.screen().saved_cursor(false),
            alternate: self.screen().saved_cursor(true),
        }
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
