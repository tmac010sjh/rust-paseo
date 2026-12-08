//! Bounded xterm incoming-wrap metadata, independent of vt100's outgoing flag.
//! Erasing a row must not erase the next row's record of how it was reached.
use vt100::Screen;

pub(crate) struct TerminalWrap {
    pub normal: Vec<bool>,
    pub alternate: Vec<bool>,
    rows: usize,
    capacity: usize,
    regions: [(usize, usize); 2],
}

impl TerminalWrap {
    pub fn new(rows: u16, capacity: usize) -> Self {
        let rows = usize::from(rows);
        Self {
            normal: vec![false; rows],
            alternate: vec![false; rows],
            rows,
            capacity,
            regions: [(0, rows - 1); 2],
        }
    }

    fn lines(&mut self, alternate: bool) -> &mut Vec<bool> {
        if alternate {
            &mut self.alternate
        } else {
            &mut self.normal
        }
    }

    fn region(&self, alternate: bool) -> (usize, usize) {
        self.regions[usize::from(alternate)]
    }

    fn set(&mut self, alternate: bool, row: usize, wrapped: bool) {
        let rows = self.rows;
        let lines = self.lines(alternate);
        let history = lines.len() - rows;
        if let Some(line) = lines.get_mut(history + row) {
            *line = wrapped;
        }
    }

    fn scroll_up(&mut self, alternate: bool, top: usize, bottom: usize, count: usize) {
        let rows = self.rows;
        let capacity = if alternate { 0 } else { self.capacity };
        let lines = self.lines(alternate);
        for _ in 0..count.min(bottom - top + 1) {
            let history = lines.len() - rows;
            if top == 0 && bottom + 1 == rows && !alternate {
                // Only a full-screen scroll advances vt100's retained history.
                lines.insert(history + bottom + 1, false);
                if lines.len() > rows + capacity {
                    lines.remove(0);
                }
            } else {
                lines.remove(history + top);
                lines.insert(history + bottom, false);
            }
        }
    }

    fn scroll_down(&mut self, alternate: bool, top: usize, bottom: usize, count: usize) {
        let rows = self.rows;
        let lines = self.lines(alternate);
        let history = lines.len() - rows;
        for _ in 0..count.min(bottom - top + 1) {
            lines.remove(history + bottom);
            lines.insert(history + top, false);
        }
    }

    pub fn advance_row(&mut self, screen: &Screen, wrapped: bool) {
        let alternate = screen.alternate_screen();
        let row = usize::from(screen.cursor_position().0);
        let (top, bottom) = self.region(alternate);
        if row == bottom {
            self.scroll_up(alternate, top, bottom, 1);
            self.set(alternate, bottom, wrapped);
        } else if row + 1 < self.rows {
            self.set(alternate, row + 1, wrapped);
        }
    }

    pub fn reverse_index(&mut self, screen: &Screen) {
        let alternate = screen.alternate_screen();
        let (top, bottom) = self.region(alternate);
        if usize::from(screen.cursor_position().0) == top {
            self.scroll_down(alternate, top, bottom, 1);
        }
    }

    pub fn csi(&mut self, screen: &Screen, params: &vte::Params, private: &[u8], code: char) {
        let alternate = screen.alternate_screen();
        let (row, col) = screen.cursor_position();
        let row = usize::from(row);
        let first = params
            .iter()
            .next()
            .and_then(|value| value.first())
            .copied()
            .unwrap_or(0);
        let count = usize::from(first.max(1));
        let (top, bottom) = self.region(alternate);
        if private == b"?" && code == 'h' && params.iter().any(|value| value == [1049]) {
            self.alternate.fill(false);
        }
        if !private.is_empty() && private != b"?" {
            return;
        }
        match code {
            'K' => match first {
                0 if col == 0 => self.set(alternate, row, false),
                2 => self.set(alternate, row, false),
                _ => {}
            },
            'J' => match first {
                0 => {
                    if col == 0 {
                        self.set(alternate, row, false);
                    }
                    for line in row + 1..self.rows {
                        self.set(alternate, line, false);
                    }
                }
                1 => {
                    for line in 0..=row {
                        self.set(alternate, line, false);
                    }
                    if col + 1 >= screen.size().1.get() {
                        self.set(alternate, row + 1, false);
                    }
                }
                2 => {
                    for line in 0..self.rows {
                        self.set(alternate, line, false);
                    }
                }
                3 => {
                    let rows = self.rows;
                    let lines = self.lines(alternate);
                    lines.drain(..lines.len() - rows);
                }
                _ => {}
            },
            // ECH, ICH and DCH retain incoming-wrap in xterm.
            'L' if private.is_empty() && (top..=bottom).contains(&row) => {
                self.scroll_down(alternate, row, bottom, count);
            }
            'M' if private.is_empty() && (top..=bottom).contains(&row) => {
                // IL/DL do not add removed rows to history.
                let rows = self.rows;
                let lines = self.lines(alternate);
                let history = lines.len() - rows;
                for _ in 0..count.min(bottom - row + 1) {
                    lines.remove(history + row);
                    lines.insert(history + bottom, false);
                }
            }
            'S' if private.is_empty() => self.scroll_up(alternate, top, bottom, count),
            'T' if private.is_empty() => self.scroll_down(alternate, top, bottom, count),
            'r' if private.is_empty() => {
                let end = params
                    .iter()
                    .nth(1)
                    .and_then(|value| value.first())
                    .copied()
                    .unwrap_or(0);
                let top = usize::from(first.max(1)) - 1;
                let bottom = if end == 0 {
                    self.rows - 1
                } else {
                    usize::from(end - 1).min(self.rows - 1)
                };
                self.regions[usize::from(alternate)] = if top < bottom {
                    (top, bottom)
                } else {
                    (0, self.rows - 1)
                };
            }
            _ => {}
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Align metadata with vt100's bounded vertical resize policy. Width changes
    /// deliberately clear wrap markers, matching its truncation (not reflow).
    pub fn resize(&mut self, before: &[Screen; 2], after: &[Screen; 2], old_cols: u16) {
        let rows = usize::from(after[0].size().0.get());
        for index in 0..2 {
            let lines = if index == 0 {
                &mut self.normal
            } else {
                &mut self.alternate
            };
            let before_rows = usize::from(before[index].size().0.get());
            let old_history = lines.len().saturating_sub(before_rows);
            let new_history = after[index].scrollback_len();
            if new_history < old_history {
                lines.drain(..old_history - new_history);
            }
            let target_len = new_history + rows;
            lines.truncate(target_len);
            lines.resize(target_len, false);
            if old_cols != after[index].size().1.get() {
                lines.fill(false);
            }
        }
        self.rows = rows;
        self.regions = [(0, rows - 1); 2];
    }
}
