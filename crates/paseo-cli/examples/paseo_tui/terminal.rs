//! Single-threaded Unix viewer. Only the main loop touches the terminal.
use crate::snapshot::{FILTER_LEN, History, field, printable};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicI32, Ordering};

static INTERRUPT: AtomicI32 = AtomicI32::new(0);

extern "C" fn interrupt(signal: libc::c_int) {
    INTERRUPT.store(signal, Ordering::Relaxed);
}

struct Terminal(libc::termios);

impl Terminal {
    fn enter() -> io::Result<Self> {
        // SAFETY: this standalone process installs a C-ABI handler for its lifetime.
        // It only stores an atomic flag. Install *before* changing the terminal.
        for sig in [
            libc::SIGINT,
            libc::SIGTERM,
            libc::SIGHUP,
            libc::SIGQUIT,
            libc::SIGTSTP,
        ] {
            let handler = interrupt as *const () as libc::sighandler_t;
            if unsafe { libc::signal(sig, handler) } == libc::SIG_ERR {
                return Err(io::Error::last_os_error());
            }
        }
        // SAFETY: stdin is a borrowed TTY; tcgetattr initializes the struct on success.
        let mut attr = std::mem::MaybeUninit::uninit();
        if unsafe { libc::tcgetattr(0, attr.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let original = unsafe { attr.assume_init() };
        let mut raw = original;
        // SAFETY: modify a local copy. A 100 ms timeout lets the same thread
        // handle resize and signal flags even when there is no keyboard input.
        unsafe { libc::cfmakeraw(&mut raw) };
        raw.c_cc[libc::VMIN] = 0;
        raw.c_cc[libc::VTIME] = 1;
        if unsafe { libc::tcsetattr(0, libc::TCSAFLUSH, &raw) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let guard = Self(original);
        let mut out = io::stdout().lock();
        out.write_all(b"\x1b[?1049h\x1b[?25l")?;
        out.flush()?;
        Ok(guard)
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        // SAFETY: restore the unmodified termios on the same borrowed descriptor.
        while unsafe { libc::tcsetattr(0, libc::TCSAFLUSH, &self.0) } != 0 {
            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                break;
            }
        }
        let mut out = io::stdout().lock();
        let _ = out.write_all(b"\x1b[?25h\x1b[?1049l");
        let _ = out.flush();
    }
}

fn size() -> io::Result<(usize, usize)> {
    // SAFETY: TIOCGWINSZ writes a winsize on success; stdout is the display.
    let mut size = std::mem::MaybeUninit::<libc::winsize>::uninit();
    if unsafe { libc::ioctl(1, libc::TIOCGWINSZ, size.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    let size = unsafe { size.assume_init() };
    Ok((
        usize::from(size.ws_col).clamp(1, 512),
        usize::from(size.ws_row).clamp(1, 258),
    ))
}

// Conservative without a locale dependency: reserve two columns for every
// non-ASCII scalar, so clipping never splits UTF-8 or wraps a Chinese character.
fn clip(line: &str, mut width: usize) -> &str {
    for (offset, c) in line.char_indices() {
        let columns = if c.is_ascii() { 1 } else { 2 };
        if columns > width {
            return &line[..offset];
        }
        width -= columns;
    }
    line
}

#[derive(Default)]
struct Screen {
    index: usize,
    top: usize,
    filter: String,
    editing: Option<String>,
    utf8: Vec<u8>,
    escape: bool,
    arrow: bool,
}

impl Screen {
    fn draw(&mut self, history: &History, width: usize, height: usize) -> io::Result<()> {
        let query = self.editing.as_ref().unwrap_or(&self.filter);
        let (title, rows) = history.frames[self.index].view(query);
        let page = height.saturating_sub(2).max(1);
        self.top = self.top.min(rows.len().saturating_sub(page));
        let header = format!(
            "{}/{} {title}  row={}/{} bad={} dropped={}  Paseo (read-only)",
            self.index + 1,
            history.frames.len(),
            self.top + 1,
            rows.len(),
            history.bad,
            history.dropped
        );
        let footer = if self.editing.is_some() {
            format!("/{}  Enter apply  Esc cancel", field(query, FILTER_LEN))
        } else {
            format!(
                "q quit  / find  j/k scroll  p/n frame  filter={}",
                field(query, FILTER_LEN)
            )
        };
        let mut body = String::from("\x1b[H\x1b[2J");
        if height > 1 {
            body.push_str(clip(&header, width));
            body.push_str("\r\n");
        }
        for (i, row) in rows.iter().skip(self.top).take(page).enumerate() {
            if i > 0 {
                body.push_str("\r\n");
            }
            body.push_str(clip(row, width));
        }
        if height > 2 {
            body.push_str(&format!("\x1b[{height};1H{}", clip(&footer, width)));
        }
        body.push_str("\x1b[H");
        let mut out = io::stdout().lock();
        out.write_all(body.as_bytes())?;
        out.flush()
    }

    fn edit(&mut self, byte: u8) {
        let query = self.editing.as_mut().unwrap();
        if byte.is_ascii() {
            self.utf8.clear();
        }
        match byte {
            27 => self.editing = None,
            b'\r' | b'\n' => self.filter = self.editing.take().unwrap(),
            8 | 127 => {
                query.pop();
            }
            21 => query.clear(),
            _ => {
                // At most one partial scalar is carried between reads.
                self.utf8.push(byte);
                match std::str::from_utf8(&self.utf8) {
                    Ok(s) if s.chars().all(printable) && query.chars().count() < FILTER_LEN => {
                        query.push_str(s)
                    }
                    Err(e) if e.error_len().is_none() => return,
                    _ => {}
                }
                self.utf8.clear();
            }
        }
        self.top = 0;
    }

    fn key(&mut self, mut byte: u8, last: usize) -> Option<u8> {
        // cfmakeraw disables ISIG; handle control keys even during filter input.
        match byte {
            3 => return Some(130),
            4 => return Some(0),
            26 => return Some(128 + libc::SIGTSTP as u8),
            _ => {}
        }
        if self.editing.is_some() {
            self.edit(byte);
            return None;
        }
        if self.arrow {
            self.arrow = false;
            byte = match byte {
                b'A' => b'k',
                b'B' => b'j',
                b'C' => b'n',
                b'D' => b'p',
                _ => return None,
            };
        } else if self.escape {
            self.escape = false;
            if matches!(byte, b'[' | b'O') {
                self.arrow = true;
                return None;
            }
        }
        match byte {
            27 => self.escape = true,
            b'q' => return Some(0),
            b'j' => self.top = self.top.saturating_add(1),
            b'k' => self.top = self.top.saturating_sub(1),
            b'g' => self.top = 0,
            b'G' => self.top = usize::MAX,
            b'p' | b'n' => {
                self.index = if byte == b'p' {
                    self.index.saturating_sub(1)
                } else {
                    (self.index + 1).min(last)
                };
                self.top = 0;
            }
            b'/' => {
                self.editing = Some(String::new());
                self.top = 0;
            }
            _ => {}
        }
        None
    }
}

pub fn run(history: &History, filter: String) -> io::Result<u8> {
    let _terminal = Terminal::enter()?;
    let last = history.frames.len() - 1;
    let mut screen = Screen {
        index: last,
        filter,
        ..Default::default()
    };
    let mut drawn = None;
    let mut input = io::stdin().lock();
    let mut keys = [0; 256];
    loop {
        let signal = INTERRUPT.load(Ordering::Relaxed);
        if signal != 0 {
            return Ok(128 + signal as u8);
        }
        let dimensions = size()?;
        if drawn != Some(dimensions) {
            screen.draw(history, dimensions.0, dimensions.1)?;
            drawn = Some(dimensions);
        }
        match input.read(&mut keys) {
            Ok(0) => continue, // VTIME
            Ok(n) => {
                for &byte in &keys[..n] {
                    if let Some(code) = screen.key(byte, last) {
                        return Ok(code);
                    }
                }
                drawn = None;
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
}
