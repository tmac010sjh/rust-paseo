//! Per-terminal ANSI state. Parsing and snapshots run off Tokio workers.
use crate::{
    dispatch::{DispatchError, Result},
    terminal_model::TerminalModel,
    terminal_wrap::TerminalWrap,
};
use paseo_pty::{OutputChunk, Session, Subscription, TerminalSize};
use serde_json::{Value, json};
use std::num::NonZeroU16;
use tokio::{
    sync::{broadcast, mpsc, oneshot},
    task::JoinHandle,
};

pub(crate) const SCROLLBACK: usize = 256;
pub(crate) const SNAPSHOT_BYTES: usize = 512 * 1024;
const COMMANDS: usize = 16;
const LIVE_CHUNKS: usize = 128;

#[derive(Clone)]
pub(crate) enum ScreenEvent {
    Output(OutputChunk),
    Exit(Option<&'static str>),
}
pub(crate) struct ScreenAttachment {
    pub replay: Option<ScreenReplay>,
    pub receiver: broadcast::Receiver<ScreenEvent>,
}
pub(crate) struct ScreenReplay {
    pub metadata: Value,
    pub data: Vec<u8>,
}

#[derive(Clone, Copy)]
pub(crate) enum Restore {
    Live,
    Snapshot { scrollback: usize },
}
impl Restore {
    pub fn from_request(request: &Value, chunked: bool) -> Result<Self> {
        let restore = &request["restore"];
        let count = restore["scrollbackLines"].as_u64().unwrap_or(200).min(500) as usize;
        match restore["mode"].as_str().unwrap_or("full-snapshot") {
            "live" => Ok(Self::Live),
            "visible-snapshot" => Ok(Self::Snapshot { scrollback: count }),
            "full-snapshot" => Ok(Self::Snapshot {
                scrollback: if chunked {
                    restore["scrollbackLines"]
                        .as_u64()
                        .map_or(SCROLLBACK, |count| count.min(SCROLLBACK as u64) as usize)
                } else {
                    // v0.18.2's legacy full restore ignores scrollbackLines.
                    SCROLLBACK
                },
            }),
            _ => Err(DispatchError::invalid("Invalid terminal restore mode")),
        }
    }
}

enum Command {
    Attach(Restore, oneshot::Sender<Result<ScreenAttachment>>),
    Capture(Value, oneshot::Sender<Result<Value>>),
    Resize(TerminalSize, oneshot::Sender<Result<()>>),
}
pub(crate) struct TerminalScreen {
    commands: mpsc::Sender<Command>,
    task: JoinHandle<()>,
}
impl TerminalScreen {
    pub fn start(session: Session, size: TerminalSize) -> Self {
        let subscription = session.attach();
        let (commands, receiver) = mpsc::channel(COMMANDS);
        let task = tokio::spawn(run(session, size, subscription, receiver));
        Self { commands, task }
    }
    async fn send(&self, command: Command) -> Result<()> {
        self.commands
            .try_send(command)
            .map_err(|_| DispatchError::conflict("Terminal screen is busy or closed"))
    }
    pub async fn attach(&self, restore: Restore) -> Result<ScreenAttachment> {
        let (send, receive) = oneshot::channel();
        self.send(Command::Attach(restore, send)).await?;
        receive
            .await
            .map_err(|_| DispatchError::internal("Terminal screen task stopped"))?
    }
    pub async fn capture(&self, request: &Value) -> Result<Value> {
        let (send, receive) = oneshot::channel();
        self.send(Command::Capture(request.clone(), send)).await?;
        receive
            .await
            .map_err(|_| DispatchError::internal("Terminal screen task stopped"))?
    }
    pub async fn resize(&self, size: TerminalSize) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.send(Command::Resize(size, send)).await?;
        receive
            .await
            .map_err(|_| DispatchError::internal("Terminal screen task stopped"))?
    }
}
impl Drop for TerminalScreen {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn parser(size: TerminalSize) -> TerminalModel {
    TerminalModel::new(
        NonZeroU16::new(size.rows).unwrap(),
        NonZeroU16::new(size.cols).unwrap(),
        SCROLLBACK,
    )
}
async fn run(
    session: Session,
    size: TerminalSize,
    mut subscription: Subscription,
    mut commands: mpsc::Receiver<Command>,
) {
    let initial = std::mem::take(&mut subscription.replay.data);
    let mut failure = (subscription.replay.start_offset != 0)
        .then_some("Terminal initial output was evicted; recreate the terminal");
    let Ok(mut model) = tokio::task::spawn_blocking(move || {
        let mut model = parser(size);
        model.process(&initial);
        model
    })
    .await
    else {
        return;
    };
    let (events, _) = broadcast::channel(LIVE_CHUNKS);
    let mut source_closed = false;
    loop {
        tokio::select! {
            command = commands.recv() => {
                let Some(command) = command else { break; };
                match command {
                    Command::Attach(restore, reply) => {
                        if let Some(message) = failure {
                            let _ = reply.send(Err(DispatchError::conflict(message)));
                            continue;
                        }
                        if matches!(restore, Restore::Snapshot { .. }) && !model.safe_cut() {
                            let _ = reply.send(Err(DispatchError::conflict(
                                "Terminal output ends inside a UTF-8 or ANSI sequence; retry after more output",
                            )));
                            continue;
                        }
                        let receiver = if source_closed {
                            let (closed, receiver) = broadcast::channel(1);
                            let _ = closed.send(ScreenEvent::Exit(None));
                            receiver
                        } else { events.subscribe() };
                        let replay = match restore {
                            Restore::Live => Ok(None),
                            Restore::Snapshot { scrollback } => {
                                let result = tokio::task::spawn_blocking(move || {
                                    let replay = serialize_with_saved(
                                        model.screen(),
                                        scrollback,
                                        &model.wraps(),
                                        model.saved_cursors(),
                                    );
                                    (model, replay)
                                }).await;
                                let Ok((returned, result)) = result else { break; };
                                model = returned;
                                result.map(Some)
                            }
                        };
                        let _ = reply.send(replay.map(|replay| ScreenAttachment { replay, receiver }));
                    }
                    Command::Capture(request, reply) => {
                        if let Some(message) = failure {
                            let _ = reply.send(Err(DispatchError::conflict(message)));
                            continue;
                        }
                        let result = tokio::task::spawn_blocking(move || {
                            let capture = capture(model.screen(), &request);
                            (model, capture)
                        }).await;
                        let Ok((returned, capture)) = result else { break; };
                        model = returned;
                        let _ = reply.send(capture);
                    }
                    Command::Resize(size, reply) => {
                        let session = session.clone();
                        let result = tokio::task::spawn_blocking(move || {
                            let result = session.resize(size).map_err(|_| DispatchError::conflict("Terminal resize failed"));
                            if result.is_ok() {
                                model.set_size(NonZeroU16::new(size.rows).unwrap(), NonZeroU16::new(size.cols).unwrap());
                            }
                            (model, result)
                        }).await;
                        let Ok((returned, result)) = result else { break; };
                        model = returned;
                        let _ = reply.send(result);
                    }
                }
            }
            chunk = subscription.recv(), if !source_closed => {
                match chunk {
                    Ok(chunk) => {
                        let bytes = chunk.data.clone();
                        let result = tokio::task::spawn_blocking(move || {
                            model.process(&bytes);
                            model
                        }).await;
                        let Ok(returned) = result else { break; };
                        model = returned;
                        let _ = events.send(ScreenEvent::Output(chunk));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        source_closed = true;
                        let _ = events.send(ScreenEvent::Exit(None));
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        failure = Some("Terminal screen output fell behind; recreate the terminal");
                        source_closed = true;
                        let _ = events.send(ScreenEvent::Exit(failure));
                    }
                }
            }
        }
    }
    let _ = events.send(ScreenEvent::Exit(Some("Terminal screen task stopped")));
}

fn capture(screen: &vt100::Screen, request: &Value) -> Result<Value> {
    let total = screen.scrollback_len() + usize::from(screen.size().0.get());
    let index = |key, default| {
        let number = request[key].as_i64().unwrap_or(default);
        let resolved = if number < 0 {
            total as i64 + number
        } else {
            number
        };
        resolved.clamp(0, total as i64 - 1) as usize
    };
    let (start, end) = (index("start", 0), index("end", total as i64 - 1));
    let mut lines = vec![];
    let mut view = screen.clone();
    for index in start..=end {
        let history = screen.scrollback_len();
        view.set_scrollback(history.saturating_sub(index));
        let row = if index < history {
            0
        } else {
            (index - history) as u16
        };
        let text = view
            .rows(0, view.size().1.get())
            .nth(usize::from(row))
            .unwrap_or_default();
        lines.push(text.trim_end().to_owned());
    }
    let value = json!({"terminalId":request["terminalId"],"requestId":request["requestId"],"lines":lines,"totalLines":total});
    crate::timeline::encoded_size(&value, 40 * 1024)
        .map_err(|_| DispatchError::internal("Terminal capture exceeds response budget"))?;
    Ok(value)
}

fn push(output: &mut String, text: &str) -> Result<()> {
    if output.len() + text.len() > SNAPSHOT_BYTES {
        return Err(DispatchError::internal(
            "Terminal replay exceeds snapshot budget",
        ));
    }
    output.push_str(text);
    Ok(())
}

fn style(cell: &vt100::Cell) -> String {
    let mut codes = vec!["0".to_owned()];
    for (active, code) in [
        (cell.bold(), "1"),
        (cell.dim(), "2"),
        (cell.italic(), "3"),
        (cell.underline(), "4"),
        (cell.inverse(), "7"),
    ] {
        if active {
            codes.push(code.to_owned());
        }
    }
    for (color, base) in [(cell.fgcolor(), 38), (cell.bgcolor(), 48)] {
        match color {
            vt100::Color::Default => {}
            vt100::Color::Idx(index) if index < 16 => {
                let offset = if base == 38 { 30 } else { 40 };
                codes.push(
                    (offset + u16::from(index % 8) + if index >= 8 { 60 } else { 0 }).to_string(),
                );
            }
            vt100::Color::Idx(index) => codes.push(format!("{base};5;{index}")),
            vt100::Color::Rgb(r, g, b) => codes.push(format!("{base};2;{r};{g};{b}")),
        }
    }
    format!("\x1b[{}m", codes.join(";"))
}

fn cursor(output: &mut String, screen: &vt100::Screen) -> Result<()> {
    if !screen.origin_mode() {
        return push(output, &screen.cursor_state_formatted());
    }
    let (row, col) = screen.cursor_position();
    let (top, bottom) = screen.scroll_region();
    if !(top..=bottom).contains(&row) {
        // DECRC can recover a physical row saved under older margins. CUP in
        // origin mode would silently clamp it into the new scroll region.
        return Err(DispatchError::conflict(
            "Terminal origin cursor is outside the active scroll region",
        ));
    }
    let cols = screen.size().1.get();
    let row = row - top;
    push(
        output,
        if screen.hide_cursor() {
            "\x1b[?25l"
        } else {
            "\x1b[?25h"
        },
    )?;
    if col < cols {
        return push(output, &format!("\x1b[{};{}H", row + 1, col + 1));
    }
    // CUP cannot place x==cols. Reprint the last cell under its own rendition
    // to reconstruct pending wrap, using a row relative to the active margins.
    let physical_row = screen.cursor_position().0;
    let mut last_col = cols - 1;
    if screen
        .cell(physical_row, last_col)
        .unwrap()
        .is_wide_continuation()
    {
        last_col = last_col.saturating_sub(1);
    }
    let cell = screen.cell(physical_row, last_col).unwrap();
    if !cell.has_contents() {
        return Err(DispatchError::conflict(
            "Terminal origin cursor has an unsupported empty pending-wrap cell",
        ));
    }
    push(output, &format!("\x1b[{};{}H", row + 1, last_col + 1))?;
    push(output, &style(cell))?;
    push(output, cell.contents())
}

fn buffer(
    output: &mut String,
    screen: &vt100::Screen,
    scrollback: usize,
    incoming: &[bool],
    saved: Option<&crate::terminal_model::SavedCursor>,
) -> Result<()> {
    let history = screen.scrollback_len();
    let rows = usize::from(screen.size().0.get());
    if incoming.len() != history + rows {
        return Err(DispatchError::internal(
            "Terminal wrap metadata does not match screen history",
        ));
    }
    let mut view = screen.clone();
    let row_offset = incoming
        .len()
        .saturating_sub(history + usize::from(screen.size().0.get()));
    let start = history.saturating_sub(scrollback);
    let end = history + usize::from(screen.size().0.get());
    let mut last_style = String::new();
    let mut wrapping = false;
    for index in start..end {
        view.set_scrollback(history.saturating_sub(index));
        let row = if index < history {
            0
        } else {
            (index - history) as u16
        };
        let next_wrap = incoming
            .get(row_offset + index + 1)
            .copied()
            .unwrap_or(false);
        if wrapping {
            // Trigger the previous row's pending wrap even when this row starts
            // with empty cells, then erase the temporary character in place.
            push(output, " \x08\x1b[X")?;
        }
        let cols = screen.size().1.get();
        let mut col = 0;
        while col < cols {
            let cell = view.cell(row, col).expect("validated screen dimensions");
            if cell.is_wide_continuation() {
                col += 1;
                continue;
            }
            let current = style(cell);
            if current != last_style {
                push(output, &current)?;
                last_style = current;
            }
            if cell.has_contents() {
                push(output, cell.contents())?;
                col += if cell.is_wide() { 2 } else { 1 };
            } else if col + 1 == cols && next_wrap {
                // Leave a pending wrap so the next row is joined to this one.
                push(output, " ")?;
                col += 1;
            } else {
                let mut count = 1;
                while col + count < cols
                    && !(next_wrap && col + count + 1 == cols)
                    && view.cell(row, col + count) == Some(cell)
                {
                    count += 1;
                }
                // Empty cells are not literal spaces. Erase runs with their
                // attributes, moving without introducing trailing contents.
                push(output, &format!("\x1b[{count}X"))?;
                let movement = if !next_wrap && col + count == cols {
                    // ECH does not move the cursor.  When the erased run reaches
                    // the end of a hard-broken row there is no following cell
                    // to position, and moving right would make the subsequent
                    // CR/LF apply BCE at a different column than xterm.
                    0
                } else {
                    count.min(cols - col - 1)
                };
                if movement > 0 {
                    push(output, &format!("\x1b[{movement}C"))?;
                }
                col += count;
            }
        }
        wrapping = next_wrap;
        if index + 1 < end && !wrapping {
            // Keep the current rendition through the line feed so xterm's BCE
            // colors the newly exposed row correctly.  Reset only after the
            // break, before encoding the next row's cells.
            push(output, "\r\n")?;
            if last_style != "\x1b[0m" {
                push(output, "\x1b[0m")?;
                last_style = "\x1b[0m".to_owned();
            }
        }
    }
    if let Some(saved) = saved {
        // The replay still uses full-screen margins here. Recreate the saved
        // absolute row even if a later DECSTBM moved it outside today's region.
        if saved.origin {
            push(output, "\x1b[?6h")?;
        }
        push(
            output,
            &format!("\x1b[{};{}H", saved.row + 1, saved.col + 1),
        )?;
        push(output, &saved.attributes)?;
        push(output, "\x1b7")?;
        if saved.origin {
            push(output, "\x1b[?6l")?;
        }
    }
    let (top, bottom) = screen.scroll_region();
    if top != 0 || bottom + 1 != screen.size().0.get() {
        push(output, &format!("\x1b[{};{}r", top + 1, bottom + 1))?;
    }
    if screen.origin_mode() {
        push(output, "\x1b[?6h")?;
    }
    cursor(output, screen)?;
    push(output, &screen.input_mode_formatted())?;
    push(output, &screen.attributes_formatted())?;
    Ok(())
}

#[cfg(test)]
fn serialize(
    screen: &vt100::Screen,
    scrollback: usize,
    wraps: &TerminalWrap,
) -> Result<ScreenReplay> {
    serialize_with_saved(
        screen,
        scrollback,
        wraps,
        &crate::terminal_model::SavedCursors::default(),
    )
}

fn serialize_with_saved(
    screen: &vt100::Screen,
    scrollback: usize,
    wraps: &TerminalWrap,
    saved: &crate::terminal_model::SavedCursors,
) -> Result<ScreenReplay> {
    let mut output = String::from("\x1bc");
    let mut normal = screen.clone();
    if screen.alternate_screen() {
        let size = screen.size();
        let mut temporary = vt100::Parser::new(size.0, size.1, SCROLLBACK);
        *temporary.screen_mut() = screen.clone();
        temporary.process(b"\x1b[?1049l");
        normal = temporary.screen().clone();
    }
    buffer(
        &mut output,
        &normal,
        scrollback,
        &wraps.normal,
        saved.normal.as_ref(),
    )?;
    if screen.alternate_screen() {
        // xterm keeps rendition state across the 1049 transition. Seed the
        // restore slot with the active buffer's attributes before switching.
        push(&mut output, &screen.attributes_formatted())?;
        push(&mut output, "\x1b[?1049h\x1b[?6l\x1b[r\x1b[H")?;
        buffer(
            &mut output,
            screen,
            0,
            &wraps.alternate,
            saved.alternate.as_ref(),
        )?;
        push(&mut output, &screen.attributes_formatted())?;
    }
    Ok(ScreenReplay {
        metadata: json!({"rows":screen.size().0.get(),"cols":screen.size().1.get(),"retainedHistoryLines":normal.scrollback_len()}),
        data: output.into_bytes(),
    })
}

#[cfg(test)]
#[path = "terminal_screen_tests.rs"]
mod tests;
