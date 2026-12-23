//! Read-only viewer for saved rust-paseo snapshots. See scripts/tui/README.md.
mod snapshot;
#[cfg(unix)]
mod terminal;

use clap::Parser;
use snapshot::{FILTER_LEN, History, printable};
use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(Parser)]
#[command(
    bin_name = "paseo_tui",
    about = "View saved ls, status or doctor JSON without contacting a daemon"
)]
struct Options {
    /// Read one compact JSON snapshot per line instead of one JSON document
    #[arg(long)]
    replay: bool,
    /// Match displayed session fields (case insensitive, up to 64 characters)
    #[arg(long, default_value = "")]
    filter: String,
    /// Snapshot file, or - for stdin. Two TTYs and a file enable interactive mode.
    #[arg(default_value = "-")]
    file: PathBuf,
}

fn plain(history: &History, filter: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    let count = history.frames.len();
    writeln!(
        out,
        "Paseo frames={count} bad={} dropped={}",
        history.bad, history.dropped
    )?;
    for (index, frame) in history.frames.iter().enumerate() {
        let (title, rows) = frame.view(filter);
        writeln!(out, "{}/{count} {title}", index + 1)?;
        for row in rows {
            writeln!(out, "{row}")?;
        }
    }
    out.flush()
}

fn run() -> Result<u8, &'static str> {
    let options = match Options::try_parse() {
        Ok(args) => args,
        Err(e) if e.kind() == clap::error::ErrorKind::DisplayHelp => {
            e.print().map_err(|_| "output failed")?;
            return Ok(0);
        }
        // Do not reflect arbitrary argv (paths, control bytes) in diagnostics.
        Err(_) => return Err("invalid arguments; see --help"),
    };
    if !options.filter.chars().all(printable) || options.filter.chars().count() > FILTER_LEN {
        return Err("invalid filter");
    }
    let history = if options.file.as_os_str() == "-" {
        if io::stdin().is_terminal() {
            return Err("provide a snapshot file or pipe JSON; see --help");
        }
        History::load(io::stdin().lock(), options.replay)?
    } else {
        let input = std::fs::File::open(options.file).map_err(|_| "cannot open input")?;
        History::load(input, options.replay)?
    };
    #[cfg(unix)]
    if io::stdin().is_terminal() && io::stdout().is_terminal() {
        return terminal::run(&history, options.filter).map_err(|_| "terminal I/O failed");
    }
    plain(&history, &options.filter).map_err(|_| "output failed")?;
    Ok(0)
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => ExitCode::from(code),
        Err(message) => {
            eprintln!("paseo_tui: {message}");
            ExitCode::from(2)
        }
    }
}
