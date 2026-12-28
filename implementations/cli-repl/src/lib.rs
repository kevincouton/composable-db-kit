//! An interactive SQL shell over embedded DataFusion 46.
//!
//! The crate is two layers, deliberately separated:
//!
//! * a **pure, TTY-free core** — [`ReplState::handle_line`] classifies input
//!   lines into [`ReplAction`]s and [`run_action`] executes an action against
//!   an [`Engine`], writing all output (tables, help, errors) to any
//!   [`std::io::Write`] sink. Everything at this layer is testable without a
//!   terminal;
//! * a **thin rustyline loop**, [`run_repl`], wiring the core to a real
//!   terminal: prompts, in-memory history, Ctrl-C/Ctrl-D handling.
//!
//! The binary's batch mode (`cli-repl -e "SELECT 1"` or piped stdin) drives
//! the exact same core, so anything the tests prove also holds when the
//! binary is scripted.

use std::io::Write;
use std::path::Path;

use anyhow::{bail, Context, Result};

mod engine;
pub use engine::Engine;

use rustyline::error::ReadlineError;
use rustyline::DefaultEditor;

const HELP: &str = "\
Dot-commands:
  .help          show this help
  .tables        list registered tables
  .open <path>   register a Parquet/CSV file or directory as a table
  .exit          quit (Ctrl-D also quits)

SQL statements end with ';' and may span multiple lines.
Paths with spaces are not supported by .open; pass them via -o instead.
";

/// A dot-command, entered as a line starting with `.`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DotCommand {
    /// `.help` — print the help text.
    Help,
    /// `.tables` — list registered tables.
    Tables,
    /// `.open <path>` — register a Parquet/CSV file or directory.
    Open(String),
}

/// The outcome of feeding one input line to [`ReplState::handle_line`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplAction {
    /// One or more complete SQL statements (trailing `;` stripped), ready to
    /// execute in order.
    Execute(String),
    /// A parsed dot-command.
    Command(DotCommand),
    /// The input so far does not complete a statement; keep reading lines.
    More,
    /// The user asked to leave the shell.
    Exit,
    /// Malformed input (unknown command, bad arguments). The message is
    /// user-facing and must be shown, not swallowed.
    Error(String),
}

/// Pure REPL state: the statement buffer accumulated so far.
///
/// Holds no I/O and no terminal handles — feed it lines, get actions back.
/// This is the piece that makes the shell scriptable and testable.
#[derive(Debug, Default)]
pub struct ReplState {
    buffer: String,
}

impl ReplState {
    /// Create an empty state.
    pub fn new() -> Self {
        Self::default()
    }

    /// The statement text accumulated so far (may be empty).
    pub fn buffer(&self) -> &str {
        &self.buffer
    }

    /// Drop any partially typed statement.
    pub fn reset(&mut self) {
        self.buffer.clear();
    }

    /// Classify one input line and advance the state.
    ///
    /// * empty lines are ignored ([`ReplAction::More`]);
    /// * a line starting with `.` is parsed as a dot-command, but only when no
    ///   statement is in progress;
    /// * anything else is appended to the buffer; when the buffer ends with
    ///   `;` the complete statement is returned as [`ReplAction::Execute`]
    ///   and the buffer is consumed.
    pub fn handle_line(&mut self, line: &str) -> ReplAction {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return ReplAction::More;
        }
        if trimmed.starts_with('.') {
            if !self.buffer.trim().is_empty() {
                self.reset();
                return ReplAction::Error(
                    "dot-commands cannot appear inside a statement".to_string(),
                );
            }
            return parse_dot_command(trimmed);
        }
        if !self.buffer.is_empty() {
            self.buffer.push('\n');
        }
        self.buffer.push_str(line);
        let pending = self.buffer.trim_end();
        if let Some(stripped) = pending.strip_suffix(';') {
            let sql = stripped.trim().to_string();
            self.reset();
            ReplAction::Execute(sql)
        } else {
            ReplAction::More
        }
    }
}

fn parse_dot_command(line: &str) -> ReplAction {
    let mut parts = line.split_whitespace();
    let head = parts.next().unwrap_or(line);
    let rest: Vec<&str> = parts.collect();
    match head {
        ".help" => ReplAction::Command(DotCommand::Help),
        ".tables" => ReplAction::Command(DotCommand::Tables),
        ".exit" | ".quit" => ReplAction::Exit,
        ".open" => match rest.as_slice() {
            [path] => ReplAction::Command(DotCommand::Open((*path).to_string())),
            _ => ReplAction::Error("usage: .open <path>".to_string()),
        },
        other => ReplAction::Error(format!("unknown command: {other} (try .help)")),
    }
}

/// Split possibly multi-statement SQL on `;`, ignoring semicolons inside
/// single-quoted string literals (`''` counts as an escaped quote).
///
/// Empty fragments are dropped; fragments are trimmed.
pub fn split_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_string = false;
    let mut chars = sql.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if in_string && chars.peek() == Some(&'\'') => {
                current.push('\'');
                current.push('\'');
                chars.next();
            }
            '\'' => {
                in_string = !in_string;
                current.push(c);
            }
            ';' if !in_string => {
                let stmt = current.trim();
                if !stmt.is_empty() {
                    out.push(stmt.to_string());
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }
    let tail = current.trim();
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

/// Derive a valid SQL table identifier from a path's file stem: non-ASCII
/// alphanumeric characters become `_`, and a leading digit gets a `t_`
/// prefix.
fn table_name_for(path: &Path) -> Result<String> {
    let stem = path
        .file_stem()
        .or_else(|| path.file_name())
        .context("cannot derive a table name from the path")?;
    let mut name: String = stem
        .to_string_lossy()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    if name.is_empty() {
        bail!("cannot derive a table name from the path");
    }
    if name.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        name.insert_str(0, "t_");
    }
    Ok(name)
}

/// Register a Parquet/CSV file or directory with the engine, deriving the
/// table name from the path. Returns the registered table name.
///
/// A path is registered as CSV when its extension is `csv`
/// (case-insensitive); everything else — `.parquet` files and directories —
/// is registered as Parquet, so `.open data/` works on a directory of
/// Parquet files.
pub async fn open_path(engine: &Engine, path: &str) -> Result<String> {
    let p = Path::new(path);
    if !p.is_dir() && !p.is_file() {
        bail!("no such file or directory: {path}");
    }
    let name = table_name_for(p)?;
    match p
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("csv") => engine.register_csv(&name, path).await?,
        _ => engine.register_parquet(&name, path).await?,
    }
    Ok(name)
}

/// Execute one [`ReplAction`] against the engine.
///
/// All output — result tables, help text, error messages — goes to `out`, so
/// tests can capture it and batch mode can redirect it. SQL execution errors
/// come back as `Err` (the REPL loop prints them and keeps going; batch mode
/// turns them into a non-zero exit code). Usage errors already encoded as
/// [`ReplAction::Error`] are printed to `out` and do not abort the session.
///
/// Returns `Ok(false)` when the caller should stop reading input
/// ([`ReplAction::Exit`]).
pub async fn run_action(action: ReplAction, engine: &Engine, out: &mut dyn Write) -> Result<bool> {
    match action {
        ReplAction::Execute(sql) => {
            for stmt in split_statements(&sql) {
                let batches = engine.sql(&stmt).await?;
                writeln!(
                    out,
                    "{}",
                    arrow::util::pretty::pretty_format_batches(&batches)?
                )?;
            }
            Ok(true)
        }
        ReplAction::Command(DotCommand::Help) => {
            write!(out, "{HELP}")?;
            Ok(true)
        }
        ReplAction::Command(DotCommand::Tables) => {
            let names = engine.table_names().await?;
            if names.is_empty() {
                writeln!(out, "(no tables registered — use .open <path>)")?;
            } else {
                for name in names {
                    writeln!(out, "{name}")?;
                }
            }
            Ok(true)
        }
        ReplAction::Exit => Ok(false),
        ReplAction::Command(DotCommand::Open(path)) => {
            let name = open_path(engine, &path).await?;
            writeln!(out, "registered '{path}' as table '{name}'")?;
            Ok(true)
        }
        ReplAction::More => Ok(true),
        ReplAction::Error(msg) => {
            writeln!(out, "Error: {msg}")?;
            Ok(true)
        }
    }
}

/// Run the interactive rustyline loop over `engine`.
///
/// This is the only TTY-aware piece in the crate: prompts (`sql> ` / `->`),
/// in-memory line history, Ctrl-C abandons the partial statement, Ctrl-D
/// exits. `readline` blocks the calling thread; run it on the multi-thread
/// tokio runtime (as the binary does) so executor tasks keep making
/// progress. All real work is delegated to the pure core
/// ([`ReplState::handle_line`] + [`run_action`]).
pub async fn run_repl(engine: &Engine) -> Result<()> {
    let mut editor = DefaultEditor::new()?;
    let mut state = ReplState::new();
    loop {
        let prompt = if state.buffer().trim().is_empty() {
            "sql> "
        } else {
            "  -> "
        };
        let line = match editor.readline(prompt) {
            Ok(line) => line,
            Err(ReadlineError::Interrupted) => {
                state.reset();
                continue;
            }
            Err(ReadlineError::Eof) => break,
            Err(err) => return Err(err.into()),
        };
        let _ = editor.add_history_entry(line.as_str());
        match state.handle_line(&line) {
            ReplAction::Exit => break,
            action => {
                let mut out = std::io::stdout();
                match run_action(action, engine, &mut out).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(err) => writeln!(out, "Error: {err:#}")?,
                }
            }
        }
    }
    Ok(())
}
