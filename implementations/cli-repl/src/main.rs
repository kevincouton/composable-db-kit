//! `cli-repl` binary: an interactive SQL shell over embedded DataFusion 46,
//! with a batch mode (`-e SQL` or piped stdin) so the shell is scriptable
//! and testable. All parsing/execution logic lives in the `cli_repl` library;
//! this entry point only chooses interactive vs. batch mode.

use std::io::{self, BufRead, IsTerminal, Write};

use anyhow::Result;
use clap::Parser;
use cli_repl::{run_action, run_repl, Engine, ReplAction, ReplState};

#[derive(Debug, Parser)]
#[command(
    name = "cli-repl",
    about = "Interactive SQL shell over embedded DataFusion 46",
    long_about = None
)]
struct Cli {
    /// SQL to execute non-interactively, then exit (no REPL, no TTY needed).
    #[arg(short, long, value_name = "SQL")]
    execute: Option<String>,

    /// Register a Parquet/CSV file or directory at startup; repeatable.
    #[arg(short, long, value_name = "PATH")]
    open: Vec<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let engine = Engine::new();

    for path in &cli.open {
        cli_repl::open_path(&engine, path).await?;
    }

    if let Some(sql) = cli.execute {
        let mut out = io::stdout();
        if let Err(err) = run_action(ReplAction::Execute(sql), &engine, &mut out).await {
            eprintln!("Error: {err:#}");
            std::process::exit(1);
        }
        return Ok(());
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return run_batch(&engine, stdin).await;
    }

    run_repl(&engine).await
}

/// Batch mode: stdin is piped, not a terminal. Read lines, drive them through
/// the same pure core the REPL uses, print results to stdout, and exit
/// non-zero if any statement failed — so scripts can fail loudly.
async fn run_batch(engine: &Engine, stdin: io::Stdin) -> Result<()> {
    let mut state = ReplState::new();
    let mut out = io::stdout();
    let mut code = 0u8;
    for line in stdin.lock().lines() {
        let line = line?;
        match state.handle_line(&line) {
            ReplAction::Exit => break,
            action => match run_action(action, engine, &mut out).await {
                Ok(true) => {}
                Ok(false) => break,
                Err(err) => {
                    writeln!(out, "Error: {err:#}")?;
                    code = 1;
                }
            },
        }
    }
    std::process::exit(i32::from(code));
}
