//! Batch-mode smoke tests against the built binary: `-e SQL` and piped stdin
//! must both execute SQL without a TTY. `CARGO_BIN_EXE_cli-repl` is set by
//! cargo for integration tests, so no extra dev-dependency is needed.
//!
//! The blocking `std::process::Command` calls run on a multi-thread runtime
//! (QUALITY.md rule 6 discipline: never block the only executor thread).

use std::io::Write;
use std::process::{Command, Stdio};

/// Run the binary with `args`, optionally writing `stdin` to its pipe.
/// Returns (exit success, stdout, stderr).
fn run(args: &[&str], stdin: Option<&str>) -> (bool, String, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_cli-repl"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn cli-repl");
    if let Some(input) = stdin {
        child
            .stdin
            .as_mut()
            .expect("stdin pipe")
            .write_all(input.as_bytes())
            .expect("write stdin");
    }
    // Close stdin so the child sees EOF and never waits on an open pipe.
    drop(child.stdin.take());
    let out = child.wait_with_output().expect("wait for cli-repl");
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_flag_runs_sql_without_tty() {
    let (ok, stdout, stderr) = run(&["-e", "SELECT 1;"], None);
    assert!(ok, "-e should exit zero; stderr: {stderr}");
    assert!(stdout.contains('1'), "expected result row in: {stdout}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn piped_stdin_runs_sql_without_tty() {
    let (ok, stdout, stderr) = run(&[], Some("SELECT 1;\n"));
    assert!(ok, "piped stdin should exit zero; stderr: {stderr}");
    assert!(stdout.contains('1'), "expected result row in: {stdout}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn piped_stdin_supports_dot_commands_and_multiline() {
    let script = ".help\nSELECT\n  2 + 3;\n";
    let (ok, stdout, stderr) = run(&[], Some(script));
    assert!(ok, "script should exit zero; stderr: {stderr}");
    assert!(
        stdout.contains("Dot-commands"),
        "expected .help text: {stdout}"
    );
    assert!(stdout.contains('5'), "expected query result: {stdout}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn execute_flag_fails_loudly_on_bad_sql() {
    let (ok, _, stderr) = run(&["-e", "SELECT * FROM nope;"], None);
    assert!(!ok, "bad SQL must exit non-zero");
    assert!(stderr.contains("Error"), "expected error message: {stderr}");
}
