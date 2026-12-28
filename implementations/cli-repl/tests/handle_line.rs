//! Pure-core tests: dot-command parsing, multiline statement accumulation,
//! statement splitting, and error paths. No engine, no I/O, no network.

use cli_repl::{split_statements, DotCommand, ReplAction, ReplState};

#[test]
fn dot_commands_parse() {
    let cases: [(&str, DotCommand); 2] =
        [(".help", DotCommand::Help), (".tables", DotCommand::Tables)];
    for (line, expected) in cases {
        let mut state = ReplState::new();
        assert_eq!(
            state.handle_line(line),
            ReplAction::Command(expected),
            "line: {line}"
        );
    }
}

#[test]
fn dot_open_parses_path() {
    let mut state = ReplState::new();
    assert_eq!(
        state.handle_line(".open /data/events.parquet"),
        ReplAction::Command(DotCommand::Open("/data/events.parquet".to_string()))
    );
}

#[test]
fn dot_open_requires_exactly_one_path() {
    for line in [".open", ".open a b"] {
        let mut state = ReplState::new();
        match state.handle_line(line) {
            ReplAction::Error(msg) => assert!(msg.contains("usage"), "line: {line}"),
            other => panic!("expected Error for '{line}', got {other:?}"),
        }
    }
}

#[test]
fn unknown_dot_command_is_error_not_panic() {
    let mut state = ReplState::new();
    match state.handle_line(".frobnicate") {
        ReplAction::Error(msg) => assert!(msg.contains("unknown command")),
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn dot_command_inside_statement_is_error() {
    let mut state = ReplState::new();
    assert_eq!(state.handle_line("SELECT 1"), ReplAction::More);
    match state.handle_line(".tables") {
        ReplAction::Error(msg) => assert!(msg.contains("inside a statement")),
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn empty_lines_do_not_advance_state() {
    let mut state = ReplState::new();
    assert_eq!(state.handle_line(""), ReplAction::More);
    assert_eq!(state.handle_line("   "), ReplAction::More);
    assert_eq!(state.buffer(), "");
}

#[test]
fn executes_only_on_trailing_semicolon() {
    let mut state = ReplState::new();
    assert_eq!(state.handle_line("SELECT"), ReplAction::More);
    assert_eq!(state.handle_line("  1"), ReplAction::More);
    assert_eq!(state.buffer(), "SELECT\n  1");
    // The terminator may arrive on its own line.
    assert_eq!(
        state.handle_line(";"),
        ReplAction::Execute("SELECT\n  1".to_string())
    );
    // Buffer is consumed by Execute.
    assert_eq!(state.buffer(), "");
}

#[test]
fn single_line_statement_strips_trailing_semicolon() {
    let mut state = ReplState::new();
    assert_eq!(
        state.handle_line("  SELECT 1;  "),
        ReplAction::Execute("SELECT 1".to_string())
    );
}

#[test]
fn one_line_can_carry_multiple_statements() {
    let mut state = ReplState::new();
    assert_eq!(
        state.handle_line("SELECT 1; SELECT 2;"),
        ReplAction::Execute("SELECT 1; SELECT 2".to_string())
    );
}

#[test]
fn split_ignores_semicolons_in_strings() {
    assert_eq!(
        split_statements("SELECT 'a;b' AS x; SELECT 2"),
        vec!["SELECT 'a;b' AS x".to_string(), "SELECT 2".to_string()]
    );
    // Escaped single quote ('') inside a string literal.
    assert_eq!(
        split_statements("SELECT 'it''s;x'; SELECT 1"),
        vec!["SELECT 'it''s;x'".to_string(), "SELECT 1".to_string()]
    );
    // Empty fragments are dropped.
    assert_eq!(split_statements("; ;"), Vec::<String>::new());
}

#[test]
fn exit_action_quits() {
    for line in [".exit", ".quit"] {
        let mut state = ReplState::new();
        assert_eq!(state.handle_line(line), ReplAction::Exit, "line: {line}");
    }
}
