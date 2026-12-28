# cli-repl

A rustyline interactive SQL shell over embedded DataFusion 46. Register
Parquet/CSV files or directories, type multiline SQL, get pretty-printed
results — and script the whole thing through a batch mode, because a REPL
you cannot pipe into is a demo, not a tool.

## Taste

- **Pure, TTY-free core.** `ReplState::handle_line(line) -> ReplAction`
  (`Execute` / `Command` / `More` / `Exit` / `Error`) plus
  `run_action(action, engine, out)` against any `Write` sink. Everything
  testable without a terminal lives in the library; `run_repl` is a thin
  rustyline loop (prompts, in-memory history, Ctrl-C/Ctrl-D) on top.
- **Batch mode is the same core.** `cli-repl -e "SELECT 1"` or
  `echo "SELECT 1;" | cli-repl` drive the identical code path as the
  interactive shell, exit non-zero on statement errors, and need no TTY.

## Usage

```console
$ cli-repl                          # interactive shell
sql> .open data/events.parquet
registered 'data/events.parquet' as table 'events'
sql> SELECT name, COUNT(*) AS n
  -> FROM events
  -> GROUP BY name
  -> ;
+--------------------+---+
...
sql> .tables
sql> .help
sql> .exit

$ cli-repl -e "SELECT 1;"           # one-shot, scriptable
$ echo "SELECT 1;" | cli-repl       # piped stdin batch mode
$ cli-repl -o data/events.parquet   # pre-register files/dirs at startup
```

- SQL statements end with `;` and may span multiple lines; several
  statements on one line work too (semicolons inside `'string literals'`
  are left alone).
- `.open <path>` picks CSV vs Parquet by file extension (directories are
  treated as Parquet). The table name is derived from the file stem, with
  non-alphanumeric characters replaced by `_`.
- History is in-memory per session (up-arrow recalls previous lines).

## When NOT to use it

- Not a server: one process, one user, no wire protocol (see
  `pgwire-sql-endpoint` / `flight-sql-endpoint` for that).
- Not a database: no persistence, no transactions, no DDL beyond what
  DataFusion's in-memory catalog offers.
- Paths with spaces are not supported by `.open` (tokenized by
  whitespace); use repeated `-o <path>` flags instead.

## Gotchas (hard-won, from QUALITY.md and this build)

1. **Version pins are laws.** datafusion 46 pins arrow 54.2.x: direct arrow
   deps say `"54"`, never 56. The arrow 54 pretty-print feature is spelled
   `prettyprint`.
2. **Strings are never `Utf8`.** Parquet scans emit `Utf8View` and `GROUP BY`
   keys come back dictionary-encoded; `Engine::table_names` and the tests
   canonicalize with `arrow::compute::cast(col, &DataType::Utf8)` before
   reading string values.
3. The dev-dep `parquet = "54"` sits in the *same* arrow tree as datafusion
   46's internal pin, so fixture arrays and result arrays mix without the
   two-crate E0308 hazard that the arrow-56 fixture style in
   `embedded-analytics-minimal` has to dance around.

## Proof

Recorded end-to-end runs of the built binary (`target/debug/cli-repl`, rust
1.100.1, Fedora), exact-match assertions:

```console
$ cli-repl -e "SELECT 1;"        # -> | 1 |, exit 0
$ echo "SELECT 1;" | cli-repl    # -> | 1 |, exit 0
$ printf '.open ../lakehouse-sql-node/data\n.tables\nSELECT category, COUNT(*) AS n FROM data GROUP BY category ORDER BY category;\n' | cli-repl
# -> registers dir as table 'data', .tables prints 'data', and the GROUP BY
#    exact-matches 6 categories x 1000000 rows (total 6000000), exit 0
```

The `-o` flag variant (`cli-repl -o ../lakehouse-sql-node/data -e "SELECT ..."`)
produced the same 6 x 1000000 result. Gates: `cargo fmt --check`,
`cargo clippy --all-targets -- -D warnings`, `cargo test` (20 tests,
network-free), `cargo doc --no-deps` — all green.
