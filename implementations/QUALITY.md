# Implementation Quality Bar

Every implementation in this directory passes the same gates, on the same
terms. Gates are run by `../scripts/quality-gate.sh <impl-dir>` (or
`--all`). CI runs the same commands (`.github/workflows/implementations.yml`).

## The gates (all must pass)

| Gate | Command | Bar |
|---|---|---|
| Format | `cargo fmt --check` | Zero diff. `rustfmt.toml` is shared; its nightly-only options (`imports_granularity`, `group_imports`, `trailing_comma`) degrade gracefully on stable — the warnings are expected, a non-zero exit is not. |
| Lint | `cargo clippy --all-targets -- -D warnings` | Zero warnings, tests and examples included. Write code that needs no `#[allow]`; if you truly need one, put the reason in a comment on the same line. |
| Test | `cargo test` | All green, **network-free** (CI has no object store). Live/loopback tests live behind `#[ignore]` with a comment saying how to run them. Parallel-test temp dirs must be unique per test (pid-only paths race on `remove_dir_all` — use a counter). |
| Docs | `cargo doc --no-deps` | Builds without warnings. New impls must add `#![warn(missing_docs)]` to lib.rs and document every public item. |
| Deps | `cargo deny check` (if `deny.toml` present) | No duplicate crate versions for `arrow`/`parquet`/`datafusion` trees (see gotchas). |

## Hard-won rules (violating these costs hours)

1. **Version pins are laws.** DataFusion 46 pins `arrow 54.2.x`, `parquet 54.2.x`,
   `sqlparser 0.54`. Direct dependencies on arrow/parquet must say `"54"`.
   Arrow 56/parquet 56 compiles fine and then fails with E0308 "multiple
   different versions of crate arrow_schema in the dependency graph" at the
   first cross-API call. Align `apache-avro` to the same major as DF46's avro
   feature, and `arrow-flight` to DF46's arrow tree with the
   `flight-sql-experimental` feature.
2. **Strings are never Utf8.** DF46 Parquet scans emit `Utf8View`
   (StringViewArray) and GROUP BY keys come back `Dictionary(Int32, Utf8)`.
   Any code that asserts on, serializes, or encodes string columns must
   canonicalize: `arrow::compute::cast(col, &DataType::Utf8)` (works for both
   cases). Unquoted identifiers are lowercased by DataFusion before you see
   them (`COUNT(*)` arrives as `count(*)`).
3. **FILTER is not SQL here.** DF46's sqlparser 0.54 rejects
   `COUNT(*) FILTER (WHERE ...)` ("Expected end of statement, found: (").
   Use `SUM(CASE WHEN ... THEN 1 ELSE 0 END)`.
4. **`register_object_store` returns `Option`, not `Result`.** Calling
   `.context()?` on it turns success into failure.
5. **`SessionConfig` has no `with_memory_pool`** — use `RuntimeEnvBuilder`.
6. **Tokio test runtimes.** Any test that blocks its thread in a synchronous
   external call (`std::process::Command`, blocking IO) while an in-process
   server must keep polling needs
   `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]` — on a
   current-thread runtime the accept loop starves and the client sees a
   connect timeout even though the listener is bound (the kernel backlog
   masks it).
7. **AvroFormat limitation (DF46).** `COUNT(*)` (empty projection) over an
   Avro-backed table fails: "Unexpected batch schema from file, expected 0
   cols but got N". Ignored with a comment, not fixed.
8. **Criterion benches**: feature `async_tokio` for `to_async`; run
   `cargo bench` with **no CLI args** (the libtest harness rejects
   `--sample-size`).
9. **Never `pkill -f` your own command text** over SSH — the pattern matches
   the ssh command line itself and kills your session (exit 255). Use the
   bracket trick: `pkill -f "name [s]erve"`.

## What "proven" means

`status: "proven"` in the manifest fragment requires, beyond the gates, one
live end-to-end run recorded in `docs/PERF.md` or the fragment notes: a real
client (psql, FlightSqlServiceClient, curl) against a running process on a
real dataset, with exact-match assertions. In-process `tower::ServiceExt::oneshot`
roundtrips count for HTTP impls; anything weaker is `"scaffolded"`.

## Additional rules (learned in waves 2-3)

11. **Check a storage crate's arrow requirement before choosing it.** lance >=10
    requires arrow 58+ / datafusion 54+ and cannot run on DataFusion 46 without
    a second arrow tree. Verify in crates.io metadata in 5 minutes, not hours.
12. **`information_schema` and `SHOW TABLES` are disabled by default** — list
    tables via the default catalog's `CatalogProvider` API, not SQL.
13. **`register_table` errors when the table exists** — `deregister_table`
    first when re-registering MemTable snapshots.
14. **`ScalarValue::List` / `FixedSizeList` are single-field variants**
    (`Arc<ListArray>`). SQL array literals arrive as `List(Float64)` — coerce
    with `Signature::any(n)` + in-invoke handling when you need Float32.
15. **Never leave local working copies in the Mac workspace.** Write code
    directly on the server (heredocs) or rsync on every edit. The golden rule:
    the server is the source of truth.

16. **Run the supply-chain gate before calling a crate proven.**
    `bash scripts/deny-gate.sh --offline` (or without `--offline` to refresh the
    RustSec DB) checks advisories, licenses, sources and duplicate versions against
    the shared `implementations/deny.toml`. Vulnerabilities fail by default;
    `ignore` entries must carry an exposure mitigation and an exit condition
    (enforced by `tests/test_supply_chain.py`). Fix semver-compatible lockfile
    advisories with targeted `cargo update -p <crate>` before ever adding an ignore.

17. **Never name test dirs by `(pid, rows)` or omit cleanup guards.** Tests with the
    same `rows` share one process and race on `remove_dir_all` — use
    `tempfile::tempdir()` and return the `TempDir` guard so it lives for the test.
    CI pins `toolchain: "1.100.1"` (matching myserver) so `cargo fmt --check` and
    clippy do not drift with rolling `@stable`.

See also `docs/lessons-learned-from-the-build.md` (full retrospective) and
`scripts/merge_manifest.py` (fragment -> manifest merge).
