# AGENTS.md — working rules for `composable-db-kit`

Read this before touching code in this repo. It exists so the next agent (or human) does not
re-learn DataFusion 46 and parallel-build lessons that already cost hours.

## Commands (source of truth)

```bash
# Python unit tests (fast, pure Python, 51 tests)
python3 -m unittest discover tests -v

# Regenerate Pages data + llms.txt after editing catalog/, blueprints/, or implementations/manifest.json
python3 tools/generate_site.py

# Regenerate implementations/README.md matrix and root README block after manifest changes
python3 scripts/render_matrix.py
python3 scripts/update_root_readme.py   # repo-root path resolved portably

# Scaffold a starter from a proven variant (renamed, Cargo.lock + tests kept, no target/)
python3 cli/dbcompose.py scaffold --from-variant <proven-id> --name mydb --path /tmp/mydb

# Quality gate for reference Rust crates (fmt, clippy -D warnings, network-free tests)
bash scripts/quality-gate.sh --all

# Supply-chain gate (works with cargo-deny 0.19.9 AND >=0.20; auto-detects version)
bash scripts/deny-gate.sh
bash scripts/deny-gate.sh --offline    # reuse cached RustSec DB, no network fetch
```

## Hard rules that already broke builds when violated

1. **Arrow / Parquet version lockstep with DataFusion 46.** Direct deps on `arrow*` and `parquet`
   must stay on `"54"` (matching DataFusion 46). Running bare `cargo add arrow` pulls `arrow 56+`
   and creates two `arrow_schema` versions → `E0308` mismatched types in `ArrowWriter` /
   `TableProvider`. Verify with `cargo tree -i arrow_schema` after changing deps.
2. **`--config` moved between cargo-deny versions.** On cargo-deny 0.19.x, `check -c <cfg>` is
   correct and global `-c` means `--color`. On cargo-deny >=0.20 (myserver has 0.22.3), `--config`
   and `--offline` are top-level flags *before* `check`. Never hardcode one form — `scripts/deny-gate.sh`
   detects `cargo deny --version` and branches.
3. **`Utf8View` / `Dictionary` columns from DataFusion.** DataFusion 46 returns `StringViewArray`
   for Parquet strings and `Dictionary(Int32, Utf8)` for many GROUP BY keys, and SQL identifiers
   are lowercased. Cast boundary columns with `arrow::compute::cast(col, &DataType::Utf8)` (or
   handle views) instead of assuming `&StringArray` downcasts succeed.
4. **Loopback tests driving external clients need a multi-thread runtime.** Calling blocking
   `psql` / curl / std TCP synchronously inside `#[tokio::test]` (current-thread runtime) deadlocks:
   the kernel accepts the SYN into the backlog while the listener task never runs. Use
   `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]` and bind `127.0.0.1:0` ephemeral ports.
5. **Unique temp directories per test AND per process.** Parallel tests in one binary share a PID;
   a PID-only path lets one test delete another's fixtures. Use `tempfile::tempdir()` or an atomic
   per-call counter plus process ID.
6. **Never `pkill -f <pattern>` with an unbracketed pattern over SSH.** The remote `bash -c` command
   line contains the pattern and `pkill` kills your own SSH session (exit 255). Use
   `pkill -f "name [s]erve"` or store PIDs and kill by PID.
7. **Network-free tests in CI.** Tests must bind loopback only. Live S3 / real Postgres tests are
   `#[ignore]`d and documented with exact run commands in each crate's `docs/PERF.md`.

8. **Version-locked families must move together (OpenTelemetry).** Never bump only
   `opentelemetry_sdk`: `opentelemetry`, `opentelemetry-otlp`, `opentelemetry_sdk` (0.32.x family)
   and `tracing-opentelemetry` (0.33.x for opentelemetry 0.32) are coupled by traits. A partial
   bump compiles on default features (because `otel` is optional!) and fails `--features otel`
   with `PreSampledTracer` trait errors. After any otel bump, run
   `cargo check --all-targets --features otel` (CI and `quality-gate.sh` now check `--all-features`).

9. **CI Python is 3.11 while myserver Python is newer.** Never use Python 3.12+ f-string syntax
   (PEP 701 nested same-quote strings or backslashes inside `{...}`) in `tools/` or `scripts/`:
   it passes locally and fails `kit-tests` with a `SyntaxError`. Validate with
   `ast.parse(path.read_text(), feature_version=(3, 11))` before pushing.
10. **Ballista 46 distributed gotchas** (details in `implementations/ballista-distributed-sql/README.md`
    and `docs/lessons-learned-from-the-build.md`): default `PullStaged` policy means executors do NOT log
    `Executor registration succeed`; multi-column `GROUP BY` plan serialization needs `thread_stack_size(32 MiB)`
    on tokio worker threads; `RecordBatch::slice(offset, length)` takes length, not end index.

## CI & toolchain conventions

- Rust CI (`.github/workflows/implementations.yml`) pins `toolchain: "1.100.1"` to match `myserver`'s
  rustfmt/clippy output bit-for-bit, runs `fmt`, `clippy --all-targets -- -D warnings`, `cargo check --all-targets --all-features`, and `cargo test`
  in a 16-crate matrix (`CARGO_BUILD_JOBS: 4`), plus a `deny` job pinned to `cargo-deny@0.19.9`.
- Dependabot (`.github/dependabot.yml`): scheduled version-update PRs are **off** (`open-pull-requests-limit: 0`)
  so DataFusion 46 / Arrow 54 pins are not churned. Security-fix PRs remain enabled; close non-security
  bumps that cross the pinned stack and prefer minimum-version patches.
- Supply-chain CI (`.github/workflows/supply-chain.yml`, job `deny`) runs on **every** PR — never path-filter a required check.
- Pin policy & monthly non-PR freshness check: `docs/version-and-pin-policy.md`, `scripts/check_freshness.py`, and
  `.github/workflows/pin-freshness.yml` (upserts one `freshness-report` issue on the 1st of each month; never opens PRs).
- Python/site CI (`.github/workflows/kit-tests.yml`) runs on changes to `cli/`, `catalog/`, `blueprints/`,
  `tests/`, `tools/`, `implementations/manifest.json`, `docs/index.html`, or `scripts/deny-gate.sh`.
  If you edit `catalog/`, `blueprints/`, or `implementations/manifest.json`, run `python3 tools/generate_site.py`
  and commit the regenerated `docs/data.json`, `llms.txt`, and `docs/llms.txt` — CI fails on drift.

## Parallel builder agents

- Read `implementations/QUALITY.md` (15 hard rules) and `implementations/builder-playbook.md` first.
- Builders write per-crate `*.manifest.fragment.json` files instead of editing
  `implementations/manifest.json` concurrently; merge with `python3 scripts/merge_manifest.py --apply`,
  then `python3 scripts/render_matrix.py`, `python3 scripts/update_root_readme.py`, and `python3 tools/generate_site.py`.
- Write directly on `myserver` (or sync immediately). Do not stage edits in a local workspace and
  overwrite newer server files later.
- An implementation only counts as `proven` when `quality-gate.sh` passes and its measured live run is
  recorded in `docs/PERF.md`. All 7 archetypes currently have at least one proven variant; never mark
  unmeasured code as proven.
