# MAINTAINABILITY — Path to a Healthy Long-Lived Codebase

The cheapest time to pay for maintainability is now, while the codebase is small.
This file is the contract; CI (`.github/workflows/ci.yml`) enforces the mechanical parts.

## 1. Layered error discipline (stdx best practice)

| Boundary | Type | Rule |
|---|---|---|
| Library (`engine`, `datagen`, `observability`) | `thiserror` typed errors when the first stable error type is needed | until then, `anyhow` + `.context()` with operation names |
| Binary (`main.rs`) / app boundary | `anyhow::Result` + `.context()` | every external failure names the operation + config knob that controls it |

Rationale: `anyhow` at the top gives great operator messages; typed errors in the library
let tests match on failure kinds and let the wire protocol (seam 5, when added) map errors
to SQLSTATE codes later.

## 2. The stdx "batteries" baseline (and why each is here)

| Crate | Role | Exit condition |
|---|---|---|
| `anyhow` / `thiserror` | error strategy (above) | — |
| `clap` (+ `env`) | CLI flags mirror env vars → 12-factor deployments | never hand-roll argv again |
| `tracing` + `tracing-subscriber` | instrumentation facade; JSON or text | no `println!` in library code |
| `serde` | config/state serialization | — |
| `tokio` | async runtime | — |
| `url`, `futures` | glue | — |
| `criterion` | benchmarks as tests-with-numbers | see PERF.md |

Rule: adding a dependency requires a one-line justification in the PR (in *this* table).

## 3. CI quality gates (all blocking)

- `cargo fmt --check` (`rustfmt.toml` committed; import granularity enforced)
- `cargo clippy -- -D warnings` (pedantic lints progressively enabled)
- `cargo test` (integration test is network-free by design → CI-safe)
- `cargo audit` (server already has the binary; CI uses the GitHub Action)
- `cargo deny check` (license/duplicate/ban lists — copy deny.toml when introducing)
- MSRV job on `rust-version` from Cargo.toml

## 4. Observability as maintainability

Spans are not debugging garnish; they are the **on-call interface**.

- Every seam-crossing function carries `#[instrument]` (see `engine.rs`).
- Logs are structured JSON in any deployed environment (`--json`); text is for dev only.
- `--features otel` + `OTEL_EXPORTER_OTLP_ENDPOINT` exports spans to Jaeger/Tempo/Collector
  without a rebuild — the exporter is deployment config, never code.
- New seams must add spans before they add features.

## 5. Change management

- **ADRs** for irreversible choices (table format choice, catalog protocol, wire protocol).
  One file per decision in `docs/adr/NNNN-title.md`.
- Kill criteria from composable-db-kit carry over: if the node cannot beat the agreed
  baseline (PERF.md §1) by the agreed date, adopt instead. Write the date down.
- `Cargo.lock` is committed (binary crate) — upgrades are deliberate PRs, not surprises.

## 6. Operational hand-offs (before this becomes a service)

1. systemd unit with `Restart=on-failure`, `NoNewPrivileges=yes`, dedicated user.
2. Config via env only (already true: `clap(env = ...)`).
3. Readiness probe: a cheap query (`SELECT 1`), not process-alive.
4. Backup story: the node is stateless — backup the *bucket* and the *catalog*, not the pod.
