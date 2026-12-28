# Builder Playbook — how to add a new implementation

This is the shortest path from "I want a database that..." to a working,
gated implementation in `implementations/`. It assumes the kit's diagnostic
docs already answered *whether* to build (see `docs/problem-discovery.md`);
this file is about *how*.

## 1. Pick the archetype and the reference impl

Start from the matrix in `implementations/README.md`. Each archetype has a
closest reference implementation — copy its `Cargo.toml` and structure, do
not scaffold from scratch:

| You are building | Copy from |
|---|---|
| SQL face over files/object store | `lakehouse-sql-node` |
| Minimal embedded analytics | `embedded-analytics-minimal` |
| HTTP API (JSON/Avro/binary) | `http-json-api` / `avro-over-http` |
| Postgres wire endpoint | `pgwire-sql-endpoint` |
| Flight SQL endpoint | `flight-sql-endpoint` |
| Hot/cold (stream + batch) seam | `streaming-hybrid` |
| OLTP+OLAP in one process | `local-htap-embedded` |
| REPL / embedded shell | `cli-repl` |
| Query federation + rewriting | `federation-proxy` |
| Vector search | `ai-vector-db` |
| Object-store caching layer | `lakehouse-cached-node` |

## 2. Respect the seams (and only the seams)

Each implementation exists to demonstrate one composable seam chain from
`docs/building-with-datafusion-and-sqlparser.md`. Change one link at a time;
keep everything else identical to the reference. If you find yourself
changing two links, you are building two implementations.

## 3. Non-negotiable engineering rules

All in `implementations/QUALITY.md` — read it before writing code, not after.
The ten gotchas there (version pins, Utf8View/dictionary strings, FILTER,
tokio test flavors, temp-dir races, ...) have each cost an hour or more;
none are discoverable from compiler messages alone.

## 4. Gates, then proof

1. `scripts/quality-gate.sh implementations/<name>` — fmt, clippy `-D
   warnings`, network-free tests, doc build.
2. Live proof for `status: "proven"`: a real client against a running
   process, exact-match assertions, numbers recorded in `docs/PERF.md`.
3. Write `<name>.manifest.fragment.json` in the implementation directory —
   the integrator merges it into `implementations/manifest.json`. Status is
   `proven` or `scaffolded`, never aspirational.

## 5. What makes an implementation "high quality" here

- **Honest errors over panics.** Every external input (SQL, paths, wire
  messages) that can be malformed is handled and reported; `unwrap` appears
  only in tests.
- **Observability is structural.** `tracing` spans on register/query/serve
  paths with elapsed times, behind the shared `observability.rs` pattern;
  the `otel` cargo feature pipes to OTLP without changing call sites.
- **Tests prove seams, not mocks.** A test that a DataFusion query returns
  exact rows over a real Parquet file beats five unit tests of plumbing.
- **PERF.md numbers are medians** from criterion (or wall-clock with
  warmup stated), local vs object-store split, and the dataset size named.
- **README says what NOT to use it for** — every archetype has a
  when-not-to-choose section; copy that honesty.
