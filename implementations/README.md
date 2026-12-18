# Implementations — Working Code per Archetype × Taste

This directory holds **runnable reference implementations** of the kit's archetypes — the
`scaffold` command generates a starter; these are the grown-ups, with tests, benchmarks,
and measured numbers.

## The matrix

Pick by *need* first (archetype column), then by *taste* (row):

| Need → archetype | Minimal / embedded | CLI | Postgres-wire | Arrow-native | HTTP/Web | Streaming |
|---|---|---|---|---|---|---|
| **embedded-analytics** | `embedded-analytics-minimal` *(planned)* | `cli-repl` *(planned)* | — | — | — | — |
| **lakehouse-sql-node** | `lakehouse-sql-node` ✅ **proven** | — | `pgwire-sql-endpoint` *(planned)* | `flight-sql-endpoint` *(planned)* | `http-json-api` *(planned)* · `avro-over-http` *(planned)* | — |
| **sql-federation-proxy** | — | — | `federation-proxy` *(planned)* | — | — | — |
| **hybrid-streaming-db** | — | — | — | — | — | `streaming-hybrid` *(planned)* |
| **ai-vector-db** | — | — | `ai-vector-db` *(planned)* | — | — | — |
| **local-htap** | `local-htap-embedded` *(planned)* | — | — | — | — | — |
| *(any lakehouse, hot data)* | `lakehouse-cached-node` *(planned)* | | | | | |

Status legend: ✅ proven (built, tested, measured on myserver) · *(planned)* (specced in
[`manifest.json`](manifest.json), not yet built).

## Status: proven

### `lakehouse-sql-node` ✅

Stateless SQL query node over Parquet on S3-compatible storage. Built and measured on
myserver (DataFusion 46 + object_store 0.11 + SeaweedFS): 6M-row Parquet written and
queried through the full seam chain. Measured numbers — including the 3.5× clustering
dividend — live in its [PERF.md](lakehouse-sql-node/docs/PERF.md).

```bash
cd implementations/lakehouse-sql-node
cargo test                          # network-free by design
cargo bench                         # requires an S3-compatible store
```

## For contributors

To promote a *(planned)* row to ✅:

1. `python cli/dbcompose.py scaffold --archetype <id> --name <impl> --path implementations/<id>`
2. Implement, test (network-free tests only — CI has no object store), measure (PERF.md contract).
3. Flip `status` to `proven` in `manifest.json` and add the measured proof path.
4. `python -m unittest discover tests` must stay green — it validates manifest ↔ archetype ↔ directory integrity.
