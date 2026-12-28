# http-json-api

The **web-backend taste** of the `lakehouse-sql-node` archetype: a stateless
HTTP JSON API that answers read-only SQL over Parquet (local directory or
S3-compatible object storage), built on Apache DataFusion + axum + tower.

```
clients ──▶ [tower: trace → handle-error → load-shed → concurrency-limit → timeout]
                │ one shared SessionContext (GreedyMemoryPool + target_partitions)
                ▼
        POST /sql ──▶ sqlparser read-only gate ──▶ DataFusion ──▶ ListingTable
                                                          └──▶ object_store (local / S3)
```

## Run

```bash
# local Parquet directory
http-json-api serve --addr 127.0.0.1:8181 --table events --location ./data

# S3-compatible store (uses S3_ENDPOINT / S3_REGION / AWS_* env vars)
http-json-api serve --table events --location s3://lake/events/

# one-shot query, same JSON shape as the API
http-json-api query --location ./data --sql "SELECT COUNT(*) FROM events"
```

## API

`POST /sql` — body `{"query": "SELECT ...", "max_rows": null}`:

```json
{
  "columns": ["id", "name"],
  "rows": [[1, "alice"]],
  "row_count": 1,
  "elapsed_ms": 4
```

- JSON cell types: Int64/Int32 → number, Float64 → number (non-finite → `null`),
  Utf8/LargeUtf8 → string, Boolean → bool, Timestamp (any unit) → RFC3339 UTC
  string. Dictionary-encoded strings (e.g. Utf8 GROUP BY keys) are resolved via
  cast to Utf8 before serialization.
- `max_rows` truncates `rows` (and `row_count` reflects the truncation).
- Anything that is not a single read-only `SELECT` is rejected **before
  planning** with `400 {"error":"only read-only queries are allowed"}`. The gate
  parses SQL with the `sqlparser` AST directly (the same parser DataFusion
  embeds, version-matched in Cargo.toml) and admits exactly one
  `Statement::Query`. It is syntactic, not semantic — keep the store credentials
  read-only for defense in depth.

`GET /health` → `{"status":"ok"}` (runs `SELECT 1` through the engine).

Failure modes: malformed SQL → 400, write attempt → 400, burst over the
concurrency cap → 503 (load shed — fast failure, not a queue), per-request
timeout → 408.

## Knobs (env or CLI flag, both work)

| Knob | Default | Notes |
|---|---|---|
| `--addr` | `127.0.0.1:8181` | listen address |
| `--table` / `--location` | `events` / — | SQL name + backing Parquet dir or `s3://` prefix |
| `--max-concurrency` | 64 | global in-flight cap; excess → 503 |
| `--timeout-secs` | 30 | per-request timeout → 408 |
| `--target-partitions` | physical cores | DataFusion scan parallelism (kit §5.3) |
| `--memory-pool-bytes` | 1 GiB | `GreedyMemoryPool` cap. **Conservative on purpose** — kit docs advise ~half RAM for a dedicated node; a query above the cap aborts instead of OOM-killing the box |
| `--json` | off | JSON log lines (stdout) |

## Development

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings && cargo test
```

All tests are network-free: the router is exercised in-process with
`tower::ServiceExt::oneshot` against a small Parquet fixture written to a temp
dir by the test itself.
