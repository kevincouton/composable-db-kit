# pgwire-sql-endpoint

**lakehouse-sql-node + pgwire**: the same composable seams (DataFusion `SessionContext` +
Parquet `ListingTable`s over local files or S3), with a **Postgres wire-protocol front door**
so `psql`, Metabase, DBeaver, and every other Postgres-ecosystem tool can connect without a
custom driver.

```
psql/Metabase/DBeaver
        │  Postgres wire protocol (pgwire 0.29)
        ▼
  simple-query handler ──► DataFusion planner/executor
        │                    │
        │                    ▼
        │              ListingTable (Parquet)
        │                    │
        │                    ▼
        │         object_store (local disk │ S3/MinIO)
        ▼
  RecordBatch ──► DataRowEncoder ──► DataRow
```

## What it is

- A **read-only, stateless** SQL endpoint: bytes live in Parquet (local dir or `s3://`),
  queries are planned and executed by DataFusion 46, results are encoded onto the Postgres
  wire protocol by [pgwire](https://docs.rs/pgwire) 0.29.
- The extra taste vs `lakehouse-sql-node`: **existing BI tools connect natively** — no
  Flight SQL driver, no HTTP+JSON adapter, no JDBC shim.

## Honest limitations (errors, never fake success)

| Client asks | Endpoint answers |
|---|---|
| `SELECT ...` (supported types) | rows, proper type OIDs (INT8/INT4/FLOAT8/TEXT/BOOL/TIMESTAMP) |
| `BEGIN` / `COMMIT` / `ROLLBACK` | `ERROR: transactions are not supported` |
| Extended query protocol (prepared statements, bind/execute) | `ERROR: extended query protocol is not supported` |
| Unsupported Arrow type in result | `ERROR: unsupported arrow type ...` naming the column |
| Bad SQL / unknown table | the DataFusion error, surfaced as an error response |

Supported Arrow types: `Int64`, `Int32`, `Float64`, `Utf8`/`LargeUtf8` (incl. DataFusion's
dictionary-encoded group keys), `Boolean`, `Timestamp(millis|micros)` (rendered as naive
`TIMESTAMP`; Arrow timezone metadata is ignored). Nulls are preserved.

## Run it

```console
$ cargo build --release

# 1. make some Parquet (deterministic demo data, one column per supported type)
$ ./target/release/pgwire-sql-endpoint datagen --rows 600000 --files 2 --out-dir data

# 2. serve it
$ ./target/release/pgwire-sql-endpoint serve --addr 127.0.0.1:5433 --table events --location data

# 3. connect with anything Postgres-shaped
$ psql -h 127.0.0.1 -p 5433 -c "SELECT category, COUNT(*) FROM events GROUP BY category"
$ psql -h 127.0.0.1 -p 5433 -c "SELECT ts, active, qty FROM events ORDER BY id LIMIT 3"
```

Or query the same engine path without the wire (debugging, scripts):

```console
$ ./target/release/pgwire-sql-endpoint query --table events --location data \
    --sql "SELECT COUNT(*) FROM events WHERE active"
```

### S3 locations

Any `--location s3://...` uses the same `object_store` AWS seam as `lakehouse-sql-node`;
configure via environment:

```console
$ export S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=lake S3_REGION=us-east-1 \
         AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
$ ./target/release/pgwire-sql-endpoint serve --addr 127.0.0.1:5433 \
    --table events --location s3://lake/events/
```

Multiple `--table`/`--location` pairs may be repeated to register several tables.

## Observability

`tracing` spans on serve / accept / query (see `src/wire.rs`, `src/engine.rs`), fmt layer to
stdout with `env-filter` (`--json` for JSON lines). OTLP span export is behind
`--features otel` + `OTEL_EXPORTER_OTLP_ENDPOINT`, same pattern as `lakehouse-sql-node`.

## Tests

```console
$ cargo test          # network-free: conversion unit tests + engine/dispatch integration
$ cargo test -- --ignored   # loopback: real psql against an in-process server (needs psql)
```

## Status

Proven on the reference host: server ran, `psql` 18.6 connected and queried all supported
types end to end — see `docs/PERF.md` for the smoke evidence.
