# lakehouse-node

Stateless SQL query node over Parquet on S3-compatible storage — the
[`lakehouse-sql-node`](https://github.com/kevincouton/composable-db-kit) archetype, built for real
on **Apache DataFusion** + **`object_store`** + an S3-compatible store (SeaweedFS in the reference deployment).

> Part of [`composable-db-kit`](https://github.com/kevincouton/composable-db-kit) — the proven reference for the [`lakehouse-sql-node`](https://github.com/kevincouton/composable-db-kit/tree/main/implementations) archetype. Benches require an S3-compatible store; tests are network-free.

The node owns no bytes: data lives in the bucket, derived state is rebuilt per process.
This repo is simultaneously a working service skeleton and the *measurement harness* for the
S3-native design questions (cold vs warm, pushdown dividends, seam overhead).

## Quick start

```bash
# 0. prerequisites: Rust 1.80+, a running S3-compatible store (MinIO on localhost by default)
export AWS_ACCESS_KEY_ID=lakehouse AWS_SECRET_ACCESS_KEY=<minio secret>
export S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=lake

# 1. generate clustered Parquet (6M rows, 4 files) locally AND upload to the bucket
cargo run --release -- datagen --rows 6000000 --files 4 --upload

# 2. query: local vs S3, cold vs warm, with honest timing
cargo run --release -- query --source both --repeat 3 \
  --sql "SELECT category, COUNT(*) FROM events GROUP BY category"

# 3. predicate pushdown dividend (clustered vs unclustered predicate)
cargo run --release -- query --source s3 --repeat 2 \
  --sql "SELECT COUNT(*) FROM events WHERE category = 'cat-3'"

# 4. benchmark suite (criterion, HTML report under target/criterion/)
cargo bench -- --sample-size 10

# 5. tests (network-free by design)
cargo test
```

## Layout & seams

```
src/engine.rs         seams 2+3+4: SessionContext, TableProvider registration, object_store wiring
src/datagen.rs        clustered Parquet writer + upload (the write seam, exercised end to end)
src/observability.rs  tracing everywhere; OTLP behind --features otel
benches/query_bench.rs  positive AND negative measurements per constraint (see docs/PERF.md)
tests/integration_test.rs  correctness of datagen + engine over local Parquet
```

## Docs

- [`docs/PERF.md`](docs/PERF.md) — measurement contract: every constraint, positive and negative
- [`docs/TOPOLOGY.md`](docs/TOPOLOGY.md) — ScyllaDB / RocksDB / DolphinDB / StarRocks / ClickHouse-EmbeddedRocksDB / PeerDB: what to steal, and how to feed this DB via CDC
- [`docs/MAINTAINABILITY.md`](docs/MAINTAINABILITY.md) — error discipline, stdx batteries, CI gates, ADRs

## Observability

```bash
# structured JSON logs
lakehouse-node --json query --source s3 --sql "SELECT COUNT(*) FROM events"

# full tracing: spans -> OTLP collector (Jaeger/Tempo/Grafana Agent)
cargo build --release --features otel
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 lakehouse-node query ...
```
