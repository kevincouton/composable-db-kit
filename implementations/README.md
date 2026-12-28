# Implementations — Working Code per Archetype × Taste

This directory holds **runnable reference implementations** of the kit's archetypes — the
`scaffold` command generates a starter; these are the grown-ups, with tests, benchmarks,
and measured numbers. Every entry below is generated from `manifest.json` by
`scripts/render_matrix.py`.

## The matrix

Status: ✅ **proven** (gates green + live proof recorded in its `docs/PERF.md`) ·
🧪 **scaffolded** (compiles, gates green, live proof pending) · *(planned)* (specced).

### `embedded-analytics`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`cli-repl`](cli-repl/README.md) | **proven** ✅ | SQL REPL over local Parquet/CSV with rustyline history/completion; the human-facing taste of embedded-analytics. |
| [`embedded-analytics-minimal`](embedded-analytics-minimal/README.md) | **proven** ✅ | DuckDB-shaped SQL inside your app: SessionContext + register_parquet, ~100 lines, no CLI/wire protocol. For the 'just query my files' need. |

### `lakehouse-sql-node`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`avro-over-http`](avro-over-http/README.md) | **proven** ✅ | Query endpoint returning Avro binary (DataFusion avro feature; apache-avro crate); reads/writes Avro datasets as tables. For Kafka/schema-registry ecosystems. |
| [`flight-sql-endpoint`](flight-sql-endpoint/README.md) | **proven** ✅ | Arrow Flight SQL endpoint: zero-copy bulk transfer with standard JDBC/ODBC/ADBC drivers on the client side. The machine-to-machine taste. |
| [`http-json-api`](http-json-api/README.md) | **proven** ✅ | POST /sql -> JSON rows with pagination and tower-based concurrency limits; the web-backend taste. |
| [`lakehouse-cached-node`](lakehouse-cached-node/README.md) | **proven** ✅ | lakehouse-sql-node + a read-through ObjectStore cache decorator on local NVMe; the measured answer to hot-dataset latency (StarRocks lesson). |
| [`lakehouse-sql-node`](lakehouse-sql-node/README.md) | **proven** ✅ | Stateless SQL query node over Parquet on S3-compatible storage. Seam chain proven on myserver over SeaweedFS: 6M rows written via object_store PUT and queried over s3://; clustering dividend 3.5x (... |
| [`parquet-codec-lab`](parquet-codec-lab/README.md) | **proven** ✅ | Compression codec laboratory on Parquet: uncompressed vs snappy vs lz4 vs zstd-1 vs zstd-9 — measures compression ratio, write cost and query latency on the same 6M-row dataset. |
| [`pgwire-sql-endpoint`](pgwire-sql-endpoint/README.md) | **proven** ✅ | lakehouse-sql-node + pgwire: psql, Metabase, DBeaver connect without a custom driver. Adds dialect-expectation handling (see docs/interfaces-and-connection-layers.md). |
| [`storage-format-lab`](storage-format-lab/README.md) | **proven** ✅ | Storage format shootout on one DataFusion backend: Parquet (snappy/zstd) vs Avro object container files vs Arrow IPC files — compares on-disk size, compression ratio, and projected vs full scans. |
| [`transport-protocol-lab`](transport-protocol-lab/README.md) | **proven** ✅ | Transport & connection laboratory: HTTP/1.1 keep-alive/chunked, HTTP/2 multiplexing, and HTTP/3 over QUIC (handshake, resumption, latency, throughput) over one DataFusion backend. |

### `sql-federation-proxy`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`federation-proxy`](federation-proxy/README.md) | **proven** ✅ | One Postgres-compatible endpoint over Postgres + Parquet + HTTP APIs; AST rewriting for row-level security and audit before planning. |

### `hybrid-streaming-db`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`streaming-hybrid`](streaming-hybrid/README.md) | **proven** ✅ | DolphinDB-style flush loop: hot Arrow batches queryable in memory, micro Parquet flushes to object storage, one SQL surface over UNION of both. |

### `local-htap`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`local-htap-embedded`](local-htap-embedded/README.md) | **proven** ✅ | ClickHouse-EmbeddedRocksDB pattern: fjall KV as the mutable system of record beside Parquet analytical tables, one process. |

### `ai-vector-db`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`ai-vector-db`](ai-vector-db/README.md) | **proven** ✅ | Lance dataset + vector_distance() UDF exposed through DataFusion; pgwire for LangChain-style tooling. |

### `distributed-analytics`

| Implementation | Status | What it varies / demonstrates |
|---|---|---|
| [`ballista-distributed-sql`](ballista-distributed-sql/README.md) | **proven** ✅ | Distributed analytics on Apache Ballista 46: real multi-process scheduler + executors (separate OS processes via start_server / start_executor_process), Arrow Flight shuffle, SessionContext::remote... |

**16 proven implementations** out of 16 listed.

## Common commands

```bash
# Run the quality gates (fmt, clippy -D warnings, network-free tests, docs) for one or all impls
bash scripts/quality-gate.sh implementations/lakehouse-sql-node
bash scripts/quality-gate.sh --all

# Regenerate manifest from per-implementation fragments + refresh this matrix
python3 scripts/merge_manifest.py --apply
python3 scripts/render_matrix.py

# Validate manifest <-> archetype <-> directory integrity (34+ tests, CI-safe)
python -m unittest discover tests
```

## Contributor rules (short version — read QUALITY.md and builder-playbook.md)

- Never edit `manifest.json` directly for status changes: write `<id>.manifest.fragment.json` in your impl dir and run `scripts/merge_manifest.py --apply`.
- Direct deps on `arrow`/`parquet` say `"54"` (DataFusion 46's pin). Tests are network-free (live/loopback tests behind `#[ignore]`).
- `status: "proven"` requires `docs/PERF.md` with measured proof from a real client or real dataset run.

## Reference

- Quality gates & hard-won rules: [QUALITY.md](QUALITY.md)
- Builder playbook (which reference impl to copy): [builder-playbook.md](builder-playbook.md)
- Retrospective & ecosystem compatibility table: [docs/lessons-learned-from-the-build.md](../docs/lessons-learned-from-the-build.md)

Machine-readable index: [`manifest.json`](manifest.json).
