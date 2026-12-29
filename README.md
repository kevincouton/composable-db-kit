# composable-db-kit

**Decide which database problem you are solving first — then assemble it from Apache DataFusion, sqlparser-rs and friends instead of building it from scratch.**

`composable-db-kit` is a decision framework + scaffolding CLI for building your own database
on top of composable open-source Rust crates. It answers three questions in order:

1. **Which problem am I actually solving?** → a 5-axis diagnostic (`docs/problem-discovery.md`)
2. **What is the minimal set of building blocks?** → a catalog of 18 crates in 9 layers (`catalog/components.json`)
3. **How do I start building today?** → 7 archetype blueprints + a Rust project generator (`cli/dbcompose.py`)
4. **What does a finished one look like?** → runnable reference implementations per archetype × taste (`implementations/`)

**Live explorer & FAQ:** <https://kevincouton.github.io/composable-db-kit/> · **Agent/LLM index:** [`llms.txt`](llms.txt)

## Version pinning & intentional upgrades

These reference crates pin known-good stack generations (e.g. DataFusion 46 ↔ Arrow 54) on purpose.
Scheduled Dependabot version PRs are disabled; security-fix PRs stay enabled; a monthly read-only
GitHub Actions job posts **one** tracking issue (never a PR) summarizing drift:
[`docs/version-and-pin-policy.md`](docs/version-and-pin-policy.md) ·
[Freshness issues](https://github.com/kevincouton/composable-db-kit/labels/freshness-report).

## Why not just use DuckDB / ClickHouse / Postgres?

Because sometimes the differentiation lives in the query layer — a custom data source, a new
index type, a domain-specific optimizer rule, SQL over *your* storage layout. When that is
true, you don't need a new storage engine (80% of the effort, 0% of the differentiation).
You need the **composable seams**: parser → planner → execution → storage abstraction → wire protocol.
That is exactly what DataFusion, sqlparser-rs, `object_store`, and `pgwire` provide —
this kit wires the decision logic around them.

## Quick start

Requires only Python 3.9+ (for the CLI). Rust toolchain needed once you scaffold.

```bash
# 1. Diagnose your problem -> get an archetype (or an honest "adopt Postgres instead")
python cli/dbcompose.py diagnose

# ...or non-interactively:
python cli/dbcompose.py diagnose \
  --access analytics --mutability append-only \
  --gravity object-store --scale tb --interface pgwire

# 2. Inspect the recommended building blocks
python cli/dbcompose.py blueprints lakehouse-sql-node
python cli/dbcompose.py catalog

# 3a. Generate a minimal generic starter Rust project for an archetype
python cli/dbcompose.py scaffold --archetype lakehouse-sql-node --name mydb

# 3b. OR bootstrap directly from one of the 16 proven reference crates (renamed, Cargo.lock + tests kept)
python cli/dbcompose.py scaffold --list-variants
python cli/dbcompose.py scaffold --from-variant lakehouse-sql-node --name my-proven-db --path mydb
cd mydb && cargo test

# 4. Run the tests (validates catalog/blueprint integrity + diagnostics + scaffold)
python -m unittest discover tests -v
```

## The 5 composable seams

```
SQL text → sqlparser-rs → DataFusion → TableProvider → object_store / KV → pgwire / arrow-flight
 parse      plan & optimize   your data source      S3, GCS, local    clients
```

Every seam is a trait boundary — swap any layer without touching the others.
Details: [`docs/building-with-datafusion-and-sqlparser.md`](docs/building-with-datafusion-and-sqlparser.md).

Want your database to be **S3-native like ClickHouse on S3** (compute/stateless, storage in a
bucket, local NVMe cache)? Read the case study:
[`docs/object-storage-native.md`](docs/object-storage-native.md).

## The seven archetypes

| Archetype | One-liner |
|---|---|
| `embedded-analytics` | SQL analytics inside your app, no server |
| `lakehouse-sql-node` | Stateless SQL compute over S3 + table format (the "ClickHouse-on-S3" shape) |
| `sql-federation-proxy` | One Postgres-compatible endpoint over many sources |
| `hybrid-streaming-db` | Streaming ingest + historical analytics in one SQL surface |
| `local-htap` | Transactional KV + analytical SQL in one embedded engine |
| `ai-vector-db` | Vector search + full SQL over Lance |
| `distributed-analytics` | Multi-node execution — only when one node measurably fails |

Each archetype ships with *when-to-choose* and *when-not-to-choose* guidance —
including "adopt instead" verdicts. The diagnostic refuses to recommend building
when the workload is OLTP-dominant.

## Reference implementations (archetype × taste)

Working code lives in [`implementations/`](implementations/README.md) — **16 of 16 proven** on myserver
(every proven impl passed fmt, clippy `-D warnings`, network-free tests, and a recorded live proof with
measured numbers in its `docs/PERF.md`). Run `bash scripts/quality-gate.sh --all` to verify locally.

**All 7 archetypes now have proven variants.** Original archetype representatives: `lakehouse-sql-node` (S3 Parquet + object_store),
`pgwire-sql-endpoint` (psql simple query over pgwire), `flight-sql-endpoint` (Arrow Flight SQL),
`http-json-api` (axum HTTP/JSON), `avro-over-http` (Avro binary over HTTP + AvroFormat tables),
`federation-proxy` (multi-source SQL joins + AST-level row-level security over pgwire),
`streaming-hybrid` (in-memory hot + Parquet cold with exact cross-seam queries),
`lakehouse-cached-node` (read-through cache ObjectStore decorator over S3),
`ai-vector-db` (vector top-k via DataFusion UDF; why lance didn't fit), `local-htap-embedded`
(fjall KV OLTP + Parquet OLAP mirror), `embedded-analytics-minimal`, `cli-repl` (rustyline SQL shell),
and `ballista-distributed-sql` (`distributed-analytics`: real multi-process Ballista scheduler + executors
with exact-match verification against local DataFusion).

**Storage, compression & transport laboratories:**
- `parquet-codec-lab` — Parquet compression codecs (uncompressed / snappy / lz4 / zstd-1 / zstd-9): size, write cost, query latency.
- `storage-format-lab` — Parquet (snappy/zstd/none) vs Avro OCF (null/snappy/deflate) vs Arrow IPC files: columnar vs row decode cost.
- `transport-protocol-lab` — HTTP/1.1 vs HTTP/2 multiplexing vs HTTP/3 over QUIC (handshake, resumption, latency, throughput).

Interface and pooling guidance: [`docs/interfaces-and-connection-layers.md`](docs/interfaces-and-connection-layers.md).
Quality rules: [`implementations/QUALITY.md`](implementations/QUALITY.md) · Builder playbook:
[`implementations/builder-playbook.md`](implementations/builder-playbook.md) · Retrospective:
[`docs/lessons-learned-from-the-build.md`](docs/lessons-learned-from-the-build.md).

## sqlparser (sqlparser-rs) vs pg_query — which parser?

- **sqlparser-rs** (`sqlparser` crate, from the Apache DataFusion project): pure-Rust SQL AST
  parser with multiple dialects. Easy to extend with custom syntax. Occasionally diverges from
  PostgreSQL edge cases. *Start here.*
- **pg_query** (`pg_query` crate): Rust bindings to PostgreSQL's own C grammar (libpg_query).
  Byte-for-byte Postgres compatibility, at the cost of a harder-to-extend AST. *Escalate here
  only when real Postgres clients prove sqlparser-rs wrong.*

Full comparison: [`docs/building-with-datafusion-and-sqlparser.md`](docs/building-with-datafusion-and-sqlparser.md#seam-1--sqlparser-rs-sql-in-ast-out).

## Repository layout

```
README.md                                    ← you are here
docs/problem-discovery.md                    ← 5-axis diagnostic framework + pitfalls
docs/building-with-datafusion-and-sqlparser.md ← the 5 seams + incremental build strategy
docs/object-storage-native.md                ← ClickHouse-on-S3 case study + how to replicate it
docs/observability-and-topology.md           ← OTel instrumentation pattern + ScyllaDB/RocksDB/DolphinDB/StarRocks/PeerDB lessons
docs/interfaces-and-connection-layers.md     ← API variants (pgwire, Flight SQL, HTTP+JSON/IPC/Avro) + pool & threading layers
docs/lessons-learned-from-the-build.md        ← retrospective: DataFusion 46 gotchas, swarm process & version matrix
implementations/QUALITY.md                   ← quality rules and gates
scripts/quality-gate.sh / merge_manifest.py / render_matrix.py ← gate & manifest tooling
implementations/                             ← runnable reference implementations + variation manifest
catalog/components.json                      ← 18 crates, 9 layers (machine-readable)
blueprints/archetypes.json                   ← 7 archetypes (machine-readable)
cli/dbcompose.py                             ← zero-dependency CLI: diagnose/catalog/blueprints/scaffold
tests/test_dbcompose.py                      ← integrity + diagnostic + scaffold tests
```

## Frequently asked questions (FAQ)

**Is this a database?**
No. It is a decision-and-scaffolding toolkit. The database is the Rust project the CLI generates,
assembled from the crates in the catalog.

**Do I need to build a storage engine?**
Almost never. Parquet + `object_store` (S3/GCS/Azure) covers analytics; an embedded KV
(redb/fjall/SlateDB) covers mutable state. Storage engines are the last thing you should build.

**Can this replace ClickHouse / DuckDB / Postgres?**
If your workload is generic analytics, adopt those. This kit is for workloads where the
query layer itself is the differentiation, or where data lives somewhere those tools don't reach.

**How do I make my database S3-native?**
Keep compute stateless, store Parquet files + a table format (Iceberg/Delta/Lance) manifest in S3,
cache hot chunks on local NVMe, and commit via write-new-file semantics (S3 has no rename/append).
See [`docs/object-storage-native.md`](docs/object-storage-native.md) — and the proven build in
[`implementations/lakehouse-sql-node`](implementations/lakehouse-sql-node/README.md).

**Which Parquet compression codec or storage format should I use?**
Parquet+zstd shrinks files a lot (see `parquet-codec-lab` PERF.md); for layout, columnar formats
(Parquet, Arrow IPC) beat row formats (Avro OCF) on projected scans by orders of magnitude even when
Avro compresses slightly smaller (`storage-format-lab` PERF.md). Measure on your own rows.

**When should I serve SQL over HTTP/2 or HTTP/3 (QUIC) instead of HTTP/1.1 or pgwire?**
HTTP/1.1 keep-alive pools are fine for low-concurrency clients; HTTP/2 multiplexes many streams on one
connection; HTTP/3 over QUIC cuts cross-stream loss stalls and speeds up reconnects (0-RTT resumption).
For columnar payloads, serialization (Arrow IPC vs JSON) matters more than transport — numbers in
`implementations/transport-protocol-lab/docs/PERF.md`.

**Which Parquet compression codec or storage format should I use?**
Parquet+zstd shrinks files a lot (see `parquet-codec-lab` PERF.md); for layout, columnar formats
(Parquet, Arrow IPC) beat row formats (Avro OCF) on projected scans by orders of magnitude even when
Avro compresses slightly smaller (`storage-format-lab` PERF.md). Measure on your own rows.

**When should I serve SQL over HTTP/2 or HTTP/3 (QUIC) instead of HTTP/1.1 or pgwire?**
HTTP/1.1 keep-alive pools are fine for low-concurrency clients; HTTP/2 multiplexes many streams on one
connection; HTTP/3 over QUIC cuts cross-stream loss stalls and speeds up reconnects (0-RTT resumption).
For columnar payloads, serialization (Arrow IPC vs JSON) matters more than transport — numbers in
`implementations/transport-protocol-lab/docs/PERF.md`.

**What does "sqlparser2" mean?**
Informal name some communities use for the `sqlparser` crate (Apache sqlparser-rs). This repo uses
the upstream naming and compares it against `pg_query` above.

## License

MIT — see [LICENSE](LICENSE). The referenced crates keep their own licenses (Apache-2.0/MIT/BSD).
