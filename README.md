# composable-db-kit

**Decide which database problem you are solving first — then assemble it from Apache DataFusion, sqlparser-rs and friends instead of building it from scratch.**

`composable-db-kit` is a decision framework + scaffolding CLI for building your own database
on top of composable open-source Rust crates. It answers three questions in order:

1. **Which problem am I actually solving?** → a 5-axis diagnostic (`docs/problem-discovery.md`)
2. **What is the minimal set of building blocks?** → a catalog of 18 crates in 9 layers (`catalog/components.json`)
3. **How do I start building today?** → 7 archetype blueprints + a Rust project generator (`cli/dbcompose.py`)
4. **What does a finished one look like?** → runnable reference implementations per archetype × taste (`implementations/`)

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

# 3. Generate a starter Rust project
python cli/dbcompose.py scaffold --archetype lakehouse-sql-node --name mydb
cd mydb && cargo build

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

Working code lives in [`implementations/`](implementations/README.md) — one proven build plus a
planned matrix covering the taste/need combinations (pgwire vs Flight SQL vs HTTP+JSON vs
Avro endpoints, cached vs plain, embedded vs server):

- ✅ **`lakehouse-sql-node`** — proven on myserver: DataFusion 46 + object_store over
  S3-compatible storage, 6M-row Parquet queried end-to-end, 3.5× clustering dividend measured
  ([PERF.md](implementations/lakehouse-sql-node/docs/PERF.md)), criterion benches, OTel-ready tracing.
- *(planned)* `pgwire-sql-endpoint` · `flight-sql-endpoint` · `http-json-api` · `avro-over-http` ·
  `federation-proxy` · `streaming-hybrid` · `lakehouse-cached-node` · `ai-vector-db` ·
  `local-htap-embedded` · `embedded-analytics-minimal` · `cli-repl`

Interface and pooling guidance for all of them: [`docs/interfaces-and-connection-layers.md`](docs/interfaces-and-connection-layers.md).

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

**What does "sqlparser2" mean?**
Informal name some communities use for the `sqlparser` crate (Apache sqlparser-rs). This repo uses
the upstream naming and compares it against `pg_query` above.

## License

MIT — see [LICENSE](LICENSE). The referenced crates keep their own licenses (Apache-2.0/MIT/BSD).
