# Problem Discovery: Which Database Problem Are You Actually Solving?

> Most self-built databases fail before a line of code is written — because the problem was never named.
> This framework forces the naming to happen first.

## Why this matters

"Let's build a database" is not a problem statement. It is a solution looking for a problem.
Every successful composable database project (DuckDB, ClickHouse-on-S3, LanceDB, GlareDB, dbt-adapters)
started from a **specific, measurable pain** that existing tools handled poorly at the author's constraints.

The failure mode is always the same: a generic "database platform" gets built,
it is mediocre at everything, and it loses to purpose-built tools on every axis.

## The 5-Axis Diagnostic

Answer each axis honestly. The combination points to an archetype in
[`blueprints/archetypes.json`](../blueprints/archetypes.json) — and often points away from building at all.

### Axis 1 — Access pattern (the most important axis)

| Pattern | Symptom | Shape it implies |
|---|---|---|
| **Scan-heavy analytics** | Queries touch millions of rows, aggregate, return small results | Columnar engine (DataFusion + Parquet) |
| **Point lookups / small writes** | `WHERE id = $1`, single-row inserts/updates, low latency | KV engine or existing OLTP system — **adopt, don't build** |
| **Hybrid** | Both of the above on the same data | Split-path design (HTAP archetype) or **adopt Postgres** |

> Rule of thumb: if more than ~20% of your workload is point-write/point-read OLTP,
> you are building an OLTP system, and the honest answer is PostgreSQL (or an embedded KV).
> DataFusion will not save you; it is an analytical engine.

### Axis 2 — Mutability

| Mutability | Implication |
|---|---|
| **Immutable / append-only** | Perfect fit for Parquet + table format on object storage. Build freely. |
| **Occasional batch rewrites** | Table formats (Iceberg/Delta) handle it; still buildable. |
| **Continuous single-row updates** | LSM-tree KV territory (fjall, SlateDB) or **adopt**. This is the hardest axis to get right — compaction, write amplification, crash recovery. |

### Axis 3 — Data gravity & scale

Where does the data *already* live, and how big is it?

- **Data is already in S3/GCS/Azure** → your compute must go to the data (lakehouse-sql-node).
  Do not build a storage engine; build a stateless query layer. This is the ClickHouse-on-S3 lesson:
  see [`object-storage-native.md`](object-storage-native.md).
- **Data is generated locally, < 1 TB** → single-node embedded design. Distribution is premature.
- **> 10 TB with multi-user concurrency** → single node may still work (DataFusion is
  aggressively multi-core and I/O-parallel), but measure first. Only then consider Ballista.

### Axis 4 — Interface

| Interface needed | Effort multiplier |
|---|---|
| **Library/embedded in your app** | ×1 — fastest, DataFusion-as-a-library |
| **SQL over Postgres wire** | ×1.5 — pgwire handles protocol, but dialect expectations rise (see sqlparser-rs vs pg_query) |
| **HTTP/REST or Arrow Flight** | ×1.5–2 — you own auth, pagination, backpressure |
| **Full PostgreSQL compatibility** | ×5+ — you are re-implementing a 30-year-old system. Strongly reconsider. |

### Axis 5 — Build vs. adopt gate

Before any scaffolding, run this gate:

1. **Can an existing tool do it with configuration?** (DuckDB attached to S3, ClickHouse S3 tables,
   Trino connectors, Postgres FDW) → Configure, don't build.
2. **Can it be done with a thin wrapper/extension?** (DuckDB extension, DataFusion TableProvider
   inside an existing service) → Wrap, don't build.
3. **Does the differentiation live in the query engine itself?** (custom optimizer rules,
   novel index, domain-specific execution) → **Now** building is justified.

## Archetype Symptom Matrix

| Your symptom | Likely archetype |
|---|---|
| "I want DuckDB inside my Rust app" | `embedded-analytics` |
| "ClickHouse but only the compute, data stays in S3" | `lakehouse-sql-node` |
| "One SQL endpoint over Postgres + files + APIs" | `sql-federation-proxy` |
| "Kafka events + history queried together" | `hybrid-streaming-db` |
| "SQLite-class writes + ad-hoc analytics, one binary" | `local-htap` |
| "RAG with SQL filters over vectors" | `ai-vector-db` |
| "One node can't hold the working set anymore" | `distributed-analytics` (last resort) |

## Common Pitfalls

1. **Building the storage engine first.** Storage is 80% of the effort and 0% of the differentiation,
   unless storage *is* your research contribution. Default to Parquet + object_store.
2. **Confusing a parser with an engine.** sqlparser-rs gives you an AST, not a database.
   Wiring parser → planner → execution → storage is the actual work.
3. **Underestimating the wire protocol.** Speaking Postgres wire means clients assume
   Postgres semantics (transactions, catalogs, `SET`, `PREPARE`). pgwire is the protocol only.
4. **Premature distribution.** A single DataFusion node over local NVMe routinely beats
   a naive 5-node distributed system on TB-scale data.
5. **Ignoring the catalog.** Even "stateless" query nodes need somewhere to keep
   credentials, table mappings, and statistics. redb is enough; nothing is not enough.
6. **No kill criteria.** Define before building: "if we cannot beat DuckDB-on-S3 on query X
   within N weeks, we adopt." Write it down.

## The CLI shortcut

```bash
python cli/dbcompose.py diagnose          # interactive wizard
python cli/dbcompose.py diagnose \
  --access analytics --mutability append-only \
  --scale tb --gravity object-store --interface pgwire
```

The wizard asks the five axes in order and refuses to recommend building when the
adopt-first gate triggers.

## The Four Design Prompts — constructive framing

The same four hard questions that gate a build, restated as *focusing tools* rather than
doubts. Each one narrows the design; none of them is a reason to stop.

### 1. "What is the one workload where we win?"

This is not a challenge — it is the **scope statement**. Every successful composable database
won one workload first (DuckDB: interactive analytics on files; LanceDB: RAG with SQL filters;
GlareDB: querying across sources). Naming the win workload tells you which archetype to
scaffold and, just as usefully, which two archetypes to explicitly *not* build yet.
A crisp answer here cuts scope by half; "everything" is the only wrong answer.

### 2. "Pick your freshness horizon."

Real-time and S3-native are not enemies — they sit on a dial, and the dial has named positions:

| Freshness | Topology that delivers it |
|---|---|
| minutes–hours | batch files + scheduled compaction (simplest, cheapest) |
| seconds | DolphinDB-style flush loop: hot Arrow batches in memory → micro Parquet flushes |
| ~1 second | CDC (PeerDB/Debezium) into staging + compaction |

S3's latency sets the floor for *cold* reads; a freshness horizon under a second is achieved
in memory, never in the lake. Choosing the dial position early prevents the classic
over-build (writing an OLTP engine to chase milliseconds you never needed).

### 3. "Choose your coordination point."

Single-writer is not a limitation — it is the **simplest correct system** (one manifest, no
consensus, no locks) and the right default. Multi-writer has a ready-made, boring answer:
an Iceberg/Delta REST catalog plus the table format's commit protocol. The question only
decides *when* you adopt the catalog, not *whether the project survives* it.

### 4. "Name the first operator."

"Own infra, one box, me" is a legitimate, often *superior* deployment: no egress bills, no
seat limits, k3s already running. The question is constructive because it sizes the
operational envelope (systemd + Prometheus node_exporter beats a distributed control plane
at this scale) and tells you when a stateless query pod is the right shape to hand to the
cluster. You are not deciding whether you deserve to run a database; you are deciding
which runbook to write first.

> Reframe summary: the four questions are dials and scopes, not verdicts. The only
> disqualifying answers are "everything", "undefined", and "someone else's problem".
