# Building with DataFusion and sqlparser-rs: The Five Composable Seams

This guide assumes you have already passed the [problem discovery](problem-discovery.md) gate
and know which archetype you are building. It explains *where the plug-in points are*.

## The pipeline at a glance

```
SQL text
   │
   ▼  Seam 1: parse
AST (sqlparser-rs)
   │
   ▼  Seam 2: plan & optimize
LogicalPlan ──optimize──► PhysicalPlan (DataFusion)
   │
   ▼  Seam 3: scan
TableProvider (your data source)
   │
   ▼  Seam 4: read/write bytes
object_store (S3/GCS/Azure/local)  or  KV engine (fjall/redb/SlateDB)
   │
   ▼  Seam 5: serve results
pgwire (Postgres clients)  or  arrow-flight (bulk/machine)
```

Each seam is a trait boundary. Swap any layer without touching the others.

## Seam 1 — sqlparser-rs: SQL in, AST out

```rust
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

let ast = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT a FROM t WHERE b > 3")?;
```

- DataFusion already embeds sqlparser-rs internally. You only depend on it directly when you
  need to **inspect or rewrite SQL before planning** (row-level security, query auditing,
  custom syntax extensions, statement routing).
- This is the cheapest seam to exploit: zero architectural commitment.

### sqlparser-rs vs pg_query (which parser?)

| | sqlparser-rs | pg_query (libpg_query bindings) |
|---|---|---|
| Grammar | Apache DataFusion's, Rust-native | PostgreSQL's actual C grammar |
| Compatibility target | Broad SQL (Postgres/Generic/MySQL/Hive dialects) | Byte-for-byte Postgres |
| Custom syntax extension | Easy — pure Rust, hackable AST | Hard — must patch C grammar patches |
| Postgres edge cases | Occasionally diverges | Never diverges |
| When to pick | You own the dialect; extensions planned | You must pass the full Postgres test suite |

**Guidance:** start with sqlparser-rs. Escalate to pg_query only when a real Postgres client
or test suite proves sqlparser-rs wrong.

## Seam 2 — DataFusion: plan, optimize, execute

This is the core you don't build:

```rust
use datafusion::prelude::*;

let ctx = SessionContext::new();
ctx.register_parquet("events", "s3://bucket/events/", ParquetReadOptions::default()).await?;
let df = ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY user_id").await?;
df.show().await?;
```

Extension points that matter:

- **SessionContext configuration**: target partitions, memory limits, spill-to-disk.
- **Optimizer rules**: inject your own `OptimizerRule` to rewrite logical plans
  (this is where real differentiation lives — caching, federation, security).
- **UDFs/UDAFs**: register domain logic as first-class SQL functions.
- **Physical planner hooks**: custom execution operators when vectorized defaults don't fit.

## Seam 3 — TableProvider: your data, DataFusion's brain

Implementing `TableProvider` is the single most valuable skill in this stack:

```rust
#[async_trait]
impl TableProvider for MySource {
    fn schema(&self) -> SchemaRef { /* Arrow schema */ }

    async fn scan(&self, state: &SessionState,
                  projection: Option<&Vec<usize>>,
                  filters: &[Expr],
                  limit: Option<usize>) -> Result<Arc<dyn ExecutionPlan>> {
        // Push projection/filters into YOUR source (S3 SELECT, API query, KV prefix scan).
        // Return an ExecutionPlan yielding Arrow RecordBatches.
    }
}
```

With pushdown implemented, DataFusion's optimizer does predicate pushdown, projection
pruning, limit pushdown, and join reordering *for you*. One trait = your source becomes
an equal citizen in every query.

## Seam 4 — object_store / KV: where bytes live

**Object storage (the default):**

```rust
use object_store::aws::AmazonS3Builder;

let s3 = AmazonS3Builder::from_env()
    .with_bucket_name("my-lake")
    .build()?;
let s3: Arc<dyn ObjectStore> = Arc::new(s3);
ctx.runtime_env().register_object_store(&Url::parse("s3://my-lake")?, s3);
```

- `object_store` is async, retry-aware, and streams — everything downstream (Parquet,
  Iceberg, Delta, Lance, SlateDB) speaks it.
- **S3-native design note:** S3 has no rename, no cheap append, list-after-write
  consistency caveats, and per-request cost. Your architecture must accept
  write-via-new-file + manifest/commit-log, never in-place mutation. See
  [object-storage-native.md](object-storage-native.md) for the ClickHouse case study.

**Embedded KV (for mutable state, catalogs, indexes):**

- `redb` — simplest, single file, ACID. For metadata only.
- `fjall` — LSM-tree, good write throughput. Local disk.
- `slatedb` — LSM-tree **directly on object storage**. The "state lives in S3 too" option,
  at the cost of write latency (memtable flush + WAL on remote storage).

## Seam 5 — pgwire / arrow-flight: serving clients

**pgwire** (Postgres protocol):

```rust
use pgwire::api::{PgWireServerHandlers, ...};
// Serve DataFusion results as Postgres rows; psql, DBeaver, Metabase, psycopg2 just work.
```

Caveat: clients will *assume* PostgreSQL. Unsupported features must error honestly
(e.g. "transactions not supported") rather than silently misbehave.

**arrow-flight** (bulk Arrow over gRPC):

- Right choice for machine-to-machine: no row serialization, zero-copy Arrow streams.
- Pairs with tonic for custom control-plane RPCs.

## Incremental build strategy (do it in this order)

| Step | Milestone | Why first |
|---|---|---|
| 1 | `SessionContext` + register a Parquet file + one SQL query | Proves the seam chain end-to-end in an afternoon |
| 2 | Wrap your real data source as a `TableProvider` | The actual product lives here |
| 3 | Add object_store backend (S3) | Moves you from demo to deployable |
| 4 | Add a table format (Delta/Iceberg/Lance) if multi-writer or ACID needed | Only when step 3 has real users |
| 5 | Add wire protocol (pgwire) | Only when a real client demands it |
| 6 | Add KV catalog (redb) | When you have metadata worth persisting |
| 7 | Distribution (Ballista) | Only with measurements proving step 1–6 insufficient |

Every step is a working database. Stop whenever the problem is solved.
