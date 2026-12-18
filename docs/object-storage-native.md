# Object-Storage-Native Databases: The ClickHouse-on-S3 Case Study

> Challenge question this document answers: **"How does ClickHouse use S3 as much as possible,
> and how can I build the same property into my own DataFusion-based database?"**

## 1. What ClickHouse actually does with S3

ClickHouse's S3 support is not a blob-storage afterthought; it is an architectural property
with four pillars:

### Pillar 1 — S3 as the primary disk, not an import source

ClickHouse exposes S3 through its **storage policy / disk abstraction**:

```xml
<storage_configuration>
  <disks>
    <s3_disk>
      <type>s3</type>
      <endpoint>https://bucket.s3.amazonaws.com/data/</endpoint>
    </s3_disk>
  </disks>
  <policies>
    <s3_main>
      <volumes><main><disk>s3_disk</disk></main></volumes>
    </s3_main>
  </policies>
</storage_configuration>
```

```sql
CREATE TABLE events (...) ENGINE = MergeTree()
ORDER BY (ts, user_id)
SETTINGS storage_policy = 's3_main';
```

From here, **MergeTree behaves exactly as on local disk**: parts are written as immutable
columnar files, merged in the background by TTL/merge rules — but the files land in S3.
The query engine neither knows nor cares that the disk is remote.

### Pillar 2 — Immutable parts + background merges (the anti-write-amplification trick)

S3 cannot modify a byte in place. ClickHouse never tries to:

- **INSERT** → write a *new* part (set of column files) → one PUT burst.
- **MERGE** → read N parts, write 1 new part, delete the N old ones.
- **DELETE/UPDATE** (mutations) → rewritten parts, asynchronously.

Everything is **write-new + delete-old**, which maps perfectly onto object storage semantics.
No file locking, no in-place pages, no fsync — because S3 has none of those.

### Pillar 3 — Local caching to hide S3 latency

Remote GETs at query time would destroy interactive latency. ClickHouse layers:

- `cache` disk type: local NVMe as a read-through/write-behind cache in front of the S3 disk.
- Mark/ranges indexes that let it fetch **only the needed column chunks** from each part file
  (granule-level seeks, not whole-file downloads).

Result: hot working sets feel local; cold data streams from S3 at its own pace.

### Pillar 4 — Compute/storage separation (shared-merge-tree)

`SharedMergeTree` (Cloud/keeploader) replaces per-replica local coordination with a
shared metadata layer (clickhouse-keeper) over the same object storage, so replicas are
stateless compute that attach to the same S3 bucket. This is the "warehouse" model:
spin up N stateless query pods, all pointing at the same bucket.

## 2. What this means for a DataFusion-based build

Map each pillar onto the composable stack:

| ClickHouse pillar | Your composable equivalent |
|---|---|
| MergeTree storage engine | **You don't build one.** Parquet files + a table format (Iceberg/Delta/Lance) |
| S3 disk abstraction | `object_store` crate (`AmazonS3Builder`) |
| Background merges | Table-format compaction (or your own merge job writing new Parquet + commit) |
| Local cache disk | `object_store` cache wrappers (e.g. `object_store` + `cached` crate, or a custom `ObjectStore` decorator) |
| Replicas + keeper | Stateless pods + Iceberg REST catalog (or Delta Lake catalog) |
| Wire protocol | `pgwire` |

### The minimal "S3-native lakehouse node" in one DataFusion program

```rust
use datafusion::prelude::*;
use object_store::aws::AmazonS3Builder;
use std::sync::Arc;

#[tokio::main]
async fn main() -> datafusion::error::Result<()> {
    let ctx = SessionContext::new();

    // Seam 4: register S3 as the byte store
    let s3 = Arc::new(AmazonS3Builder::from_env()
        .with_bucket_name("my-lake")
        .build()?);
    ctx.runtime_env()
        .register_object_store(&url::Url::parse("s3://my-lake/")?, s3);

    // Seam 2+3: Parquet files become tables, predicates push down to S3 GET ranges
    ctx.register_parquet("events", "s3://my-lake/events/", Default::default()).await?;

    // Seam 5: serve via pgwire (not shown — see building-with-datafusion-and-sqlparser.md)
    ctx.sql("SELECT user_id, COUNT(*) FROM events GROUP BY user_id").await?.show().await?;
    Ok(())
}
```

Everything ClickHouse achieves with its S3 disk, you get here from Parquet's column
chunking + `object_store` range reads + DataFusion pushdown — **on day one, for free**.

### Where you still must do real work

1. **Compaction / merge jobs.** Parquet files from streaming writes fragment.
   Schedule a job that rewrites small files into optimally-sized ones (256 MB–1 GB)
   and commits via your table format. This is the equivalent of ClickHouse's merge thread.
2. **Caching layer.** Wrap the `ObjectStore` trait with an NVMe read-through cache;
   this is a decorator, ~200 lines of Rust, and transforms latency for hot data.
3. **Catalog.** Multi-writer consistency needs a real table-format catalog
   (Iceberg REST, Delta Lake). A JSON file in the bucket is fine for exactly one writer.
4. **S3 economics.** S3 charges per request: aim for fewer, bigger files; use
   multipart uploads; avoid LIST storms (keep a manifest instead).

## 3. S3's constraints — design for them or die by them

| S3 property | Architectural consequence |
|---|---|
| No rename | Commit protocols must be write-new-manifest, never rename-tmp-file |
| No append | Buffer writes in memory/KV (fjall, SlateDB), flush new files |
| List is eventually consistent-ish / paged | Keep your own manifest; don't LIST to plan queries |
| Per-request latency & cost | Push predicates down before any GET; cache hot chunks locally |
| Throughput scales per-prefix | Partition data so parallel scans hit distinct prefixes |

## 4. Decision shortcut

```
Is your data already in / destined for S3?
 ├─ Yes, analytics-shaped (scans, aggregates)
 │    → lakehouse-sql-node archetype. Do NOT build a storage engine.
 │      Parquet + object_store + table format + DataFusion = your "MergeTree on S3".
 ├─ Yes, but heavy single-row writes
 │    → SlateDB (LSM over S3) for the mutable slice, or adopt ClickHouse/DynamoDB.
 └─ No, local / embedded
      → embedded-analytics or local-htap; S3 only as a backup/export target.
```
