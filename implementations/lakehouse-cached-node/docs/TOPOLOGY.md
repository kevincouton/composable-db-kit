# TOPOLOGY — Storage Layouts Worth Stealing From (and How to Feed This Database)

Building a database is 20% query engine, 80% **topology**: where bytes sit, how they move,
how mutable state coexists with immutable bulk. Six systems have solved slices of this
problem well. Each gets: what they did, what it teaches us, and whether to copy it.

## 1. ScyllaDB — shard-per-core LSM, zero coordination inside the node

**Topology:** every core owns a slice of the token ring; LSM memtables + SSTables;
compaction is a first-class scheduler citizen; reads never cross shards.

**Lesson for us:** intra-node parallelism discipline. DataFusion is already
multi-core vectorized — but *our* glue (upload, compaction, caching) must shard the
same way or it becomes the bottleneck. When this node grows a write path, partition
work by file prefix ranges so cores never contend.

**Copy?** The shard-ownership mindset, yes. The LSM itself, no — that's the
`slatedb`/`fjall` decision from the kit catalog.

## 2. RocksDB — the embedded LSM everyone embeds

**Topology:** library, not server. WAL + memtable + leveled SSTables; column families
as lightweight namespaces; compaction trades read amplification vs write amplification
via levels.

**Lesson:** the world's most-deployed database engine is a *library*. "Embedded" is a
topology, not a toy mode. This is exactly the kit's `embedded-analytics` and
`local-htap` archetypes.

**Copy?** Use it via `slatedb` (object-storage-native descendant) or `fjall`
(pure-Rust equivalent) rather than binding C++ — unless you need RocksDB's battle-tested
compaction tuning, which is the ClickHouse case below.

## 3. ClickHouse + EmbeddedRocksDB — the interesting hybrid process

**Topology:** ClickHouse embeds RocksDB as a **table engine**
(`ENGINE = EmbeddedRocksDB`), most famously backing its SQL `SET`ting store and
key-value access patterns inside an otherwise columnar, immutable-parts system.

**Why it's interesting:** it shows the *composition pattern* at database scale — a
columnar analytics engine admitting a mutable KV engine **as a plugin, per table**,
not as a fork. Mutable islands inside an immutable sea.

**Lesson / copy for us:** when `lakehouse-node` needs mutable state (idempotent ingest
dedup keys, watermark cursors, query-state), embed `redb`/`fjall` exactly this way:
a named table engine beside the Parquet listing tables, not a parallel system. One
process, two topologies, chosen per table.

## 4. DolphinDB — embedded columnar TSDB that scales out by composition

**Topology:** high-performance columnar engine embeddable as a library (C++/TS
analogous to our Rust/DataFusion shape); cluster mode is *coordinator + data nodes*
with in-memory mutable tables flushing to distributed files.

**Lesson:** their streaming/mutable→immutable flush loop is the cleanest version of our
`hybrid-streaming-db` archetype: hot rows in memory, periodic columnar flush, historical
scans over files. Freshness SLA (seconds) is *achieved by flush cadence*, not by
mutating files.

**Copy?** The flush-loop shape, yes — it maps 1:1 onto `datafusion` hot batches +
Parquet micro-files + table-format commits.

## 5. StarRocks — MPP with aggressive local caching of shared storage

**Topology:** shared-nothing MPP compute over HDFS/S3; **local NVMe cache** for hot
data; colocate joins by shuffling on the join key; real-time ingestion via stream load.

**Lesson for S3-native builds:** even the "stateless over object storage" camp keeps
hot data on local disk. Our PERF.md §1/§3 numbers exist precisely to quantify when the
cache layer (an `ObjectStore` decorator) pays for itself — the StarRocks answer is
"almost always, for anything queried twice."

**Copy?** The cache decorator pattern (read-through `ObjectStore` wrapper) — planned;
this bench suite is the justification instrument.

## 6. PeerDB — CDC as the ingestion topology (how to *feed* this database)

**Topology:** PeerDB streams PostgreSQL logical replication (WAL → Debezium-style
decoding) into analytical stores — ClickHouse, BigQuery, Snowflake, **S3 in Parquet/Iceberg**.

**Lesson — the most practical one in this document:** you do not need to build ingestion.
The winning pattern for "how does data get into my new database" in 2026 is:

```
system of record (Postgres)
   │  logical replication / CDC (PeerDB, Debezium, Vector)
   ▼
staging in object storage (micro Parquet files)
   │  compaction job (the ClickHouse-merge analogue)
   ▼
optimized Parquet + table-format commit  ←── lakehouse-node queries from here
```

This node becomes a **pure query endpoint** over the compaction output; freshness is the
CDC lag (seconds–minutes), and single-row mutability never touches the lake at all.
That resolves Axis 2 (mutability) from the problem-discovery framework *by topology
instead of by engine*.

**Copy?** Yes — recommended default feed for `lakehouse-node`: PeerDB (or Debezium)
→ MinIO/S3 staging → scheduled compaction → query node. The dedup/watermark mutable
island (lesson from §3) lives in the *ingest* path, not the query path.

## Summary table

| System | Take for lakehouse-node |
|---|---|
| ScyllaDB | shard glue work by prefix; cores never contend |
| RocksDB | embedded is a topology; choose fjall/slatedb, not C++ |
| ClickHouse+EmbeddedRocksDB | mutable islands as per-table engines (redb), not a second system |
| DolphinDB | mutable→immutable flush loop buys second-level freshness |
| StarRocks | local NVMe cache decorator over S3: measure, then almost always add |
| PeerDB | feed the DB with CDC into staging + compaction; never write OLTP into the lake |
