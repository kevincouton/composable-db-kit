# Observability & Topology — Instrumenting and Feeding a Composable Database

Two practical companions to the archetype blueprints:

1. **Observability**: how to instrument a composable database so it is operable from day one.
2. **Topology**: storage layouts worth borrowing from (ScyllaDB, RocksDB, DolphinDB, StarRocks,
   ClickHouse's embedded RocksDB) and the modern answer to *"how does data get into this thing"*
   (CDC via PeerDB/Debezium).

---

## Part 1 — Observability: OpenTelemetry everywhere

### The one design rule

**Instrumentation is code; export is configuration.**

Every seam-crossing function carries a `#[instrument]` span at creation time. The exporter
(OTLP endpoint, log format) is decided at deployment, never in source. Concretely, in Rust:

```toml
[dependencies]
tracing = "0.1"                    # facade: spans/events, zero cost when disabled
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
# OTLP export compiled behind a feature — default builds never break:
opentelemetry = { version = "0.28", optional = true }
opentelemetry-otlp = { version = "0.28", features = ["grpc-tonic"], optional = true }
opentelemetry_sdk = { version = "0.28", features = ["rt-tokio"], optional = true }
tracing-opentelemetry = { version = "0.29", optional = true }

[features]
otel = ["dep:opentelemetry", "dep:opentelemetry-otlp", "dep:opentelemetry_sdk", "dep:tracing-opentelemetry"]
```

```rust
// observability.rs — init once at process start
pub fn init_tracing(json: bool) -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let fmt = tracing_subscriber::fmt::layer().with_target(true);
    let registry = tracing_subscriber::registry().with(filter);
    #[cfg(feature = "otel")]
    let registry = registry.with(otel_layer());   // None unless OTEL_EXPORTER_OTLP_ENDPOINT set
    if json { registry.with(fmt.json()).try_init()?; }
    else    { registry.with(fmt).try_init()?; }
    Ok(())
}
```

```rust
// engine.rs — the spans that make on-call possible
#[tracing::instrument(skip(cfg))]
pub async fn build_context(cfg: &StoreConfig) -> Result<SessionContext> { ... }

#[tracing::instrument(skip(ctx), fields(sql = %sql))]
pub async fn run_query(ctx: &SessionContext, sql: &str) -> Result<(Vec<RecordBatch>, Duration)> { ... }
```

Deploy with `cargo build --release --features otel` and
`OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4317`; run on a laptop with neither and lose nothing.

### The span set every composable DB needs

| Span | Fields | Why it matters |
|---|---|---|
| `register_table` | table, location, files_count, schema_infer_ms | Metadata/listing cost — the silent cold-query killer |
| `plan_query` | sql, plan_nodes | Attach the optimized plan JSON once at DEBUG |
| `scan` (per file) | path, bytes_read, row_groups_pruned, row_groups_total | **The pushdown dividend, measured per query** |
| `object_store.get` | key, range_bytes, latency_ms, retry_count | Seam-4 overhead, visible per request |
| `query_complete` | rows, elapsed_ms, cpu_ms | The SLA line |

> DataFusion already emits `metrics` per operator (`ExecutionPlan` metrics). Bridge them into
> your `query_complete` span — that is the cheapest "database internal telemetry" you will ever get.

### Golden signals for a query node (SRE view)

1. **Query latency histogram** (p50/p95/p99) split by `source=s3|local` and `cold|warm`.
2. **Bytes read per query / bytes returned** — the single best proxy for "is pushdown working".
3. **Object-store request rate & error rate** (per-request cost on real S3 is money, not just latency).
4. **Listing/metadata latency** — first-query-after-boot latency is dominated by it.
5. **Plan-time vs scan-time split** — tells you whether to optimize metadata or I/O.

### Deployed topology (myserver-class, one box)

```
lakehouse-node ──OTLP/grpc──► Grafana Alloy / OTel Collector (localhost:4317)
                                   │                 │
                                   ├─ traces ──► Tempo (or Jaeger)
                                   ├─ metrics ─► Prometheus ◄── SeaweedFS weed -metricsPort
                                   └─ logs ────► Loki ◄── lakehouse-node --json
```

For a first deployment, `tracing` + JSON logs + `journalctl -u` is enough; the OTLP seam means
upgrading to the full pipeline is a config change, not a code change.

---

## Part 2 — Topology: layouts worth stealing from

The full survey lives with the reference implementation (`lakehouse-node/docs/TOPOLOGY.md`);
the distilled lessons:

| System | One-line topology | Steal this |
|---|---|---|
| **ScyllaDB** | shard-per-core LSM | partition *your glue work* (compaction, upload) by key range so cores never contend |
| **RocksDB** | embedded LSM library | "embedded" is a topology, not a toy — the kit's `embedded-analytics`/`local-htap` shapes |
| **ClickHouse + EmbeddedRocksDB** | KV engine embedded *per table* inside a columnar DB | **mutable islands in an immutable sea**: redb/fjall as a named table engine beside Parquet tables — not a second system |
| **DolphinDB** | embedded columnar TSDB, flush-loop clustering | hot rows in memory → periodic columnar flush buys second-level freshness without mutating files |
| **StarRocks** | MPP over shared storage + local NVMe cache | read-through `ObjectStore` cache decorator; measure first, then almost always add |
| **PeerDB / Debezium** | CDC replication Postgres → analytical stores | the feed pattern — see below |

### The ClickHouse-EmbeddedRocksDB lesson, applied

ClickHouse runs `ENGINE = EmbeddedRocksDB` tables *inside* the same process as MergeTree.
That is the composition pattern at database scale: admit a mutable KV engine as a **plugin,
per table**, inside an otherwise immutable-parts system.

For a DataFusion node this maps directly:

```rust
// one process, two topologies — chosen per table, not per database
ctx.register_table("events", Arc::new(parquet_listing_table))?;   // immutable sea
ctx.register_table("cdc_state", Arc::new(redb_table_engine))?;    // mutable island
```

The mutable island holds exactly the state that must survive and update: dedup keys,
watermark cursors, idempotency markers. Everything analytical stays immutable Parquet.

### How to feed this database (PeerDB answer)

You do not build ingestion — you wire it:

```
system of record (PostgreSQL)
   │  logical replication / CDC   (PeerDB · Debezium · Vector)
   ▼
staging micro-files in object storage
   │  compaction job  (the ClickHouse-merge analogue: rewrite small → optimally-sized Parquet)
   ▼
optimized Parquet + table-format commit   ◄── your query node reads here
```

This resolves the mutability axis **by topology instead of by engine**: the lake never sees a
single-row write; freshness = CDC lag; the mutable island lives in the *ingest* path, not the
query path.
