# Interfaces & Connection Layers — APIs, Wire Formats, and Pooling

How clients talk to a composable database, and how the database manages concurrency —
inbound (clients), outbound (upstream sources), and internal (CPU/I/O parallelism).

## 1. The interface decision tree

```
Who is the client?
├─ Humans / existing BI tools (psql, Metabase, Tableau, DBeaver)
│    → pgwire (Postgres wire protocol). Zero new drivers for the whole ecosystem.
├─ Dataframes & ML pipelines (pandas, polars, DuckDB, Spark)
│    → Arrow Flight SQL (JDBC/ODBC/ADBC drivers exist; zero-copy Arrow).
├─ Web backends / microservices
│    → HTTP: JSON for small results, Arrow IPC or Parquet for bulk, Avro if you
│      live in a Kafka/schema-registry world.
├─ Streaming producers
│    → append micro-batches via object_store PUT + table-format commit (NOT row APIs).
└─ Internal service-to-service (control plane)
    → tonic/gRPC; Thrift only where an existing ecosystem forces it (see §4).
```

**Rule:** the Postgres wire protocol is the single highest-leverage interface decision —
one implementation unlocks every BI tool ever written. Arrow Flight SQL is the second.

## 2. Interface variants in detail

### 2.1 pgwire — the Postgres wire protocol

`pgwire` crate: one TCP connection per client, one tokio task per connection, DataFusion
results streamed as Postgres rows.

```rust
// sketch: the serving loop is ~50 lines
let listener = TcpListener::bind(addr).await?;
loop {
    let (socket, _) = listener.accept().await?;
    tokio::spawn(handle_conn(socket, ctx.clone()));   // ctx = shared SessionContext
}
```

- **Dialect expectations rise**: clients will send `SET`, `BEGIN`, catalog queries
  (`pg_catalog`). sqlparser-rs parses them; your handler must *answer* honestly
  (feature-not-supported error > silent wrong result). Escalate to `pg_query` if a real
  client proves sqlparser-rs wrong (see the kit README comparison).
- Pooling note: connections are long-lived and cheap (async tasks); bound them with a
  semaphore (§5), not a classic connection pool.

### 2.2 Arrow Flight / Flight SQL — the Arrow-native RPC

`arrow-flight` (gRPC/tonic underneath). Two tiers:

- **Do-it-yourself Flight**: `DoGet` streams Arrow record batches for a query;
  `PutFlight` ingests. Minimal, fast, no SQL semantics.
- **Flight SQL**: the standardized layer — clients get off-the-shelf **JDBC and ODBC
  drivers** (Arrow's official ones) and **ADBC** drivers (Python/R). Your server implements
  the Flight SQL commands (GetFlightInfo(statement) → Ticket → DoGet(stream)).

Choose Flight SQL when the consumers are data tools, not humans; choose pgwire when the
consumers are BI dashboards expecting "a Postgres".

### 2.3 HTTP interfaces

Framework: `axum` (tokio-native, tower middleware ecosystem).

| Variant | Crate | When |
|---|---|---|
| JSON rows | `axum` + `serde_json` | small results, web backends; paginate (`?page=`) |
| Arrow IPC stream | `axum` + `arrow-ipc` | bulk to Arrow-aware clients: `body = StreamWriter` — pandas/polars read it with zero parsing |
| Parquet download | `axum` + `parquet` | `GET /export?sql=…` → one file; DuckDB reads it directly |
| Avro binary | `axum` + `apache-avro` (or DataFusion's `avro` feature) | Kafka/schema-registry ecosystems (see §3) |
| CSV | `arrow-csv` | debugging, spreadsheets |

One handler shape serves all: run the query once, format per `Accept:` header.

### 2.4 WebSocket / streaming results

For live dashboards: `axum::extract::ws` streaming JSON/Arrow-IPC batches as the query
produces them (`df.execute_stream()`). Nice-to-have; the batch interfaces above cover 95%.

## 3. Avro and Thrift — where they actually fit

### Avro ✅ (with a precise role)

- **Reading/writing Avro datasets**: DataFusion has a native `avro` feature
  (`datafusion = { version = "46", features = ["avro"] }`) → Avro files become
  `ListingTable`s exactly like Parquet (same TableProvider seam).
- **Avro over HTTP**: `POST /sql { "query": …, "format": "avro" }` → response body is an
  Avro **object container file**. Schema travels in the file header (or reuse a
  schema-registry id). `apache-avro` serializes the `RecordBatch` rows.
- **Honest trade-off vs Arrow IPC**: Avro is row-oriented — encode cost ~2–5× Arrow IPC,
  and no zero-copy. Use Avro when the *ecosystem* demands it (Confluent Schema Registry,
  Kafka Connect), not for greenfield bulk transfer.

### Thrift ⚠️ (control plane only)

- The `thrift` crate gives you compact/binary protocols over TCP or HTTP
  (`THttpClient`). Fine for **control-plane RPCs** — and mandatory if you must speak to
  existing Thrift ecosystems (Hive Metastore! If you adopt HMS as your catalog instead of
  Iceberg REST, you speak Thrift by definition).
- **Not for bulk data**: no columnar representation, per-field serialization. Nobody
  streams query results over Thrift in 2026; Arrow IPC dominates that slot by orders of
  magnitude.

## 4. SQL surface variants

Same engine, different SQL personalities — all resolved at the *parse* seam:

| Variant | Implementation | Use |
|---|---|---|
| Standard SQL | DataFusion default | analytics |
| Postgres dialect | `PostgreSqlDialect` in sqlparser-rs + pgwire | ecosystem compatibility |
| Custom DSL | parse with sqlparser-rs, rewrite AST, feed DataFusion | `SHOW CACHES`, `COMPACT TABLE`, domain verbs |
| Parameterized | `ctx.sql` with logical plan placeholders, or pgwire extended protocol (`PREPARE`/`BIND`) | production clients |

## 5. Connection pools & threading — the management layer

Three distinct pools; do not conflate them.

### 5.1 Inbound concurrency (clients → node)

- **pgwire**: one task per connection + a global `tokio::sync::Semaphore` as
  `max_connections`; on exhaustion, refuse or queue with a clear error. There is nothing
  to "pool" — connections ARE tokio tasks.
- **HTTP**: tower middleware stack:
  `ConcurrencyLimit` (global in-flight cap) + `tower_governor` (per-IP rate limits) +
  `TimeoutLayer`. axum composes them as `ServiceBuilder` layers.
- **Query-level fairness**: tag queries by tenant/route; a small weighted semaphore per
  class prevents one heavy scan from starving the rest.

### 5.2 Outbound pools (node → upstream sources)

Relevant for the `federation-proxy` archetype:

- `bb8` — generic async pool manager (pool any client: HTTP, gRPC, DB).
- `deadpool-postgres` / `deadpool` — Postgres (and generic) pools with configurable
  min/max and timeouts.
- `object_store` clients already pool HTTP connections internally (hyper pool) — do not
  wrap your own around them; tune via `AmazonS3Builder` (e.g. `with_allow_http`,
  concurrency limits via runtime).
- **Pushdown discipline**: a TableProvider holding a pooled upstream client should bound
  `scan()` parallelism so a fan-out query cannot exhaust the pool (acquire permits per
  partition).

### 5.3 Internal execution pools (CPU & memory)

DataFusion already parallelizes across cores; your job is the *knobs*:

| Knob | Where | Default advice |
|---|---|---|
| Tokio runtime | `#[tokio::main(flavor = "multi_thread", worker_threads = N)]` | N = physical cores; isolate ingestion runtime if heavy |
| `target_partitions` | `SessionConfig` | = cores for scans; raise for I/O-bound S3 |
| Memory pool | `GreedyMemoryPool` / `FairSpillPool` on `RuntimeEnv` | cap at ~70% RAM → spilling instead of OOM-kill |
| Blocking work | `tokio::task::spawn_blocking` | never run CPU-heavy sync code (e.g. Avro encode) on the async executor |
| Session strategy | **one shared `SessionContext`** + per-request `SessionConfig` | contexts are `Arc`-cheap to clone; per-query contexts lose cached planning state |

```rust
let cfg = SessionConfig::new()
    .with_target_partitions(8)
    .with_batch_size(8192);
let runtime = RuntimeEnv::builder()
    .with_memory_pool(Arc::new(GreedyMemoryPool::new(16 * 1024 * 1024 * 1024)))
    .build()?;
let ctx = SessionContext::new_with_config_rt(cfg, runtime);
```

### 5.4 The composition that covers most deployments

```
clients ──▶ [tower: rate limit + concurrency cap] ──▶ axum/pgwire front
                │ one shared SessionContext (memory-capped)
                ▼
        DataFusion execution ──▶ object_store (internal HTTP pooling)
                                 └──▶ [bb8/deadpool] only for federation upstreams
```
