# streaming-hybrid

Hybrid streaming table — the **`hybrid-streaming-db`** archetype from
`blueprints/archetypes.json`, implemented as the DolphinDB-style flush loop:

> **hot Arrow batches queryable in memory + cold Parquet files in a directory,
> one SQL surface over both.**

Composable seams:

```
ingest -> datagen (Arrow RecordBatches) -> HotBuffer (Vec<RecordBatch> + RwLock)
flush  -> HotBuffer drained -> ArrowWriter -> <data-dir>/events-<ts>.parquet
query  -> SQL -> DataFusion planner -> HybridTableProvider::scan()
       -> UnionExec( MemTable scan (hot) , ListingTable Parquet scan (cold) )
```

Every scan builds a fresh `UnionExec`: the hot child is a `MemTable` rebuilt
from the current buffer snapshot, the cold child is a `ListingTable`
re-inferred from the Parquet directory (so newly flushed files are visible
immediately). Projection is pushed to both children; filters are claimed as
`Exact` pushdown and applied by the provider itself (`FilterExec` per child).

### DataFusion 46 quirks this implementation works around

- **`UnionExec` invariants require ≥ 2 inputs** — a cold-empty table serves
  the hot plan directly instead of a 1-child union.
- **Pushed filters may reference columns outside the pushed projection**
  (`SELECT COUNT(*) WHERE category = 'x'` projects zero columns) — the scan
  materializes the union of both column sets and trims back with a
  `ProjectionExec` on top.
- **A Parquet scan drops the residual predicate when the projection excludes
  predicate columns** (row-group pruning still sees it, so it looks applied) —
  pushed filters are therefore passed to the `ListingTable` for pruning *and*
  re-applied via `FilterExec`. Exact twice, wrong zero times.
- **The Parquet reader emits `Utf8View` for string columns by default**, and
  `UnionExec` demands field-type equality — so the canonical schema declares
  `Utf8View` (`user_id`, `category`) and the hot side matches it.

## The freshness dial

Data visibility is a deployment choice, not a code change:

| Tier  | Contents                    | Visibility        | Freshness            |
|-------|-----------------------------|-------------------|----------------------|
| hot   | buffered Arrow batches      | instant           | row-by-row, in memory |
| cold  | flushed Parquet files       | after each flush  | flush cadence         |

- **Turn the dial toward hot**: flush rarely; queries see micro-batches the
  moment they are ingested (bounded by buffer RAM).
- **Turn the dial toward cold**: flush on a timer/size threshold; queries pay
  Parquet-scan latency for recent data but memory stays flat.

The seam between the two is the `flush()` call — everything else (SQL surface,
schema, aggregates) is identical on both sides of it.

## When to choose this archetype (per blueprints/archetypes.json)

Choose when data arrives as events/streams but must be queried together with
historical Parquet; when you can accept **eventual consistency for recent
data** (rows are queryable in hot immediately, in cold only after a flush);
and when DataFusion + object storage are enough.

Do **not** choose when exactly-once semantics are hard requirements (build on a
real log like Kafka/Redpanda first), when you need millisecond upsert latency,
or without streaming operations experience.

## Usage

```console
$ streaming-hybrid --data-dir data ingest --rows 100000
$ streaming-hybrid --data-dir data query --sql "SELECT COUNT(*) FROM events"
$ streaming-hybrid --data-dir data status
$ streaming-hybrid --data-dir data flush
```

`--data-dir` (env `STREAMING_HYBRID_DATA_DIR`) selects the cold directory.

The full loop in one process (hot buffer is volatile by design):

```console
$ cargo run --example full_loop
```

## CLI volatility note

The hot buffer is **in-memory and per-process**. Individual CLI invocations
each open a fresh engine: `ingest` in one process is not visible to `query` in
another. The library API (`HybridEngine`), the integration tests, and the
`full_loop` example run the whole ingest → query → flush → query cycle in one
process, which is where the hybrid behavior is observable. This matches the
archetype: the hot tier is a serving-memory concept, and a production shape
would be a long-running process (or an Arrow Flight endpoint) holding the
buffer.

## Tests

Network-free (tempfile data dirs):

```console
$ cargo test
```

Covers hot-only visibility, cold visibility after flush, double-flush file
accounting, exact hot+cold aggregates (closed-form expected totals), filter
pushdown across the hot/cold seam, projection pushdown, and empty-buffer no-op
flush.

## Data notes

`src/datagen.rs` is deterministic (pure arithmetic, no RNG): column values are
functions of the row id, so tests can assert exact aggregates without mocking.
The generator shape is modeled on `lakehouse-sql-node`'s `datagen.rs`, with the
clustered-category blocks replaced by `id % 6` round-robin.
