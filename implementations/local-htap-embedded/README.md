# local-htap-embedded

Embedded HTAP archetype: single-writer OLTP on **fjall** (embedded LSM KV) +
OLAP mirror in **Parquet** read by **DataFusion 46**, one process, one data dir.

```
write  -> upsert(key, payload) -> fjall keyspace (WAL-durable LSM)
point  -> get(key) -> fjall (read-your-writes, always fresh)
flush  -> fjall snapshot -> validate/decode -> Parquet file in olap/
       -> replaces previous mirror files -> register with DataFusion
query  -> SQL -> DataFusion planner -> Parquet scan over olap/*.parquet
```

## Why this shape

- **fjall** gives the OLTP half: embedded, thread-safe, WAL-durable LSM with
  snapshot-stable iteration — the two properties this archetype needs
  (read-your-writes point gets; a consistent snapshot to export).
- **Parquet + DataFusion** give the OLAP half: columnar scans, predicate
  pushdown, SQL, zero extra services.
- The seam between them is a *flush*, not a replication stream: one process
  exports its own snapshot. That keeps consistency trivial (single writer,
  snapshot export) at the cost of mirror staleness between flushes.

## Layout

```
<data-dir>/
  kv/        fjall database (WAL + LSM tree)
  olap/      one time-stamped Parquet file per flush; the latest replaces
             earlier files (mirror = as-of last flush, each row exactly once)
```

## CLI

```console
$ local-htap-embedded --data-dir DIR put user-1 '{"seq":0,"qty":1,"price":2.5,"category":"a"}'
$ local-htap-embedded --data-dir DIR get user-1
$ local-htap-embedded --data-dir DIR load 100000     # bulk generated upserts
$ local-htap-embedded --data-dir DIR flush           # kv snapshot -> olap parquet
$ local-htap-embedded --data-dir DIR query 'SELECT COUNT(*), SUM(qty) FROM htap'
$ local-htap-embedded --data-dir DIR status
```

`load N` writes deterministic rows through the real write path:
`key-{i}` with `qty = i % 100 + 1`, `price = qty`, `category = cat{i % 3}`
— closed-form sums make the OLAP seam exactly checkable
(`SUM(qty)` over N rows = `(N/100) * 5050` for N a multiple of 100).

## Freshness seam

Point gets (`get`) read the fjall keyspace directly: **every acknowledged
write is immediately visible**. Analytics (`query`) read the Parquet mirror:
**data as of the last successful flush**. Between flushes the mirror is
stale by design; before the first flush the `htap` table does not exist and
queries fail loudly rather than returning empty-looking results. A flush is a
non-destructive snapshot export of the KV — the KV keeps serving fresh point
gets at any cadence — and the written file **replaces** the previous mirror
files, because successive snapshots overlap and the mirror must hold each row
exactly once. The dial is flush frequency: every query is exactly consistent
with *some* KV snapshot, and the worst-case staleness is the time since the
last flush.

## Schema

| column     | type    | source                    |
|------------|---------|---------------------------|
| `key`      | Utf8    | the fjall key             |
| `seq`      | Int64   | row sequence number       |
| `qty`      | Int64   | integer measure           |
| `price`    | Float64 | float measure             |
| `category` | Utf8    | string dimension          |

Values in the KV are JSON-encoded `Row`s. The generic `upsert`/`get` API is
payload-agnostic; `flush` validates every value and **aborts before writing
anything** if a value is not a `Row` payload (see
`flush_aborts_on_non_row_payload` test).

## What NOT to use it for

- **Not multi-writer.** Single-writer OLTP by construction; there is no
  concurrency control, no MVCC across processes, one embedded store per dir.
- **Not a replica of anything.** The OLAP mirror is a point-in-time export,
  not a CDC stream — if you need near-real-time analytics, raise the flush
  cadence or pick a streaming seam (`streaming-hybrid`).
- **Not for payloads you cannot decode.** Flush requires every value to be a
  `Row`; arbitrary binary payloads belong in a pure-KV store.
- **Not a remote database.** No network protocol, no auth, one machine.

## Gates

`../scripts/quality-gate.sh implementations/local-htap-embedded` —
fmt, clippy `-D warnings`, network-free tests, doc build. Live smoke numbers
in `docs/PERF.md`.

## DataFusion 46 / fjall notes

- Direct `arrow`/`parquet` deps say `"54"` (datafusion 46's tree) — never 56
  (dual-crate-tree E0308; see `../QUALITY.md`).
- DF46 Parquet scans emit `Utf8View` for string columns; canonicalize with
  `arrow::compute::cast(col, &DataType::Utf8)` before asserting on strings.
  Numeric columns cross the seam unchanged, so exactness tests target
  COUNT/SUM on Int64.
- `COUNT(*) FILTER (WHERE ...)` is rejected by DF46's sqlparser; use
  `SUM(CASE WHEN ... THEN 1 ELSE 0 END)`.
- fjall 3.x: open via `Database::builder(path).open()`, keyspaces via
  `db.keyspace(name, KeyspaceCreateOptions::default)`, full scans via
  `keyspace.range::<&[u8], _>(..)` whose items are `Guard`s (`.into_inner()?`
  for the pair).
