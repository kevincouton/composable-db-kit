# ai-vector-db

Minimal vector-search database on the DataFusion 46 stack: store embedding
vectors + payload, get top-k nearest neighbors back — through the Rust API or
through SQL.

```sql
SELECT id, distance(vec, [0.1, 0.2, 0.3]) AS d
FROM items
ORDER BY d
LIMIT 10;
```

## What it is

- **Storage seam** (`src/store.rs`): a `VectorStore` trait with one shipped
  implementation, `InMemoryStore` — vectors live in arrow
  `FixedSizeList<Float32, dim>` columns in process memory, optionally persisted
  as an arrow IPC file (`save_ipc` / `load_ipc`) so the CLI can reload them.
- **Search** (`src/lib.rs`): brute-force top-k by squared L2 distance,
  ascending. No approximate index; correctness over speed, deliberately.
- **SQL face** (`src/udf.rs`): `l2_distance(vec, [..])` (alias `distance`) as a
  DataFusion 46 scalar UDF. The table is a `MemTable` snapshot refreshed after
  every insert, so SQL and `engine.search()` always see the same data and use
  the same distance function.
- **CLI** (`src/main.rs`): `insert` (seeded-random bulk load), `search`,
  `serve` (stdin SQL REPL, read-only — a `MemTable` takes no INSERT), and
  `selftest` (live planted-neighbor proof).

```console
$ ai-vector-db insert --file store.arrow --count 10000 --seed 42 --dim 16
$ ai-vector-db search --file store.arrow --query "0.13,0.71,..." --k 5
$ ai-vector-db serve --file store.arrow
sql> SELECT id, distance(vec, [0.1, 0.2]) AS d FROM items ORDER BY d LIMIT 10;
$ ai-vector-db selftest --count 10000 --seed 42   # prints SELFTEST PASS
```

## Storage decision: why not lance?

The decision rule was: if a `lance` release pins arrow 54 (datafusion 46's
arrow tree), use lance as the vector store; otherwise ship the in-memory
arrow store and document the upgrade path.

Checked 2026-12-23 against crates.io metadata: every lance release ≥ 10.0.0
requires `arrow ^58` / `datafusion ^54` (lance 15.0.0 wants arrow ^59.2 /
datafusion ^55). **No lance release matches datafusion 46's arrow 54 tree**,
so pulling lance in would dual-tree arrow 54 + arrow 56/58 and fail at the
first cross-API call (QUALITY.md rule 1). In-memory arrow + brute-force top-k
it is.

### Lance upgrade path (when lance catches up to arrow 54)

The seam is one trait; the swap is mechanical:

1. Add a `LanceStore` in `src/store.rs` implementing `VectorStore`
   (`insert` → `lance::dataset::WriteParams` append, `top_k` →
   `dataset.scan().nearest(...)` ANN index, `snapshot` → full scan batch).
2. Cargo: `lance = "<arrow-54-matching release>"`; verify
   `cargo tree -d` shows a single arrow tree before writing any code.
3. Keep `InMemoryStore` for tests (network-free, no index build cost); the CLI
   gains `--store lance|memory`.
4. The UDF and engine are untouched — they only speak the trait.

## When NOT to use it

- **More than ~1M vectors or latency-critical ANN**: brute force is O(n·dim)
  per query. Use lance (above) or a dedicated vector DB once your recall/latency
  budget needs an index.
- **Concurrent writers / durability**: in-process `Mutex`ed batches + whole-file
  IPC snapshots; no WAL, no transactions, last save wins.
- **Freshness under load**: every insert re-registers a full `MemTable`
  snapshot — fine at ingest rates, wasteful for trickle updates.
- **Filtered ANN**: SQL `WHERE` + `ORDER BY distance(...)` is a post-scan sort;
  there is no index-under-filter pushdown.

## Gates

`../scripts/quality-gate.sh implementations/ai-vector-db`: fmt, clippy
`-D warnings`, network-free tests, doc build. Live proof recorded in
`docs/PERF.md` (`selftest` at 10k vectors, planted top-5 exact match).
