# PERF — local-htap-embedded

All numbers from the live smoke run on the gate server (Fedora 44, kernel
7.3.9, rust 1.100.1), **debug profile**, wall-clock single runs (no warmup
medoids — one shot each, cold process). Dataset: `load 100000` generated rows
(`qty = i % 100 + 1`, `price = qty`, `category = cat{i % 3}`; closed form
`SUM(qty) = 1000 x 5050 = 5050000`).

## Live smoke (2026-12-23, `cargo run --quiet`, data dir `/tmp/htap-smoke`)

| Step | Command | Result | Time |
|---|---|---|---|
| Bulk write | `load 100000` | 100000 rows upserted through the real write path | 9.24 s |
| Point get (pre-flush, new process) | `get key-99999` | `{"seq":99999,"qty":100,...}` — read-your-writes across process restart | ~0.3 s query; 7 s wall incl. open |
| Flush | `flush` | 100000 rows -> `olap/olap-*.parquet`, **2660914 bytes** | 1.51 s export |
| Aggregate | `query 'SELECT COUNT(*), SUM(qty) FROM htap'` | **count=100000, sum=5050000 — exact closed form** | 53.7 ms |
| Category split | `query 'SELECT SUM(CASE WHEN category = ...'` | **33334 / 33333 / 33333 — exact** | 133 ms |
| Status | `status` | kv_keys=100000, olap_files=1, olap_bytes=2660914 | — |
| Reopen point get | `get key-0` (fresh process) | `{"seq":0,"qty":1,...}` — durability across restart | — |

Exactness checks: `SUM(qty)` over ids [0,100000) with `qty = id%100+1` is
1000 cycles x 5050 = 5050000 — matched to the integer. Category split of
100000 rows over `cat{i%3}` is 33334/33333/33333 — matched. Both cross the
KV/Parquet seam (fjall snapshot -> Parquet -> DataFusion 46 scan).

## Observations

- **Per-invocation open dominates small CLI ops**: every CLI call reopens the
  fjall database, whose LSM recovery costs ~5.6 s at 100k rows / 2 keyspaces
  (debug build). Query execution itself is 54-133 ms. Amortized in a
  long-running process, opens happen once.
- **Flush export is O(n) in KV rows**: 1.51 s for 100k rows (snapshot scan +
  JSON decode + Parquet write, single-threaded). Mirror file is 2.66 MB for
  100k rows (~27 bytes/row, LZ4-compressed by parquet defaults + small JSON).
- Mirror replacement semantics: each flush writes one new file and deletes
  the previous ones, so COUNT/SUM stay exact regardless of flush count
  (tested in `freshness_seam_is_explicit`).
