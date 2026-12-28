# PERF

Measured on the dev box (Fedora 44, 8 cores / 23 GB RAM, debug build,
`--target-partitions 8`) against the reference lakehouse-node dataset: 4 Parquet
files, 6,000,000 rows total, served from local NVMe. Numbers are wall time
reported by the API (`elapsed_ms`, includes planning).

| Query | Result | elapsed_ms |
|---|---|---|
| `SELECT COUNT(*) , SUM(qty) FROM events` (full 6M-row scan) | 6,000,000 / 303,073,717 | ~620 |
| `SELECT category, COUNT(*) ... GROUP BY category ORDER BY c DESC` (dictionary-encoded group keys → resolved to strings in JSON) | 6 × 1,000,000 | ~1,540 |

Health check (`SELECT 1` through the engine): < 5 ms.

Observations, not tuning advice:

- First query on a fresh process pays schema-inference + metadata warmup; repeat
  the same query and it drops to warm-cache numbers.
- These are DEBUG-build numbers; `--release` (lto = thin in the reference crate)
  is worth ~3–5× on the scan query.
- The conservative 1 GiB `GreedyMemoryPool` default never showed up at this data
  size; for 10×+ data, size it to ~half RAM (`--memory-pool-bytes`) so large
  aggregates spill instead of aborting.
