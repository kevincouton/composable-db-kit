# PERF — Measurement Contract

Every architectural constraint in this node has a **positive measurement** (constraint working
*for* you) and a **negative measurement** (constraint working *against* you, or absent).
Benchmarks that only show the happy case are marketing; these are engineering signals.

Runbook:

```bash
# one-time data setup (6M rows, 4 Parquet files, clustered by category)
lakehouse-node datagen --rows 6000000 --files 4 --upload

# quick timings incl. cold vs warm
lakehouse-node query --source both --repeat 3 --sql "SELECT COUNT(*) FROM events"

# full benchmark suite (criterion, HTML report in target/criterion/)
cargo bench -- --sample-size 10
```

## 1. Storage-seam overhead (object store round trip)

Measured 2026-12-18 on myserver (8-core VM, SeaweedFS on localhost HTTP, 6M rows / 4×58.5 MB Parquet):

| Measurement | Result | Reading |
|---|---|---|
| `full_scan_count/local` (COUNT pushdown) | cold 2.9 ms · warm 1.6 ms | the floor |
| `full_scan_count/s3` (COUNT pushdown) | cold 15.9 ms · warm 3.4–4.3 ms | seam overhead ≈ +13 ms cold (listing + first GET), ≈ +2 ms warm |
| Good | ≤ 2–3× local wall time on same box | — |
| Bad | ≫ 5× → check endpoint, parallelism, or listing behavior | |

## 2. Predicate pushdown & row-group pruning

Data is generated in category blocks of 1M rows, so each Parquet row group carries tight
`category` min/max statistics.

Measured 2026-12-18 (same dataset):

| Measurement | Result | Reading |
|---|---|---|
| Positive (clustered, `WHERE category='cat-3'`) | cold 114.9 ms · warm 77.6 ms | decodes ~1/6 of row groups (1M rows) |
| Negative (unclustered, `WHERE user_id='user-42'`) | cold 318.9 ms | no row-group pruning possible → decodes all 6M rows |
| **Clustering dividend** | **≈ 4× warm (318.9 / 77.6)** | this is what Z-order/Iceberg partitioning buys back on unclustered data |
| `SELECT category, COUNT(*) GROUP BY` (decode all) | 157.9 ms, 1M rows/category exact | aggregate sanity |

## 3. Cold vs warm latency

| Measurement | Result | Reading |
|---|---|---|
| s3 `--repeat 3` | 15.9 → 4.3 → 3.4 ms | warm ≈ 4.7× faster: listing + metadata + page cache amortized |
| local `--repeat 3` | 2.9 → 1.6 → 1.6 ms | floor is stable; s3−local gap is the per-request round trip |

## 4. Throughput ceiling (when it becomes the wall)

Add when needed: `hyperfine`/criterion at 10× data, `datafusion` metrics via
`df.collect()` + `ExecutionPlan` metric extraction, and MinIO's Prometheus endpoint
(`--address` + `MINIO_PROMETHEUS_AUTH_TYPE=public`) for server-side bytes-out.
Rule: **scale data before scaling nodes** — the constraint you hit first names the fix
(I/O → cache/pushdown; CPU → target partitions; metadata → fewer, bigger files).

## 5. Regression policy

- `cargo bench` results committed as baselines (`cargo bench > bench/results.txt`) on
  meaningful changes; CI runs benches in smoke mode (sample-size 10) to catch >2× regressions.
- Any PR that changes the engine seam must attach before/after numbers for benches 1 and 2.

## Benchmark suite (criterion, steady-state medians — 2026-12-18)

| Bench | Median | Note |
|---|---|---|
| `query/full_scan_count/local` | 1.35 ms | COUNT pushdown over 6M rows, NVMe |
| `query/full_scan_count/s3` | 3.85 ms | same via SeaweedFS HTTP — seam ≈ 2.9× local, mostly round trips |
| `query/s3_pushdown_clustered_predicate` | 65.5 ms | `WHERE category='cat-3'` — decodes 1M rows |
| `query/s3_pushdown_unclustered_predicate` | 229.5 ms | `WHERE user_id='user-42'` — decodes 6M rows, no pruning |

**Clustering dividend: 3.5×** (unclustered / clustered). HTML report: `target/criterion/report/index.html`.
