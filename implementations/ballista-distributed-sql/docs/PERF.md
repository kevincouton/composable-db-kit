# `ballista-distributed-sql` — Live Proof & Benchmark

Status: **proven** — a real multi-process Ballista cluster executed distributed SQL over Arrow Flight
and matched single-node DataFusion 46 results **exactly** on every warmup and timed run.

## What was proven

1. **Separate OS processes, not threads**: one standalone scheduler process and N standalone executor
   processes spawned via this crate's `scheduler` / `executor` subcommands, which call Ballista's own
   production `start_server` and `start_executor_process` entry points. Control plane runs over gRPC;
   inter-stage shuffle and results move over Arrow Flight on loopback `127.0.0.1`.
2. **Remote client session**: queries run through `SessionContext::remote("df://127.0.0.1:<port>")`
   (Ballista's `BallistaQueryPlanner`), never a local DataFusion `collect()`.
3. **Deterministic readiness**: `ClusterHandle` waits until every executor process has bound its Arrow
   Flight server and a real remote `SELECT COUNT(*) FROM events` query over the Parquet dataset succeeds.
4. **Exact-match assertions**: Parquet `Utf8View`/`Dictionary` columns are value-normalized with
   `arrow::util::display::array_value_to_string`, rows sorted, and compared string-for-string against
   local DataFusion. The benchmark uses only integer `COUNT`/`SUM`/`MIN`/`MAX` aggregates so shuffle
   order cannot introduce floating-point rounding differences.
5. **Clean lifecycle**: `Drop` on `ClusterHandle` kills and `wait()`s every child process. Both benchmark
   runs verified zero leftover `ballista-distributed-sql` processes after exit, with measured shutdown
   times of ~35–80 ms.
6. **Required runtime stack size**: the binary builds its Tokio runtime with `thread_stack_size(32 MiB)`
   (matching Ballista's official `ballista-scheduler` binary). Default 2 MiB tokio worker stacks overflowed
   (`thread 'tokio-rt-worker' has overflowed its stack`) on 2-column `GROUP BY` plan serialization during
   development — documented so others hit this immediately rather than debugging `ConnectionReset`.

## Environment

- Host: `myserver` — 8 logical CPUs (Intel Core Processor (Broadwell, no TSX, IBRS)), 23.5 GiB RAM, shared VM running k3s,
  databases/mail, Prometheus, and other services (some run-to-run variance is inherent; every config
  ran 1 warmup + 5 timed repetitions).
- Versions: `datafusion` 46.0.1, `arrow` 54.3.1, `parquet` 54.3.1, `ballista*` 46.0.0 (single resolved
  `datafusion` and `arrow-schema` across the dependency tree).
- Build: `--release` (`lto = "thin"`, `codegen-units = 1`). Local and distributed runs both read from
  the same Parquet files with warm OS page cache after their warmups.

## Dataset & SQL

Schema: `region` (8 values), `category` (`cat00`..`cat15`), `amount_cents` Int64, `quantity` Int64,
`tag` Utf8. Snappy-compressed Parquet, row group size 65,536. Scenario S1 has 16 shards;
scenario S2 has 32 shards.

```sql
SELECT region, category, COUNT(*) AS event_count, SUM(amount_cents) AS revenue_cents, SUM(quantity) AS item_count, MIN(amount_cents) AS min_amount_cents, MAX(amount_cents) AS max_amount_cents FROM events WHERE amount_cents > 5000 AND quantity > 3 GROUP BY region, category ORDER BY region, category
```

Result cardinality: **128 groups** (non-trivial hash aggregation + shuffle + final sort).

## Scenario S1 — 24,000,000 rows (174.23 MiB Parquet)

| Configuration | Task slots | Min (ms) | Median (ms) | Mean (ms) | Throughput (M rows/s) | Speedup vs local median |
|---|---:|---:|---:|---:|---:|---:|
| Local DataFusion (in-process, 8 partitions) | 8 | 636.4 | 663.5 | 714.6 | 36.17 | 1.00x (baseline) |
| Ballista 1 executor(s) x 4 slots | 4 | 1745.3 | 1996.6 | 2039.1 | 12.02 | 0.33x |
| Ballista 2 executor(s) x 4 slots | 8 | 1248.2 | 1448.1 | 1374.8 | 16.57 | 0.46x |
| Ballista 4 executor(s) x 4 slots | 16 | 1140.0 | 1175.1 | 1210.8 | 20.42 | 0.56x |

Raw timed samples (ms):
- Local: `[636.4, 661.0, 663.5, 733.3, 878.9]`
- Ballista 1 executor(s): `[2161.3, 1915.5, 1745.3, 1996.6, 2376.8]`
- Ballista 2 executor(s): `[1248.2, 1458.7, 1459.1, 1259.9, 1448.1]`
- Ballista 4 executor(s): `[1411.8, 1140.0, 1147.0, 1180.1, 1175.1]`

Cluster lifecycle (S1):

| Executors | Cold start (ms) | Shutdown (ms) | Exact match |
|---:|---:|---:|---|
| 1 | 430 | 35 | yes (all runs) |
| 2 | 465 | 45 | yes (all runs) |
| 4 | 373 | 78 | yes (all runs) |

## Scenario S2 — 64,000,000 rows (464.52 MiB Parquet, 2.67x larger)

| Configuration | Task slots | Min (ms) | Median (ms) | Mean (ms) | Throughput (M rows/s) | Speedup vs local median |
|---|---:|---:|---:|---:|---:|---:|
| Local DataFusion (in-process, 8 partitions) | 8 | 1751.5 | 1811.5 | 1813.0 | 35.33 | 1.00x (baseline) |
| Ballista 1 executor(s) x 4 slots | 4 | 3215.5 | 3418.5 | 3395.3 | 18.72 | 0.53x |
| Ballista 2 executor(s) x 4 slots | 8 | 2062.5 | 2172.5 | 2196.1 | 29.46 | 0.83x |
| Ballista 4 executor(s) x 4 slots | 16 | 1902.0 | 1998.5 | 1997.8 | 32.02 | 0.91x |

Raw timed samples (ms):
- Local: `[1811.9, 1799.3, 1890.6, 1811.5, 1751.5]`
- Ballista 1 executor(s): `[3418.5, 3482.9, 3215.5, 3376.6, 3483.2]`
- Ballista 2 executor(s): `[2165.4, 2366.9, 2172.5, 2062.5, 2213.1]`
- Ballista 4 executor(s): `[1902.0, 1964.7, 2054.5, 2069.4, 1998.5]`

Cluster lifecycle (S2):

| Executors | Cold start (ms) | Shutdown (ms) | Exact match |
|---:|---:|---:|---|
| 1 | 444 | 47 | yes (all runs) |
| 2 | 888 | 60 | yes (all runs) |
| 4 | 444 | 72 | yes (all runs) |

## Honest interpretation — what these numbers actually say

1. **Ballista overhead is real and fixed-cost.** Moving work from an in-process `SessionContext` to
   `SessionContext::remote` + scheduler stage decomposition + executor task slots + Arrow Flight
   shuffle adds roughly **0.8–1.6 seconds of wall time per query** on this workload, independent of
   whether it runs on 1 or 4 executors. At 24,000,000 rows that fixed cost is huge relative
   to local DataFusion's **664 ms** median (local hits **36.2 M rows/s**).
2. **Distribution scales internally, but starts behind on a single shared box.** Going from 1 → 2 → 4
   executors (4 → 8 → 16 slots) improves Ballista median latency from
   1997 ms → 1448 ms → 1175 ms on S1 and
   3419 ms → 2172 ms → 1998 ms on S2 — genuine task parallelism across
   processes. Yet on S1 all distributed configs are still slower than local (`0.56x` best) because
   the same 8 physical cores are shared.
3. **Overhead amortizes with problem size.** On 2.67x larger S2 (64,000,000 rows), the 4-executor cluster
   reaches **0.91x** of local median latency (1998 ms vs 1812 ms) and the 2-executor cluster
   **0.83x** — up from 0.56x / 0.46x on S1. Crossover to
   *beating* local only happens once per-node work exceeds this fixed overhead by a wide margin on
   **separate physical machines** (where CPU cores and memory bandwidth are additive rather than shared).
4. **Implication for `myserver` and builders**: run this variant for **on-demand scale-out benchmarks
   or burst analytical jobs over shared storage**, not as an always-on cluster competing with k3s and
   ~10 other services. Always exhaust single-node DataFusion's own parallelism first — it is already
   vectorized and multi-core at ~35–36 M rows/s on this filter+aggregate query.

## Reproduce

```bash
cd implementations/ballista-distributed-sql
cargo test    # network-free loopback test: 1 scheduler + 2 executors, exact-match asserted

# S1 (24M rows, 174 MiB)
cargo run --release -- bench --files 16 --rows-per-file 1500000 --executors 1,2,4 \
  --slots 4 --repeats 5 --local-partitions 8 --json-out docs/bench-results-24m.json

# S2 (64M rows, 465 MiB)
cargo run --release -- bench --files 32 --rows-per-file 2000000 --executors 1,2,4 \
  --slots 4 --repeats 5 --local-partitions 8 --json-out docs/bench-results-64m.json
```

Full JSON reports with raw samples are checked in at `docs/bench-results-24m.json` and
`docs/bench-results-64m.json`.
