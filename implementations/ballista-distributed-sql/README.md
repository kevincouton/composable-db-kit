# ballista-distributed-sql

**`distributed-analytics` reference implementation**: multi-process distributed SQL on
[Apache Ballista](https://datafusion.apache.org/ballista/) 46 + [Apache DataFusion](https://datafusion.apache.org/) 46,
with Arrow Flight shuffle/transport and **exact-match verification against single-node DataFusion**.

> Part of [`composable-db-kit`](https://github.com/kevincouton/composable-db-kit) — closes out proven
> coverage for all **7 of 7 archetypes**. Loopback tests are self-contained and use no external network.

## What it demonstrates

- **Real multi-process architecture**: one standalone scheduler + N standalone executors spawned as
  separate OS child processes (`scheduler` / `executor` subcommands wrapping Ballista's own
  `start_server` and `start_executor_process`), communicating over gRPC and Arrow Flight.
- **Unchanged SQL surface**: the client uses `SessionContext::remote("df://...")` and registers Parquet
  with `register_parquet("events", ...)` — plans ship to the cluster, execution runs on executors.
- **Exact-match correctness**: distributed results are canonicalized with Arrow value display (handling
  `Utf8View` and `Dictionary` encodings from Parquet 54) and asserted equal to local DataFusion on every run.
- **Lifecycle & runtime discipline**: pull-mode readiness gating (Flight bind logs + a live remote
  Parquet count query), 32 MiB Tokio worker stacks (required by Ballista plan serialization), and
  `Drop`-based kill+wait so no orphan processes survive tests or benchmarks.
- **Honest benchmarking**: compares in-process DataFusion against 1, 2, and 4 executor clusters on the
  same machine and publishes negative results without spin (see [docs/PERF.md](docs/PERF.md)).

## Quick start

```bash
# Run the standard quality gate (fmt, clippy -D warnings, all-features check, tests, docs)
bash ../../scripts/quality-gate.sh implementations/ballista-distributed-sql

# Quick demo: spawns 1 scheduler + 2 executors, runs SQL, verifies exact match, prints preview, cleans up
cargo run --release -- demo --executors 2 --rows-per-file 50000

# Benchmark: local DataFusion vs 1, 2, and 4 executors (S1 dataset: 24M rows, 174 MiB Parquet)
cargo run --release -- bench --files 16 --rows-per-file 1500000 --executors 1,2,4 \
  --slots 4 --repeats 5 --local-partitions 8 --json-out bench-results.json

# Run nodes manually (in separate terminals) and connect with any Ballista client:
cargo run --release -- scheduler --port 50050
cargo run --release -- executor --scheduler-port 50050 --port 50051 --grpc-port 50052 --slots 4 --work-dir /tmp/exec1
```

## Measured headlines (exact-match on every run; full samples in [docs/PERF.md](docs/PERF.md))

**S1 — 24,000,000 rows (174.2 MiB Parquet, 16 shards):**

| Configuration | Median latency | Throughput | Relative to local median |
|---|---:|---:|---:|
| Local DataFusion (8 partitions) | 663.5 ms | 36.17 M rows/s | 1.00x |
| Ballista 1 executor(s) (4 slots) | 1996.6 ms | 12.02 M rows/s | 0.33x |
| Ballista 2 executor(s) (8 slots) | 1448.1 ms | 16.57 M rows/s | 0.46x |
| Ballista 4 executor(s) (16 slots) | 1175.1 ms | 20.42 M rows/s | 0.56x |

**S2 — 64,000,000 rows (464.5 MiB Parquet, 32 shards):**

| Configuration | Median latency | Throughput | Relative to local median |
|---|---:|---:|---:|
| Local DataFusion (8 partitions) | 1811.5 ms | 35.33 M rows/s | 1.00x |
| Ballista 1 executor(s) (4 slots) | 3418.5 ms | 18.72 M rows/s | 0.53x |
| Ballista 2 executor(s) (8 slots) | 2172.5 ms | 29.46 M rows/s | 0.83x |
| Ballista 4 executor(s) (16 slots) | 1998.5 ms | 32.02 M rows/s | 0.91x |

**Takeaway**: distributed parallelism works across executor processes, and fixed per-query overhead
amortizes sharply as data volume grows (0.56x → 0.91x for 4 executors between S1 and S2) — but on the
same physical cores local DataFusion's in-process vectorized execution is hard to beat. **Start
single-node; distribute when separate machines genuinely add CPU/RAM capacity.**

## Layout

```
src/server.rs            run_scheduler / run_executor wrapping Ballista's process entry points
src/cluster.rs           ClusterHandle: port allocation, child supervision, pull-mode readiness, Drop kill+wait
src/dataset.rs           deterministic Snappy Parquet generator (exact integer aggregates, no float drift)
src/query.rs             BENCHMARK_SQL, local_context, canonical_rows (Arrow display normalization)
src/main.rs              CLI: scheduler, executor, demo, bench (emits JSON report; 32 MiB tokio stacks)
tests/remote_cluster.rs  loopback multi-process test vs single-node DataFusion (no external network)
```

## When NOT to choose this

- **Working set fits comfortably on one node**: local DataFusion on 8 cores already parallelizes; gRPC
  plan shipping and Arrow Flight shuffle add overhead and moving parts without adding hardware.
- **Always-on daemons on a small shared box**: scheduler + executor processes compete with co-located
  services. Spawn clusters on demand (`ClusterHandle` / `bench`) and shut them down cleanly.
- **OLTP / point writes**: Ballista is an analytical engine — use PostgreSQL, `redb`, or `fjall`
  (see `local-htap-embedded`).
