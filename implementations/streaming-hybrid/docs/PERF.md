# PERF — streaming-hybrid

Measured on the kit server (Fedora 44, 8 cores, 23 GB RAM, rust 1.100.1),
**debug build**, `cargo run --example full_loop` (2026-12-18). Single runs, not
a benchmark — treat as order-of-magnitude only.

| Step                                   | Rows      | COUNT+SUM query time |
|----------------------------------------|-----------|----------------------|
| ingest 100k, query (hot only)          | 100,000   | 43.2 ms              |
| flush 100k, query (all cold, 1 file)   | 100,000   | 43.8 ms              |
| ingest 40k, query (40k hot + 100k cold)| 140,000   | 45.0 ms              |
| 2nd flush 40k, query (2 cold files)    | 140,000   | 48.6 ms              |

Observations:

- Query latency is planning-dominated at this scale (~40 ms regardless of
  tier mix); the hot/cold split adds ~5 ms across 2 cold files.
- Flush of 100k rows writes ~5.5 MB Parquet per 100k-row file
  (`cold_bytes=5554401` for 2 files / 140k rows).
- Filters claimed as Exact pushdown keep Parquet row-group pruning AND are
  re-applied via `FilterExec`; exactness is verified by
  `filter_pushdown_applies_to_both_tiers` in tests/hybrid_test.rs.

No release-profile numbers yet; rerun the example with `--release` when a
real benchmark is needed.
