# PERF.md — lakehouse-cached-node measurement contract

Every number below is from a live run on 2026-12-23 against **SeaweedFS S3** at
`127.0.0.1:9000`, bucket `lake`, dataset `s3://lake/events/` (4 Parquet files,
6,000,000 rows clustered by `category`). Credentials:
`AWS_ACCESS_KEY_ID=lakehouse`, `AWS_SECRET_ACCESS_KEY=$(cat /root/.minio-secret)`,
`S3_ENDPOINT=http://127.0.0.1:9000`. Release binary
(`cargo build --release`), wall-clock per `engine::run_query` (includes planning).
Warm runs assert `hits > 0` and unchanged `misses`; network-free tests assert
zero inner-store range requests on warm reads (`tests/cache_test.rs`).

## Cold vs warm through the cache (live)

| Query | Cold (empty cache dir) | Warm (same dir / new process) | Cache counters after cold run |
|---|---|---|---|
| `SELECT category, COUNT(*) AS c FROM events GROUP BY category ORDER BY category` | 281.7 ms | 80.8 ms (in-process, run #1) | hits=30 misses=16 hit_ratio=65.2% bytes_cached=16,284 |
| `SELECT COUNT(*) FROM events` (fresh process, pre-warmed dir) | 10.8 ms | 6.8 ms (run #1, same process) | hits=16 misses=0 hit_ratio=100% bytes_cached=0 (all bytes already on disk) |
| `SELECT COUNT(*) FROM events WHERE category = 'cat-3'` (fresh dir) | 98.7 ms | 19.3 ms | hits=32 misses=22 hit_ratio=59.3% bytes_cached=147,680 |

**Exact-match assertions (live):** GROUP BY returned 6 rows × 1,000,000
(cat-0 … cat-5); `COUNT(*)` = 6,000,000; `WHERE category = 'cat-3'` = 1,000,000.

**Cross-process proof:** run 2 opened a *new process* against the same cache dir
written by run 1: `hits=16 misses=0` — the on-disk cache survives process restarts,
only the in-memory `head` meta cache is rebuilt (head calls are not counted in
misses; byte ranges all hit).

## No-cache baseline (same binary, `--source s3` without `--cache-dir`)

| Query | Run #0 | Run #1 (warm) |
|---|---|---|
| `SELECT COUNT(*) FROM events` | 13.2 ms | 4.0 ms |

Honest read: on loopback S3 with tiny fetched ranges (16 KB of footers for
COUNT(*)), the cache cannot beat the wire — warm cached 6.8 ms vs warm uncached
4.0 ms. The cache pays off when fetched bytes are large (GROUP BY cold→warm
281.7→80.8 ms; predicate cold→warm 98.7→19.3 ms, ~5×) or when S3 latency is
network-real rather than loopback. This is the expected shape for a byte-range
cache: populate cost on miss, local-disk read cost on hit.

## How to reproduce

```bash
cd implementations/lakehouse-cached-node
export AWS_ACCESS_KEY_ID=lakehouse AWS_SECRET_ACCESS_KEY=$(cat /root/.minio-secret)
export S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=lake RUST_LOG=info

rm -rf /tmp/lhn-cache-live
cargo build --release
./target/release/lakehouse-cached-node query --source s3 \
  --cache-dir /tmp/lhn-cache-live --repeat 2 \
  --sql "SELECT category, COUNT(*) AS c FROM events GROUP BY category ORDER BY category"
# fresh process, same cache dir: all hits, zero misses
./target/release/lakehouse-cached-node query --source s3 \
  --cache-dir /tmp/lhn-cache-live --repeat 1 --sql "SELECT COUNT(*) FROM events"
```

## Criterion bench

`cargo bench` (no CLI args) reports `full_scan_count/{local,s3,s3-cached-warm}`
plus `s3_cached_cold_full_scan_count` (fresh cache dir per iteration, so cold
includes registration + schema inference + populate) and the pushdown
positive/negative pair; warm-run counters are printed to stderr at the end.
Raw reports: `target/criterion/`. Requires the S3 store reachable.
