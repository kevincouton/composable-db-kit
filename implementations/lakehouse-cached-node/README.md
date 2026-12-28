# lakehouse-cached-node

`lakehouse-sql-node` **+ a read-through cache seam**: a SQL query node over Parquet on
S3-compatible storage where every byte DataFusion pulls from the object store goes through a
local-disk, byte-range cache — the
[`lakehouse-cached-node`](https://github.com/kevincouton/composable-db-kit) archetype, built for real
on **Apache DataFusion** + **`object_store`** + an S3-compatible store (SeaweedFS in the reference deployment).

> Part of [`composable-db-kit`](https://github.com/kevincouton/composable-db-kit) — the proven reference for the [`lakehouse-cached-node`](https://github.com/kevincouton/composable-db-kit/tree/main/implementations) archetype. Benches and live proof require an S3-compatible store; tests are network-free.

The cache is not a fork of the engine: it is an `ObjectStore` **decorator**
([`src/cache.rs`](src/cache.rs)) that wraps any `object_store` 0.11 store. Registration is the only
engine change (`engine::build_context_with_cache`), which is the point of the seam: the query brain
(DataFusion) does not know the cache exists.

## How the cache works

```
DataFusion Parquet read (get / get_ranges / get_opts)
        |
        v
+-----------------------------------------------+
| CachedObjectStore                             |
|   cache hit?   -> read local file             |   hits++
|   cache miss?  -> inner.get_range + populate  |   misses++, bytes_cached += n
|   put/delete/copy/rename/multipart-complete   |   -> invalidate(path)
+-----------------------------------------------+
        |
        v
inner ObjectStore (S3 / MinIO / SeaweedFS / LocalFileSystem / ...)
```

- **Keying**: exact `(path, range)` — one cache file per range at
  `<cache_dir>/<hash(path)>/<start>-<end>`.
- **Population** is atomic (temp file + rename): concurrent readers never see torn bytes.
- **Invalidation** is `remove_dir_all` of the per-path bucket, on `put`, `put_opts`, `delete`,
  `copy`, `copy_if_not_exists`, `rename`, `rename_if_not_exists`, and multipart completion.
- **Instrumentation**: `CacheStats` (`hits`, `misses`, `bytes_read`, `bytes_cached`,
  `hit_ratio()`), all `AtomicUsize`, exposed via `CachedObjectStore::stats()` — printed by the
  CLI after each query and asserted on in tests.
- **Preconditioned reads** (`if_match`, `if_none_match`, `if_modified_since`,
  `if_unmodified_since`) bypass the cache and hit the inner store — cached bytes cannot honor
  etag semantics.
- `register_object_store` returns the *previous* store (`Option`, **not** `Result`) — do not
  `.context()` it.

## Quick start

```bash
# 0. prerequisites: Rust 1.80+, a running S3-compatible store (SeaweedFS/MinIO on localhost by default)
export AWS_ACCESS_KEY_ID=lakehouse AWS_SECRET_ACCESS_KEY=<secret>
export S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=lake

# 1. data: s3://lake/events/ (4 files, 6M rows) — see the sibling lakehouse-sql-node
#    (`cargo run -p lakehouse-sql-node -- datagen --rows 6000000 --files 4 --upload`),
#    or use the copies under data/.

# 2. cold vs warm through the cache — the warm run must show hits>0, misses unchanged
cargo run --release -- query --source s3 --cache-dir /tmp/lhn-cache --repeat 2 \
  --sql "SELECT COUNT(*) FROM events"

# 3. group-by with cache stats after each run
cargo run --release -- query --source s3 --cache-dir /tmp/lhn-cache --repeat 2 \
  --sql "SELECT category, COUNT(*) FROM events GROUP BY category"

# 4. benchmark suite (criterion: local vs s3 vs s3-cached-warm vs s3-cached-cold)
cargo bench   # no CLI args

# 5. tests (network-free by design)
cargo test
```

## Layout & seams

```
src/cache.rs            the new seam: CachedObjectStore read-through decorator + CacheStats
src/engine.rs           build_context_with_cache(): registers the decorator under s3://<bucket>/
src/datagen.rs          clustered Parquet writer + upload (unchanged from lakehouse-sql-node)
src/observability.rs    tracing everywhere; OTLP behind --features otel
benches/query_bench.rs  local vs s3 vs s3-cached-warm/cold, pushdown +/- (see docs/PERF.md)
tests/cache_test.rs     cache seam over LocalFileSystem faking the remote: populate, hit with
                        zero inner requests, put/delete invalidation, exact-range keying
tests/integration_test.rs  correctness of datagen + engine over local Parquet (unchanged)
```

## When NOT to choose this

- **Overlapping-but-different ranges**: keying is exact `(path, range)`, so a scan that issues
  shifted ranges re-fetches. Use DataFusion-native coalescing (`CoalesceReadAhead`) for that.
- **Write-heavy buckets**: every `put` invalidates the whole path's cache; a cache that is never
  hit is pure overhead (one extra local write per miss).
- **Preconditioned/etag workloads**: those reads bypass the cache by design.
- **Memory-cache latency budgets**: this is a disk cache; if you need microsecond re-reads, keep
  hot bytes in RAM (DataFusion memory pools) instead.
- **Multi-writer caches on shared disk**: cache dirs are per-process here; a shared cache needs
  cross-process invalidation this decorator does not implement.

## Docs

- [`docs/PERF.md`](docs/PERF.md) — live cold-vs-warm numbers against SeaweedFS, cache counters
- [`docs/TOPOLOGY.md`](docs/TOPOLOGY.md) — inherited from lakehouse-sql-node
- [`docs/MAINTAINABILITY.md`](docs/MAINTAINABILITY.md) — inherited from lakehouse-sql-node

## Observability

```bash
# structured JSON logs (cache hits/misses are debug! spans per range)
lakehouse-cached-node --json query --source s3 --cache-dir /tmp/lhn-cache \
  --sql "SELECT COUNT(*) FROM events"

# full tracing: spans -> OTLP collector (Jaeger/Tempo/Grafana Agent)
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
  cargo run --features otel -- query --source s3 --sql "SELECT COUNT(*) FROM events"
```
