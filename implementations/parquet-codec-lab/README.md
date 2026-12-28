# parquet-codec-lab

Parquet storage & compression laboratory on **Apache DataFusion 46** + **Arrow/Parquet 54**.
It answers a practical question with measurements instead of folklore: **which Parquet
compression codec is right for my data?**

Starting from the `lakehouse-sql-node` archetype, this crate changes one composable seam:
the Parquet `WriterProperties` compression setting. DataFusion's SQL planner/executor and
Parquet `ListingTable` scan path stay unchanged, so size and latency differences come from
the codec rather than a different query engine.

## What it measures

Codecs compared (`Codec` in `src/codec.rs`, mapped to Parquet 54's `Compression`):

| CLI name | Parquet 54 `Compression` | Role |
|---|---|---|
| `uncompressed` | `UNCOMPRESSED` | Baseline file size and scan cost |
| `snappy` | `SNAPPY` | Low-CPU default workhorse |
| `lz4_raw` | `LZ4_RAW` | Raw LZ4 blocks (not deprecated Hadoop-framed `LZ4`) |
| `zstd1` | `ZSTD(ZstdLevel::try_new(1)?)` | Fast Zstandard level |
| `zstd9` | `ZSTD(ZstdLevel::try_new(9)?)` | Higher-effort Zstandard level |

Per codec, `compress-bench` records:

- total Parquet file bytes in the final output directory;
- compression ratio `uncompressed output file bytes / codec output file bytes` (plus uncompressed
  column-chunk payload bytes from Parquet metadata);
- write wall time (directory creation, Arrow read/decode, encode/compress, writer close), repeated
  from an empty directory;
- scan + SQL time for two fixed workloads, each with untimed warmup(s) followed by `N = 5` timed
  runs and **median** (plus min–max and raw repetitions):
  1. `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category`
  2. `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category`
- correctness gates: Parquet footer metadata verified for codec per column chunk, and every
  codec's SQL output canonicalized (`Utf8` cast + row sort) and asserted **exactly equal** to the
  `uncompressed` baseline.

## Measured summary (live run)

Full methodology, machine details, raw repetitions, and exact verified query outputs:
[`docs/PERF.md`](docs/PERF.md) (JSON alongside it under `docs/results-*.json`).

<!-- MEASURED_SUMMARY_START -->
Measured live on the reference dataset: **6,000,000 rows** across 4 Parquet files (223.29 MiB source on disk; 223.36 MiB re-encoded uncompressed), median of **N = 5** timed repetitions after **1** untimed warmup per query workload, `release` build, `8` cores available. Full details and synthetic runs: [`docs/PERF.md`](docs/PERF.md).

| Codec | Parquet bytes | Size (MiB) | Ratio vs uncompressed | Write median ms | Group-by median ms | Selective median ms |
|---|---:|---:|---:|---:|---:|---:|
| `uncompressed` | 234,210,066 | 223.36 | 1.000x | 4730.7 | 65.5 | 34.5 |
| `snappy` | 141,835,292 | 135.26 | 1.651x | 3292.6 | 99.3 | 32.7 |
| `lz4_raw` | 139,101,060 | 132.66 | 1.684x | 3937.8 | 106.0 | 42.1 |
| `zstd1` | 89,285,383 | 85.15 | 2.623x | 3578.1 | 92.3 | 34.2 |
| `zstd9` | 88,381,508 | 84.29 | 2.650x | 12257.9 | 81.5 | 37.7 |

Synthetic string-entropy comparison (1,000,000 rows each, N = 5 medians — same schema and SQL workloads):

| Synthetic profile | Codec | Ratio vs uncompressed | Write median ms | Group-by median ms | Selective median ms |
|---|---|---:|---:|---:|---:|
| repeating | `uncompressed` | 1.000x | 501.3 | 27.3 | 19.4 |
| repeating | `snappy` | 1.573x | 520.2 | 36.0 | 29.0 |
| repeating | `lz4_raw` | 1.576x | 537.2 | 32.2 | 27.5 |
| repeating | `zstd1` | 2.707x | 583.1 | 37.2 | 48.1 |
| repeating | `zstd9` | 2.693x | 1312.0 | 35.2 | 30.3 |
| high_entropy | `uncompressed` | 1.000x | 675.0 | 33.3 | 25.0 |
| high_entropy | `snappy` | 1.135x | 765.6 | 26.2 | 22.0 |
| high_entropy | `lz4_raw` | 1.105x | 907.4 | 25.4 | 22.4 |
| high_entropy | `zstd1` | 1.464x | 902.0 | 28.8 | 22.8 |
| high_entropy | `zstd9` | 1.539x | 3599.6 | 28.7 | 24.7 |
<!-- MEASURED_SUMMARY_END -->

### Reading the results

- High-cardinality strings and random floats compress little, so codec choice mostly shifts CPU
  vs. local I/O rather than giving huge ratio wins.
- Low-cardinality / repeating strings reward Zstandard heavily; level 9's extra compression
  effort over level 1 often buys only marginal extra ratio at higher write CPU cost.
- DataFusion prunes unreferenced columns. A giant compressible or incompressible payload column
  affects file size and transcode cost, but queries that never reference that column do not pay
  its decode cost — and row-group min/max pruning affects selective query time independently of
  codec.

## How to run

Run all cargo commands with `CARGO_BUILD_JOBS=2` on memory-constrained builders. From this crate
directory (`implementations/parquet-codec-lab`):

```bash
export CARGO_BUILD_JOBS=2

# 1. Network-free tests (unique tempfile directories per test, no S3/network needed)
cargo test

# 2. Quality gates (run from repository root)
bash ../../scripts/quality-gate.sh implementations/parquet-codec-lab

# 3. Full codec benchmark on the reference dataset (6M rows, 4 files, ~224 MiB input).
#    `data` is a symlink to ../lakehouse-sql-node/data (read-only); pass --input explicitly if preferred.
cargo build --release
./target/release/parquet-codec-lab compress-bench \
  --input ../lakehouse-sql-node/data \
  --output-dir target/codec-bench \
  --repeat 5 --warmup 1 \
  --report docs/PERF.md \
  --json-out docs/results-reference.json

# 4. Query a codec-produced directory by --codec (verifies file metadata matches --codec first)
./target/release/parquet-codec-lab query \
  --codec zstd9 --data-dir target/codec-bench \
  --sql "SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category" \
  --repeat 3

# 5. Synthetic entropy/skew interaction (repeating, high_entropy, or skewed profiles)
#    Use --append to add extra datasets to PERF.md after a fresh non-append baseline run.
./target/release/parquet-codec-lab compress-bench \
  --synthetic repeating --synthetic-rows 1000000 --synthetic-files 4 \
  --output-dir target/codec-bench-synth-repeating \
  --repeat 5 --warmup 1 \
  --report docs/PERF.md --append \
  --json-out docs/results-synthetic-repeating.json

./target/release/parquet-codec-lab compress-bench \
  --synthetic high_entropy --synthetic-rows 1000000 --synthetic-files 4 \
  --output-dir target/codec-bench-synth-high \
  --repeat 5 --warmup 1 \
  --report docs/PERF.md --append \
  --json-out docs/results-synthetic-high-entropy.json

# Standalone synthetic generator (any codec, including direct zstd9 files)
./target/release/parquet-codec-lab generate-synthetic \
  --profile skewed --rows 500000 --files 2 --codec zstd9 \
  --out-dir target/skewed-zstd9
```

Useful subset option: `--max-rows 1500000` transcodes only a prefix subset (documented in the
generated report). Subset runs are labelled with the row cap so they are never mistaken for
full-dataset numbers. Because reference categories are clustered into large contiguous blocks,
a tiny prefix may contain only `cat-0` — pass `--selective-sql` with a category present in your
subset if you want a non-empty selective result on tiny prefixes.

## Layout & seams

```text
src/codec.rs       Codec enum -> Parquet 54 Compression, ArrowWriter transcoding, metadata codec verification
src/synthetic.rs   repeating / high_entropy / skewed deterministic generators (shared 6-column events schema)
src/bench.rs       write/query repetition runner, medians, exact-result gates, JSON + Markdown rendering
src/engine.rs      DataFusion SessionContext + ListingTable registration + Utf8 canonical row helper
src/datagen.rs     original clustered reference generator (local files, optional S3 upload)
src/main.rs        clap CLI: compress-bench, query --codec, generate-synthetic, datagen
tests/             network-free tempfile tests: per-codec exact roundtrip, SQL equality, subset, ratios
```

## When NOT to use this

- **Not a production lakehouse table format or server.** There is no Iceberg/Delta metadata layer,
  no concurrent writers, no compaction scheduler, and no Postgres/Flight SQL wire endpoint here.
  It is a measurement harness over plain Parquet files.
- **Not a cold-object-store benchmark.** Runs read local files and rewrite them N times before
  warm-cached timed queries. To model cold S3/MinIO latency or network transfer, benchmark over
  the S3 `ListingTable` seam instead.
- **Not a tuning guide without your schema.** String entropy, dictionary cardinality, row-group
  layout, column projection, and predicate clustering all change codec tradeoffs. Re-run
  `compress-bench` on a sample of *your* Parquet data before standardizing on a codec.

## Gotchas

- **Arrow/Parquet version alignment:** DataFusion 46 uses Arrow/Parquet `54.x`. This crate pins
  direct `arrow = "54"` and `parquet = { version = "54", ... }`; the sibling reference's direct
  `"56"` pins are not compatible with DataFusion `RecordBatch` types in-process.
- **`Utf8View` and dictionary GROUP BY keys:** DataFusion 46 scans emit `Utf8View` and GROUP BY
  keys often arrive as `Dictionary(Int32, Utf8)`. Always `arrow::compute::cast(col, &DataType::Utf8)`
  (done in `engine::canonical_rows`) before downcasting to `StringArray`.
- **Dictionary encoding runs before compression:** Parquet dictionary-encodes low-cardinality strings by default, so a repeating `user_id` column is already tiny before `zstd9` runs (its zstd9 pass over dictionary indices compressed only ~1.07× in tests, vs ~1.49× on random strings). Compare whole-file ratios and remember codec choice interacts with encoding.
- **Zstd level not in footer metadata:** Parquet's file metadata records `ZSTD` but not the compression level; reading zstd9 column metadata reports `ZSTD(ZstdLevel(1))`. `verify_dataset_codec` therefore checks codec family while writer properties apply level 9.
- **`lz4_raw` vs `lz4`:** `Compression::LZ4` is the deprecated Hadoop-framed variant. This lab
  uses `LZ4_RAW` and verifies Parquet metadata reports `LZ4_RAW`.
- **Syntactic SQL traps:** DataFusion 46's parser rejects `COUNT(*) FILTER (WHERE ...)`; use
  `SUM(CASE WHEN ... THEN 1 ELSE 0 END)` if adding filtered aggregates.
- **Symlinked `data/`:** `data` points to the sibling reference directory. The built-in `datagen`
  command refuses symlinked output directories and defaults to `local-reference-data`; the
  benchmark only reads from `input`.
