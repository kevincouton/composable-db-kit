# PERF — Storage Format and Layout Shootout (live measured results)

**Status:** proven (quality gates all green + live release-binary `bench` and `query` runs on the reference dataset).

## 1. Environment and methodology


- **Host:** `myserver` — Linux 7.3.9 (Fedora 44), 8 × Intel Broadwell vCPUs (1 thread/core), 23 GiB RAM (+ 8 GiB swap), local filesystem on `/dev/sda4` (`btrfs`). Other builders were compiling on the same host during measurement, so treat small (<20%) latency differences as directional.
- **Toolchain / pins:** rustc 1.100.1 (`20ddd0171`), DataFusion `46.0.1` (feature `avro`), arrow `54.3.1`, parquet `54.3.1`, apache-avro `0.17.0` (feature `snappy`). Single `arrow`/`parquet` version tree verified in `Cargo.lock`.
- **Build profile:** `cargo build --release --bin storage-format-lab` (`opt-level=3`, debug info stripped by toolchain profile), with `CARGO_BUILD_JOBS=2` during compilation.
- **Source dataset:** `/root/composable-db-kit/implementations/lakehouse-sql-node/data/` — 4 Parquet files, **6,000,000 rows** total (56 MiB each on disk, ~224 MiB total). Columns: `id` Int64, `ts` Int64, `user_id` Utf8, `category` Utf8, `value` Float64, `qty` Int32.
- **Benchmarked slice:** exactly **2,000,000 rows** (`max_rows = 2,000,000`, source total available `6,000,000`). The slice was materialized **once** through DataFusion (`SELECT * FROM source_events LIMIT 2000000`), with `Utf8View` string columns canonicalized to `Utf8` via `arrow::compute::cast`, and the exact same row batches were then written into `4` files per variant (`part-0000..part-0003`). Every variant's directory holds the identical 2,000,000 rows, asserted during the run.
- **Variant directories:** written under `target/storage-format-lab/<format>-<codec>/` by `run_benchmark`; directory byte size sums all data files in the directory (no metadata sidecars).
- **Timing protocol:** per variant, one fresh `SessionContext` (`target_partitions = 8`) registers that variant's directory under table `events`. Each workload gets **1 unmeasured warmup run** then **5 measured runs**; reported value is the **median** (min and max also recorded in JSON). Timed region is `ctx.sql(sql).await?.collect().await` — includes SQL planning, optimization, file open/metadata read, and execution to materialized result batches.
- **Cache state:** local files with **warm OS page cache** after warmup (cold-cache or object-store network latency is explicitly not measured). Parquet and Avro re-open files each run; IPC `IpcTableProvider` also re-opens and re-reads `.arrow` files on every execution (it is **not** a cached `MemTable`).
- **Encoding details:**
  - Parquet: `ArrowWriter` default row groups, `Compression::SNAPPY`, `Compression::ZSTD` level 3, or `UNCOMPRESSED` (`none`).
  - Avro OCF: `apache-avro` 0.17 `Writer` with `Codec::Null`, `Codec::Deflate`, or `Codec::Snappy`, block size **1 MiB** (larger than apache-avro's 16 KiB default so codec compression is measured over realistic blocks), non-union Avro types for non-null fields and `["null", T]` unions for nullable fields. Schema is inferred from Parquet.
  - Arrow IPC: `FileWriter::try_new` (uncompressed Arrow IPC file format), read through a custom `IpcTableProvider` (`src/ipc.rs`) that forwards DataFusion's projection into `arrow::ipc::reader::FileReader::try_new(reader, projection)`. Filters are **not** pushed into the IPC scan; DataFusion applies `Filter` above it.
- **Correctness cross-check:** `bench` compared aggregate outputs across all 7 variants before emitting this report — exact equality on integer/string cells (string keys cast to `Utf8` first, handling `Dictionary` and `Utf8View`) and relative tolerance `1e-9` on `Float64` sums. All matched.

## 2. Size on disk and compression ratios

Baseline reported in `bench` (`size_ratio_vs_baseline`): **`parquet:none`** = **74.70 MiB** (78,332,144 bytes). Two additional uncompressed reference sizes: `avro:null` = 68.79 MiB, `ipc:none` = 98.65 MiB.

| Variant | Files | Size (MiB) | Bytes | Ratio vs `parquet:none` | Ratio vs format's own uncompressed | Write time (s) |
|---|---:|---:|---:|---:|---:|---:|
| `parquet:snappy` | 4 | 46.02 | 48,250,816 | 0.616x | 0.616x | 1.08 |
| `parquet:zstd` | 4 | 29.62 | 31,062,008 | 0.397x | 0.397x | 1.32 |
| `parquet:none` | 4 | 74.70 | 78,332,144 | 1.000x | 1.000x | 0.78 |
| `avro:null` | 4 | 68.79 | 72,129,442 | 0.921x | 1.000x | 4.38 |
| `avro:snappy` | 4 | 45.43 | 47,636,069 | 0.608x | 0.660x | 4.66 |
| `avro:deflate` | 4 | 36.36 | 38,126,520 | 0.487x | 0.529x | 10.02 |
| `ipc:none` | 4 | 98.65 | 103,440,896 | 1.321x | 1.000x | 0.22 |

## 3. Median query latency (ms, N=5 after 1 warmup)

| Variant | projected_sum | group_by_category | filtered_agg | wide_scan |
|---|---:|---:|---:|---:|
| `parquet:snappy` | 16.57 | 63.09 | 61.41 | 86.09 |
| `parquet:zstd` | 31.93 | 90.79 | 90.56 | 96.35 |
| `parquet:none` | 17.13 | 61.01 | 37.92 | 40.58 |
| `avro:null` | 2943.52 | 3675.42 | 3638.67 | 3465.19 |
| `avro:snappy` | 3053.53 | 3841.98 | 3730.65 | 3715.09 |
| `avro:deflate` | 3451.35 | 4880.74 | 4299.29 | 4300.86 |
| `ipc:none` | 35.39 | 134.69 | 97.93 | 44.53 |

Min–max observed range across the 5 measured runs (ms):

| Variant | projected_sum | group_by_category | filtered_agg | wide_scan |
|---|---:|---:|---:|---:|
| `parquet:snappy` | 14.0–20.6 | 57.9–66.3 | 47.2–84.0 | 52.7–164.3 |
| `parquet:zstd` | 26.9–35.5 | 81.0–99.6 | 65.7–107.1 | 76.1–123.7 |
| `parquet:none` | 14.9–18.4 | 48.7–73.2 | 33.0–41.4 | 29.7–48.8 |
| `avro:null` | 2713.6–2954.5 | 3444.1–3822.7 | 3248.9–4102.6 | 3312.9–3541.4 |
| `avro:snappy` | 3010.5–3480.6 | 3415.7–4133.7 | 3461.8–4068.4 | 3374.7–3819.4 |
| `avro:deflate` | 3279.0–3939.6 | 3816.9–5054.5 | 3967.3–4670.8 | 4002.6–4585.8 |
| `ipc:none` | 27.2–47.4 | 80.2–142.9 | 69.6–121.3 | 28.8–71.5 |

Workload SQL and intent:

- **`projected_sum`** — `SELECT SUM(value) FROM events` — Projected single numeric column aggregate (SELECT SUM(value)).
- **`group_by_category`** — `SELECT category, COUNT(qty) AS n, SUM(value) AS s FROM events GROUP BY category ORDER BY category` — Multi-column aggregation with string GROUP BY key (category + qty + value).
- **`filtered_agg`** — `SELECT category, SUM(value) AS s, COUNT(qty) AS n FROM events WHERE value > 500.0 GROUP BY category ORDER BY category` — Filter on numeric value + GROUP BY category (predicate not pushed into IPC scan).
- **`wide_scan`** — `SELECT id, ts, value, qty FROM events` — Full-column scan returning four numeric columns (2M rows decoded and collected).

## 4. What the numbers say


1. **Column pruning is the dominant factor, and Avro in DF46 barely gets it.**
   `projected_sum` (`SELECT SUM(value)`) takes **16.57 ms** on Parquet snappy and **35.39 ms** on Arrow IPC, versus **2944 ms** on uncompressed Avro OCF — a **178× gap** between Parquet snappy and Avro null on the same slice. Reading DF46's Avro reader explains it: `AvroArrowArrayReader` decodes full row records into Avro `Value` structures and builds Arrow arrays before top-level projection narrows output columns (`arrow_array_reader.rs` notes no further projection below field-list level), and a row-oriented OCF block stores fields contiguously per record anyway. Avro codec compression does not change this picture (snappy 3054 ms, deflate 3451 ms). Related DF46 quirk (`QUALITY.md` rule 7): Avro `COUNT(*)` with an empty projection errors out, which is why workloads use `COUNT(qty)`/`SUM(value)`.

2. **Parquet codec tradeoff: zstd level 3 buys 35.6% smaller files than snappy at ~1.4–1.9× scan time on CPU-bound aggregates.**
   Parquet snappy is **46.02 MiB** (0.616× uncompressed Parquet); Parquet zstd is **29.62 MiB** (0.397× uncompressed, and only **0.644×** snappy's size). In exchange, `projected_sum` rises from **16.57 ms** to **31.93 ms** (1.93×) and `group_by_category` from **63.09 ms** to **90.79 ms**. Parquet uncompressed (`none`) is fastest on `filtered_agg` (**37.92 ms**) and `wide_scan` (**40.58 ms**) because no decompression happens on warm pages — but costs **74.70 MiB** (1.62× snappy's footprint).

3. **Avro deflate compresses surprisingly well per byte — even beating Parquet snappy's size — but is unusable for interactive column scans here.**
   `avro:deflate` is **36.36 MiB** (**47.1% smaller** than `avro:null` 68.79 MiB), and is **21.0% smaller** than Parquet snappy (**46.02 MiB**). `avro:snappy` is **45.43 MiB** (**34.0%** smaller than `avro:null`). Yet every Avro query medians sit in the **~2.9–4.9 s** band, with deflate ~13–27% slower than snappy within Avro (`group_by_category` 3842 ms -> 4881 ms) due to CPU decompression plus full-record decode. Avro's ~68.79 MiB uncompressed footprint is also slightly *smaller* than uncompressed Parquet (74.70 MiB) because Avro zigzag-varint encodes small ints (`qty` Int32) compactly where uncompressed Parquet PLAIN uses fixed 4-byte ints; Arrow IPC's uncompressed `.arrow` files show true raw fixed-width buffer size at **98.65 MiB**.

4. **Arrow IPC shines on wide uncompressed scans and simplicity, not on size or beating Parquet on narrow/grouped queries.**
   `wide_scan` (4 numeric columns, 2,000,000 rows collected) runs in **44.53 ms** on IPC — within ~10% of uncompressed Parquet (**40.58 ms**) and ~2× faster than Parquet snappy/zstd (**86.09 / 96.35 ms**) because IPC skips decompression and encoding work. But IPC is **98.65 MiB** — **2.14×** Parquet snappy's size — and on `projected_sum` (**35.39 ms**) it trails Parquet snappy (**16.57 ms**) despite `FileReader` projection skipping unselected IPC column buffers (record-batch block layout + uncompressed strings/metadata work). On `group_by_category` IPC is **134.69 ms** vs Parquet snappy's **63.09 ms**, reflecting uncompressed string key decoding/hashing vs Parquet's compact page encoding.

5. **Bottom line for `lakehouse-sql-node`:** keep **Parquet** as the analytical default (`snappy` for hot/warm local-SSD and compute-bound scans; `zstd` when storage/network footprint dominates and +15–60 ms aggregate latencies are cheap). Use **Arrow IPC** as an interchange / local staging cache format when Arrow-native consumers and wide scans matter more than 2.1× disk size. Use **Avro OCF** only when row-record interchange compatibility (Kafka, schema-registry producers) requires it, never as the query-serving table layout for column analytics.

## 5. Live CLI process proof (`bench` and `query` binaries)


Commands run on `myserver` from `/root/composable-db-kit/implementations/storage-format-lab`:

```bash
# Full benchmark -> JSON + stdout (exit 0, 4m56.8s wall, cross-format result check inside)
./target/release/storage-format-lab bench \
  --source /root/composable-db-kit/implementations/lakehouse-sql-node/data \
  --work-dir target/storage-format-lab \
  --formats parquet,avro,ipc --codecs snappy,zstd,none,deflate \
  --rows 2000000 --files 4 --runs 5 --warmups 1 --target-partitions 8 \
  --json --output docs/bench-results.json

# Exact prompt CLI flag shape also smoke-tested live (50,000 rows, --runs 5 --warmups 1, --json):
# --formats parquet,avro,ipc --codecs snappy,zstd --json
# -> produced labels: parquet:snappy, parquet:zstd, avro:null, avro:snappy, ipc:none
```

Then the release binary's `query --format <f> --codec <c> --json --sql ...` subcommand was executed as a separate OS process against each of the 7 full-size generated directories:

- Query `SELECT SUM(qty), COUNT(qty) FROM events` returned **exactly `sum = 101043614`, `count = 2000000` on all 7 variants** (`parquet:snappy`, `parquet:zstd`, `parquet:none`, `avro:null`, `avro:snappy`, `avro:deflate`, `ipc:none`). Assertions checked in Python over the parsed JSON stdout.
- Query `SELECT category, COUNT(qty) AS n FROM events GROUP BY category ORDER BY category` returned identical string keys (JSON strings after `cast` from `Dictionary`/`Utf8View` to `Utf8`) on Avro deflate, Arrow IPC, and Parquet zstd:
  `cat-0: 500000, cat-1: 385024, cat-2: 250000, cat-3: 212128, cat-4: 201424, cat-5: 451424` (sum = 2,000,000; non-uniform category counts come from the DataFusion `LIMIT` slice order over 4 source file partitions and are identical across all formats).
- Single-process cold CLI invocations of `SELECT SUM(qty), COUNT(qty)` observed wall-query times of 19.7–31.8 ms (Parquet), 2.89–3.45 s (Avro), and 219.9 ms (IPC, first-touch page-cache/schema open in a brand-new process) — consistent with the warm medians above.

Full machine-readable benchmark output: [`bench-results.json`](bench-results.json) (committed alongside this file).

## 6. Quality gates (network-free, run on server)


Ran via `export CARGO_BUILD_JOBS=2` and `bash /root/composable-db-kit/scripts/quality-gate.sh implementations/storage-format-lab`:

| Gate | Result |
|---|---|
| `cargo fmt --check` | PASS (zero diff) |
| `cargo clippy --all-targets -- -D warnings` | PASS (zero warnings, lib + bin + integration tests) |
| `cargo test` | PASS — **3 passed, 0 failed** (`tests/formats.rs`; no unit tests, 3 integration tests, all network-free) |
| `cargo doc --no-deps` | PASS (no warnings; `#![warn(missing_docs)]` on lib.rs) |
| `scripts/quality-gate.sh` overall | `=== storage-format-lab` / `  ok` (exit 0) |

Integration tests use per-test unique temp directories (`pid` + `AtomicUsize` counter + random-free prefix, removed on `Drop`) and cover:
1. Writing 12,000-row compressible fixture (including nullable `opt_val` Avro union field) into all 7 variants (Parquet snappy/zstd/none, Avro null/deflate/snappy, IPC none), registering them in one shared `SessionContext`, and asserting exact `SUM(qty)`, `COUNT(qty)`, and filtered `GROUP BY category` results against Rust ground truth (strings canonicalized via `cast` to `Utf8`).
2. Compression size sanity on compressible data: Parquet snappy < Parquet none, Parquet zstd < Parquet snappy, Avro deflate < Avro null, Avro snappy < Avro null, and Parquet snappy < IPC uncompressed.
3. IPC `TableProvider` re-execution on the same registered table (no exhausted-iterator caching bug), exact filtered row counts, and single-column projection pushdown.

