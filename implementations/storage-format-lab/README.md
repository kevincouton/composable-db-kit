# storage-format-lab

**Archetype:** `lakehouse-sql-node` — storage-format variation.

A format and physical-layout shootout over **one DataFusion 46 SQL engine**: the
same source slice of the `lakehouse-sql-node` reference events dataset is written
to three file formats and queried through SQL with identical workload shapes.

| Format | Layout | Container / access path | Codecs compared |
|---|---|---|---|
| **Parquet** | Columnar (pages inside row groups, footer stats) | `ListingTable` + `ParquetFormat` | `snappy` (default), `zstd` (level 3), `none` |
| **Avro OCF** | Row / record container (length-delimited datum blocks) | `ListingTable` + DF46 `AvroFormat`; files written with `apache-avro` 0.17 `Writer` | `null` (uncompressed), `deflate`, `snappy` |
| **Arrow IPC** | Serialized in-memory Arrow columnar buffers (`.arrow` file) | Custom `IpcTableProvider` using `arrow::ipc::reader::FileReader` | `none` (uncompressed layout) |

## Why the seams are comparable

- **One engine context shape:** Parquet and Avro both use `ListingTable` and only
  swap `Arc<dyn FileFormat>`; Arrow IPC plugs into the exact same `TableProvider`
  seam (`src/ipc.rs`). `src/engine.rs` exposes `TableFormat::{Parquet, Avro, Ipc}`.
- **Identical rows:** `bench` reads the source Parquet files once via DataFusion,
  materializes the slice (`--rows`, default `2_000_000` of 6,000,000), normalizes
  `Utf8View` / `LargeUtf8` / `Dictionary` columns to plain `Utf8` via
  `arrow::compute::cast`, and splits the exact same batches into `--files`
  (default 4) files per variant directory.
- **Honest IPC table provider (not a cached `MemTable`):** `IpcTableProvider`
  re-opens and re-reads the `.arrow` files on every execution. It passes DataFusion's
  pushed-down projection straight into `FileReader::try_new(reader, projection)`,
  which skips reading/decoding unselected IPC column buffers from disk. Filters
  (`WHERE value > 500.0`) are not pushed into the IPC scan — DataFusion evaluates
  them above the scan, which is noted in the benchmark analysis.
- **Warm page cache, not cold disk:** 1 warmup run + median of N=5 timed runs by
  default. Timings measure wall-clock `ctx.sql(sql).collect()` (planning +
  execution) on local NVMe with warm OS page cache.
- **Result verification:** `bench` cross-checks aggregate query results across
  every variant (exact integer/string equality; relative tolerance `1e-9` for
  float sums whose parallel summation order differs) before writing the report.

## CLI usage

```bash
export CARGO_BUILD_JOBS=2
cargo build --release

# Quick example from the prompt (Parquet snappy/zstd; Avro null baseline + snappy; IPC none)
./target/release/storage-format-lab bench \
  --source ../lakehouse-sql-node/data \
  --formats parquet,avro,ipc --codecs snappy,zstd --json

# Full default matrix (adds Parquet uncompressed `none` and Avro `deflate`)
./target/release/storage-format-lab bench \
  --source ../lakehouse-sql-node/data \
  --formats parquet,avro,ipc --codecs snappy,zstd,none,deflate \
  --rows 2000000 --runs 5 --warmups 1 \
  --json --output docs/bench-results.json

# Markdown tables straight to stdout (omit --json)
./target/release/storage-format-lab bench --source ../lakehouse-sql-node/data

# Query a generated directory directly with any SQL (prints JSON or TSV)
./target/release/storage-format-lab query --format parquet --codec zstd \
  --sql "SELECT category, COUNT(qty) FROM events GROUP BY category ORDER BY category"
./target/release/storage-format-lab query --format avro --codec snappy \
  --sql "SELECT SUM(value) FROM events" --json
./target/release/storage-format-lab query --format ipc \
  --sql "SELECT category, SUM(value) FROM events WHERE value > 500 GROUP BY category" --json
```

Codec mapping rules for `--codecs`:

- Parquet takes `snappy`, `zstd`, `none` (`uncompressed` alias). If none of the
  requested codecs apply to Parquet, `snappy` is used.
- Avro always includes `null` (its uncompressed baseline) and adds `deflate` and/or
  `snappy` when those names appear in `--codecs` (`none` is an alias for `null`).
- Arrow IPC files are uncompressed; the single IPC variant is labeled `ipc:none`.

### Size ratios

`size_ratio_vs_baseline` divides a variant's total directory byte size by the
uncompressed baseline present in that run, in priority order:
`parquet:none` -> `avro:null` -> `ipc:none` -> first variant. The exact baseline
label and byte count are recorded in `docs/PERF.md` and in JSON
(`size_baseline_label`, `size_baseline_bytes`).

## Known DataFusion 46 / Avro gotchas

- **`COUNT(*)` on Avro fails in DF46** (`QUALITY.md` rule 7: empty projection hits
  "Unexpected batch schema from file, expected 0 cols but got N"). The benchmark's
  `group_by_category` and `filtered_agg` workloads use `COUNT(qty)` / `COUNT(value)`
  (explicit column), never `COUNT(*)`.
- **Avro string types:** Parquet emits `Utf8View` and `GROUP BY` emits
  `Dictionary(Int32, Utf8)` in DF46. Writers and JSON/TSV printers here canonicalize
  string columns via `arrow::compute::cast(col, &DataType::Utf8)`.
- **`apache-avro` snappy is not a default feature.** This crate enables
  `apache-avro = { version = "0.17", features = ["snappy"] }` so Cargo feature
  unification lets both our writer and DataFusion's reader handle Avro `snappy`
  OCF blocks. Avro block size is raised from `apache-avro`'s 16 KiB default to
  1 MiB (`src/avro_write.rs`).

## Measured results and when to pick which

See **[`docs/PERF.md`](docs/PERF.md)** for full methodology, min/max ranges, and
[`docs/bench-results.json`](docs/bench-results.json) for raw JSON. Live run on
**2,000,000 rows** (exact slice of the 6,000,000-row `lakehouse-sql-node` events
Parquet files), 4 files per variant, release binary, warm OS page cache, median of
5 runs after 1 warmup (`target_partitions = 8`). Uncompressed baselines:
`parquet:none` = **74.70 MiB**, `avro:null` = **68.79 MiB**, `ipc:none` = **98.65 MiB**.

| Variant | Size (MiB) | `projected_sum` (`SUM(value)`), ms | `group_by_category`, ms | `filtered_agg`, ms | `wide_scan` (4 numeric cols), ms |
|---|---:|---:|---:|---:|---:|
| `parquet:snappy` | 46.02 | 16.57 | 63.09 | 61.41 | 86.09 |
| `parquet:zstd` | 29.62 | 31.93 | 90.79 | 90.56 | 96.35 |
| `parquet:none` | 74.70 | 17.13 | 61.01 | 37.92 | 40.58 |
| `avro:null` | 68.79 | 2943.52 | 3675.42 | 3638.67 | 3465.19 |
| `avro:snappy` | 45.43 | 3053.53 | 3841.98 | 3730.65 | 3715.09 |
| `avro:deflate` | 36.36 | 3451.35 | 4880.74 | 4299.29 | 4300.86 |
| `ipc:none` | 98.65 | 35.39 | 134.69 | 97.93 | 44.53 |

### When to pick which (citing `docs/PERF.md`)

- **Pick Parquet (`snappy` default, `zstd` for footprint)** as the lakehouse table
  format. Snappy is **46.02 MiB** and runs `SUM(value)` in **16.57 ms** — **~178×**
  faster than uncompressed Avro (`avro:null` **2,943.52 ms**, **68.79 MiB**), because
  Parquet prunes to one column chunk while DF46's Avro reader decodes full row
  records before projecting. `zstd` (level 3) cuts Parquet snappy's size by a further
  **35.6%** (to **29.62 MiB**), at **1.93×** `projected_sum` latency (**31.93 ms**)
  and **+44%** on `group_by_category` (**90.79 ms** vs **63.09 ms**). Pick `zstd` when
  storage/network bytes dominate; `snappy` when query CPU latency dominates.
- **Pick Arrow IPC** for uncompressed local/interchange columnar handoff and wide
  scans — **not** as a compact lake table format. IPC is **98.65 MiB** (**2.14×**
  Parquet snappy's size), but `wide_scan` runs in **44.53 ms**, essentially matching
  uncompressed Parquet (**40.58 ms**) and beating compressed Parquet snappy/zstd
  (**86.09 / 96.35 ms**) because there is no decompression or page decoding. Its
  `IpcTableProvider` pushes projection into `FileReader` so unselected IPC column
  buffers are not decoded; even so, `projected_sum` (**35.39 ms**) trails Parquet
  snappy (**16.57 ms**) here.
- **Pick Avro OCF** only for row-record interchange ecosystems (Avro schemas,
  Kafka/streaming pipelines), never for column-analytics serving. Even on pure
  size: Avro `deflate` is tiny (**36.36 MiB** — 47.1% smaller than `avro:null` and
  **21.0% smaller than Parquet snappy's 46.02 MiB**), and Avro `snappy` is
  **45.43 MiB**, yet every Avro workload medians in the **~2.9–4.9 s** range versus
  **16.6–96.4 ms** on Parquet.

### When *not* to use this lab

- Production ingestion or a schema registry server (Avro schemas are derived
  locally from the Arrow slice; there is no registry integration).
- Cold-cache cloud-object-store benchmarks (all measurements are local NVMe with
  warm OS page cache after warmup).
- Multi-writer ACID lakehouse semantics (this is raw file-format comparison, no
  Iceberg/Delta metadata layer).

## Not yet: Vortex and Lance

- **Lance:** `lance` >= 10 requires `arrow` 58+ / `datafusion` 54+ (see
  `QUALITY.md` rule 11), while DataFusion 46 pins `arrow` 54.2.x / `parquet` 54.2.x.
  Adding Lance here would either pull a second `arrow` tree (type mismatches
  across `RecordBatch` boundaries) or require a full backend upgrade. Check
  `cargo info lance` metadata and `cargo tree -i arrow` before attempting.
- **Vortex:** Vortex's Rust crates are Arrow-version sensitive in the same way
  (`arrow` / `arrow-array` major alignment, plus `datafusion` compatibility for
  `VortexTableProvider`). Before wiring a Vortex provider into DF46, verify its
  `arrow` dependency resolves to `54.x` (and check IPC/FFI conversion overhead if
  it only bridges via Arrow C Data Interface); otherwise pin a Vortex version
  built against Arrow 54 or run a separate DF backend version.
