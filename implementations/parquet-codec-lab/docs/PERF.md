# PERF — Parquet storage & compression laboratory

All numbers below come from live `compress-bench` runs on this machine (generated directly from the run JSON).

**Dataset:** Parquet input `../lakehouse-sql-node/data`  
**Description:** Re-encoded reference/source Parquet files with identical Arrow schema and max row-group size 1,000,000. category is clustered in blocks in the reference dataset, so the selective category predicate benefits from row-group pruning.  
**Generated (UTC):** 2026-12-28T03:44:07.492132396+00:00  
**Input:** `../lakehouse-sql-node/data` (4 file(s): events_000.parquet, events_001.parquet, events_002.parquet, events_003.parquet, 223.29 MiB on disk)

**Schema:** `id: Int64, ts: Int64, user_id: Utf8, category: Utf8, value: Float64, qty: Int32`

## Methodology & environment

- **Machine:** 8 logical cores available, CPU `Intel Core Processor (Broadwell, no TSX, IBRS)`, 23.5 GiB RAM, OS `linux/x86_64`; binary built in `release` profile (Arrow 54.3 / Parquet 54.3 / DataFusion 46).
- **System 1-minute load average at report end:** `8.77` (host may run other jobs; check concurrent load when comparing runs).
- **Rows per transcode pass:** 6000000 across 4 files (full input dataset, no row cap); transcoder batch size 65536, maximum row-group size 1000000 rows.
- **Write wall time:** measured with `Instant::now()` around creating an empty `<codec>` directory, reading source Parquet through Arrow's reader, encoding/compressing with `ArrowWriter`, and `close()` (footer write + fsync-less file close). Directory is deleted before every repetition. Medians of N timed writes are reported; final repetition's files are retained.
- **Query wall time:** fresh DataFusion `SessionContext` per codec with `ListingTable` registered on the retained directory (registration outside timing). Per workload, 1 untimed warmup run(s) execute first; then **N = 5** timed runs of `ctx.sql(sql).await?.collect().await?` (includes planning + execution + collect). Medians are reported alongside min–max and all raw repetitions.
- **Cache state:** local disk + OS page cache. Because inputs are read and outputs are rewritten N times before querying and warmups run before timed queries, timings reflect warm page-cache scan/decode/plan/execute cost, not cold-storage fetch cost. No S3/object store is involved.
- **Compression ratio:** `uncompressed Parquet file size / codec Parquet file size`, where numerator is the total on-disk bytes of the `uncompressed` codec output produced by the same ArrowWriter settings (per prompt definition). Uncompressed column-chunk payload bytes from Parquet metadata are also tabulated. All files' column-chunk codecs are verified against Parquet footer metadata.
- **Codec setting details:** `lz4_raw` uses `parquet::basic::Compression::LZ4_RAW` (raw LZ4 block format, not deprecated framed/Hadoop `LZ4`); `zstd1` and `zstd9` use `Compression::ZSTD(ZstdLevel::try_new(1/9))`. Parquet file metadata persists only the codec family (`ZSTD`), not the level — zstd9 footers read back as `ZSTD(ZstdLevel(1))`, so footer verification matches codec family while writer properties set the level.
- **Correctness gate during benchmark:** for each codec and each workload, canonicalized result rows must equal the uncompressed baseline exactly (any difference aborts the run). Same determinism check across timed repetitions within a codec.

## Fixed SQL workloads

1. Full-scan aggregate (`group_by`): `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category`
2. Selective predicate (`selective`): `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category` — on the reference generator data, `category` is clustered into blocks, so row-group min/max statistics prune non-matching row groups.

## Results — Parquet input `../lakehouse-sql-node/data`

| Codec | Parquet bytes | Size (MiB) | Ratio vs uncompressed | Column uncompressed (MiB) | Write median ms (min–max) | Group-by median ms | Selective median ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| `uncompressed` | 234210066 | 223.36 | 1.000× | 223.30 | 4730.7 (2499.7–12798.9) | 65.5 | 34.5 |
| `snappy` | 141835292 | 135.26 | 1.651× | 223.30 | 3292.6 (3202.4–3612.0) | 99.3 | 32.7 |
| `lz4_raw` | 139101060 | 132.66 | 1.684× | 223.30 | 3937.8 (2968.4–7769.2) | 106.0 | 42.1 |
| `zstd1` | 89285383 | 85.15 | 2.623× | 223.30 | 3578.1 (3462.6–4123.2) | 92.3 | 34.2 |
| `zstd9` | 88381508 | 84.29 | 2.650× | 223.30 | 12257.9 (11361.2–12694.1) | 81.5 | 37.7 |

Query latency spread and row counts:

| Codec | Group-by ms (min–max, N runs) | Group-by rows | Selective ms (min–max, N runs) | Selective rows |
|---|---|---:|---|---:|
| `uncompressed` | 65.5 (61.5–75.7) | 6 | 34.5 (32.1–35.2) | 1 |
| `snappy` | 99.3 (79.3–108.1) | 6 | 32.7 (32.0–35.7) | 1 |
| `lz4_raw` | 106.0 (89.0–163.2) | 6 | 42.1 (36.4–49.6) | 1 |
| `zstd1` | 92.3 (87.1–162.3) | 6 | 34.2 (26.4–53.8) | 1 |
| `zstd9` | 81.5 (66.9–96.6) | 6 | 37.7 (36.1–43.6) | 1 |

Exact-match verification: all codecs returned byte-identical canonical rows to the `uncompressed` baseline (strings cast from Utf8View/Dictionary to Utf8, rows sorted). Sample of verified baseline results:

- `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category` (6 rows total):
  - `[cat-0`, `50480569`, `1000000]`
  - `[cat-1`, `50541685`, `1000000]`
  - `[cat-2`, `50547905`, `1000000]`
  - `[cat-3`, `50474087`, `1000000]`
  - `[cat-4`, `50492253`, `1000000]`
  - `[cat-5`, `50537218`, `1000000]`
- `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category` (1 rows total):
  - `[cat-3`, `50474087`, `1000000]`

<details><summary>Raw timed repetitions (milliseconds)</summary>

- `uncompressed` write: [7994.7, 12798.9, 4730.7, 2499.7, 2653.2]; group-by: [62.6, 75.7, 65.5, 70.6, 61.5]; selective: [32.1, 34.5, 33.6, 35.0, 35.2]; mean warmup ms: group-by 102.1, selective 32.3
- `snappy` write: [3612.0, 3202.4, 3221.1, 3292.6, 3463.5]; group-by: [99.3, 79.3, 103.6, 82.5, 108.1]; selective: [32.0, 32.2, 32.7, 34.4, 35.7]; mean warmup ms: group-by 119.5, selective 46.9
- `lz4_raw` write: [5535.0, 3937.8, 7769.2, 3741.9, 2968.4]; group-by: [89.0, 106.0, 163.2, 151.4, 102.7]; selective: [49.6, 39.6, 42.1, 49.0, 36.4]; mean warmup ms: group-by 85.4, selective 47.2
- `zstd1` write: [3578.1, 3462.6, 4123.2, 3763.6, 3496.7]; group-by: [95.2, 90.2, 162.3, 87.1, 92.3]; selective: [31.9, 26.4, 38.0, 53.8, 34.2]; mean warmup ms: group-by 105.5, selective 37.1
- `zstd9` write: [12257.9, 12440.0, 12694.1, 11361.2, 11463.5]; group-by: [91.4, 81.5, 76.0, 66.9, 96.6]; selective: [36.1, 43.6, 43.1, 37.7, 37.3]; mean warmup ms: group-by 81.2, selective 40.7

</details>

---

## Synthetic / additional dataset: synthetic repeating (1000000 rows, 4 files)

**Dataset:** synthetic repeating (1000000 rows, 4 files)  
**Description:** user_id drawn from 8 fixed long repeated phrases (skewed); category from 6 values; timestamps rounded to whole seconds  
**Generated (UTC):** 2026-12-28T03:44:27.657976815+00:00  
**Input:** `target/codec-bench-synth-repeating/source-repeating` (4 file(s): events_000.parquet, events_001.parquet, events_002.parquet, events_003.parquet, 15.61 MiB on disk)

**Schema:** `id: Int64, ts: Int64, user_id: Utf8, category: Utf8, value: Float64, qty: Int32`

Rows per transcode: **1000000**; timed repetitions **N = 5**, untimed warmups per workload **1**; machine: 8 cores, build profile `release`.

Fixed workloads:
- Group-by: `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category`
- Selective: `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category`

| Codec | Parquet bytes | Size (MiB) | Ratio vs uncompressed | Column uncompressed (MiB) | Write median ms (min–max) | Group-by median ms | Selective median ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| `uncompressed` | 16364038 | 15.61 | 1.000× | 15.58 | 501.3 (482.9–563.0) | 27.3 | 19.4 |
| `snappy` | 10402150 | 9.92 | 1.573× | 15.58 | 520.2 (488.5–525.6) | 36.0 | 29.0 |
| `lz4_raw` | 10382842 | 9.90 | 1.576× | 15.58 | 537.2 (508.8–570.2) | 32.2 | 27.5 |
| `zstd1` | 6044846 | 5.76 | 2.707× | 15.58 | 583.1 (566.3–606.1) | 37.2 | 48.1 |
| `zstd9` | 6077632 | 5.80 | 2.693× | 15.58 | 1312.0 (1260.0–1357.8) | 35.2 | 30.3 |

Query latency spread and row counts:

| Codec | Group-by ms (min–max, N runs) | Group-by rows | Selective ms (min–max, N runs) | Selective rows |
|---|---|---:|---|---:|
| `uncompressed` | 27.3 (22.5–40.6) | 6 | 19.4 (17.7–27.8) | 1 |
| `snappy` | 36.0 (28.1–39.1) | 6 | 29.0 (28.0–30.7) | 1 |
| `lz4_raw` | 32.2 (25.9–33.8) | 6 | 27.5 (25.1–31.4) | 1 |
| `zstd1` | 37.2 (34.5–42.6) | 6 | 48.1 (35.7–55.9) | 1 |
| `zstd9` | 35.2 (30.3–46.8) | 6 | 30.3 (29.6–36.4) | 1 |

Exact-match verification: all codecs returned byte-identical canonical rows to the `uncompressed` baseline (strings cast from Utf8View/Dictionary to Utf8, rows sorted). Sample of verified baseline results:

- `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category` (6 rows total):
  - `[cat-0`, `1748635`, `166675]`
  - `[cat-1`, `1748839`, `166469]`
  - `[cat-2`, `1753988`, `166865]`
  - `[cat-3`, `1755504`, `167264]`
  - `[cat-4`, `1750589`, `166385]`
  - `[cat-5`, `1746758`, `166342]`
- `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category` (1 rows total):
  - `[cat-3`, `1755504`, `167264]`

<details><summary>Raw timed repetitions (milliseconds)</summary>

- `uncompressed` write: [563.0, 523.5, 501.3, 482.9, 486.7]; group-by: [40.6, 31.0, 24.8, 22.5, 27.3]; selective: [27.8, 21.7, 18.2, 19.4, 17.7]; mean warmup ms: group-by 44.4, selective 24.4
- `snappy` write: [525.6, 524.2, 488.5, 490.4, 520.2]; group-by: [36.0, 39.1, 37.0, 33.5, 28.1]; selective: [29.5, 28.8, 29.0, 30.7, 28.0]; mean warmup ms: group-by 39.1, selective 33.0
- `lz4_raw` write: [570.2, 537.2, 516.6, 508.8, 538.5]; group-by: [29.8, 33.8, 32.2, 25.9, 32.2]; selective: [28.2, 27.5, 31.4, 26.3, 25.1]; mean warmup ms: group-by 28.4, selective 30.7
- `zstd1` write: [583.1, 566.3, 595.1, 606.1, 583.0]; group-by: [40.1, 35.3, 37.2, 42.6, 34.5]; selective: [35.7, 44.6, 55.9, 48.1, 54.2]; mean warmup ms: group-by 37.9, selective 37.5
- `zstd9` write: [1357.8, 1260.0, 1317.8, 1279.3, 1312.0]; group-by: [46.8, 39.6, 31.7, 35.2, 30.3]; selective: [30.3, 30.3, 36.4, 29.6, 34.4]; mean warmup ms: group-by 37.2, selective 37.4

</details>

---

## Synthetic / additional dataset: synthetic high_entropy (1000000 rows, 4 files)

**Dataset:** synthetic high_entropy (1000000 rows, 4 files)  
**Description:** user_id random 24-char alphanumeric per row; category uniform over 6 values; timestamps random over a year in milliseconds  
**Generated (UTC):** 2026-12-28T03:45:04.569306589+00:00  
**Input:** `target/codec-bench-synth-high/source-high_entropy` (4 file(s): events_000.parquet, events_001.parquet, events_002.parquet, events_003.parquet, 54.55 MiB on disk)

**Schema:** `id: Int64, ts: Int64, user_id: Utf8, category: Utf8, value: Float64, qty: Int32`

Rows per transcode: **1000000**; timed repetitions **N = 5**, untimed warmups per workload **1**; machine: 8 cores, build profile `release`.

Fixed workloads:
- Group-by: `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category`
- Selective: `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category`

| Codec | Parquet bytes | Size (MiB) | Ratio vs uncompressed | Column uncompressed (MiB) | Write median ms (min–max) | Group-by median ms | Selective median ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| `uncompressed` | 57195300 | 54.55 | 1.000× | 54.53 | 675.0 (584.8–785.3) | 33.3 | 25.0 |
| `snappy` | 50388121 | 48.05 | 1.135× | 54.53 | 765.6 (738.2–851.7) | 26.2 | 22.0 |
| `lz4_raw` | 51759801 | 49.36 | 1.105× | 54.53 | 907.4 (800.4–956.1) | 25.4 | 22.4 |
| `zstd1` | 39063851 | 37.25 | 1.464× | 54.53 | 902.0 (831.0–931.0) | 28.8 | 22.8 |
| `zstd9` | 37163192 | 35.44 | 1.539× | 54.53 | 3599.6 (3423.4–3722.1) | 28.7 | 24.7 |

Query latency spread and row counts:

| Codec | Group-by ms (min–max, N runs) | Group-by rows | Selective ms (min–max, N runs) | Selective rows |
|---|---|---:|---|---:|
| `uncompressed` | 33.3 (25.7–34.2) | 6 | 25.0 (23.9–26.3) | 1 |
| `snappy` | 26.2 (24.0–36.8) | 6 | 22.0 (19.2–27.1) | 1 |
| `lz4_raw` | 25.4 (19.9–37.9) | 6 | 22.4 (17.8–23.0) | 1 |
| `zstd1` | 28.8 (26.3–36.7) | 6 | 22.8 (21.0–32.9) | 1 |
| `zstd9` | 28.7 (24.8–36.7) | 6 | 24.7 (21.5–31.7) | 1 |

Exact-match verification: all codecs returned byte-identical canonical rows to the `uncompressed` baseline (strings cast from Utf8View/Dictionary to Utf8, rows sorted). Sample of verified baseline results:

- `SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category` (6 rows total):
  - `[cat-0`, `83137966`, `166146]`
  - `[cat-1`, `83655662`, `166666]`
  - `[cat-2`, `83245508`, `166686]`
  - `[cat-3`, `83698451`, `166984]`
  - `[cat-4`, `83664425`, `166674]`
  - `[cat-5`, `83565300`, `166844]`
- `SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'cat-3' GROUP BY category` (1 rows total):
  - `[cat-3`, `83698451`, `166984]`

<details><summary>Raw timed repetitions (milliseconds)</summary>

- `uncompressed` write: [783.5, 584.8, 616.9, 785.3, 675.0]; group-by: [33.7, 33.3, 34.2, 27.0, 25.7]; selective: [23.9, 26.3, 25.7, 24.9, 25.0]; mean warmup ms: group-by 40.8, selective 19.9
- `snappy` write: [850.7, 738.2, 765.6, 851.7, 754.7]; group-by: [36.8, 26.2, 27.7, 24.0, 24.2]; selective: [19.2, 21.7, 25.2, 22.0, 27.1]; mean warmup ms: group-by 39.1, selective 21.4
- `lz4_raw` write: [911.7, 849.2, 907.4, 956.1, 800.4]; group-by: [35.6, 37.9, 24.9, 19.9, 25.4]; selective: [17.8, 23.0, 22.5, 22.4, 19.5]; mean warmup ms: group-by 27.1, selective 30.2
- `zstd1` write: [910.6, 902.0, 831.0, 831.0, 931.0]; group-by: [36.7, 28.8, 26.3, 31.7, 26.3]; selective: [21.5, 32.9, 22.8, 25.2, 21.0]; mean warmup ms: group-by 29.4, selective 25.0
- `zstd9` write: [3465.8, 3423.4, 3719.1, 3722.1, 3599.6]; group-by: [36.7, 28.7, 24.8, 28.7, 31.4]; selective: [21.5, 26.6, 31.7, 24.7, 21.6]; mean warmup ms: group-by 41.5, selective 21.7

</details>


<!-- LIVE_CLI_PROOF -->

## Live CLI process verification (`query --codec`)

After `compress-bench`, five separate OS processes ran the release binary against `target/codec-bench-reference`:

```bash
./target/release/parquet-codec-lab query --codec <codec> --data-dir target/codec-bench-reference --sql "SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category ORDER BY category" --repeat 5
```

Each invocation verified Parquet footer codec family metadata before running 1 untimed warmup + 5 timed queries. All five pretty-printed result tables matched the `uncompressed` output **byte-for-byte** (exact-match assertion in the verification script passed).

Per-process timing summaries:

```text
codec=uncompressed dir=target/codec-bench-reference/uncompressed verified_files=4 warmup=95.26 ms median=77.79 ms repeat=5
codec=snappy dir=target/codec-bench-reference/snappy verified_files=4 warmup=77.14 ms median=77.82 ms repeat=5
codec=lz4_raw dir=target/codec-bench-reference/lz4_raw verified_files=4 warmup=118.56 ms median=77.53 ms repeat=5
codec=zstd1 dir=target/codec-bench-reference/zstd1 verified_files=4 warmup=104.34 ms median=67.02 ms repeat=5
codec=zstd9 dir=target/codec-bench-reference/zstd9 verified_files=4 warmup=102.87 ms median=72.08 ms repeat=5
```

Identical pretty-printed result across all five codecs:

```text
+----------+-----------------+----------+
| category | sum(events.qty) | count(*) |
+----------+-----------------+----------+
| cat-0    | 50480569        | 1000000  |
| cat-1    | 50541685        | 1000000  |
| cat-2    | 50547905        | 1000000  |
| cat-3    | 50474087        | 1000000  |
| cat-4    | 50492253        | 1000000  |
| cat-5    | 50537218        | 1000000  |
+----------+-----------------+----------+
```
