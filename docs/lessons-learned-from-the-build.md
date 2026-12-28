# Lessons learned from building a dozen database variants in parallel

Written 2026-12-23 after three waves of parallel builder agents produced
implementations across `implementations/`. This is the retrospective:
what broke, what worked, and what changed in the kit's documents and process
because of it.

## 1. The headline numbers (why process mattered more than models)

- First brief style ("study the reference, verify APIs, build"): five agents
  timed out at two hours having written **zero files** to the server, and
  resumes failed twice with opaque transport errors. Time went to API
  exploration, and nothing landed early.
- Second brief style (mandatory **30-minute compiling-skeleton checkpoint on
  the server**, copy a reference impl first, write code directly on the server
  via heredocs, `QUALITY.md` read-first, `scripts/quality-gate.sh` as the gate):
  `cli-repl` and `ai-vector-db` finished cleanly in ~30 minutes each, and
  `federation-proxy` — given its exact compiler error list — finished in 14
  minutes with a proven RLS-enforcing pgwire demo.

Takeaway: **shrink the time-to-first-compiling-artifact, not the plan.**

## 2. The failure modes that kept repeating (and the fixes)

| Failure | How many impls it hit | Root cause | Fix (now encoded in `QUALITY.md` / this doc) |
|---|---|---|---|
| Dual arrow/parquet trees (E0308) | pgwire, avro-over-http, embedded (arrow 56), cached-node | `cargo add` picks latest (`arrow 56`, `parquet 56`) while DataFusion 46 pins `arrow 54.2.x` / `parquet 54.2.x`. Fresh `Cargo.lock` resolution hides the duplicate until `ArrowWriter::try_new` | Hard rule: direct deps say `"54"`; verify with `cargo tree -i arrow_schema` before building |
| `Utf8View` / dictionary strings fail tests or wire encoders | http-json, streaming-hybrid, pgwire, avro, cli-repl | DataFusion 46 emits `StringViewArray` for Parquet strings and `Dictionary(Int32, Utf8)` for GROUP BY keys; SQL identifiers are lowercased | Canonicalize with `arrow::compute::cast(col, &DataType::Utf8)` at boundaries; never assume `Utf8` |
| Parallel-test temp-dir races (`NotFound` mid-test) | pgwire, avro | Tests in one binary share a PID; a PID-only path lets one test `remove_dir_all` another's fixture mid-write | Per-call counter in temp dir names (or `tempfile::tempdir()`) |
| Loopback test connect timeout with nothing listening in app logs | pgwire (cost ~45 min of debugging) | `#[tokio::test]` current-thread runtime + synchronous `psql` call blocks the only worker thread; kernel TCP backlog accepts SYN so listener looks alive while app never accepts | `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]` for any test driving an external client |
| Losing server edits / stale local overwrites | local-htap, federation | Agents wrote files in a local Mac workspace and rsynced; local staging drifted from server state; resume timed out mid-flight | Write directly on the server (heredocs / ssh) or rsync every edit immediately; no local working copies left behind |
| `pkill -f` killing the agent's own SSH session (exit 255) | federation, plus parent debugging | `pkill -f "x serve"` matches the remote bash `-c` command line containing that string | Bracket trick: `pkill -f "name [s]erve"`; or store PIDs and kill by PID |

## 3. DataFusion 46 / ecosystem facts discovered the hard way

- **`FILTER (WHERE ...)` is rejected** by DataFusion 46's sqlparser 0.54
  (`Expected end of statement, found: (`). Use `SUM(CASE WHEN cond THEN 1 ELSE 0 END)`.
- **`information_schema` and `SHOW TABLES` are disabled by default** — query
  the default catalog via the `CatalogProvider` API instead.
- **`register_table` errors if the table already exists** — call
  `deregister_table` before re-registering snapshots.
- **`ScalarValue::List` / `FixedSizeList` are single-field variants**
  (`Arc<ListArray>`), not `(array, size)` tuples from older docs.
- **`arrow-flight` must be 54.3.1 with feature `flight-sql-experimental`** to
  share DataFusion 46's arrow tree; flight-sql's service trait has
  `get_flight_info_sql_info` + `do_get_sql_info` (not `get_schema_statement`),
  and `register_sql_info` is a required no-op; `prettyprint` (not `pretty-print`)
  is arrow 54's pretty feature.
- **`pgwire` 0.28 vs 0.29**: `PlaceholderExtendedQueryHandler` panics
  (`unimplemented!()`) — implement extended handlers explicitly to return an
  honest error. Loopback tests need `multi_thread` flavor. `DataRow` stream
  items must be wrapped in `Ok(...)`.
- **`tower` `ConcurrencyLimit` queues rather than shedding** — combine with
  `LoadShed` when you want 503s under burst. `TimeoutLayer::new` is deprecated
  in favor of `with_status_code`.
- **`SessionConfig` has no `with_memory_pool`** — configure memory pools via
  `RuntimeEnvBuilder`.
- **lance is not compatible with DataFusion 46 today**: every current lance
  release (≥10.0) requires `arrow ^58` and `datafusion ^54`. Choosing a storage
  engine before checking its arrow version would have cost days.
- **AvroFormat empty-projection bug**: `COUNT(*)` over an Avro-backed table
  fails with `expected 0 cols but got N` (documented, ignored with a reason).
- **Sqlparser 0.54 AST changes**: `Query.order_by: Option<OrderBy>`,
  `Expr::Nested` (not `Parenthesized`), visitor traits re-exported flat at
  `sqlparser::ast::`, `Parser::parse_sql_expr` replaced by
  `Parser::new(dialect).try_with_sql()?.parse_expr()`, new `TableFactor`
  variants (`Pivot`, `Unpivot`, `MatchRecognize`, `UNNEST`, `JsonTable`) that
  break exhaustive matches.

## 4. Storage, compression, and transport — what this expansion is for

The original variants covered query engines and wire protocols. The next
wave adds two axes the owner asked for explicitly:

1. **Storage & compression**: `parquet-codec-lab` measures Parquet codecs
   (uncompressed, snappy, lz4, zstd-1, zstd-9) on compression ratio, write
   cost, and query latency — because "S3 is cheap" hides both GET byte
   volume (you pay for compressed bytes read) and decompression CPU. A
   format shootout (`storage-format-lab`: Parquet vs Avro OCF vs Arrow IPC,
   plus Vortex if its arrow dependency matches) complements codec choice
   with layout choice: columnar (Parquet/Vortex) vs row/columnar-IPC vs
   record-oriented (Avro). Rule of thumb to validate with measurements:
   compression buys bytes-on-wire and bytes-in-cache at decompression CPU
   cost; columnar formats win when you scan few columns of many rows; row
   formats win for wide single-row lookups and streaming ingestion.
2. **Transport & connection**: `transport-protocol-lab` compares HTTP/1.1
   (keep-alive vs chunked streaming), HTTP/2 (multiplexed streams over one
   connection), and HTTP/3 over QUIC (UDP, 1-RTT handshake, 0-RTT session
   resumption, stream independence). The honest expectations to test
   against:
   - HTTP/1.1 keep-alive amortizes TCP setup but head-of-line blocks
     concurrent queries on one connection (so concurrency needs pools).
   - HTTP/2 multiplexes streams on one TCP connection, removing connection
     count pressure, but TCP-level loss still stalls all streams (TCP HoL).
   - HTTP/3/QUIC removes cross-stream loss stalls and enables faster
     reconnection (0-RTT) plus better mobile/NAT behavior — at the cost of
     UDP handling, more complex congestion control, and higher per-packet
     CPU at very small message sizes.
   - Serialization choice (JSON vs Arrow IPC) usually dominates transport
     choice for columnar payloads — measure both before blaming TCP.

## 5. Process improvements adopted

1. **`QUALITY.md` as a mandatory read-first document** for every builder
   agent (10 versioned rules) — replacing long bespoke briefs.
2. **`scripts/quality-gate.sh`** — one command runs fmt, clippy `-D warnings`,
   network-free tests, and `cargo doc` for one or all impls. `proven` now
   additionally requires a non-empty `docs/PERF.md` and a valid manifest
   fragment.
3. **30-minute skeleton checkpoint + write-on-server rule** in briefs; small
   incremental compiles instead of one big-bang build at the end.
4. **Pinned version template, not "pick versions"**: new briefs provide exact
   dep versions; the parent verifies `cargo tree` for duplicate
   `arrow_schema` / `parquet` before merging (see catalog compat table below).
5. **Manifest fragments per implementation** (`<id>.manifest.fragment.json`)
   so 4–5 parallel agents never write `implementations/manifest.json`;
   `scripts/merge_manifest.py` merges fragments into manifest entries by `id`
   (adds new ids from a directory scan fallback) and validates the schema.
6. **Parent independent verification**: every agent's claimed gates get
   spot-checked by the parent (`cargo test`, clippy, fmt) before the manifest
   records `"proven"` — agent reports are inputs, not proof.

## 6. Version compatibility reference (DataFusion 46 baseline)

| Crate | Must align with DataFusion 46 | Verified note |
|---|---|---|
| `arrow` / `parquet` | `54` (`54.2.x`–`54.3.1` family) | `56` builds a second crate tree → E0308 |
| `sqlparser` | `0.54` (feature `visitor` for AST rewrites) | Match `cargo tree | grep sqlparser` |
| `arrow-flight` | `54.3.1` + `flight-sql-experimental` | `56` forces a bridge |
| `object_store` | `0.11` (`aws` for S3) | `register_object_store` returns `Option` |
| `apache-avro` | `0.17` | Same major as DF46's `avro` feature |
| `pgwire` | `0.28` or `0.29` (both proven here) | Different trait bounds in 0.28 (`ClientPortalStore`) |
| `lance` | **incompatible** (needs arrow 58+ / df 54+) | Re-check on DataFusion upgrades |
| `quinn` / `h3` | arrow-agnostic (`quinn 0.11` ↔ rustls `0.23`) | Self-signed certs via `rcgen` matching rustls format |


## Post-retrospective addendum: storage, codec & transport labs (2026-12-28)

The three final labs (`parquet-codec-lab`, `storage-format-lab`, `transport-protocol-lab`) all reached
`proven` and passed independent fmt/clippy/test re-runs. They produced a second set of durable lessons:

1. **Compression codec is a workload decision, not a default.** On 6M reference rows (223.36 MiB uncompressed):
   `zstd1` reached 2.623x compression (85.14 MiB) in 3578 ms median write, while `zstd9` gained almost nothing
   in size (2.650x, 84.29 MiB) for 3.4x slower writes (12,258 ms). Dictionary encoding also runs *before*
   compression, so low-cardinality strings compress similarly across codecs; test high-entropy columns
   separately before paying for higher zstd levels.
2. **Row formats vs columnar formats is a ~200x query penalty, not a constant factor.**
   In `storage-format-lab` (2M rows), Parquet zstd projected `SUM` ran in 31.9 ms vs Avro deflate at 3451 ms
   (36.36 MiB vs Parquet's 29.62 MiB). Snappy wrote faster (16.6 ms SUM, 46.02 MiB) — compression trade-offs
   differ per metric (write throughput vs scan CPU vs storage footprint).
3. **Caching layers do not speed up metadata-only reads.** `lakehouse-cached-node` measured 5x faster warm
   reads on byte-heavy predicates (98.7 ms -> 19.3 ms) but slight *overhead* on footer-only `COUNT(*)`, which
   touches almost no data pages. Benchmark with your real query mix, never with COUNT(*) alone.
4. **QUIC 0-RTT has sharp rustls/quinn edges.** (a) Custom `Ticketer` disables 0-RTT — rustls needs its default
   stateful ticket cache (`ServerSessionMemoryCache` + `max_early_data_size = u32::MAX`). (b) On the server,
   calling `Connecting::into_0rtt()` stalled h3 for curl 1-RTT clients; plain `connecting.await` works while
   quinn buffers/delivers 0-RTT streams. (c) Client tickets are single-use — mint a fresh ticket per 0-RTT test.
5. **Loopback TCP beats QUIC on bulk throughput; QUIC wins on lossy/remote links and TTFB.** On loopback,
   large buffered Arrow responses measured h1 575.6 MB/s, h2 380.1 MB/s, h3 153.0 MB/s — yet tiny concurrent
   requests favored h3 (conc=16 TTFB: h1 10.09 ms, h2 8.43 ms, h3 7.33 ms). Also Arrow IPC beat JSON by
   ~2.4-4.3x throughput on identical payloads. Publish negative results for your target protocol too.
6. **Measurement hygiene on shared hosts.** Concurrent release builds inflated write-time spreads (loadavg 8.77);
   recording min-max, medians of N>=5, load average, and untimed warmups into `docs/PERF.md` kept results honest
   and auditable rather than cherry-picked.


## Supply-chain gate addendum: cargo-deny across all 15 crates (2026-12-28)

Running `cargo-deny 0.19.9` for the first time across the 15 proven crates initially
failed **all 15** — proof that clippy-clean code is not the same as supply-chain-clean:

- **One permissive license gap:** `CC0-1.0` (`tiny-keccak` via `ahash` -> Arrow) and
  `0BSD` (`varint-rs` via `fjall`), plus `CDLA-Permissive-2.0` (`webpki-root-certs` via
  rustls/quinn). All three are permissive OSI/public-domain licenses and belong in the
  explicit allowlist rather than being left implicit.
- **Four unpatchable transitive advisories under DataFusion 46 pins** (kept denied by
  default, narrowly ignored in `implementations/deny.toml` with documented mitigations
  and exit conditions):
  1. `thrift 0.17.0` (RUSTSEC-2026-0435 / CVE-2026-43868, unbounded `read_bytes` alloc)
     — `parquet` pins `thrift = "0.17"`, patched only in `>=0.23.0`. Mitigation: used
     solely for Parquet footer/header decoding, never a network Thrift listener.
  2. `quick-xml 0.37.5` (RUSTSEC-2026-0194 / 0195, XML DoS) — `object_store 0.11.2`
     pins `^0.37`, patched in `>=0.41.0`. Mitigation: parses only XML responses from
     the operator-configured S3 endpoint, never attacker-supplied request XML.
  3. `parquet 56.2.1` (RUSTSEC-2026-0595, bloom filters written unencrypted when
     Parquet modular encryption is enabled) — 56.x line EOL (patched from >=57.3.3;
     54.x unaffected). Mitigation: grep-verified zero Parquet encryption usage in
     `implementations/*/src`.
  4. `chrono 0.4.46` (RUSTSEC-2026-0543, unmaintained flag; all versions affected).
     Kept `unmaintained = "workspace"` active so any *other* unmaintained direct
     dependency fails; ignored only this ID (same precedent as `/root/ops`).
- **Lockfiles were clean of fixable vulns:** every flagged advisory required a
  major-version upgrade outside our pinned DataFusion 46 / Arrow 54-56 / object_store
  0.11 constraints, so targeted `cargo update -p` could not resolve them (verified
  against `Cargo.toml` semver ranges and `cargo tree -i`).
- **Gate was negative-tested:** removing one ignore makes `scripts/deny-gate.sh`
  exit 1. cargo-deny 0.19 CLI gotchas recorded: `--config` goes after `check` (while
  `--manifest-path` goes before), the `vulnerability`/`unsound`/`yanked` config keys
  were removed (defaults are deny), `unmaintained` takes a scope enum
  (`all`/`workspace`/`transitive`/`none`), and it is invoked per crate via
  `--manifest-path` with a shared `--config`.

---

## 5. Addendum — 2026-12-28 (14 more variants, supply-chain gate, storage & transport labs)

The wave that took `implementations/` from a handful of proofs to 15 proven crates plus
`parquet-codec-lab`, `storage-format-lab`, and `transport-protocol-lab` (HTTP/1.1 vs HTTP/2 vs
HTTP/3 over QUIC) mostly *confirmed* section 2 — and added four new lessons:

1. **Toolchain drift on the server vs CI is a real reproducibility bug.** Server rustfmt/clippy
   and GitHub runner stable drifted far enough to disagree on formatting, causing CI failures on
   code that passed locally. Pinning `dtolnay/rust-toolchain` to exact version `1.100.1` in
   `.github/workflows/implementations.yml` (commit `e68f1d4`) made local and CI formatting match.
   Same principle as locking crate versions: pin your linter, not just your dependencies.
2. **cargo-deny moved `--config` between 0.19 and 0.20+ — a classic false fix.** On myserver,
   cargo-deny is `0.22.3`, where `--config` and `--offline` are global flags before `check`.
   CI pins `cargo-deny@0.19.9`, where `check -c <path>` is required and global `-c` means
   `--color`. An uncommitted local edit that switched the script to the 0.22 syntax made local
   pass and would have broken CI (and vice versa). `scripts/deny-gate.sh` now parses
   `cargo deny --version` and branches on `<0.20` vs `>=0.20` — tested green on all 15 crates
   against *both* real binaries before committing. Never "fix" a CLI flag without testing the
   exact version CI runs.
3. **Temp-dir races still slip into new tests.** `http-json-api` passed on one run and hit
   parallel fixture collisions on another; commit `e68f1d4` isolated its test temp dirs and
   touched up test/runtime edge cases in `lakehouse-sql-node` and `streaming-hybrid`.
   Tempdir uniqueness belongs in the skeleton template, not left to each builder to remember.
4. **Supply-chain ignores are a maintenance liability, not a one-time checkbox.** `cargo-deny`
   emits `advisory-not-detected` warnings when an ignored advisory no longer matches any crate
   (e.g. after a lockfile refresh). Keep those warnings visible in review and prune stale
   ignore IDs; every ignore in `implementations/deny.toml` has a written mitigation and exit
   condition so future bumps know what to re-check.
5. **CI path filters hid the Python and catalog half of the repo.** Until 2026-12-28,
   `implementations.yml` only triggered on `implementations/**`, so edits to `cli/dbcompose.py`,
   `catalog/components.json`, or `blueprints/archetypes.json` could merge with zero CI runs.
   Added `.github/workflows/kit-tests.yml` (check name `kit-tests`) to run the 39 Python tests,
   verify `docs/data.json` and `llms.txt` are regenerated and not drifted, and parse all JSON-LD
   blocks in `docs/index.html`. Also: the Pages site itself drifted for 10 days because nobody
   re-ran `tools/generate_site.py` after adding implementations — deriving the site from all
   three JSON sources fixes the root cause.
6. **Dependabot security PRs split version-locked families, and default-feature CI hides it.** A
   security alert on `opentelemetry_sdk <=0.32.0` produced a PR bumping only `opentelemetry_sdk`
   to `0.32` while `opentelemetry`, `opentelemetry-otlp` stayed on `0.28` and
   `tracing-opentelemetry` on `0.29` (which itself requires `opentelemetry_sdk ^0.28`). Because
   all OpenTelemetry deps sit behind the optional `otel` feature, default `cargo test` and
   `clippy` passed 16/16 checks — but `cargo check --features otel` failed with `PreSampledTracer`
   type-mismatch errors and an extra `opentelemetry_sdk 0.28.0` still in `Cargo.lock` (so the
   alert stayed open after merge). Fixed by aligning the whole family
   (`opentelemetry* = 0.32`, `tracing-opentelemetry = 0.33`) across all four `otel` crates and
   porting `observability.rs` to the 0.32 builder API (`SpanExporter::builder().with_tonic()`,
   `SdkTracerProvider`, `WithTonicConfig`). Prevention now encoded: `cargo check --all-targets
   --all-features` in CI + `quality-gate.sh`, OpenTelemetry security grouping in
   `dependabot.yml`, and `AGENTS.md` rule 8.

## Addendum (2026-12-28): `distributed-analytics` / Ballista 46 reference variant

Two non-obvious Ballista 46 behaviors surfaced while proving `ballista-distributed-sql` with a real
multi-process cluster (1 scheduler + 2 executors over loopback):

1. **Default scheduling policy is `PullStaged`, not push registration.** Code reading only
   `executor_server::startup` looks for the `Executor registration succeed` log line — but that path
   runs only when `TaskSchedulingPolicy::PushStaged` is selected. Under default `PullStaged`, executors
   run `execution_loop::poll_loop` (`poll_work` RPCs) and never emit that line. Readiness checks must
   use pull-mode signals (executor Flight server bound + a real remote query over the dataset).
2. **Tokio's default 2 MiB worker stacks overflow on multi-column Ballista plans.** A trivial
   `SELECT COUNT(*)` succeeded, then a 2-column `GROUP BY` aborted the scheduler process with
   `thread 'tokio-rt-worker' has overflowed its stack` (surfacing client-side only as gRPC
   `ConnectionReset`). Ballista's official `ballista-scheduler` binary explicitly builds its Tokio
   runtime with `thread_stack_size(32 * 1024 * 1024)`; any embedded or custom-binary Ballista
   deployment must do the same for both scheduler and test runtimes.
