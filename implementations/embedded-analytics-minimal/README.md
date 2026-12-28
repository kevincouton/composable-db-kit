# embedded-analytics-minimal

SQL analytics inside your application — the DuckDB-shaped taste, in the smallest
possible form. A thin library over Apache DataFusion: register a local Parquet
file, run SQL, get Arrow `RecordBatch`es back. The whole public API is three
method calls.

## When to choose this

Per the `embedded-analytics` archetype in `blueprints/archetypes.json`:

- You want SQL/DuckDB-like querying embedded in an existing app or CLI.
- Data lives in local files (Parquet, CSV, JSON) or a local cache.
- Single process, single user, low operational overhead.

**When not to choose this:** multiple concurrent writers or network clients;
data already in a shared object store that many tools must read (use
`lakehouse-sql-node`); transactions on mutable data (use SQLite/DuckDB).

## Usage

```rust,no_run
use embedded_analytics_minimal::Analytics;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let analytics = Analytics::new();                                  // 1
    analytics.register_parquet("events", "./events.parquet").await?;   // 2
    let batches = analytics
        .sql("SELECT category, COUNT(*) AS n FROM events GROUP BY category")
        .await?;                                                       // 3
    println!("{} result batches", batches.len());
    Ok(())
}
```

Or from the shell with the bundled example (prints rows with Arrow's pretty
printer):

```sh
cargo run --example query -- ./events.parquet \
    "SELECT category, COUNT(*) AS n FROM events GROUP BY category ORDER BY category"
```

## What is deliberately absent

Minimalism is the taste here. Each of these is a deliberate omission, not a
missing feature:

- **No server, no daemon** — the engine runs in your process and dies with it.
- **No wire protocol** — nothing to connect to; call the library.
- **No object store / S3 support** — `register_parquet` takes plain local
  filesystem paths; there is no `object_store` dependency.
- **No table format** (Iceberg/Delta) — Parquet files directly.
- **No tracing/OTel instrumentation.** `#[instrument]`-style spans would pull
  in `tracing` + a subscriber (and the lakehouse-node ships an OTel feature
  for exactly that). Here the point is that the whole thing is ~40 lines of
  library code; add instrumentation at the application boundary if you want
  spans — one `tracing` dep in *your* app covers everything below it.
- **No error-type ceremony** — `anyhow::Result` at the boundary, matching the
  "typed errors land with the first real library error type" kit convention.
- **No config surface** — plain `SessionContext::new()`. When you outgrow it,
  `Analytics::context()` exposes the inner `SessionContext` so you can layer
  on configs, custom table providers, CSV/JSON registration, etc.

## Layout

```
src/lib.rs          Analytics: new / register_parquet / sql (+ context escape hatch)
examples/query.rs   CLI: query <parquet-path> <sql>
tests/group_by.rs   builds a 100k-row fixture in a temp dir, asserts exact GROUP BY counts
```

Deps: `datafusion 46`, `tokio`, `anyhow`. Dev-deps (fixture only): `arrow 56`,
`parquet 56`, `tempfile`. MSRV 1.80.

Note: DataFusion 46 carries its own `arrow` 54 internally (re-exported as
`datafusion::arrow`), so the dev-dep `arrow 56` and DataFusion's `arrow` are
two different crates in the dependency graph. The fixture is written with
`arrow 56`; query results are asserted with `datafusion::arrow` types. The
test in `tests/group_by.rs` shows the split explicitly.

## Gates

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
