//! Criterion benchmark suite: positive AND negative measurements per constraint.
//!
//! Constraints measured (see docs/PERF.md for the full measurement contract):
//!   * storage seam overhead  — local disk vs S3 round-trip
//!   * pushdown (positive)    — clustered predicate prunes row groups
//!   * pushdown (negative)    — unclustered high-cardinality predicate prunes nothing
//!
//! Requires: data generated (`lakehouse-node datagen --upload`) and MinIO/S3 reachable.
//! Run: cargo bench -- --sample-size 10

use std::time::Duration;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::prelude::SessionContext;
use lakehouse_node::engine::{self, StoreConfig};
use tokio::runtime::Runtime;

fn bench_queries(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let cfg = StoreConfig::from_env();

    // S3-backed context with the events prefix registered.
    let ctx_s3 = rt.block_on(engine::build_context(&cfg)).unwrap();
    rt.block_on(engine::register_parquet(
        &ctx_s3,
        "events",
        &format!("s3://{}/events/", cfg.bucket),
    ))
    .unwrap();

    // Local-disk context over the same files (datagen output dir).
    let ctx_local = SessionContext::new();
    rt.block_on(engine::register_parquet(&ctx_local, "events", "data")).unwrap();

    let mut group = c.benchmark_group("query");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(20));
    group.warm_up_time(Duration::from_secs(3));

    for (label, ctx) in [("local", &ctx_local), ("s3", &ctx_s3)] {
        group.bench_with_input(
            BenchmarkId::new("full_scan_count", label),
            ctx,
            |b, ctx| {
                b.to_async(&rt)
                    .iter(|| engine::run_query(ctx, "SELECT COUNT(*) FROM events"))
            },
        );
    }

    // Positive pushdown: category is clustered per row group -> ~5/6 of row groups skipped.
    group.bench_function("s3_pushdown_clustered_predicate", |b| {
        b.to_async(&rt).iter(|| {
            engine::run_query(
                &ctx_s3,
                "SELECT COUNT(*) FROM events WHERE category = 'cat-3'",
            )
        })
    });

    // Negative pushdown: user_id is high-cardinality & unclustered -> stats prune nothing,
    // so this should cost ~= full scan (plus filter). This is what "no pruning" looks like.
    group.bench_function("s3_pushdown_unclustered_predicate", |b| {
        b.to_async(&rt).iter(|| {
            engine::run_query(
                &ctx_s3,
                "SELECT COUNT(*) FROM events WHERE user_id = 'user-42'",
            )
        })
    });

    group.finish();
}

criterion_group!(benches, bench_queries);
criterion_main!(benches);
