//! Criterion benchmark suite: positive AND negative measurements per constraint.
//!
//! Constraints measured (see docs/PERF.md for the full measurement contract):
//!   * storage seam overhead   — local disk vs S3 round-trip
//!   * cache seam (positive)   — warm cache read: zero inner-store range fetches
//!   * cache seam (negative)   — cold cache read: one inner fetch per range, then populate
//!   * pushdown (positive)     — clustered predicate prunes row groups
//!   * pushdown (negative)     — unclustered high-cardinality predicate prunes nothing
//!
//! Requires: data generated (`lakehouse-cached-node datagen --upload`) and MinIO/S3 reachable.
//! Run: cargo bench   (no CLI args — the libtest harness rejects --sample-size)

use std::sync::atomic::Ordering;
use std::time::Duration;

use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use datafusion::prelude::SessionContext;
use lakehouse_cached_node::engine::{self, StoreConfig};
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
    rt.block_on(engine::register_parquet(&ctx_local, "events", "data"))
        .unwrap();

    // S3-backed context wrapped in the read-through cache. One cache dir is
    // warmed before measurement ("warm"), another stays per-iteration fresh
    // ("cold") — iteration i uses subdir i so every iteration is a true cold
    // read while staying inside one benchmark function.
    let cache_root = std::env::temp_dir().join("lakehouse-cached-node-bench");
    let _ = std::fs::remove_dir_all(&cache_root);
    let warm_dir = cache_root.join("warm");
    let (ctx_warm, store_warm) = rt
        .block_on(engine::build_context_with_cache(&cfg, &warm_dir))
        .unwrap();
    rt.block_on(engine::register_parquet(
        &ctx_warm,
        "events",
        &format!("s3://{}/events/", cfg.bucket),
    ))
    .unwrap();
    // Pre-warm: one full scan populates the cache; afterwards every range
    // read in the benchmark must be a hit with zero inner-store fetches.
    rt.block_on(engine::run_query(&ctx_warm, "SELECT COUNT(*) FROM events"))
        .unwrap();

    let mut group = c.benchmark_group("query");
    group.sample_size(10);
    group.measurement_time(Duration::from_secs(20));
    group.warm_up_time(Duration::from_secs(3));

    for (label, ctx) in [
        ("local", &ctx_local),
        ("s3", &ctx_s3),
        ("s3-cached-warm", &ctx_warm),
    ] {
        group.bench_with_input(BenchmarkId::new("full_scan_count", label), ctx, |b, ctx| {
            b.to_async(&rt)
                .iter(|| engine::run_query(ctx, "SELECT COUNT(*) FROM events"))
        });
    }

    // Cold-cache measurement: fresh cache dir per iteration, so each iteration
    // pays the full S3 round-trip plus cache populate.
    {
        let mut i = 0usize;
        group.bench_function("s3_cached_cold_full_scan_count", |b| {
            b.to_async(&rt).iter(|| {
                let dir = cache_root.join(format!("cold-{i}"));
                let cfg = cfg.clone();
                i += 1;
                async move {
                    let (ctx, _store) = engine::build_context_with_cache(&cfg, &dir).await?;
                    engine::register_parquet(
                        &ctx,
                        "events",
                        &format!("s3://{}/events/", cfg.bucket),
                    )
                    .await?;
                    engine::run_query(&ctx, "SELECT COUNT(*) FROM events").await
                }
            })
        });
    }

    // Sanity instrumentation for the warm-cache claim: report counters so the
    // HTML/stdout shows the hit ratio the warm benchmark actually ran with.
    eprintln!(
        "warm-cache counters: hits={} misses={} bytes_cached={} hit_ratio={:.3}",
        store_warm.stats().hits.load(Ordering::Relaxed),
        store_warm.stats().misses.load(Ordering::Relaxed),
        store_warm.stats().bytes_cached.load(Ordering::Relaxed),
        store_warm.stats().hit_ratio(),
    );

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

    eprintln!(
        "warm-cache counters: hits={} misses={} bytes_cached={} hit_ratio={:.3}",
        store_warm.stats().hits.load(Ordering::Relaxed),
        store_warm.stats().misses.load(Ordering::Relaxed),
        store_warm.stats().bytes_cached.load(Ordering::Relaxed),
        store_warm.stats().hit_ratio(),
    );
    let _ = std::fs::remove_dir_all(&cache_root);
}

criterion_group!(benches, bench_queries);
criterion_main!(benches);
