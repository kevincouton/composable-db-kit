//! Network-free integration tests: small compressible fixture written to all
//! three formats (multiple codecs each), queried through each format's real
//! `TableProvider` on DataFusion 46, and verified against exact Rust ground truth.
//!
//! Per QUALITY.md rule 7, DF46's Avro scans fail on empty-projection `COUNT(*)`;
//! these tests use `COUNT(col)` / `SUM(col)` over explicit non-empty projections.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use storage_format_lab::bench::{expand_variants, write_variant_files};
use storage_format_lab::engine::{build_context, register_table, run_query, TableFormat};

static DIR_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Unique per-test temp dir (pid + atomic counter) that cleans itself on drop.
struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let n = DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "storage-format-lab-test-{}-{n}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fixture() -> (Vec<RecordBatch>, i64, Vec<(String, i64, i64)>) {
    let rows = 12_000usize;
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("user_id", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
        Field::new("opt_val", DataType::Int32, true),
    ]));
    let mut batches = Vec::new();
    let mut total_qty = 0i64;
    let mut expected: BTreeMap<String, (i64, i64)> = BTreeMap::new();

    for chunk_start in (0..rows).step_by(1_000) {
        let end = (chunk_start + 1_000).min(rows);
        let mut ids = Vec::with_capacity(end - chunk_start);
        let mut cats = Vec::with_capacity(end - chunk_start);
        let mut users = Vec::with_capacity(end - chunk_start);
        let mut vals = Vec::with_capacity(end - chunk_start);
        let mut qtys = Vec::with_capacity(end - chunk_start);
        let mut opts: Vec<Option<i32>> = Vec::with_capacity(end - chunk_start);
        for i in chunk_start..end {
            let i64i = i as i64;
            let cat = format!("cat-{}", i % 4);
            let val = ((i % 20) as f64) * 37.5;
            let qty = (i % 100 + 1) as i32;
            let opt = if i % 5 == 0 {
                None
            } else {
                Some((i % 7) as i32)
            };
            ids.push(i64i);
            cats.push(cat.clone());
            users.push(format!("user-{}", i % 50));
            vals.push(val);
            qtys.push(qty);
            opts.push(opt);
            total_qty += qty as i64;
            if val > 500.0 {
                let entry = expected.entry(cat).or_default();
                entry.0 += qty as i64;
                if opt.is_some() {
                    entry.1 += 1;
                }
            }
        }
        let opt_arr: arrow::array::Int32Array = opts.into_iter().collect();
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(cats)),
                    Arc::new(StringArray::from(users)),
                    Arc::new(arrow::array::Float64Array::from(vals)),
                    Arc::new(Int32Array::from(qtys)),
                    Arc::new(opt_arr),
                ],
            )
            .unwrap(),
        );
    }
    let expected_rows: Vec<(String, i64, i64)> =
        expected.into_iter().map(|(k, (s, n))| (k, s, n)).collect();
    (batches, total_qty, expected_rows)
}

async fn query_sum_qty(
    ctx: &datafusion::execution::context::SessionContext,
    table: &str,
) -> (i64, i64) {
    // COUNT(qty) rather than COUNT(*): DF46 AvroFormat rejects 0-col projections.
    let sql = format!("SELECT SUM(qty), COUNT(qty) FROM {table}");
    let (batches, _) = run_query(ctx, &sql).await.unwrap();
    let sum = batches
        .iter()
        .map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        })
        .sum();
    let n = batches
        .iter()
        .map(|b| {
            b.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        })
        .sum();
    (sum, n)
}

async fn query_filtered_group(
    ctx: &datafusion::execution::context::SessionContext,
    table: &str,
) -> Vec<(String, i64, i64)> {
    let sql = format!(
        "SELECT category, SUM(qty), COUNT(opt_val) FROM {table} WHERE value > 500.0 GROUP BY category ORDER BY category"
    );
    let (batches, _) = run_query(ctx, &sql).await.unwrap();
    let mut out = Vec::new();
    for b in &batches {
        // Canonicalize GROUP BY key (Dictionary / Utf8View -> Utf8) via cast.
        let cats: ArrayRef = cast(b.column(0), &DataType::Utf8).unwrap();
        let cats = cats.as_any().downcast_ref::<StringArray>().unwrap();
        let sums = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let cnts = b.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(cats.len(), b.num_rows());
        for r in 0..b.num_rows() {
            out.push((cats.value(r).to_string(), sums.value(r), cnts.value(r)));
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn all_formats_exact_aggregates_via_table_providers() {
    let tmp = TestDir::new();
    let (batches, expected_qty, expected_group) = fixture();
    let codecs = vec![
        "snappy".into(),
        "zstd".into(),
        "none".into(),
        "deflate".into(),
    ];
    let variants = expand_variants(
        &[TableFormat::Parquet, TableFormat::Avro, TableFormat::Ipc],
        &codecs,
    )
    .unwrap();
    assert_eq!(variants.len(), 3 + 3 + 1);

    let ctx = build_context(4);
    let mut dirs: Vec<(String, PathBuf, TableFormat)> = Vec::new();
    for (idx, variant) in variants.iter().enumerate() {
        let dir = tmp.path().join(variant.dir_name());
        let (rows, files, size) =
            write_variant_files(&dir, variant, &batches, 3).expect("write variant");
        assert_eq!(rows, 12_000);
        assert_eq!(files, 3);
        assert!(size > 0);
        let table = format!("t_{idx}");
        register_table(&ctx, &table, dir.to_str().unwrap(), variant.format)
            .await
            .unwrap_or_else(|e| panic!("register {} failed: {e:#}", variant.label()));
        dirs.push((table, dir, variant.format));
    }

    for (table, _, format) in &dirs {
        let (sum, n) = query_sum_qty(&ctx, table).await;
        assert_eq!(sum, expected_qty, "SUM(qty) mismatch on {format} {table}");
        assert_eq!(n, 12_000, "COUNT(qty) mismatch on {format} {table}");
        let grouped = query_filtered_group(&ctx, table).await;
        assert_eq!(
            grouped, expected_group,
            "filtered GROUP BY mismatch on {format} {table}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compression_and_ipc_column_skipping_sizes() {
    let tmp = TestDir::new();
    let (batches, _, _) = fixture();
    let variants = expand_variants(
        &[TableFormat::Parquet, TableFormat::Avro, TableFormat::Ipc],
        &[
            "snappy".into(),
            "zstd".into(),
            "none".into(),
            "deflate".into(),
        ],
    )
    .unwrap();
    let mut sizes = std::collections::HashMap::new();
    for v in &variants {
        let dir = tmp.path().join(v.dir_name());
        let (_, _, bytes) = write_variant_files(&dir, v, &batches, 2).unwrap();
        sizes.insert(v.label(), bytes);
    }

    assert!(
        sizes["parquet:snappy"] < sizes["parquet:none"],
        "parquet snappy ({}) should beat uncompressed ({})",
        sizes["parquet:snappy"],
        sizes["parquet:none"]
    );
    assert!(
        sizes["parquet:zstd"] < sizes["parquet:snappy"],
        "parquet zstd ({}) should beat snappy ({}) on compressible fixture",
        sizes["parquet:zstd"],
        sizes["parquet:snappy"]
    );
    assert!(
        sizes["avro:deflate"] < sizes["avro:null"],
        "avro deflate ({}) should beat avro null ({})",
        sizes["avro:deflate"],
        sizes["avro:null"]
    );
    assert!(
        sizes["avro:snappy"] < sizes["avro:null"],
        "avro snappy ({}) should beat avro null ({})",
        sizes["avro:snappy"],
        sizes["avro:null"]
    );
    assert!(
        sizes["parquet:snappy"] < sizes["ipc:none"],
        "compressed Parquet ({}) should be smaller than uncompressed IPC ({})",
        sizes["parquet:snappy"],
        sizes["ipc:none"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ipc_provider_reexecutes_and_pushes_projection() {
    let tmp = TestDir::new();
    let (batches, _, _) = fixture();
    let variant = storage_format_lab::bench::VariantSpec {
        format: TableFormat::Ipc,
        codec: "none".into(),
    };
    let dir = tmp.path().join("ipc");
    write_variant_files(&dir, &variant, &batches, 3).unwrap();

    let ctx = build_context(2);
    register_table(&ctx, "ipc_events", dir.to_str().unwrap(), TableFormat::Ipc)
        .await
        .unwrap();

    // Run the exact same query twice on one provider: the second run must read
    // fresh batches from disk rather than an exhausted iterator.
    for _ in 0..2 {
        let (out, _) = run_query(
            &ctx,
            "SELECT value, qty FROM ipc_events WHERE value > 700.0",
        )
        .await
        .unwrap();
        assert_eq!(out.iter().map(|b| b.num_columns()).max().unwrap(), 2);
        let rows: usize = out.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 600); // 12_000 * 2/20 values (750.0 and 712.5? only 712.5 > 700 -> 600)
    }

    let (one_col, _) = run_query(&ctx, "SELECT category FROM ipc_events")
        .await
        .unwrap();
    assert_eq!(one_col.iter().map(|b| b.num_columns()).max().unwrap(), 1);
    assert!(one_col.iter().all(|b| b.num_columns() == 1));
    let total: usize = one_col.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 12_000);
    // Ensure strings from group by / view types also canonicalize via cast.
    let first_col = &one_col[0].column(0);
    let _ = cast(first_col, &DataType::Utf8).unwrap();
}
