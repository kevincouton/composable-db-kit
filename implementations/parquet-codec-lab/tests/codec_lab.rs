//! Network-free codec roundtrip, compression ordering, and CLI-resolution seam tests.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Float64Builder, Int32Builder, Int64Builder, RecordBatch, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet_codec_lab::codec::{self, Codec, ALL_CODECS};
use parquet_codec_lab::{engine, synthetic};

fn tiny_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("user_id", DataType::Utf8, false),
        Field::new("category", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
        Field::new("qty", DataType::Int32, false),
    ]))
}

fn tiny_batch(n: usize) -> RecordBatch {
    let mut id_b = Int64Builder::new();
    let mut ts_b = Int64Builder::new();
    let mut user_b = StringBuilder::new();
    let mut cat_b = StringBuilder::new();
    let mut val_b = Float64Builder::new();
    let mut qty_b = Int32Builder::new();
    let cats = ["alpha", "beta", "gamma", "delta"];
    for i in 0..n {
        id_b.append_value(i as i64);
        ts_b.append_value(1_700_000_000_000 + i as i64 * 10);
        user_b.append_value(format!("user-{}", i % 11));
        cat_b.append_value(cats[i % cats.len()]);
        val_b.append_value((i as f64) * 0.25 - 3.5);
        qty_b.append_value((i % 7 + 1) as i32);
    }
    RecordBatch::try_new(
        tiny_schema(),
        vec![
            Arc::new(id_b.finish()),
            Arc::new(ts_b.finish()),
            Arc::new(user_b.finish()),
            Arc::new(cat_b.finish()),
            Arc::new(val_b.finish()),
            Arc::new(qty_b.finish()),
        ],
    )
    .expect("tiny batch schema matches arrays")
}

fn write_source(dir: &Path, batch: &RecordBatch) {
    std::fs::create_dir_all(dir).expect("create source dir");
    let file = std::fs::File::create(dir.join("events_000.parquet")).expect("create source file");
    let mut writer = ArrowWriter::try_new(file, tiny_schema(), None).expect("writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close writer");
}

#[tokio::test]
async fn all_codecs_roundtrip_exact_values_and_sql() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    let expected = tiny_batch(333);
    write_source(&src, &expected);
    let expected_canonical =
        engine::canonical_rows(std::slice::from_ref(&expected)).expect("canonical");

    let mut baseline_group: Option<Vec<Vec<String>>> = None;
    let mut baseline_selective: Option<Vec<Vec<String>>> = None;

    for c in ALL_CODECS {
        let out = tmp.path().join(c.slug());
        let summary = codec::transcode_dataset(&src, &out, c, None, 64, 128)
            .unwrap_or_else(|e| panic!("transcode failed for {c}: {e:#}"));
        assert_eq!(summary.rows_written, 333);
        assert_eq!(summary.files_written, 1);

        let verified = codec::verify_dataset_codec(&out, c).expect("codec metadata matches");
        assert_eq!(verified, 1);

        // Direct Arrow read-back exact values (before SQL).
        let files = codec::list_parquet_files(&out).expect("list files");
        let reader = ParquetRecordBatchReaderBuilder::try_new(
            std::fs::File::open(&files[0]).expect("open compressed"),
        )
        .expect("reader builder")
        .with_batch_size(50)
        .build()
        .expect("reader");
        let mut read_batches = Vec::new();
        for b in reader {
            read_batches.push(b.expect("batch decode"));
        }
        let read_canonical = engine::canonical_rows(&read_batches).expect("canonical read");
        assert_eq!(
            read_canonical, expected_canonical,
            "exact row values must survive {c} roundtrip"
        );

        // DataFusion SQL exact results across codecs.
        let ctx = datafusion::execution::context::SessionContext::new();
        engine::register_parquet(&ctx, "events", &out.to_string_lossy())
            .await
            .expect("register table");
        let (group, _) = engine::run_query(
            &ctx,
            "SELECT category, SUM(qty), COUNT(*) FROM events GROUP BY category",
        )
        .await
        .expect("group by");
        let group_rows = engine::canonical_rows(&group).expect("group canonical");
        assert_eq!(group_rows.len(), 4, "4 distinct categories");

        let (sel, _) = engine::run_query(
            &ctx,
            "SELECT category, SUM(qty), COUNT(*) FROM events WHERE category = 'beta' GROUP BY category",
        )
        .await
        .expect("selective query");
        let sel_rows = engine::canonical_rows(&sel).expect("sel canonical");
        assert_eq!(sel_rows.len(), 1);

        if c == Codec::Uncompressed {
            baseline_group = Some(group_rows);
            baseline_selective = Some(sel_rows);
        } else {
            assert_eq!(Some(&group_rows), baseline_group.as_ref());
            assert_eq!(Some(&sel_rows), baseline_selective.as_ref());
        }
    }
}

#[tokio::test]
async fn max_rows_subset_and_from_str_work() {
    use std::str::FromStr;
    assert_eq!(Codec::from_str("lz4_raw").unwrap(), Codec::Lz4Raw);
    assert_eq!(Codec::from_str("ZSTD9").unwrap(), Codec::Zstd9);
    assert!(Codec::from_str("gzip").is_err());

    let tmp = tempfile::tempdir().expect("tempdir");
    let src = tmp.path().join("src");
    write_source(&src, &tiny_batch(500));
    let out = tmp.path().join("sub");
    let summary =
        codec::transcode_dataset(&src, &out, Codec::Snappy, Some(123), 32, 64).expect("subset");
    assert_eq!(summary.rows_written, 123);
    codec::verify_dataset_codec(&out, Codec::Snappy).expect("snappy verified");
}

#[test]
fn repeating_strings_compress_more_than_high_entropy() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let rep_src = tmp.path().join("rep-src");
    synthetic::generate_synthetic(
        synthetic::Profile::Repeating,
        120_000,
        1,
        &rep_src,
        Codec::Uncompressed,
        7,
    )
    .expect("generate repeating");

    let high_src = tmp.path().join("high-src");
    synthetic::generate_synthetic(
        synthetic::Profile::HighEntropy,
        120_000,
        1,
        &high_src,
        Codec::Uncompressed,
        7,
    )
    .expect("generate high entropy");

    let rep_uncomp_dir = tmp.path().join("rep-uncomp");
    let rep_zstd_dir = tmp.path().join("rep-zstd9");
    let high_uncomp_dir = tmp.path().join("high-uncomp");
    let high_zstd_dir = tmp.path().join("high-zstd9");

    codec::transcode_dataset(
        &rep_src,
        &rep_uncomp_dir,
        Codec::Uncompressed,
        None,
        16_384,
        50_000,
    )
    .expect("rep uncomp");
    codec::transcode_dataset(&rep_src, &rep_zstd_dir, Codec::Zstd9, None, 16_384, 50_000)
        .expect("rep zstd9");
    codec::transcode_dataset(
        &high_src,
        &high_uncomp_dir,
        Codec::Uncompressed,
        None,
        16_384,
        50_000,
    )
    .expect("high uncomp");
    codec::transcode_dataset(
        &high_src,
        &high_zstd_dir,
        Codec::Zstd9,
        None,
        16_384,
        50_000,
    )
    .expect("high zstd9");

    let rep_uncomp = codec::parquet_directory_bytes(&rep_uncomp_dir).expect("rep size");
    let rep_zstd = codec::parquet_directory_bytes(&rep_zstd_dir).expect("rep zstd size");
    let high_uncomp = codec::parquet_directory_bytes(&high_uncomp_dir).expect("high size");
    let high_zstd = codec::parquet_directory_bytes(&high_zstd_dir).expect("high zstd size");

    // Required ordering: uncompressed size > zstd9 size for repeating strings (ratio > 1).
    assert!(
        rep_uncomp > rep_zstd,
        "repeating uncompressed ({rep_uncomp}) must exceed zstd9 ({rep_zstd})"
    );
    let rep_ratio = rep_uncomp as f64 / rep_zstd as f64;
    assert!(
        rep_ratio > 1.0,
        "repeating compression ratio must exceed 1, got {rep_ratio}"
    );

    let high_ratio = high_uncomp as f64 / high_zstd as f64;
    assert!(
        rep_ratio > 2.0 && rep_ratio > high_ratio * 1.5,
        "repeating whole-file ratio ({rep_ratio:.2}) should clearly beat high-entropy ratio ({high_ratio:.2})"
    );

    println!(
        "whole-file ratios: repeating zstd9={rep_ratio:.3}x, high-entropy zstd9={high_ratio:.3}x"
    );
}

#[tokio::test]
async fn skewed_profile_is_skewed_and_queryable() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let out = tmp.path().join("skewed-zstd");
    synthetic::generate_synthetic(
        synthetic::Profile::Skewed,
        30_000,
        2,
        &out,
        Codec::Zstd1,
        11,
    )
    .expect("generate skewed");
    codec::verify_dataset_codec(&out, Codec::Zstd1).expect("zstd family verified");

    let ctx = datafusion::execution::context::SessionContext::new();
    engine::register_parquet(&ctx, "events", &out.to_string_lossy())
        .await
        .expect("register skewed");
    let (batches, _) = engine::run_query(
        &ctx,
        "SELECT category, COUNT(*) FROM events GROUP BY category",
    )
    .await
    .expect("group by");
    let rows = engine::canonical_rows(&batches).expect("canonical");
    let total: u64 = rows.iter().map(|r| r[1].parse::<u64>().unwrap()).sum();
    assert_eq!(total, 30_000);
    let cat0: u64 = rows.iter().find(|r| r[0] == "cat-0").expect("cat-0 exists")[1]
        .parse()
        .unwrap();
    assert!(
        cat0 as f64 / total as f64 > 0.75,
        "cat-0 share too low: {cat0}/{total}"
    );
}
