//! Network-free integration test: deterministic reference datagen + exact SQL aggregates.

use datafusion::prelude::SessionContext;
use parquet_codec_lab::datagen;
use parquet_codec_lab::engine;

#[tokio::test]
async fn generated_data_aggregates_match_expectation() {
    let tmp = tempfile::tempdir().expect("unique tempdir");
    let out = tmp.path().join("events");
    let paths = datagen::generate(120_000, 1, &out, None)
        .await
        .expect("datagen");
    assert_eq!(paths.len(), 1);

    let ctx = SessionContext::new();
    engine::register_parquet(&ctx, "events", &out.to_string_lossy())
        .await
        .expect("register parquet");

    let (batches, _) = engine::run_query(
        &ctx,
        "SELECT category, COUNT(*) AS c, SUM(qty) AS s \
         FROM events GROUP BY category ORDER BY category",
    )
    .await
    .expect("group by query");

    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 6);
    let rows = engine::canonical_rows(&batches).expect("canonical rows");
    for row in &rows {
        // COUNT(*) is column 1 and must be 20,000 for each of the 6 blocks.
        assert_eq!(row[1], "20000", "unexpected count row: {row:?}");
    }
}
