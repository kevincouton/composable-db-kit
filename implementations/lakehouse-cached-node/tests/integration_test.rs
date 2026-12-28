//! Integration test: the seam chain over local Parquet (no network dependency — CI-safe).
//!
//! Verifies correctness of the generated data AND the engine wiring:
//! deterministic seed -> known category distribution -> exact aggregate assertions.

use datafusion::prelude::SessionContext;
use lakehouse_cached_node::datagen;
use lakehouse_cached_node::engine;

#[tokio::test]
async fn generated_data_aggregates_match_expectation() {
    let out = std::env::temp_dir().join("lakehouse-cached-node-itest");
    let _ = std::fs::remove_dir_all(&out);
    // 120_000 rows, 1 file -> 6 category blocks of 20_000 rows each.
    let paths = datagen::generate(120_000, 1, &out, None).await.unwrap();
    assert_eq!(paths.len(), 1);

    let ctx = SessionContext::new();
    engine::register_parquet(&ctx, "events", out.to_str().unwrap())
        .await
        .unwrap();

    let (batches, _) = engine::run_query(
        &ctx,
        "SELECT category, COUNT(*) AS c, SUM(qty) AS s \
         FROM events GROUP BY category ORDER BY category",
    )
    .await
    .unwrap();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 6, "expected one row per category");

    let mut counts = Vec::new();
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::DataType;
    for batch in &batches {
        // DataFusion dictionary-encodes Utf8 group keys; cast back for assertions.
        let cats = cast(batch.column(0), &DataType::Utf8).expect("cast category to Utf8");
        let cats = cats.as_any().downcast_ref::<StringArray>().unwrap();
        let cs = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            counts.push((cats.value(i).to_string(), cs.value(i)));
        }
    }
    assert!(
        counts.iter().all(|(_, c)| *c == 20_000),
        "each category block must hold 20k rows"
    );
    assert!(counts.iter().any(|(name, _)| name == "cat-3"));

    let _ = std::fs::remove_dir_all(&out);
}
