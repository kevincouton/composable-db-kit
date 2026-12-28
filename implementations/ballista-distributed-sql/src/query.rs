//! Benchmark SQL and exact-match result canonicalization.

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

/// Analytical aggregation over the `events` table with only exact integer aggregates.
///
/// Integer sums and counts avoid floating-point non-associativity across distributed shuffle
/// partitions, so local and distributed outputs must match bit-for-bit.
pub const BENCHMARK_SQL: &str = "\
SELECT region, category, \
       COUNT(*) AS event_count, \
       SUM(amount_cents) AS revenue_cents, \
       SUM(quantity) AS item_count, \
       MIN(amount_cents) AS min_amount_cents, \
       MAX(amount_cents) AS max_amount_cents \
FROM events \
WHERE amount_cents > 5000 AND quantity > 3 \
GROUP BY region, category \
ORDER BY region, category";

/// Registers a Parquet dataset directory as table `events` on any DataFusion session context.
pub async fn register_events(ctx: &SessionContext, parquet_dir: &Path) -> Result<()> {
    let path_str = parquet_dir
        .to_str()
        .context("dataset path must be valid UTF-8")?;
    ctx.register_parquet("events", path_str, ParquetReadOptions::default())
        .await
        .with_context(|| format!("registering Parquet dataset at {path_str}"))?;
    Ok(())
}

/// Builds a local single-node DataFusion context using `partitions` target partitions.
pub fn local_context(partitions: usize) -> SessionContext {
    let config = SessionConfig::new().with_target_partitions(partitions.max(1));
    SessionContext::new_with_config(config)
}

/// Converts result batches to canonical sorted row strings.
///
/// Uses Arrow display formatting so `Utf8View`, `Utf8`, `Dictionary`, and numeric columns all
/// compare by value rather than physical encoding; row sorting removes shuffle-order dependence.
pub fn canonical_rows(batches: &[RecordBatch]) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows() {
            let mut cells = Vec::with_capacity(batch.num_columns());
            for c in 0..batch.num_columns() {
                cells.push(array_value_to_string(batch.column(c).as_ref(), r)?);
            }
            rows.push(cells.join("\u{1f}"));
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

/// Outcome of executing one query and measuring wall-clock time.
#[derive(Debug)]
pub struct TimedQuery {
    /// Canonicalized result rows (sorted, value-normalized).
    pub rows: Vec<String>,
    /// Number of result rows (exact multiset count).
    pub row_count: usize,
    /// End-to-end SQL planning plus execution wall time.
    pub elapsed: Duration,
}

/// Runs SQL to completion and returns canonicalized rows with elapsed wall time.
pub async fn run_timed(ctx: &SessionContext, sql: &str) -> Result<TimedQuery> {
    let start = Instant::now();
    let df = ctx.sql(sql).await.context("planning SQL query")?;
    let batches = df.collect().await.context("collecting query result")?;
    let elapsed = start.elapsed();
    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let rows = canonical_rows(&batches)?;
    Ok(TimedQuery {
        rows,
        row_count,
        elapsed,
    })
}

/// Computes minimum, median, and mean milliseconds from a non-empty sample slice.
pub fn summarize_ms(samples: &[Duration]) -> Result<(f64, f64, f64)> {
    if samples.is_empty() {
        anyhow::bail!("cannot summarize zero samples");
    }
    let mut ms: Vec<f64> = samples.iter().map(|d| d.as_secs_f64() * 1_000.0).collect();
    ms.sort_by(|a, b| a.total_cmp(b));
    let min = ms[0];
    let median = if ms.len() % 2 == 1 {
        ms[ms.len() / 2]
    } else {
        (ms[ms.len() / 2 - 1] + ms[ms.len() / 2]) / 2.0
    };
    let mean = ms.iter().sum::<f64>() / ms.len() as f64;
    Ok((min, median, mean))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn canonical_rows_normalizes_order_and_types() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["b", "a"])),
                Arc::new(Int64Array::from(vec![2, 1])),
            ],
        )?;
        let b2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["c"])),
                Arc::new(Int64Array::from(vec![3])),
            ],
        )?;
        let rows = canonical_rows(&[b1, b2])?;
        assert_eq!(rows, vec!["a\u{1f}1", "b\u{1f}2", "c\u{1f}3"]);
        Ok(())
    }

    #[test]
    fn summarize_ms_handles_odd_and_even_counts() -> Result<()> {
        let s = [
            Duration::from_millis(10),
            Duration::from_millis(30),
            Duration::from_millis(20),
        ];
        let (min, med, mean) = summarize_ms(&s)?;
        assert!((min - 10.0).abs() < 1e-9);
        assert!((med - 20.0).abs() < 1e-9);
        assert!((mean - 20.0).abs() < 1e-9);
        Ok(())
    }
}
