//! Query a local Parquet file with SQL — the whole embedded-analytics taste
//! in one command:
//!
//! ```sh
//! cargo run --example query -- ./events.parquet \
//!     "SELECT category, COUNT(*) AS n FROM events GROUP BY category ORDER BY category"
//! ```

use anyhow::{bail, Context, Result};
use embedded_analytics_minimal::Analytics;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().context("usage: query <parquet-path> <sql>")?;
    let sql = args.next().context("usage: query <parquet-path> <sql>")?;
    if args.next().is_some() {
        bail!("usage: query <parquet-path> <sql>");
    }

    let analytics = Analytics::new();
    analytics.register_parquet("events", &path).await?;
    let batches = analytics.sql(&sql).await?;

    datafusion::arrow::util::pretty::print_batches(&batches)?;
    Ok(())
}
