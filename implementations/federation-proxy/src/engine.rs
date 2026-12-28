//! Engine seam: the rewrite -> audit -> DataFusion pipeline, shared by the
//! wire face and the local `query` subcommand (and the tests, in-process).

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use tracing::{info, instrument};

use crate::audit;
use crate::rewrite::{
    is_read_only_query, rewrite_sql, statement_to_sql, RewriteOutcome, RlsPolicy,
};

/// Execute one client statement through the full seam pipeline:
///
/// text -> sqlparser AST -> RLS rewrite -> audit event -> rewritten text
///      -> DataFusion plan/execute -> RecordBatches
///
/// Only a single read-only query is accepted; anything else is rejected here
/// (the wire face maps this to a proper error response).
#[instrument(skip(ctx, policies), fields(user = %user, sql = %sql))]
pub async fn execute(
    ctx: &SessionContext,
    sql: &str,
    policies: &[RlsPolicy],
    user: &str,
) -> Result<(Vec<RecordBatch>, RewriteOutcome, Duration)> {
    let (stmt, outcome) = rewrite_sql(sql, policies)?;
    if !is_read_only_query(&stmt) {
        bail!("only read-only SELECT queries are supported by the federation proxy");
    }
    let rewritten = statement_to_sql(&stmt);
    audit::audit_statement(
        user,
        &outcome.tables_touched,
        &outcome.policies_applied,
        sql,
        &rewritten,
    );

    let start = Instant::now();
    let batches = ctx.sql(&rewritten).await?.collect().await?;
    let elapsed = start.elapsed();
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    info!(
        rows,
        ?elapsed,
        tables = outcome.tables_touched.join(","),
        rewritten = %rewritten,
        "federated query complete"
    );
    Ok((batches, outcome, elapsed))
}

/// Build a fresh SessionContext sized for this node. Kept thin: federation
/// pushes work to the sources, the proxy itself is stateless compute.
pub fn build_context() -> Result<Arc<SessionContext>> {
    Ok(Arc::new(SessionContext::new()))
}
