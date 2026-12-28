//! Audit seam: one tracing INFO event per statement that reaches the proxy.
//!
//! The event carries identity (`user`), the complete table list (collected at
//! any subquery depth by the rewrite seam), the original statement text, and
//! the *rewritten* text that actually executes. With `tracing-subscriber`'s
//! JSON formatter this is one log line per statement — ship it to Loki/ELK and
//! you have a query audit trail without any storage dependency of its own.

use tracing::info;

/// Emit the per-statement audit event. Deliberately infallible: auditing must
/// never break the query path (the statement has already been rewritten).
pub fn audit_statement(
    user: &str,
    tables_touched: &[String],
    policies_applied: &[String],
    original_sql: &str,
    rewritten_sql: &str,
) {
    info!(
        target: "federation_proxy::audit",
        user,
        tables = tables_touched.join(","),
        policies = policies_applied.join(","),
        %original_sql,
        %rewritten_sql,
        "statement audited"
    );
}
