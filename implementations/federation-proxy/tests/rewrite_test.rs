//! Rewrite-seam tests: RLS injection, table collection, round-trip fidelity,
//! and statement guards. All pure (no engine, no network).

use federation_proxy::rewrite::{rewrite_sql, statement_to_sql, RlsPolicy};

fn policies() -> Vec<RlsPolicy> {
    vec![RlsPolicy::new("orders", "tenant_id = 'acme'")]
}

#[test]
fn injects_tenant_predicate_into_where() {
    let (stmt, outcome) = rewrite_sql(
        "SELECT order_id, amount FROM orders WHERE amount > 100",
        &policies(),
    )
    .expect("rewrite");
    let rewritten = statement_to_sql(&stmt);
    assert!(
        rewritten.contains("tenant_id = 'acme'"),
        "rewritten SQL must contain the RLS predicate: {rewritten}"
    );
    assert!(
        rewritten.contains("amount > 100"),
        "existing WHERE must be preserved: {rewritten}"
    );
    assert_eq!(outcome.tables_touched, vec!["orders"]);
    assert_eq!(outcome.policies_applied, vec!["orders: tenant_id = 'acme'"]);
}

#[test]
fn adds_where_when_none_exists() {
    let (stmt, _) = rewrite_sql("SELECT COUNT(*) FROM orders", &policies()).expect("rewrite");
    let rewritten = statement_to_sql(&stmt);
    assert!(
        rewritten.contains("WHERE (orders.tenant_id = 'acme')"),
        "predicate must become the qualified WHERE clause: {rewritten}"
    );
}

#[test]
fn unaffected_tables_pass_through_unchanged() {
    let (stmt, outcome) = rewrite_sql("SELECT * FROM tenants", &policies()).expect("rewrite");
    assert_eq!(statement_to_sql(&stmt), "SELECT * FROM tenants");
    assert!(outcome.policies_applied.is_empty());
    assert_eq!(outcome.tables_touched, vec!["tenants"]);
}

#[test]
fn derived_subquery_one_level_deep_gets_predicate() {
    let (stmt, outcome) = rewrite_sql(
        "SELECT * FROM (SELECT tenant_id, amount FROM orders) AS o WHERE amount > 10",
        &policies(),
    )
    .expect("rewrite");
    let rewritten = statement_to_sql(&stmt);
    assert!(
        rewritten.contains("tenant_id = 'acme'"),
        "one-level-deep derived table must be protected: {rewritten}"
    );
    assert_eq!(outcome.tables_touched, vec!["orders"]);
}

#[test]
fn parenthesized_predicate_keeps_precedence_intact() {
    // WHERE a OR b + injected predicate must become (a OR b) AND (pred),
    // never a OR (b AND pred).
    let (stmt, _) = rewrite_sql(
        "SELECT * FROM orders WHERE amount > 1 OR amount < 0",
        &policies(),
    )
    .expect("rewrite");
    let rewritten = statement_to_sql(&stmt);
    assert!(
        rewritten.contains("OR") && rewritten.contains("AND (orders.tenant_id = 'acme')"),
        "injected predicate must be parenthesized and ANDed: {rewritten}"
    );
}

#[test]
fn collects_tables_across_joins_and_depths_for_audit() {
    let (stmt, outcome) = rewrite_sql(
        "SELECT * FROM orders o JOIN tenants t ON o.tenant_id = t.tenant_id",
        &policies(),
    )
    .expect("rewrite");
    assert!(outcome.tables_touched.contains(&"orders".to_string()));
    assert!(outcome.tables_touched.contains(&"tenants".to_string()));
    let _ = stmt;
}

#[test]
fn rejects_multiple_statements() {
    let err = rewrite_sql("SELECT 1; DROP TABLE orders", &[]).unwrap_err();
    assert!(
        err.to_string().contains("exactly one statement"),
        "unexpected error: {err:#}"
    );
}

#[test]
fn round_trip_is_stable_for_accepted_dialect() {
    // The documented trade-off: for the SELECT-only surface this proxy
    // accepts, parse -> AST -> text must be a fixed point (parse the
    // rewritten text again and get identical text).
    let sql = "SELECT o.order_id, t.tenant_name FROM orders o JOIN tenants t ON o.tenant_id = t.tenant_id WHERE o.amount > 42 ORDER BY o.order_id";
    let (stmt, _) = rewrite_sql(sql, &policies()).expect("rewrite");
    let once = statement_to_sql(&stmt);
    let (stmt2, _) = rewrite_sql(&once, &[]).expect("re-parse");
    let twice = statement_to_sql(&stmt2);
    assert_eq!(once, twice, "round-trip must be stable:\n{once}\n{twice}");
}

#[test]
fn malformed_policy_is_rejected_at_config_time() {
    let bad = vec![RlsPolicy::new("orders", "tenant_id = 'acme' OR")];
    let err = rewrite_sql("SELECT * FROM orders", &bad).unwrap_err();
    assert!(err.to_string().contains("RLS"), "unexpected error: {err:#}");
}
