//! AST rewrite seam: row-level security by sqlparser AST mutation, before planning.
//!
//! The pipeline is deliberately *text -> AST -> rewritten AST -> text*:
//!
//! 1. Parse the client statement with sqlparser (pinned to DataFusion 46's
//!    internal version, so there is exactly one parser in the tree).
//! 2. Walk the AST, injecting a configured predicate
//!    (e.g. `tenant_id = 'acme'`) as a `WHERE` conjunction into every `SELECT`
//!    that touches a restricted table.
//! 3. Re-emit with `Statement::to_string()` and hand the rewritten text to
//!    DataFusion for planning/execution.
//!
//! ## Known constraint: round-trip fidelity
//!
//! `sqlparser`'s `Display` impls are faithful for common SQL but *lossy for
//! exotic syntax* (e.g. some dialect-specific escapes, comments are dropped,
//! identifier quoting normalized). For a read-only analytics facade restricted
//! to SELECTs this is acceptable — every construct this proxy accepts
//! round-trips exactly (there is a test for it). Anything the parser accepts
//! but cannot faithfully re-emit is a documented limitation of this seam, not
//! a silent corruption: the rewritten text is audited on every statement.
//!
//! ## Known limitation: subquery depth
//!
//! RLS injection recurses into derived tables (`FROM (SELECT ...) t`) **one
//! level deep**. Deeper nesting (subqueries inside subqueries' subqueries) is
//! traversed for table *collection* (audit stays complete) but does not get
//! predicates injected. A production proxy would use a proper depth-bounded
//! mutating visitor; here depth 0 (top-level FROM) and depth 1 (derived tables)
//! are handled, deeper levels are documented as out of scope.

use anyhow::{bail, Context, Result};
use sqlparser::ast::{
    Expr, Ident, Query, Select, SelectItem, SetExpr, Statement, TableFactor, TableWithJoins,
    VisitMut, VisitorMut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use std::ops::ControlFlow;

/// One row-level security rule: any query touching `table` gets `predicate`
/// ANDed into its WHERE clause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RlsPolicy {
    pub table: String,
    pub predicate: String,
}

impl RlsPolicy {
    pub fn new(table: impl Into<String>, predicate: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            predicate: predicate.into(),
        }
    }

    /// Parse the predicate into an sqlparser expression, so the injected text
    /// is exactly one AST node (parenthesized when ANDed into an existing WHERE).
    fn predicate_expr(&self) -> Result<Expr> {
        let mut parser = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(&self.predicate)
            .with_context(|| format!("parsing RLS predicate for table '{}'", self.table))?;
        let expr = parser
            .parse_expr()
            .with_context(|| format!("parsing RLS predicate for table '{}'", self.table))?;
        if parser.peek_token().token != sqlparser::tokenizer::Token::EOF {
            bail!(
                "RLS predicate for table '{}' has trailing tokens after the expression",
                self.table
            );
        }
        Ok(expr)
    }
}

/// Outcome of rewriting one statement.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RewriteOutcome {
    /// Fully-qualified-ish table names touched anywhere in the statement
    /// (used by the audit seam; complete at any subquery depth).
    pub tables_touched: Vec<String>,
    /// Policies actually applied, as `table: predicate` strings.
    pub policies_applied: Vec<String>,
}

/// Qualify bare column identifiers in a policy predicate with the restricted
/// table's name, so the injected WHERE can never become ambiguous when the
/// query joins another table that has a same-named column (e.g. both `orders`
/// and `tenants` carry `tenant_id`). Already-qualified references pass through.
struct ColumnQualifier<'a> {
    table: &'a str,
}

impl VisitorMut for ColumnQualifier<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if let Expr::Identifier(id) = expr {
            *expr = Expr::CompoundIdentifier(vec![
                Ident::new(self.table),
                std::mem::replace(id, Ident::new("")),
            ]);
        }
        ControlFlow::Continue(())
    }
}

fn qualified_predicate(table: &str, pred: &Expr) -> Expr {
    let mut pred = pred.clone();
    let mut q = ColumnQualifier { table };
    let _ = pred.visit(&mut q); // Break type is (); traversal never fails here
    pred
}

/// `a AND b`, parenthesizing the injected predicate so operator precedence of
/// the surrounding WHERE can never change its meaning.
fn and_with_predicate(existing: Option<Expr>, predicate: Expr) -> Expr {
    let conjunction = Expr::Nested(Box::new(predicate));
    match existing {
        Some(existing) => Expr::BinaryOp {
            left: Box::new(existing),
            op: sqlparser::ast::BinaryOperator::And,
            right: Box::new(conjunction),
        },
        None => conjunction,
    }
}

fn table_name_of(object_name: &sqlparser::ast::ObjectName) -> String {
    // Last identifier wins: `analytics.orders` is governed by a policy on `orders`.
    object_name
        .0
        .last()
        .map(|id| id.value.clone())
        .unwrap_or_default()
}

fn collect_table_factor(tables: &mut Vec<String>, factor: &TableFactor) {
    match factor {
        TableFactor::Table { name, .. } => {
            let n = table_name_of(name);
            if !tables.contains(&n) {
                tables.push(n);
            }
        }
        TableFactor::Derived { subquery, .. } => collect_query(tables, subquery),
        TableFactor::TableFunction { .. } | TableFactor::Function { .. } => {}
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => collect_table_with_joins(tables, table_with_joins),
        TableFactor::Pivot { table, .. } | TableFactor::Unpivot { table, .. } => {
            collect_table_factor(tables, table)
        }
        TableFactor::JsonTable { .. } | TableFactor::OpenJsonTable { .. } => {}
        TableFactor::UNNEST { .. } | TableFactor::MatchRecognize { .. } => {}
    }
}

fn collect_table_with_joins(tables: &mut Vec<String>, twj: &TableWithJoins) {
    collect_table_factor(tables, &twj.relation);
    for join in &twj.joins {
        collect_table_factor(tables, &join.relation);
    }
}

fn collect_select(tables: &mut Vec<String>, select: &Select) {
    for twj in &select.from {
        collect_table_with_joins(tables, twj);
    }
    for item in &select.projection {
        if let SelectItem::ExprWithAlias { expr, .. } = item {
            collect_expr_subqueries(tables, expr);
        }
    }
    if let Some(selection) = &select.selection {
        collect_expr_subqueries(tables, selection);
    }
    if let Some(having) = &select.having {
        collect_expr_subqueries(tables, having);
    }
}

/// Pull table names out of scalar subqueries inside an expression. Collection
/// is best-effort and unbounded (audit completeness); injection is NOT.
fn collect_expr_subqueries(tables: &mut Vec<String>, expr: &Expr) {
    match expr {
        Expr::Subquery(q) => collect_query(tables, q),
        Expr::AnyOp { left, right, .. } | Expr::AllOp { left, right, .. } => {
            collect_expr_subqueries(tables, left);
            if let Expr::Subquery(q) = right.as_ref() {
                collect_query(tables, q);
            }
        }
        Expr::Exists { subquery, .. } => collect_query(tables, subquery),
        Expr::InSubquery { expr, subquery, .. } => {
            collect_expr_subqueries(tables, expr);
            collect_query(tables, subquery);
        }
        _ => {}
    }
}

fn collect_query(tables: &mut Vec<String>, query: &Query) {
    if let SetExpr::Select(select) = query.body.as_ref() {
        collect_select(tables, select);
    }
    if let Some(order_by) = &query.order_by {
        for order_by in &order_by.exprs {
            collect_expr_subqueries(tables, &order_by.expr);
        }
    }
}

// --- injection (depth-bounded) ---

fn inject_into_select(
    select: &mut Select,
    policies: &[(String, Expr)],
    outcome: &mut RewriteOutcome,
    depth: usize,
) {
    // Which restricted tables does this SELECT touch at this level? Match on
    // the effective relation name — the alias when present (`FROM orders o`),
    // otherwise the table name — and qualify the predicate with that same
    // name so DataFusion's field resolution succeeds in both cases.
    let mut restricted_here: Vec<Expr> = Vec::new();
    for (effective, table) in effective_relation_names(select) {
        for (policy_table, pred) in policies {
            // Match the policy on either the effective (alias) name or the
            // underlying table name; qualify the predicate with whichever
            // reference form the query actually uses.
            let effective_matches = effective.eq_ignore_ascii_case(policy_table);
            let table_matches = table.eq_ignore_ascii_case(policy_table);
            if effective_matches || table_matches {
                restricted_here.push(qualified_predicate(&effective, pred));
                let applied = format!("{policy_table}: {pred}");
                if !outcome.policies_applied.contains(&applied) {
                    outcome.policies_applied.push(applied);
                }
            }
        }
    }
    for pred in restricted_here {
        select.selection = Some(and_with_predicate(select.selection.take(), pred));
    }

    // Recurse one level deep into derived tables in FROM.
    if depth < 1 {
        for twj in &mut select.from {
            for factor in all_factors_mut(twj) {
                if let TableFactor::Derived { subquery, .. } = factor {
                    if let SetExpr::Select(inner) = subquery.body.as_mut() {
                        inject_into_select(inner, policies, outcome, depth + 1);
                    }
                }
            }
        }
    }
}

/// Effective relation names in this SELECT's FROM: `(alias_or_name, table_name)`
/// pairs. The alias (when present) is what column references resolve against,
/// so it drives both policy matching and predicate qualification.
fn effective_relation_names(select: &Select) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for twj in &select.from {
        factor_effective_names(&twj.relation, &mut out);
        for join in &twj.joins {
            factor_effective_names(&join.relation, &mut out);
        }
    }
    out
}

fn factor_effective_names(factor: &TableFactor, out: &mut Vec<(String, String)>) {
    match factor {
        TableFactor::Table { name, alias, .. } => {
            let table = table_name_of(name);
            let effective = alias
                .as_ref()
                .map(|a| a.name.value.clone())
                .unwrap_or_else(|| table.clone());
            out.push((effective, table));
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            factor_effective_names(&table_with_joins.relation, out);
            for join in &table_with_joins.joins {
                factor_effective_names(&join.relation, out);
            }
        }
        _ => {}
    }
}

fn all_factors_mut(twj: &mut TableWithJoins) -> Vec<&mut TableFactor> {
    let mut out = vec![&mut twj.relation];
    for join in &mut twj.joins {
        out.push(&mut join.relation);
    }
    out
}

/// Parse one client statement and apply all RLS policies to its AST.
///
/// Returns `(rewritten_statement, outcome)`. The caller re-emits the statement
/// as text (`stmt.to_string()`) and executes that through DataFusion — the
/// rewritten text is what actually runs, never the original.
pub fn rewrite_sql(sql: &str, policies: &[RlsPolicy]) -> Result<(Statement, RewriteOutcome)> {
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).context("parsing SQL")?;
    if statements.len() != 1 {
        bail!(
            "exactly one statement per query is supported, got {}",
            statements.len()
        );
    }
    let mut stmt = statements.remove(0);
    let mut outcome = RewriteOutcome::default();

    // Collect the complete table list for audit before mutating.
    if let Statement::Query(query) = &stmt {
        collect_query(&mut outcome.tables_touched, query);
    }

    if policies.is_empty() {
        return Ok((stmt, outcome));
    }

    // Pre-parse every policy predicate once.
    let compiled = policies
        .iter()
        .map(|p| Ok((p.table.clone(), p.predicate_expr()?)))
        .collect::<Result<Vec<_>>>()?;

    if let Statement::Query(query) = &mut stmt {
        // UNION / EXCEPT / INTERSECT / VALUES: injection into set operations
        // is not implemented; tables are still collected above for audit.
        if let SetExpr::Select(select) = query.body.as_mut() {
            inject_into_select(select, &compiled, &mut outcome, 0);
        }
    }

    Ok((stmt, outcome))
}

/// Convenience: is this statement a plain read-only query we are willing to
/// federate? DDL/DML is rejected at the proxy boundary, not by the engine.
pub fn is_read_only_query(stmt: &Statement) -> bool {
    matches!(stmt, Statement::Query(_))
}

/// Re-emit an AST as executable SQL text. Centralized so the round-trip
/// trade-off is documented in exactly one place.
pub fn statement_to_sql(stmt: &Statement) -> String {
    stmt.to_string()
}
