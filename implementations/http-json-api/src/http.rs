//! HTTP layer: axum router, JSON row serialization, read-only enforcement, and
//! the tower middleware stack (concurrency cap + load shed + per-request timeout).
//!
//! ## Read-only enforcement design choice
//!
//! The gate parses SQL with the `sqlparser` crate **directly** (the same parser
//! DataFusion embeds, version-matched in Cargo.toml) and admits exactly one
//! `Statement::Query`. Anything else — INSERT/UPDATE/DELETE/CREATE/COPY/EXPLAIN… —
//! is rejected with `400 {"error":"only read-only queries are allowed"}` before
//! DataFusion ever sees the string. Parsing the AST ourselves (instead of
//! DataFusion's logical-plan discriminant) keeps the gate independent of the
//! planner: a parser bug fails closed, and we control the dialect explicitly.
//! Note the gate is syntactic: `SELECT` side-effects (e.g. volatile UDFs) are
//! out of scope for an API of this shape.

use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use axum::error_handling::HandleErrorLayer;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::SecondsFormat;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, LargeStringArray,
    StringArray, StringViewArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tower::limit::ConcurrencyLimitLayer;
use tower::load_shed::LoadShedLayer;
use tower::ServiceBuilder;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;
use tracing::instrument;

use crate::engine;

/// Shared application state: ONE `SessionContext` for all requests (kit §5.3).
#[derive(Clone)]
pub struct AppState {
    pub ctx: SessionContext,
}

// ---------------------------------------------------------------------------
// Wire types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct QueryRequest {
    pub query: String,
    #[serde(default)]
    pub max_rows: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct QueryResponse {
    pub columns: Vec<String>,
    /// One JSON value per cell, in `columns` order. Supported Arrow types:
    /// Int64/Int32/Float64 (non-finite → null)/Utf8/LargeUtf8/Boolean/
    /// Timestamp(any unit, RFC3339 UTC). Dictionary-encoded strings are
    /// resolved (cast to Utf8) before serialization.
    pub rows: Vec<Vec<Value>>,
    /// Number of rows AFTER `max_rows` truncation — what the client received.
    pub row_count: usize,
    pub elapsed_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
}

#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub error: String,
}

pub const READ_ONLY_ERROR: &str = "only read-only queries are allowed";

/// API errors become `{"error": "..."}` with a matching status code.
#[derive(Debug)]
pub enum ApiError {
    /// Valid SQL, but not a read-only SELECT.
    NotReadOnly,
    /// Malformed SQL / engine rejected the query.
    BadRequest(String),
    /// Unexpected server-side failure.
    Internal(String),
}

impl ApiError {
    fn query(e: impl std::fmt::Display) -> Self {
        Self::BadRequest(format!("query error: {e}"))
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, msg) = match self {
            ApiError::NotReadOnly => (StatusCode::BAD_REQUEST, READ_ONLY_ERROR.to_string()),
            ApiError::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            ApiError::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
        };
        (status, Json(ErrorBody { error: msg })).into_response()
    }
}

// ---------------------------------------------------------------------------
// Read-only gate
// ---------------------------------------------------------------------------

/// Admit exactly one `Statement::Query`; reject everything else.
///
/// Using the `sqlparser` AST directly (documented choice, see module docs).
pub fn ensure_read_only(sql: &str) -> Result<(), ApiError> {
    use sqlparser::ast::Statement;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let statements = Parser::parse_sql(&GenericDialect, sql)
        .map_err(|e| ApiError::BadRequest(format!("sql parse error: {e}")))?;
    match statements.as_slice() {
        [Statement::Query(_)] => Ok(()),
        [_one] => Err(ApiError::NotReadOnly),
        _ => Err(ApiError::BadRequest(
            "exactly one statement per request is allowed".into(),
        )),
    }
}

// ---------------------------------------------------------------------------
// Query execution (shared by the HTTP handler and the `query` CLI subcommand)
// ---------------------------------------------------------------------------

#[instrument(skip(ctx), fields(query = %query, max_rows = ?max_rows))]
pub async fn execute_query(
    ctx: &SessionContext,
    query: &str,
    max_rows: Option<usize>,
) -> Result<QueryResponse, ApiError> {
    ensure_read_only(query)?;

    let start = Instant::now();
    let df = ctx.sql(query).await.map_err(ApiError::query)?;
    let columns: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    let batches = df.collect().await.map_err(ApiError::query)?;
    let elapsed_ms = start.elapsed().as_millis() as u64;

    let mut rows = batches_to_rows(&batches).map_err(|e| ApiError::Internal(e.to_string()))?;
    if let Some(max) = max_rows {
        rows.truncate(max);
    }
    let row_count = rows.len();
    Ok(QueryResponse {
        columns,
        rows,
        row_count,
        elapsed_ms,
    })
}

// ---------------------------------------------------------------------------
// RecordBatch -> JSON rows
// ---------------------------------------------------------------------------

/// Flatten batches into JSON rows. Dictionary-encoded columns (DataFusion
/// dictionary-encodes Utf8 GROUP BY keys) are cast to Utf8 first.
pub fn batches_to_rows(batches: &[RecordBatch]) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    for batch in batches {
        let cols = (0..batch.num_columns())
            .map(|i| column_values(batch.column(i)))
            .collect::<Result<Vec<_>>>()?;
        for r in 0..batch.num_rows() {
            rows.push(cols.iter().map(|c| c[r].clone()).collect());
        }
    }
    Ok(rows)
}

fn column_values(array: &ArrayRef) -> Result<Vec<Value>> {
    use DataType::*;
    Ok(match array.data_type() {
        Int64 => array
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, Value::from))
            .collect(),
        Int32 => array
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, Value::from))
            .collect(),
        Float64 => array
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .iter()
            .map(|v| v.filter(|f| f.is_finite()).map_or(Value::Null, Value::from))
            .collect(),
        Boolean => array
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, Value::from))
            .collect(),
        Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, |s| Value::String(s.to_string())))
            .collect(),
        Utf8View => array
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, |s| Value::String(s.to_string())))
            .collect(),
        LargeUtf8 => array
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, |s| Value::String(s.to_string())))
            .collect(),
        Dictionary(_, _) => {
            let utf8 = cast(array, &DataType::Utf8)?;
            return column_values(&utf8);
        }
        Timestamp(unit, _) => timestamp_values(array, unit)?,
        other => bail!("unsupported column type for JSON serialization: {other}"),
    })
}

fn timestamp_values(array: &ArrayRef, unit: &TimeUnit) -> Result<Vec<Value>> {
    use datafusion::arrow::temporal_conversions::{
        timestamp_ms_to_datetime, timestamp_ns_to_datetime, timestamp_s_to_datetime,
        timestamp_us_to_datetime,
    };
    let fmt = |v: i64| -> Value {
        let naive = match unit {
            TimeUnit::Second => timestamp_s_to_datetime(v),
            TimeUnit::Millisecond => timestamp_ms_to_datetime(v),
            TimeUnit::Microsecond => timestamp_us_to_datetime(v),
            TimeUnit::Nanosecond => timestamp_ns_to_datetime(v),
        };
        // arrow 56 temporal conversions return Option (out-of-range chrono
        // dates). Values render as UTC regardless of the Arrow timezone.
        naive.map_or(Value::Null, |n| {
            Value::String(n.and_utc().to_rfc3339_opts(SecondsFormat::AutoSi, true))
        })
    };
    Ok(match unit {
        TimeUnit::Second => array
            .as_any()
            .downcast_ref::<TimestampSecondArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, fmt))
            .collect(),
        TimeUnit::Millisecond => array
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, fmt))
            .collect(),
        TimeUnit::Microsecond => array
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, fmt))
            .collect(),
        TimeUnit::Nanosecond => array
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap()
            .iter()
            .map(|v| v.map_or(Value::Null, fmt))
            .collect(),
    })
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

#[instrument(skip(state), fields(query = %req.query, max_rows = ?req.max_rows))]
pub async fn sql_handler(
    State(state): State<AppState>,
    Json(req): Json<QueryRequest>,
) -> Result<Json<QueryResponse>, ApiError> {
    Ok(Json(
        execute_query(&state.ctx, &req.query, req.max_rows).await?,
    ))
}

#[instrument(skip(state))]
pub async fn health_handler(
    State(state): State<AppState>,
) -> Result<Json<HealthResponse>, ApiError> {
    engine::run_query(&state.ctx, "SELECT 1")
        .await
        .map_err(|e| ApiError::Internal(format!("engine health check failed: {e:#}")))?;
    Ok(Json(HealthResponse { status: "ok" }))
}

// ---------------------------------------------------------------------------
// Middleware stack + router
// ---------------------------------------------------------------------------

/// Map middleware-stack failures to honest status codes:
/// `LoadShed` overload → 503, tower-http timeout → 408, anything else → 500.
async fn middleware_error(err: axum::BoxError) -> (StatusCode, Json<ErrorBody>) {
    let (status, msg) = if err.is::<tower::load_shed::error::Overloaded>() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "server at concurrency limit, retry later",
        )
    } else if err.is::<tokio::time::error::Elapsed>() {
        (StatusCode::REQUEST_TIMEOUT, "request timed out")
    } else {
        (StatusCode::INTERNAL_SERVER_ERROR, "middleware error")
    };
    (
        status,
        Json(ErrorBody {
            error: msg.to_string(),
        }),
    )
}

/// Build the router: routes first, then the tower stack (first layer added =
/// outermost):
///
/// ```text
/// Trace ─▶ HandleError ─▶ LoadShed ─▶ ConcurrencyLimit(cap) ─▶ Timeout(30s) ─▶ routes
/// ```
///
/// `LoadShed` turns the *waiting* `ConcurrencyLimit` into a rejecting one
/// (503 instead of queueing), so a burst gets a fast failure, not a pile-up.
pub fn build_router(state: AppState, max_concurrency: usize, request_timeout: Duration) -> Router {
    Router::new()
        .route("/sql", post(sql_handler))
        .route("/health", get(health_handler))
        .with_state(state)
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(HandleErrorLayer::new(middleware_error))
                .layer(LoadShedLayer::new())
                .layer(ConcurrencyLimitLayer::new(max_concurrency))
                // tower-http 0.6: `new` is deprecated in favor of
                // `with_status_code`, which answers 408 directly on timeout.
                .layer(TimeoutLayer::with_status_code(
                    StatusCode::REQUEST_TIMEOUT,
                    request_timeout,
                )),
        )
}

// ---------------------------------------------------------------------------
// Unit tests (read-only gate)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_only_gate_accepts_select() {
        assert!(ensure_read_only("SELECT 1").is_ok());
        assert!(ensure_read_only("SELECT a, COUNT(*) FROM t GROUP BY a").is_ok());
        assert!(ensure_read_only("WITH x AS (SELECT 1 AS n) SELECT * FROM x").is_ok());
    }

    #[test]
    fn read_only_gate_rejects_writes_and_ddl() {
        for sql in [
            "INSERT INTO events VALUES (1)",
            "UPDATE events SET id = 2",
            "DELETE FROM events",
            "CREATE TABLE t AS SELECT 1",
            "DROP TABLE events",
            "COPY events TO 's3://bucket/x'",
        ] {
            assert_eq!(
                ensure_read_only(sql).unwrap_err().into_response().status(),
                StatusCode::BAD_REQUEST,
                "expected 400 for: {sql}"
            );
        }
    }

    #[test]
    fn read_only_gate_rejects_explain_and_multi_statements() {
        assert!(ensure_read_only("EXPLAIN SELECT 1").is_err());
        assert!(ensure_read_only("SELECT 1; SELECT 2").is_err());
        assert!(ensure_read_only("SELECT 1; DROP TABLE events").is_err());
    }
}
