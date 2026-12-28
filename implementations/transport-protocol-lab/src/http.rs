//! Shared axum router for HTTP/1.1 and HTTP/2 servers.

use axum::extract::{Query, State};
use axum::response::Response;
use axum::routing::{get, post};
use axum::{Json, Router};
use datafusion::execution::context::SessionContext;
use serde::Deserialize;

use crate::query::{self, ApiError, QueryPayload, SqlRequest};

/// Shared axum state: ONE `SessionContext` shared across all protocols.
#[derive(Clone)]
pub struct AppState {
    /// Embedded DataFusion session context.
    pub ctx: SessionContext,
}

#[derive(Debug, Deserialize)]
pub(crate) struct GetSqlParams {
    query: String,
    format: Option<String>,
    stream: Option<String>,
    max_rows: Option<usize>,
}

async fn sql_post(
    State(state): State<AppState>,
    Json(req): Json<SqlRequest>,
) -> Result<Response, ApiError> {
    Ok(query::into_axum_response(run(&state, &req).await?))
}

async fn sql_get(
    State(state): State<AppState>,
    Query(params): Query<GetSqlParams>,
) -> Result<Response, ApiError> {
    let stream = params
        .stream
        .as_deref()
        .map(|s| matches!(s, "1" | "true" | "yes"))
        .unwrap_or(false);
    let req = SqlRequest {
        query: params.query,
        format: params.format,
        stream: Some(stream),
        max_rows: params.max_rows,
    };
    Ok(query::into_axum_response(run(&state, &req).await?))
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

/// Shared protocol-independent query entry point used by axum and HTTP/3 handlers.
pub async fn run(state: &AppState, req: &SqlRequest) -> Result<QueryPayload, ApiError> {
    query::run_query(&state.ctx, req).await
}

/// Build the axum `Router` shared by `serve_h1` and `serve_h2` (and mirrored by HTTP/3).
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/sql", post(sql_post).get(sql_get))
        .route("/health", get(health))
        .with_state(state)
}
