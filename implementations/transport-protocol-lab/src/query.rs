//! Protocol-agnostic query execution and serialization core.
//!
//! Both the axum HTTP handlers and the HTTP/3 frame loop call into this module so
//! protocol-specific code stays thin. Strings that arrive as `Utf8View` or
//! `Dictionary` (DataFusion 46 defaults) are canonicalized via
//! `arrow::compute::cast(col, &DataType::Utf8)` before JSON encoding.

use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray, UInt64Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, SchemaRef};
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::RecordBatch;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::{Stream, StreamExt};
use serde::Deserialize;
use tracing::instrument;

/// Content type for JSON responses (`application/json`).
pub const JSON_CONTENT_TYPE: &str = "application/json";
/// Content type for newline-delimited JSON chunk streams (`application/x-ndjson`).
pub const NDJSON_CONTENT_TYPE: &str = "application/x-ndjson";
/// Content type for Arrow IPC streaming bodies: `application/vnd.apache.arrow.stream`
/// (Arrow IPC streaming format, not file format).
pub const ARROW_IPC_CONTENT_TYPE: &str = "application/vnd.apache.arrow.stream";

/// Response body serialization format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryFormat {
    /// Text JSON (buffered envelope or NDJSON lines when streaming).
    Json,
    /// Arrow IPC stream framing (`StreamWriter` / `StreamReader`).
    ArrowIpc,
}

impl QueryFormat {
    /// Parse a format name (`json` or `arrow` / `arrow-ipc`).
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "json" => Some(Self::Json),
            "arrow" | "arrow-ipc" | "arrow_ipc" => Some(Self::ArrowIpc),
            _ => None,
        }
    }

    /// Short canonical name (`json` or `arrow`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::ArrowIpc => "arrow",
        }
    }
}

/// SQL request accepted by POST `/sql` (JSON body) and mapped from GET params.
#[derive(Clone, Debug, serde::Serialize, Deserialize)]
pub struct SqlRequest {
    /// Read-only SQL statement.
    pub query: String,
    /// Optional format: `json` (default) or `arrow`.
    pub format: Option<String>,
    /// Whether to stream batches incrementally (`true`) or buffer one body (`false`).
    pub stream: Option<bool>,
    /// Optional client-side row cap.
    pub max_rows: Option<usize>,
}

impl SqlRequest {
    /// Resolve the requested serialization format (default JSON).
    pub fn resolved_format(&self) -> Result<QueryFormat, ApiError> {
        match &self.format {
            None => Ok(QueryFormat::Json),
            Some(s) => QueryFormat::parse(s).ok_or_else(|| {
                ApiError::bad_request(format!("unknown format '{s}' (use json or arrow)"))
            }),
        }
    }
}

/// API error with HTTP status and human-readable message.
#[derive(Debug)]
pub struct ApiError {
    /// HTTP status code.
    pub status: StatusCode,
    /// Error message.
    pub message: String,
}

impl ApiError {
    /// Construct a 400 Bad Request error.
    pub fn bad_request(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: msg.into(),
        }
    }

    /// Construct a 500 Internal Server Error.
    pub fn internal(msg: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: msg.into(),
        }
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.status.as_u16())
    }
}

impl std::error::Error for ApiError {}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = serde_json::json!({ "error": self.message });
        (self.status, axum::Json(body)).into_response()
    }
}

/// Boxed sendable byte-chunk stream used for incremental responses.
pub type PinStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, String>> + Send>>;

/// Body payload of a [`QueryPayload`].
pub enum QueryBody {
    /// Fully materialized byte buffer (Content-Length on HTTP).
    Full(Bytes),
    /// Incremental chunk stream (HTTP chunked / HTTP/2 DATA / HTTP/3 DATA frames).
    Chunks(PinStream),
}

/// Protocol-agnostic query response used by axum and the HTTP/3 server loop.
pub struct QueryPayload {
    /// HTTP status code (200 on success).
    pub status: StatusCode,
    /// `Content-Type` header value.
    pub content_type: String,
    /// Result column names (exposed as JSON array in `x-columns` header).
    pub columns: Vec<String>,
    /// Exact row count when known without consuming the body.
    pub row_count: Option<usize>,
    /// Response bytes (buffered or streaming).
    pub body: QueryBody,
}

/// Admit exactly one read-only SQL query (`Statement::Query`).
pub fn ensure_read_only(sql: &str) -> Result<(), ApiError> {
    use sqlparser::ast::Statement;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let statements = Parser::parse_sql(&GenericDialect, sql)
        .map_err(|e| ApiError::bad_request(format!("sql parse error: {e}")))?;
    match statements.as_slice() {
        [Statement::Query(_)] => Ok(()),
        [_] => Err(ApiError::bad_request("only read-only queries are allowed")),
        _ => Err(ApiError::bad_request(
            "exactly one statement per request is allowed",
        )),
    }
}

/// Execute a SQL request into a protocol-agnostic [`QueryPayload`].
///
/// Planning and schema resolution happen before this returns. Buffered bodies
/// are fully materialized here; streaming bodies pull `RecordBatch`es lazily from
/// DataFusion's `execute_stream` as the transport drains the chunk stream.
#[instrument(skip(ctx), fields(sql = %req.query))]
pub async fn run_query(ctx: &SessionContext, req: &SqlRequest) -> Result<QueryPayload, ApiError> {
    ensure_read_only(&req.query)?;
    let format = req.resolved_format()?;
    let stream = req.stream.unwrap_or(false);
    let max_rows = req.max_rows;

    let df = ctx
        .sql(&req.query)
        .await
        .map_err(|e| ApiError::bad_request(format!("query error: {e}")))?;
    let columns: Vec<String> = df
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_string())
        .collect();

    let arrow_schema: SchemaRef = df.schema().inner().clone();
    if !stream {
        let batches = df
            .collect()
            .await
            .map_err(|e| ApiError::internal(format!("collect failed: {e}")))?;
        let batches = apply_max_rows(batches, max_rows);
        let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let (content_type, bytes) = match format {
            QueryFormat::Json => (
                JSON_CONTENT_TYPE,
                json_envelope(&columns, &batches).map_err(ApiError::internal)?,
            ),
            QueryFormat::ArrowIpc => {
                let schema = batches
                    .first()
                    .map_or_else(|| arrow_schema.clone(), RecordBatch::schema);
                let mut writer = StreamWriter::try_new(Vec::new(), &schema)
                    .map_err(|e| ApiError::internal(format!("ipc init: {e}")))?;
                for b in &batches {
                    writer
                        .write(b)
                        .map_err(|e| ApiError::internal(format!("ipc write: {e}")))?;
                }
                writer
                    .finish()
                    .map_err(|e| ApiError::internal(format!("ipc finish: {e}")))?;
                let raw = writer
                    .into_inner()
                    .map_err(|e| ApiError::internal(format!("ipc into_inner: {e}")))?;
                (ARROW_IPC_CONTENT_TYPE, raw)
            }
        };
        return Ok(QueryPayload {
            status: StatusCode::OK,
            content_type: content_type.to_string(),
            columns,
            row_count: Some(row_count),
            body: QueryBody::Full(Bytes::from(bytes)),
        });
    }

    let inner = df
        .execute_stream()
        .await
        .map_err(|e| ApiError::internal(format!("execute_stream failed: {e}")))?;
    let schema: SchemaRef = inner.schema();
    let content_type = match format {
        QueryFormat::ArrowIpc => ARROW_IPC_CONTENT_TYPE,
        QueryFormat::Json => NDJSON_CONTENT_TYPE,
    };
    let state = BatchStreamState {
        inner,
        encoder: match format {
            QueryFormat::Json => StreamEncoder::Ndjson,
            QueryFormat::ArrowIpc => {
                let shared = SharedBuf::default();
                let writer = StreamWriter::try_new(shared.clone(), &schema)
                    .map_err(|e| ApiError::internal(format!("ipc stream init: {e}")))?;
                StreamEncoder::Arrow {
                    writer: Box::new(writer),
                    shared,
                }
            }
        },
        remaining: max_rows,
        done: false,
    };
    let body_stream = futures::stream::unfold(state, step_stream).boxed();
    Ok(QueryPayload {
        status: StatusCode::OK,
        content_type: content_type.to_string(),
        columns,
        row_count: None,
        body: QueryBody::Chunks(Box::pin(body_stream)),
    })
}

fn apply_max_rows(batches: Vec<RecordBatch>, max_rows: Option<usize>) -> Vec<RecordBatch> {
    let Some(mut limit) = max_rows else {
        return batches;
    };
    let mut out = Vec::new();
    for batch in batches {
        if limit == 0 {
            break;
        }
        if batch.num_rows() <= limit {
            limit -= batch.num_rows();
            out.push(batch);
        } else {
            out.push(batch.slice(0, limit));
            break;
        }
    }
    out
}

struct BatchStreamState {
    inner: SendableRecordBatchStream,
    encoder: StreamEncoder,
    remaining: Option<usize>,
    done: bool,
}

enum StreamEncoder {
    Ndjson,
    Arrow {
        writer: Box<StreamWriter<SharedBuf>>,
        shared: SharedBuf,
    },
}

#[derive(Clone, Default)]
struct SharedBuf(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self
            .0
            .lock()
            .map_err(|_| std::io::Error::other("ipc buffer poisoned"))?;
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl SharedBuf {
    fn take(&self) -> Result<Vec<u8>, String> {
        let mut guard = self
            .0
            .lock()
            .map_err(|_| "ipc buffer poisoned".to_string())?;
        Ok(std::mem::take(&mut *guard))
    }
}

async fn step_stream(
    mut st: BatchStreamState,
) -> Option<(Result<Bytes, String>, BatchStreamState)> {
    if st.done {
        return None;
    }
    loop {
        if st.remaining == Some(0) {
            st.done = true;
            return finish_encoder(&mut st.encoder).map(|r| (r.map(Bytes::from), st));
        }
        match st.inner.next().await {
            Some(Ok(batch)) => {
                if batch.num_rows() == 0 {
                    continue;
                }
                let batch = match st.remaining.as_mut() {
                    Some(rem) => {
                        let take = (*rem).min(batch.num_rows());
                        *rem -= take;
                        if take < batch.num_rows() {
                            batch.slice(0, take)
                        } else {
                            batch
                        }
                    }
                    None => batch,
                };
                let encoded = match &mut st.encoder {
                    StreamEncoder::Ndjson => json_ndjson_batch(&batch),
                    StreamEncoder::Arrow { writer, shared } => writer
                        .write(&batch)
                        .and_then(|()| writer.flush())
                        .map_err(|e| format!("ipc chunk write: {e}"))
                        .and_then(|()| shared.take()),
                };
                match encoded {
                    Ok(bytes) if bytes.is_empty() => continue,
                    Ok(bytes) => return Some((Ok(Bytes::from(bytes)), st)),
                    Err(e) => {
                        st.done = true;
                        return Some((Err(e), st));
                    }
                }
            }
            Some(Err(e)) => {
                st.done = true;
                return Some((Err(format!("query stream error: {e}")), st));
            }
            None => {
                st.done = true;
                return finish_encoder(&mut st.encoder).map(|r| (r.map(Bytes::from), st));
            }
        }
    }
}

fn finish_encoder(enc: &mut StreamEncoder) -> Option<Result<Vec<u8>, String>> {
    match enc {
        StreamEncoder::Ndjson => None,
        StreamEncoder::Arrow { writer, shared } => match writer
            .finish()
            .map_err(|e| format!("ipc finish: {e}"))
            .and_then(|()| shared.take())
        {
            Ok(bytes) if bytes.is_empty() => None,
            Ok(bytes) => Some(Ok(bytes)),
            Err(e) => Some(Err(e)),
        },
    }
}

fn canonical_json_columns(batch: &RecordBatch) -> Result<Vec<ArrayRef>, String> {
    (0..batch.num_columns())
        .map(|i| {
            let col = batch.column(i);
            match col.data_type() {
                DataType::Utf8View | DataType::LargeUtf8 | DataType::Dictionary(_, _) => {
                    cast(col, &DataType::Utf8).map_err(|e| format!("cast to Utf8: {e}"))
                }
                _ => Ok(Arc::clone(col)),
            }
        })
        .collect()
}

fn write_json_cell(out: &mut Vec<u8>, col: &ArrayRef, row: usize) -> Result<(), String> {
    if col.is_null(row) {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    match col.data_type() {
        DataType::Int64 => {
            let a = col
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or("Int64 downcast failed")?;
            serde_json::to_writer(&mut *out, &a.value(row)).map_err(|e| e.to_string())
        }
        DataType::Int32 => {
            let a = col
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or("Int32 downcast failed")?;
            serde_json::to_writer(&mut *out, &a.value(row)).map_err(|e| e.to_string())
        }
        DataType::UInt64 => {
            let a = col
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or("UInt64 downcast failed")?;
            serde_json::to_writer(&mut *out, &a.value(row)).map_err(|e| e.to_string())
        }
        DataType::Float64 => {
            let a = col
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or("Float64 downcast failed")?;
            let v = a.value(row);
            if v.is_finite() {
                serde_json::to_writer(&mut *out, &v).map_err(|e| e.to_string())
            } else {
                out.extend_from_slice(b"null");
                Ok(())
            }
        }
        DataType::Boolean => {
            let a = col
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or("Boolean downcast failed")?;
            serde_json::to_writer(&mut *out, &a.value(row)).map_err(|e| e.to_string())
        }
        DataType::Utf8 => {
            let a = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("Utf8 downcast failed")?;
            serde_json::to_writer(&mut *out, a.value(row)).map_err(|e| e.to_string())
        }
        other => Err(format!("unsupported JSON column type: {other}")),
    }
}

fn json_envelope(columns: &[String], batches: &[RecordBatch]) -> Result<Vec<u8>, String> {
    let row_count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let mut out = Vec::with_capacity(64 + row_count * 32);
    out.extend_from_slice(b"{\"columns\":");
    serde_json::to_writer(&mut out, columns).map_err(|e| e.to_string())?;
    out.extend_from_slice(b",\"row_count\":");
    serde_json::to_writer(&mut out, &row_count).map_err(|e| e.to_string())?;
    out.extend_from_slice(b",\"rows\":[");
    let mut first_row = true;
    for batch in batches {
        let cols = canonical_json_columns(batch)?;
        for r in 0..batch.num_rows() {
            if !first_row {
                out.push(b',');
            }
            first_row = false;
            out.push(b'[');
            for (c, col) in cols.iter().enumerate() {
                if c > 0 {
                    out.push(b',');
                }
                write_json_cell(&mut out, col, r)?;
            }
            out.push(b']');
        }
    }
    out.extend_from_slice(b"]}");
    Ok(out)
}

fn json_ndjson_batch(batch: &RecordBatch) -> Result<Vec<u8>, String> {
    let cols = canonical_json_columns(batch)?;
    let keys: Vec<Vec<u8>> = (0..batch.num_columns())
        .map(|i| serde_json::to_vec(batch.schema().field(i).name()).map_err(|e| e.to_string()))
        .collect::<Result<_, _>>()?;
    let mut out = Vec::with_capacity(batch.num_rows() * 64);
    for r in 0..batch.num_rows() {
        out.push(b'{');
        for (c, col) in cols.iter().enumerate() {
            if c > 0 {
                out.push(b',');
            }
            out.extend_from_slice(&keys[c]);
            out.push(b':');
            write_json_cell(&mut out, col, r)?;
        }
        out.extend_from_slice(b"}\n");
    }
    Ok(out)
}

/// Build a standard HTTP response from a [`QueryPayload`].
pub fn into_axum_response(payload: QueryPayload) -> Response {
    let mut builder = Response::builder()
        .status(payload.status)
        .header(header::CONTENT_TYPE, &payload.content_type);
    if let Ok(cols) = serde_json::to_string(&payload.columns) {
        builder = builder.header("x-columns", cols);
    }
    if let Some(n) = payload.row_count {
        builder = builder.header("x-row-count", n.to_string());
    }
    let body = match payload.body {
        QueryBody::Full(bytes) => axum::body::Body::from(bytes),
        QueryBody::Chunks(stream) => {
            let frames = stream.map(|item| item.map_err(std::io::Error::other));
            axum::body::Body::from_stream(frames)
        }
    };
    match builder.body(body) {
        Ok(resp) => resp,
        Err(e) => ApiError::internal(format!("response build: {e}")).into_response(),
    }
}

/// Header name carrying JSON-encoded column names on responses.
pub const COLUMNS_HEADER: &str = "x-columns";

/// Deserialize an Arrow IPC stream byte slice back into `RecordBatch`es (used by clients/tests).
pub fn decode_arrow_ipc(bytes: &[u8]) -> Result<Vec<RecordBatch>, String> {
    let cursor = std::io::Cursor::new(bytes);
    let reader = arrow::ipc::reader::StreamReader::try_new(cursor, None)
        .map_err(|e| format!("ipc reader init: {e}"))?;
    reader
        .map(|r| r.map_err(|e| format!("ipc batch: {e}")))
        .collect::<Result<Vec<_>, _>>()
        .map(|v| v.into_iter().filter(|b| b.num_rows() > 0).collect())
}

/// Deserialize JSON lines from an NDJSON stream body (used by clients/tests).
pub fn decode_ndjson(bytes: &[u8]) -> Result<Vec<serde_json::Value>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| e.to_string())?;
    let mut rows = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        rows.push(serde_json::from_str(line).map_err(|e| format!("ndjson line: {e}"))?);
    }
    Ok(rows)
}
