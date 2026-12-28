//! Wire seam: the Postgres wire protocol front door (pgwire 0.29).
//!
//! Each TCP connection is driven by pgwire's `process_socket` with a
//! `PgWireServerHandlers` factory. The simple-query handler is the real path:
//! SQL string -> DataFusion -> `RecordBatch`es -> `DataRowEncoder` rows.
//!
//! Honesty rules (a BI tool must never see fake success):
//! - `BEGIN`/`COMMIT`/...: explicit "transactions not supported" error
//! - extended query protocol: explicit "not supported" error (pgwire's
//!   `PlaceholderExtendedQueryHandler` panics with `unimplemented!()`, so we
//!   implement the trait ourselves and return a proper error)
//! - unsupported Arrow type: error response naming the column and type, never a panic

use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, NaiveDateTime};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
    TimestampMicrosecondArray, TimestampMillisecondArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use futures::stream;
use futures::StreamExt;
use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::copy::NoopCopyHandler;
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldFormat, FieldInfo,
    QueryResponse, Response,
};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::{ClientInfo, NoopErrorHandler, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::messages::PgWireBackendMessage;
use pgwire::tokio::process_socket;
use tokio::net::TcpListener;
use tracing::{info, instrument};

use crate::engine;

/// Map an Arrow type to its Postgres wire type.
///
/// Supported: Int64, Int32, Float64, Utf8/LargeUtf8, Boolean,
/// Timestamp(millis/micros, timezone ignored and sent as naive). Anything else
/// is reported as an error — the caller turns it into an error response.
pub fn pg_type_for_arrow(data_type: &DataType) -> std::result::Result<Type, String> {
    match data_type {
        DataType::Int64 => Ok(Type::INT8),
        DataType::Int32 => Ok(Type::INT4),
        DataType::Float64 => Ok(Type::FLOAT8),
        // DF46 emits Utf8View for Parquet strings.
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(Type::TEXT),
        DataType::Boolean => Ok(Type::BOOL),
        DataType::Timestamp(TimeUnit::Millisecond, _) => Ok(Type::TIMESTAMP),
        DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Type::TIMESTAMP),
        // DataFusion dictionary-encodes Utf8 GROUP BY keys; the wire type is
        // the value type (data is canonicalized by ).
        DataType::Dictionary(_, value_type) => pg_type_for_arrow(value_type),
        other => Err(format!(
            "unsupported arrow type {other} (supported: Int64, Int32, Float64, Utf8/LargeUtf8/Utf8View, Boolean, Timestamp(ms/us), Dictionary of those)"
        )),
    }
}

/// Build the wire `FieldInfo` schema for an Arrow schema. Fails (naming the
/// column) on the first unsupported type, before any row is produced.
pub fn field_infos(schema: &Schema) -> std::result::Result<Arc<Vec<FieldInfo>>, String> {
    let fields = schema
        .fields()
        .iter()
        .map(|f| {
            let pg_type = pg_type_for_arrow(f.data_type())
                .map_err(|e| format!("column '{}': {e}", f.name()))?;
            Ok(FieldInfo::new(
                f.name().clone(),
                None,
                None,
                pg_type,
                FieldFormat::Text,
            ))
        })
        .collect::<std::result::Result<Vec<_>, String>>()?;
    Ok(Arc::new(fields))
}

/// DataFusion dictionary-encodes Utf8 group keys; cast them back to Utf8 for
/// encoding. Other columns pass through untouched.
fn canonical_column(col: &ArrayRef) -> std::result::Result<ArrayRef, String> {
    match col.data_type() {
        DataType::Dictionary(_, value_type) => {
            cast(col, value_type).map_err(|e| format!("casting dictionary column: {e}"))
        }
        // DF46 Parquet scans emit Utf8View; encode_value only knows Utf8.
        DataType::Utf8View => {
            cast(col, &DataType::Utf8).map_err(|e| format!("casting Utf8View column: {e}"))
        }
        _ => Ok(col.clone()),
    }
}

fn ts_millis_to_naive(v: i64) -> std::result::Result<NaiveDateTime, String> {
    DateTime::from_timestamp_millis(v)
        .map(|dt| dt.naive_utc())
        .ok_or_else(|| format!("timestamp millis value {v} out of representable range"))
}

fn ts_micros_to_naive(v: i64) -> std::result::Result<NaiveDateTime, String> {
    DateTime::from_timestamp_micros(v)
        .map(|dt| dt.naive_utc())
        .ok_or_else(|| format!("timestamp micros value {v} out of representable range"))
}

/// Encode one cell of a canonical (non-dictionary) column.
fn encode_value(
    encoder: &mut DataRowEncoder,
    col: &ArrayRef,
    row: usize,
) -> std::result::Result<(), String> {
    macro_rules! null {
        () => {
            encoder
                .encode_field(&Option::<String>::None)
                .map_err(|e| e.to_string())
        };
    }
    if col.is_null(row) {
        return null!();
    }
    match col.data_type() {
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().unwrap();
            encoder.encode_field(&Some(a.value(row))).map_err(|e| e.to_string())
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().unwrap();
            encoder.encode_field(&Some(a.value(row))).map_err(|e| e.to_string())
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().unwrap();
            encoder.encode_field(&Some(a.value(row))).map_err(|e| e.to_string())
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            let a = col
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("internal error: Utf8 column did not downcast to StringArray")?;
            encoder
                .encode_field(&Some(a.value(row).to_owned()))
                .map_err(|e| e.to_string())
        }
        DataType::Boolean => {
            let a = col.as_any().downcast_ref::<BooleanArray>().unwrap();
            encoder.encode_field(&Some(a.value(row))).map_err(|e| e.to_string())
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let a = col
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or("internal error: Timestamp(ms) column did not downcast to TimestampMillisecondArray")?;
            encoder
                .encode_field(&Some(ts_millis_to_naive(a.value(row))?))
                .map_err(|e| e.to_string())
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let a = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("internal error: Timestamp(us) column did not downcast to TimestampMicrosecondArray")?;
            encoder
                .encode_field(&Some(ts_micros_to_naive(a.value(row))?))
                .map_err(|e| e.to_string())
        }
        other => Err(format!(
            "unsupported arrow type {other} (supported: Int64, Int32, Float64, Utf8/LargeUtf8/Utf8View, Boolean, Timestamp(ms/us))"
        )),
    }
}

/// Convert query result batches into wire `DataRow`s. Returns a clear error
/// (never panics) on unsupported column types or encoding failures.
pub fn encode_rows(
    schema: &Schema,
    batches: &[RecordBatch],
) -> std::result::Result<(Arc<Vec<FieldInfo>>, Vec<DataRow>), String> {
    let fields = field_infos(schema)?;
    let mut rows = Vec::new();
    for batch in batches {
        let columns: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(canonical_column)
            .collect::<std::result::Result<_, String>>()?;
        for row in 0..batch.num_rows() {
            let mut encoder = DataRowEncoder::new(fields.clone());
            for col in &columns {
                encode_value(&mut encoder, col, row)?;
            }
            rows.push(encoder.finish().map_err(|e| e.to_string())?);
        }
    }
    Ok((fields, rows))
}

fn error_response(code: &str, message: String) -> Response<'static> {
    Response::Error(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        code.to_owned(),
        message,
    )))
}

/// Transaction statements get an honest answer instead of a fake `BEGIN`.
fn transaction_error(keyword: &str) -> Response<'static> {
    error_response(
        "0A000",
        format!("{keyword}: transactions are not supported by pgwire-sql-endpoint (read-only, auto-commit endpoint)"),
    )
}

const EXTENDED_PROTOCOL_ERROR: &str =
    "extended query protocol (prepared statements / bind-execute) is not supported by pgwire-sql-endpoint; use simple queries (psql, JDBC simple mode)";

fn first_keyword(sql: &str) -> Option<String> {
    sql.split_whitespace()
        .next()
        .map(|w| w.trim_end_matches(';').to_ascii_uppercase())
}

/// Execute one SQL statement against the engine and shape the wire response.
/// Shared by the wire handler and testable in-process (no sockets).
pub async fn dispatch_sql(ctx: &SessionContext, query: &str) -> Response<'static> {
    if query.trim().is_empty() {
        return Response::EmptyQuery;
    }
    match first_keyword(query).as_deref() {
        Some("BEGIN") | Some("START") => return transaction_error("BEGIN"),
        Some("COMMIT") | Some("END") => return transaction_error("COMMIT"),
        Some("ROLLBACK") | Some("ABORT") => return transaction_error("ROLLBACK"),
        Some("SAVEPOINT") | Some("RELEASE") => {
            return error_response(
                "0A000",
                "SAVEPOINT/RELEASE: transactions are not supported".to_owned(),
            )
        }
        _ => {}
    }

    match engine::run_query(ctx, query).await {
        Ok((batches, elapsed)) => {
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let Some(first) = batches.first() else {
                // Empty result set: no schema to describe.
                let rows: Vec<PgWireResult<DataRow>> = Vec::new();
                return Response::Query(QueryResponse::new(Arc::new(vec![]), stream::iter(rows)));
            };
            match encode_rows(first.schema().as_ref(), &batches) {
                Ok((fields, rows_vec)) => {
                    info!(rows, ?elapsed, "wire query complete");
                    Response::Query(QueryResponse::new(fields, stream::iter(rows_vec).map(Ok)))
                }
                Err(message) => {
                    tracing::warn!(%message, "unsupported column type in query result");
                    error_response("0A000", message)
                }
            }
        }
        Err(e) => error_response("XX000", format!("query failed: {e:#}")),
    }
}

/// Per-connection session: the shared engine plus protocol handler impls.
pub struct EndpointSession {
    ctx: Arc<SessionContext>,
}

#[async_trait]
impl NoopStartupHandler for EndpointSession {
    async fn post_startup<C>(
        &self,
        client: &mut C,
        _message: pgwire::messages::PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + futures::Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        info!(peer = ?client.socket_addr(), "connection established");
        Ok(())
    }
}

#[async_trait]
impl SimpleQueryHandler for EndpointSession {
    #[instrument(skip(self, _client), fields(sql = %query))]
    async fn do_query<'a, C>(
        &self,
        _client: &mut C,
        query: &'a str,
    ) -> PgWireResult<Vec<Response<'a>>>
    where
        C: ClientInfo + futures::Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        Ok(vec![dispatch_sql(&self.ctx, query).await])
    }
}

/// The extended protocol is deliberately not implemented: an explicit error
/// beats pgwire's `PlaceholderExtendedQueryHandler`, which panics with
/// `unimplemented!()` and would drop the connection (and log a panic).
#[async_trait]
impl ExtendedQueryHandler for EndpointSession {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(NoopQueryParser::new())
    }

    async fn do_query<'a, 'b: 'a, C>(
        &'b self,
        _client: &mut C,
        _portal: &'a Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response<'a>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "0A000".to_owned(),
            EXTENDED_PROTOCOL_ERROR.to_owned(),
        ))))
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        _statement: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "0A000".to_owned(),
            EXTENDED_PROTOCOL_ERROR.to_owned(),
        ))))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        _portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        Err(PgWireError::UserError(Box::new(ErrorInfo::new(
            "ERROR".to_owned(),
            "0A000".to_owned(),
            EXTENDED_PROTOCOL_ERROR.to_owned(),
        ))))
    }
}

/// Factory handed to pgwire's `process_socket`.
pub struct EndpointFactory {
    session: Arc<EndpointSession>,
}

impl PgWireServerHandlers for EndpointFactory {
    type StartupHandler = EndpointSession;
    type SimpleQueryHandler = EndpointSession;
    type ExtendedQueryHandler = EndpointSession;
    type CopyHandler = NoopCopyHandler;
    type ErrorHandler = NoopErrorHandler;

    fn startup_handler(&self) -> Arc<Self::StartupHandler> {
        self.session.clone()
    }

    fn simple_query_handler(&self) -> Arc<Self::SimpleQueryHandler> {
        self.session.clone()
    }

    fn extended_query_handler(&self) -> Arc<Self::ExtendedQueryHandler> {
        self.session.clone()
    }

    fn copy_handler(&self) -> Arc<Self::CopyHandler> {
        Arc::new(NoopCopyHandler)
    }

    fn error_handler(&self) -> Arc<Self::ErrorHandler> {
        Arc::new(NoopErrorHandler)
    }
}

#[instrument(skip(socket, factory), fields(%peer))]
async fn handle_connection(
    socket: tokio::net::TcpStream,
    peer: SocketAddr,
    factory: Arc<EndpointFactory>,
) {
    if let Err(e) = process_socket(socket, None, factory).await {
        tracing::warn!(%peer, error = %e, "connection error");
    }
}

/// Accept loop: the pgwire endpoint front door.
#[instrument(skip(ctx))]
pub async fn serve(ctx: Arc<SessionContext>, addr: SocketAddr) -> Result<()> {
    let factory = Arc::new(EndpointFactory {
        session: Arc::new(EndpointSession { ctx }),
    });
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "pgwire endpoint listening");
    loop {
        let (socket, peer) = listener.accept().await?;
        info!(%peer, "connection accepted");
        let factory_ref = factory.clone();
        tokio::spawn(handle_connection(socket, peer, factory_ref));
    }
}
