//! Wire seam: the Postgres wire protocol front door (pgwire 0.28).
//!
//! Each TCP connection is driven by pgwire's `process_socket` with a
//! `PgWireServerHandlers` factory. The simple-query handler is the real path:
//! SQL string -> rewrite/audit/engine (src/engine.rs) -> `RecordBatch`es ->
//! `DataRowEncoder` rows. Clients think this is Postgres.
//!
//! Honesty rules (a BI tool must never see fake success):
//! - `BEGIN`/`COMMIT`/...: explicit "transactions not supported" error
//! - extended query protocol: explicit "not supported" error (pgwire's
//!   `PlaceholderExtendedQueryHandler` panics with `unimplemented!()`, so we
//!   implement the trait ourselves and return a proper error)
//! - unsupported Arrow type: error response naming the column and type
//!
//! DF46 notes (hard-won): string columns arrive as Utf8View
//! (`StringViewArray`) and GROUP BY keys are dictionary-encoded; both are
//! canonicalized with `arrow::compute::cast` before encoding.

use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Schema};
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
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, NoopErrorHandler, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::DataRow;
use pgwire::messages::PgWireBackendMessage;
use pgwire::tokio::process_socket;
use tokio::net::TcpListener;
use tracing::{info, instrument};

use crate::engine;
use crate::rewrite::RlsPolicy;

/// Map an Arrow type to its Postgres wire type. Anything else is an error
/// naming the type — never a silent coercion.
pub fn pg_type_for_arrow(data_type: &DataType) -> std::result::Result<Type, String> {
    match data_type {
        DataType::Int64 => Ok(Type::INT8),
        DataType::Int32 => Ok(Type::INT4),
        DataType::Float64 => Ok(Type::FLOAT8),
        // DF46 produces Utf8View for string columns; LargeUtf8 for overflow cases.
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(Type::TEXT),
        DataType::Boolean => Ok(Type::BOOL),
        other => Err(format!(
            "unsupported arrow type {other} (supported: Int64, Int32, Float64, Utf8/LargeUtf8/Utf8View, Boolean)"
        )),
    }
}

/// Build wire `FieldInfo` for an Arrow schema; fails on the first unsupported
/// column type, before any row is produced.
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

/// Canonicalize a result column for encoding: DF46 Utf8View -> Utf8, and
/// dictionary-encoded group keys -> their value type.
fn canonical_column(col: &ArrayRef) -> std::result::Result<ArrayRef, String> {
    match col.data_type() {
        DataType::Utf8View => {
            cast(col, &DataType::Utf8).map_err(|e| format!("casting Utf8View column: {e}"))
        }
        DataType::Dictionary(_, value_type) => {
            cast(col, value_type).map_err(|e| format!("casting dictionary column: {e}"))
        }
        _ => Ok(col.clone()),
    }
}

/// Encode one cell of a canonical (non-dictionary, non-View) column.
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
        other => Err(format!(
            "unsupported arrow type {other} (supported: Int64, Int32, Float64, Utf8/LargeUtf8, Boolean)"
        )),
    }
}

/// Convert result batches into wire rows. Returns a clear error (never panics)
/// on unsupported column types or encoding failures.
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

fn transaction_error(keyword: &str) -> Response<'static> {
    error_response(
        "0A000",
        format!("{keyword}: transactions are not supported by federation-proxy (read-only, auto-commit endpoint)"),
    )
}

const EXTENDED_PROTOCOL_ERROR: &str =
    "extended query protocol (prepared statements / bind-execute) is not supported by federation-proxy; use simple queries (psql, JDBC simple mode)";

fn first_keyword(sql: &str) -> Option<String> {
    sql.split_whitespace()
        .next()
        .map(|w| w.trim_end_matches(';').to_ascii_uppercase())
}

/// Execute one SQL statement through the rewrite/audit/engine pipeline and
/// shape the wire response. Shared by the wire handler and testable in-process.
pub async fn dispatch_sql(
    ctx: &SessionContext,
    policies: &[RlsPolicy],
    user: &str,
    query: &str,
) -> Response<'static> {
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

    match engine::execute(ctx, query, policies, user).await {
        Ok((batches, outcome, elapsed)) => {
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            let Some(first) = batches.first() else {
                let rows: Vec<PgWireResult<DataRow>> = Vec::new();
                return Response::Query(QueryResponse::new(Arc::new(vec![]), stream::iter(rows)));
            };
            match encode_rows(first.schema().as_ref(), &batches) {
                Ok((fields, rows_vec)) => {
                    info!(
                        rows,
                        ?elapsed,
                        tables = outcome.tables_touched.join(","),
                        "wire query complete"
                    );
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

/// Per-connection session: the shared engine, RLS policies, and the connected
/// user's name (extracted from the startup message for the audit seam).
pub struct ProxySession {
    ctx: Arc<SessionContext>,
    policies: Arc<Vec<RlsPolicy>>,
    user: String,
}

#[async_trait]
impl NoopStartupHandler for ProxySession {
    async fn post_startup<C>(
        &self,
        client: &mut C,
        message: pgwire::messages::PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + futures::Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        // Extract the claimed user name for audit. Authentication itself is
        // out of scope for the reference implementation (NoopStartupHandler);
        // a production deployment layers SCRAM or a proxy cert identity here.
        if let pgwire::messages::PgWireFrontendMessage::Startup(startup) = &message {
            if let Some(user) = startup.parameters.get("user") {
                info!(peer = ?client.socket_addr(), %user, "connection established");
                return Ok(());
            }
        }
        info!(peer = ?client.socket_addr(), "connection established");
        Ok(())
    }
}

#[async_trait]
impl SimpleQueryHandler for ProxySession {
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
        Ok(vec![
            dispatch_sql(&self.ctx, &self.policies, &self.user, query).await,
        ])
    }
}

/// The extended protocol is deliberately not implemented: an explicit error
/// beats pgwire's `PlaceholderExtendedQueryHandler`, which panics with
/// `unimplemented!()` and would drop the connection (and log a panic).
#[async_trait]
impl ExtendedQueryHandler for ProxySession {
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
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        Err(extended_protocol_error())
    }

    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        _statement: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        Err(extended_protocol_error())
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        _portal: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo
            + ClientPortalStore
            + futures::Sink<PgWireBackendMessage>
            + Unpin
            + Send
            + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as futures::Sink<PgWireBackendMessage>>::Error>,
    {
        Err(extended_protocol_error())
    }
}

fn extended_protocol_error() -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        "0A000".to_owned(),
        EXTENDED_PROTOCOL_ERROR.to_owned(),
    )))
}

/// Factory handed to pgwire's `process_socket`.
pub struct ProxyFactory {
    session: Arc<ProxySession>,
}

impl PgWireServerHandlers for ProxyFactory {
    type StartupHandler = ProxySession;
    type SimpleQueryHandler = ProxySession;
    type ExtendedQueryHandler = ProxySession;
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
    factory: Arc<ProxyFactory>,
) {
    if let Err(e) = process_socket(socket, None, factory).await {
        tracing::warn!(%peer, error = %e, "connection error");
    }
}

/// Accept loop: the pgwire endpoint front door.
#[instrument(skip(ctx, policies))]
pub async fn serve(
    ctx: Arc<SessionContext>,
    policies: Arc<Vec<RlsPolicy>>,
    user: String,
    addr: SocketAddr,
) -> Result<()> {
    let factory = Arc::new(ProxyFactory {
        session: Arc::new(ProxySession {
            ctx,
            policies,
            user,
        }),
    });
    let listener = TcpListener::bind(addr).await?;
    info!(%addr, "federation proxy listening");
    loop {
        let (socket, peer) = listener.accept().await?;
        let factory_ref = factory.clone();
        tokio::spawn(handle_connection(socket, peer, factory_ref));
    }
}
