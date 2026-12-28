//! The Flight SQL service: a `FlightSqlService` impl over a DataFusion `SessionContext`.
//!
//! Statement flow (the only query path implemented):
//!   GetFlightInfo(CommandStatementQuery) — plan the SQL, cache the physical
//!     plan under a numeric handle, return FlightInfo whose ticket carries it.
//!   DoGet(TicketStatementQuery) — look the plan up, execute it as a
//!     `SendableRecordBatchStream`, and encode on the fly with
//!     `FlightDataEncoderBuilder` (zero-copy IPC, backpressure-aware).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::metadata::{SqlInfoData, SqlInfoDataBuilder};
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    Any, Command, CommandGetSqlInfo, CommandStatementQuery, ProstMessageExt, SqlInfo,
    TicketStatementQuery,
};
use arrow_flight::{FlightEndpoint, FlightInfo, HandshakeRequest, HandshakeResponse, Ticket};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::error::ArrowError;
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::execute_stream;
use datafusion::physical_plan::ExecutionPlan;
use futures::{Stream, TryStreamExt};
use prost::Message;
use tonic::{Request, Response, Status, Streaming};

fn internal(desc: &str, e: impl std::fmt::Display) -> Status {
    Status::internal(format!("{desc}: {e} at {}:{}", file!(), line!()))
}

/// Minimal SqlInfo set advertised to JDBC/ODBC/ADBC clients.
fn sql_info_data() -> &'static SqlInfoData {
    static SQL_INFO: OnceLock<SqlInfoData> = OnceLock::new();
    SQL_INFO.get_or_init(|| {
        let mut builder = SqlInfoDataBuilder::new();
        builder.append(SqlInfo::FlightSqlServerName, "flight-sql-endpoint");
        builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
        // Arrow IPC format version implemented by arrow-flight 54.
        builder.append(SqlInfo::FlightSqlServerArrowVersion, "1.3");
        builder.append(SqlInfo::FlightSqlServerReadOnly, true);
        builder.append(SqlInfo::FlightSqlServerSql, true);
        builder.build().expect("building static SqlInfo data")
    })
}

/// Build the wire ticket for a cached-plan handle: an `Any`-wrapped
/// `TicketStatementQuery` whose `statement_handle` is the decimal handle.
pub(crate) fn ticket_for_handle(id: u64) -> Ticket {
    let stmt = TicketStatementQuery {
        statement_handle: id.to_string().into(),
    };
    Ticket {
        ticket: stmt.as_any().encode_to_vec().into(),
    }
}

/// Decode the handle out of a DoGet ticket. Unit-tested roundtrip.
// tonic::Status is 128 bytes and the FlightSqlService trait fixes it as the
// error type, so large-Err is unavoidable in this stack.
#[allow(clippy::result_large_err)]
pub(crate) fn handle_from_ticket(ticket: &Ticket) -> Result<u64, Status> {
    let any = Any::decode(&*ticket.ticket)
        .map_err(|e| Status::invalid_argument(format!("ticket is not a protobuf Any: {e}")))?;
    match Command::try_from(any)
        .map_err(|e| Status::invalid_argument(format!("ticket is not a Flight SQL command: {e}")))?
    {
        Command::TicketStatementQuery(stmt) => {
            let handle = String::from_utf8(stmt.statement_handle.to_vec()).map_err(|e| {
                Status::invalid_argument(format!("ticket handle is not UTF-8: {e}"))
            })?;
            handle
                .parse::<u64>()
                .map_err(|e| Status::invalid_argument(format!("ticket handle is not numeric: {e}")))
        }
        other => Err(Status::invalid_argument(format!(
            "ticket is not a TicketStatementQuery: {}",
            other.type_url()
        ))),
    }
}

/// Flight SQL endpoint state: the DataFusion context plus the plan cache that
/// ties GetFlightInfo tickets to planned statements.
#[derive(Clone)]
pub struct FlightSqlEndpoint {
    ctx: SessionContext,
    plans: Arc<Mutex<HashMap<u64, Arc<dyn ExecutionPlan>>>>,
    next_id: Arc<AtomicU64>,
}

impl FlightSqlEndpoint {
    pub fn new(ctx: SessionContext) -> Self {
        Self {
            ctx,
            plans: Arc::new(Mutex::new(HashMap::new())),
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    fn cache_plan(&self, plan: Arc<dyn ExecutionPlan>) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        self.plans
            .lock()
            .expect("plan cache poisoned")
            .insert(id, plan);
        id
    }

    #[allow(clippy::result_large_err)] // tonic::Status is large by design (see above)
    fn take_plan(&self, id: u64) -> Result<Arc<dyn ExecutionPlan>, Status> {
        self.plans
            .lock()
            .expect("plan cache poisoned")
            .get(&id)
            .cloned()
            .ok_or_else(|| Status::not_found(format!("unknown or expired ticket handle {id}")))
    }

    /// Encode a record-batch stream as an IPC `FlightData` stream.
    fn encode_stream(
        &self,
        schema: SchemaRef,
        batches: impl Stream<Item = Result<datafusion::arrow::record_batch::RecordBatch, ArrowError>>
            + Send
            + 'static,
    ) -> <Self as FlightService>::DoGetStream {
        let encoder = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batches.map_err(FlightError::Arrow));
        Box::pin(encoder.map_err(Status::from))
    }
}

#[tonic::async_trait]
impl FlightSqlService for FlightSqlEndpoint {
    type FlightService = Self;

    /// Permissive no-auth handshake: accept anything, hand back an empty token.
    /// Real auth is a documented non-goal for this reference node.
    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<
        Response<Pin<Box<dyn Stream<Item = Result<HandshakeResponse, Status>> + Send>>>,
        Status,
    > {
        let stream = futures::stream::iter(vec![Ok(HandshakeResponse {
            protocol_version: 0,
            payload: Default::default(),
        })]);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = query.query;
        tracing::info!(sql = %sql, "get_flight_info_statement");
        // Plan (validate) up front so clients get errors at GetFlightInfo time.
        let df = self.ctx.sql(&sql).await.map_err(|e| internal("sql", e))?;
        let plan = df
            .create_physical_plan()
            .await
            .map_err(|e| internal("physical planning", e))?;
        let schema = plan.schema();
        let id = self.cache_plan(plan);

        let endpoint = FlightEndpoint::new().with_ticket(ticket_for_handle(id));
        let info = FlightInfo::new()
            .try_with_schema(schema.as_ref())
            .map_err(|e| internal("schema encoding", e))?
            .with_endpoint(endpoint)
            .with_descriptor(request.into_inner());
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        // The handle travels inside TicketStatementQuery.statement_handle;
        // re-wrap it so we can reuse the tested decoder.
        let wire = Ticket {
            ticket: ticket.as_any().encode_to_vec().into(),
        };
        let id = handle_from_ticket(&wire)?;
        let plan = self.take_plan(id)?;
        let schema = plan.schema();
        tracing::info!(handle = id, "do_get_statement");
        let stream = execute_stream(plan, self.ctx.task_ctx())
            .map_err(|e| internal("execution", e))?
            .map_err(|e| ArrowError::ExternalError(Box::new(e)));
        Ok(Response::new(self.encode_stream(schema, stream)))
    }

    async fn get_flight_info_sql_info(
        &self,
        query: CommandGetSqlInfo,
        request: Request<arrow_flight::FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let flight_descriptor = request.into_inner();
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        let endpoint = FlightEndpoint::new().with_ticket(ticket);
        let flight_info = FlightInfo::new()
            .try_with_schema(query.into_builder(sql_info_data()).schema().as_ref())
            .map_err(|e| internal("sql info schema encoding", e))?
            .with_endpoint(endpoint)
            .with_descriptor(flight_descriptor);
        Ok(Response::new(flight_info))
    }

    async fn do_get_sql_info(
        &self,
        query: CommandGetSqlInfo,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let builder = query.into_builder(sql_info_data());
        let schema = builder.schema();
        let batch = builder
            .build()
            .map_err(|e| internal("building sql info batch", e))?;
        let stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(futures::stream::once(async move { Ok(batch) }))
            .map_err(Status::from);
        Ok(Response::new(Box::pin(stream)))
    }

    /// Required trait item in arrow-flight 54; the server-side SqlInfo table is
    /// static here, so registration is a no-op.
    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_flight::sql::Command;

    #[test]
    fn ticket_handle_roundtrip() {
        for id in [1u64, 42, u64::MAX] {
            let ticket = ticket_for_handle(id);
            assert_eq!(handle_from_ticket(&ticket).unwrap(), id);
        }
    }

    #[test]
    fn ticket_rejects_garbage() {
        let garbage = Ticket {
            ticket: b"not-a-protobuf".to_vec().into(),
        };
        assert!(handle_from_ticket(&garbage).is_err());
    }

    #[test]
    fn ticket_decodes_as_statement_query_command() {
        let ticket = ticket_for_handle(7);
        let any = Any::decode(&*ticket.ticket).unwrap();
        match Command::try_from(any).unwrap() {
            Command::TicketStatementQuery(stmt) => {
                assert_eq!(&stmt.statement_handle[..], b"7");
            }
            other => panic!("expected CommandStatementQuery, got {other:?}"),
        }
    }

    #[test]
    fn sql_info_data_is_sane() {
        let query = CommandGetSqlInfo {
            info: vec![
                SqlInfo::FlightSqlServerName as u32,
                SqlInfo::FlightSqlServerVersion as u32,
                SqlInfo::FlightSqlServerArrowVersion as u32,
                SqlInfo::FlightSqlServerReadOnly as u32,
                SqlInfo::FlightSqlServerSql as u32,
            ],
        };
        let builder = query.into_builder(sql_info_data());
        let batch = builder.build().unwrap();
        assert_eq!(batch.num_rows(), 5);
        assert!(!batch.schema().fields().is_empty());
    }
}
