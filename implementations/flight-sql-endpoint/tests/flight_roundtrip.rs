//! Ignored end-to-end roundtrip over loopback gRPC:
//! in-process server on 127.0.0.1:0 + `FlightSqlClient` (the real client path
//! ADBC/JDBC drivers also use).
//!
//! Network-free in the sense that `cargo test` skips it; it binds loopback only.
//! Run explicitly with:
//!
//!   cargo test -- --ignored
//!
//! The server task is aborted at the end of the test — no leftover process.

use std::sync::Arc;

use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::client::FlightSqlServiceClient;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::SessionContext;
use flight_sql_endpoint::server::FlightSqlEndpoint;
use futures::TryStreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

/// Register an in-memory `events` table so the test needs no files.
async fn context_with_events() -> datafusion::error::Result<SessionContext> {
    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )?;
    ctx.register_batch("events", batch)?;
    Ok(ctx)
}

#[tokio::test]
#[ignore = "binds loopback gRPC; run with: cargo test -- --ignored"]
async fn flight_roundtrip() -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let service = FlightSqlEndpoint::new(context_with_events().await?);

    let server_task = tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .expect("server task failed");
    });

    let channel = tonic::transport::Endpoint::new(format!("http://{addr}"))?
        .connect()
        .await?;
    let mut client = FlightSqlServiceClient::new(channel);

    // Full statement path: GetFlightInfo -> DoGet.
    let info = client
        .execute("SELECT id, value FROM events ORDER BY id".to_string(), None)
        .await?;
    assert_eq!(info.endpoint.len(), 1);
    let ticket = info.endpoint[0].ticket.clone().expect("endpoint ticket");

    let stream = client.do_get(ticket).await?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 3);

    let values: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("value column is Int64");
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<i64>>()
        })
        .collect();
    assert_eq!(values, vec![10, 20, 30]);

    server_task.abort();
    Ok(())
}
