//! Lakehouse SQL node with an Arrow Flight SQL endpoint.
//!
//! Composable seams (see composable-db-kit docs):
//!   SQL client (JDBC/ODBC/ADBC) -> Arrow Flight SQL (gRPC/tonic)
//!        -> FlightSqlService -> DataFusion planner/executor
//!        -> TableProvider (ListingTable) -> object_store (local/S3) -> Arrow IPC stream
//!
//! Implemented Flight SQL subset: statement execution
//! (GetFlightInfo(CommandStatementQuery) -> Ticket -> DoGet), GetSqlInfo, and a
//! permissive handshake. Everything else returns `unimplemented` honestly.

pub mod engine;
pub mod observability;
pub mod server;
