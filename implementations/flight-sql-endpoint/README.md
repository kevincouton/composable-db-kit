# flight-sql-endpoint

Lakehouse SQL node + **Arrow Flight SQL** endpoint. The machine-to-machine taste of
the composable-db-kit: any off-the-shelf **JDBC / ODBC / ADBC** Arrow client can run
SQL against Parquet on local disk or S3-compatible storage, with bulk Arrow-IPC
transfer over gRPC.

Stack: DataFusion 46 (planner/executor) · object_store 0.11 (local/S3) ·
arrow-flight 54 (Flight SQL over tonic 0.12).

## Why arrow-flight 54 and not 56

DataFusion 46 builds on the **arrow 54** crate family. `arrow-flight = "54"` shares
that exact arrow version, so DataFusion `RecordBatch`es flow into
`FlightDataEncoderBuilder` with no conversion layer. `arrow-flight 56` would compile
fine as a sibling stack, but every batch would need a 54↔56 bridge. Chosen: one arrow
stack, zero-copy end to end.

## Run

```bash
# Local Parquet directory
cargo run -- serve --addr 127.0.0.1:50051 --table events --location ./data/events

# S3-compatible store (MinIO, AWS, Garage...)
S3_ENDPOINT=http://127.0.0.1:9000 S3_BUCKET=lake \
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin \
cargo run -- serve --addr 0.0.0.0:50051 --table events --location s3://lake/events/

# Same engine, no wire (sanity check / scripting)
cargo run -- query --table events --location ./data/events \
  --sql "SELECT COUNT(*) FROM events"
```

`--table` / `--location` repeat positionally for multiple tables.
Logging: text by default, `--json` for JSON lines, `RUST_LOG` honored.

## Connect

### ADBC (Python)

```python
import adbc_driver_flightsql.dbapi as flight_sql

with flight_sql.connect("grpc://127.0.0.1:50051") as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM events LIMIT 10")
        print(cur.fetchall())
```

### JDBC (Java)

```java
// https://mvnrepository.com/artifact/org.apache.arrow/flight-sql-jdbc-core
Class.forName("org.apache.arrow.driver.ArrowFlightJdbcDriver");
try (Connection c = DriverManager.getConnection(
        "jdbc:arrow-flight-sql://127.0.0.1:50051?useEncryption=false");
     Statement s = c.createStatement();
     ResultSet rs = s.executeQuery("SELECT COUNT(*) FROM events")) {
    while (rs.next()) { System.out.println(rs.getLong(1)); }
}
```

The endpoint performs a permissive no-auth handshake; put real auth in front
(mTLS, bearer validation in `do_handshake`, or a sidecar proxy).

## Implemented Flight SQL subset

| Command | Status |
|---|---|
| `GetFlightInfo(CommandStatementQuery)` → Ticket | ✅ plans + validates SQL up front, caches the physical plan |
| `DoGet(TicketStatementQuery)` | ✅ streams Arrow IPC via `FlightDataEncoderBuilder` (backpressure-aware, no buffering) |
| `GetFlightInfo` / `DoGet` for `GetSqlInfo` | ✅ minimal SqlInfo (server name/version, Arrow format 1.3, read-only, SQL supported) |
| `Handshake` | ✅ permissive (accepts everything, returns empty token) |

## Not implemented (returns `unimplemented` honestly)

- Prepared statements (CreatePreparedStatement / DoGetPreparedStatement / DoPutPreparedStatement*)
- `DoPut` statement execution and bulk ingest (`CommandStatementIngest`)
- Substrait plans
- Catalog metadata: GetCatalogs / GetDbSchemas / GetTables / GetTableTypes / GetXdbcTypeInfo
- Primary/exported/imported/cross-reference keys
- Transactions, savepoints, CancelQuery
- AuthN/AuthZ, TLS (run behind a proxy or on a trusted network)
- Schema evolution between GetFlightInfo and DoGet (plan cache is in-memory, per process)

## Tests

```bash
cargo test             # network-free: ticket roundtrip, sql-info sanity
cargo test -- --ignored  # flight_roundtrip: loopback gRPC server + FlightSqlClient
```

`flight_roundtrip` spawns the server in-process on `127.0.0.1:0`, runs
`SELECT id, value FROM events` through the real client path, and asserts the
returned batches. It is `#[ignore]`d so plain `cargo test` never touches the network.

## Layout

- `src/engine.rs` — SessionContext + object_store + Parquet listing tables (the composable seams)
- `src/server.rs` — `FlightSqlService` impl: statement plan cache, ticket codec, IPC streaming
- `src/observability.rs` — tracing init (text/JSON to stdout)
- `src/main.rs` — `serve` / `query` CLI
