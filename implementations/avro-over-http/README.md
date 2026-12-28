# avro-over-http

The **Kafka/schema-registry taste** of the `lakehouse-sql-node` archetype: a
stateless HTTP SQL API over Parquet (or Avro files) where `POST /sql` can answer
with an **Avro object container file** whose writer schema is derived from the
Arrow result schema — the lingua franca of schema-registry ecosystems. Same
engine and read-only gate as `http-json-api`; the difference is the wire format.

```
clients ──▶ [tower: trace → handle-error → load-shed → concurrency-limit → timeout]
                │ one shared SessionContext (GreedyMemoryPool + target_partitions)
                ▼
        POST /sql ──▶ sqlparser read-only gate ──▶ DataFusion ──▶ ListingTable
                                                          └──▶ object_store (local / S3)
              ├─▶ Accept: application/json   → JSON rows (http-json-api shape)
              └─▶ Accept: application/avro   → Avro object container file
```

## When Avro-over-HTTP fits

- **Schema-registry ecosystems.** If downstream is Kafka Connect, ksqlDB, or
  any tool that already speaks Avro and resolves schemas against a registry,
  handing it a container file (self-describing: writer schema is embedded in
  the header) drops straight into that world. The response *is* a valid `.avro`
  file — land it in object storage and consumers read it with any Avro SDK.
- **Language-neutral contracts.** Avro schemas are JSON and cross-language;
  a query result can be consumed by a JVM/Python/Go pipeline without a custom
  client, and schema evolution rules are well understood.
- **Row-oriented consumers.** The Avro encode walks rows; consumers that want
  records (not columnar vectors) get exactly their shape.

### Honest trade-off vs Arrow IPC (flight / arrow-json variants)

- **Encode cost:** row-oriented per-cell encoding is ~2–5× slower than Arrow's
  zero-copy columnar IPC, and every value is boxed (`apache-avro` `Value`).
  This node is for ecosystem fit, not maximum throughput.
- **No zero-copy:** the entire result is materialized and rewritten; there is
  no record-batch streaming and no dictionary pass-through (dictionary-encoded
  and `Utf8View` columns are cast to plain `Utf8` first).
- **Type fidelity:** the mapping covers Int64/Int32/Float64/Boolean/strings/
  Timestamp(millis). Other Arrow types (dates, decimals, structs, lists) are
  rejected with an explicit error rather than silently mangled.

## Run

```bash
# local Parquet directory (default)
avro-over-http serve --addr 127.0.0.1:8182 --table events --location ./data

# ...or a directory of .avro object container files (same TableProvider seam)
avro-over-http serve --table events --location ./avro-data --table-format avro

# S3-compatible store (S3_ENDPOINT / S3_REGION / AWS_* env vars)
avro-over-http serve --table events --location s3://lake/events/

# one-shot: JSON (pretty) or raw Avro container bytes
avro-over-http query --location ./data --sql "SELECT COUNT(*) FROM events"
avro-over-http query --location ./data --sql "SELECT * FROM events" --format avro > out.avro
```

## API

`POST /sql` — body `{"query": "SELECT ...", "max_rows": null}`:

- **Default / `Accept: application/json`** — the exact http-json-api response:
  `{"columns": [...], "rows": [[...]], "row_count": n, "elapsed_ms": n}`.
  Cell types: numbers, strings, bools, timestamps as RFC3339 UTC.
- **`Accept: application/avro` or `?format=avro`** — HTTP 200,
  `Content-Type: application/avro`, body = **Avro object container file**
  (magic `Obj\x01`, embedded writer schema, deflate codec by default of the
  `apache-avro` `Writer`). The writer schema is a record `QueryResult` with one
  **nullable union `["null", T]`** field per result column, in Arrow column
  order, so fields zip with the JSON `columns` list:
  - `Int64 → long`, `Int32 → int`, `Float64 → double`, `Boolean → boolean`,
    `Utf8/LargeUtf8/Utf8View/Dictionary<_,Utf8> → string`,
    `Timestamp(any unit) → {"type":"long","logicalType":"timestamp-millis"}`.
  - SQL result names that are not valid Avro names (e.g. `count(*)`) are
    sanitized (`count__`) and deduplicated; the JSON path always returns the
    original names.
  - Non-finite floats encode as null.

Decode it with any Avro SDK:

```bash
# python (fastavro)
curl -s -X POST 127.0.0.1:8182/sql \
     -H 'Content-Type: application/json' \
     -H 'Accept: application/avro' \
     -d '{"query": "SELECT id, name, ts FROM events"}' > out.avro
python3 - <<'EOF'
import fastavro
with open("out.avro", "rb") as f:
    for row in fastavro.reader(f):
        print(row)
EOF

# JVM: bin/avro-tools tojson out.avro
```

- Anything that is not a single read-only `SELECT` is rejected **before
  planning** with `400 {"error":"only read-only queries are allowed"}` (same
  sqlparser AST gate as http-json-api).
- `GET /health` → `{"status":"ok"}` (runs `SELECT 1`).
- Failure modes: malformed SQL → 400, write attempt → 400, burst over the
  concurrency cap → 503 (load shed), per-request timeout → 408.

## Knobs (env or CLI flag, both work)

| Knob | Default | Notes |
|---|---|---|
| `--addr` | `127.0.0.1:8182` | listen address |
| `--table` / `--location` | `events` / — | SQL name + backing dir or `s3://` prefix |
| `--table-format` | `parquet` | `avro` registers a dir of `.avro` files via `AvroFormat` |
| `--max-concurrency` | 64 | global in-flight cap; excess → 503 |
| `--timeout-secs` | 30 | per-request timeout → 408 |
| `--target-partitions` | physical cores | DataFusion scan parallelism (kit §5.3) |
| `--memory-pool-bytes` | 1 GiB | `GreedyMemoryPool` cap — conservative by design |
| `--json` | off | JSON log lines (stdout) |

## Not implemented

- Schema-registry *integration* (registering derived schemas, `schema_id`
  headers, reference URLs) — the container file is self-describing; registry
  push is a deployment concern.
- Response schema negotiation beyond `json`/`avro` (no Arrow IPC, no Protobuf).
- Columnar-to-row **streaming** encode (whole result is buffered).
- Avro logical types beyond `timestamp-millis` (dates/decimals rejected).
- Compression codec choice (apache-avro `Writer` default: null codec).
- `max_rows` on the Avro HTTP path and on `query --format avro` (applies to
  JSON only).

## Development

```bash
cargo fmt && cargo clippy --all-targets -- -D warnings && cargo test
```

All tests are network-free: the router is exercised in-process with
`tower::ServiceExt::oneshot` against a small Parquet fixture (parquet crate)
and an Avro fixture (apache-avro) written to temp dirs by the tests.
