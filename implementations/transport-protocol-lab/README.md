# transport-protocol-lab

Transport & connection protocol laboratory comparing **HTTP/1.1**, **HTTP/2 (h2c prior-knowledge)**,
and **HTTP/3 over QUIC** on top of one shared embedded **DataFusion 46** `SessionContext`.
Archetype: `lakehouse-sql-node` (transport/interface variation), modeled structurally on
`http-json-api` (axum 0.8 router) with arrow pinned to `"54"`.

## Architecture

```
HTTP/1.1 keep-alive (hyper http1 server) ─┐
HTTP/2 h2c prior-knowledge (http2 server) ─┼─▶ shared axum Router ─┐
HTTP/3 QUIC (quinn 0.11 + h3 0.0.8) ──────▶ h3 accept loop ────────┤
                                                                  ▼
                                            query::run_query (read-only AST gate,
                                            JSON / NDJSON / Arrow IPC serialization)
                                                                  │
                                                     one shared SessionContext
                                                     over MemTable `events`
                                                     (Int64 id, grp, val)
```

* `serve_h1(listener, ctx, shutdown)` — HTTP/1.1 keep-alive via `hyper::server::conn::http1::Builder`
  on the shared axum router. Buffered responses carry `Content-Length`; streaming bodies are
  incrementally encoded per `RecordBatch` and sent as chunked transfer encoding.
* `serve_h2(listener, ctx, shutdown)` — cleartext HTTP/2 **prior-knowledge** (direct h2 preface,
  not HTTP/1.1 Upgrade) via `hyper::server::conn::http2::Builder` on the same axum router.
  Chosen because `axum::serve` uses hyper-util's auto-detecting connection builder rather than
  an HTTP/2-only prior-knowledge mode. Clients use `hyper::client::conn::http2::handshake`.
* `serve_h3(endpoint, ctx, shutdown)` / `start_h3_server(ctx)` — `quinn` 0.11 accept loop;
  each QUIC connection runs an `h3` 0.0.8 server driver and spawns a task per request stream
  so concurrent streams genuinely multiplex over one QUIC connection. The server awaits full
  handshake completion (`connecting.await`); quinn buffers 0-RTT early-data packets via server
  `init_0rtt()` and delivers early streams once established (client 0-RTT uses
  `H3Client::connect_0rtt` -> `Connecting::into_0rtt()`). Awaiting the server handshake avoids
  stalling `h3` control-stream setup (`open_uni`) for 1-RTT clients such as curl.
* TLS: self-signed `rcgen` certificate for `localhost` (DNS SAN), rustls 0.23 with `ring`
  provider (matched to `quinn`'s default `rustls-ring` feature via `quinn::rustls`), TLS 1.3
  stateful session resumption (`ServerSessionMemoryCache`; custom `Ticketer` overrides disable
  rustls 0-RTT) and `max_early_data_size = u32::MAX`. Clients build a
  `RootCertStore` containing that certificate — **no** `danger_accept_invalid_certs`.

## Serialization variants & Content-Types

| Mode | `format` | `stream` | Content-Type | Body framing |
|---|---|---|---|---|
| Buffered JSON | `json` (default) | `false` | `application/json` | `{"columns":[...],"row_count":N,"rows":[[...]]}` (deterministic bytes; `Content-Length` on h1) |
| Streaming JSON | `json` | `true` | `application/x-ndjson` | Newline-delimited JSON row objects (one JSON object per line, `x-columns` header carries column list) |
| Arrow IPC | `arrow` | `false` / `true` | `application/vnd.apache.arrow.stream` | Arrow IPC **stream** framing (`StreamWriter`/`StreamReader`), materialized in one body vs flushed per batch |

Dictionary-encoded (`Dictionary(_, _)`) and `Utf8View` string columns are cast to `Utf8` via
`arrow::compute::cast` before JSON encoding (QUALITY.md rule 2).

## CLI

```bash
export CARGO_BUILD_JOBS=2

# Run a server (TCP for h1/h2, UDP for h3)
cargo run -- serve --protocol h1 --addr 127.0.0.1:8181
cargo run -- serve --protocol h2 --addr 127.0.0.1:8182
cargo run -- serve --protocol h3 --addr 127.0.0.1:8183 \
  --cert-der-out /tmp/lab-cert.der --cert-pem-out /tmp/lab-cert.pem

# Query a running server over real sockets
cargo run -- query --protocol h1 --addr 127.0.0.1:8181 \
  --sql "SELECT id, val FROM events WHERE id = 42" --expect-rows 1
curl -s -X POST -H 'content-type: application/json' \
  -d '{"query":"SELECT id, val FROM events WHERE id = 42"}' http://127.0.0.1:8181/sql
curl -s --http2-prior-knowledge -X POST -H 'content-type: application/json' \
  -d '{"query":"SELECT id, val FROM events WHERE id = 42"}' http://127.0.0.1:8182/sql
curl -s --http3-only --cacert /tmp/lab-cert.pem --resolve localhost:8183:127.0.0.1 \
  "https://localhost:8183/sql?query=SELECT%20id%20FROM%20events%20WHERE%20id%20%3D%2042"

# Full benchmark matrix (writes JSON + PERF.md tables)
cargo run --release -- bench --rows 1000000 --out docs/bench-results.json --perf-md docs/PERF.md
# Fast smoke version
cargo run --release -- bench --quick --out /tmp/quick-bench.json
```

## Tests & quality gates

`cargo test` runs loopback tests on `127.0.0.1:0` (no external service/network needed):
exact-row roundtrips on HTTP/1.1 (keep-alive + NDJSON stream + Arrow IPC), HTTP/2
(prior-knowledge + 12-way multiplexing on one connection), and HTTP/3 QUIC (RootCertStore
verification, Arrow IPC streaming over DATA frames, GET params, 8-way stream multiplexing),
plus negative tests for write SQL (400), untrusted self-signed root (handshake rejected),
and 0-RTT session resumption with early-data lookup.

## What NOT to use this for

- **Production exposure**: h2c prior-knowledge and self-signed QUIC certs on loopback are lab
  defaults, not hardened edge security (no mTLS, no ACME, no rate limiting / load-shed middleware).
- **Benchmarking internet/WAN behavior**: loopback has ~0 RTT and no packet loss, so TCP head-of-line
  blocking differences between HTTP/2 and HTTP/3 do not appear. Use a network emulator (e.g. `tc netem`)
  before drawing WAN conclusions from these numbers.
- **Strings-heavy or mixed-type payloads**: the fixture uses three `Int64` columns to keep generation
  fast; JSON/Arrow serialization costs for strings and nested types differ.
- **High-level HTTP client pooling comparisons**: clients here are thin `hyper` connection-level and
  `h3` session handles written to measure exact wire behavior, not general-purpose HTTP clients.
