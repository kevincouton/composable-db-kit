import json
from pathlib import Path

ROOT = Path("/root/composable-db-kit")
m = json.loads((ROOT / "implementations/manifest.json").read_text())
proven = [i for i in m["implementations"] if i["status"] == "proven"]
total = len(m["implementations"])

block = f"""## Reference implementations (archetype × taste)

Working code lives in [`implementations/`](implementations/README.md) — **{len(proven)} of {total} proven** on myserver
(every proven impl passed fmt, clippy `-D warnings`, network-free tests, and a recorded live proof with
measured numbers in its `docs/PERF.md`). Run `bash scripts/quality-gate.sh --all` to verify locally.

**Original archetypes — all proven:** `lakehouse-sql-node` (S3 Parquet + object_store),
`pgwire-sql-endpoint` (psql simple query over pgwire), `flight-sql-endpoint` (Arrow Flight SQL),
`http-json-api` (axum HTTP/JSON), `avro-over-http` (Avro binary over HTTP + AvroFormat tables),
`federation-proxy` (multi-source SQL joins + AST-level row-level security over pgwire),
`streaming-hybrid` (in-memory hot + Parquet cold with exact cross-seam queries),
`lakehouse-cached-node` (read-through cache ObjectStore decorator over S3),
`ai-vector-db` (vector top-k via DataFusion UDF; why lance didn't fit), `local-htap-embedded`
(fjall KV OLTP + Parquet OLAP mirror), `embedded-analytics-minimal`, and `cli-repl` (rustyline SQL shell).

**Storage, compression & transport laboratories:**
- `parquet-codec-lab` — Parquet compression codecs (uncompressed / snappy / lz4 / zstd-1 / zstd-9): size, write cost, query latency.
- `storage-format-lab` — Parquet (snappy/zstd/none) vs Avro OCF (null/snappy/deflate) vs Arrow IPC files: columnar vs row decode cost.
- `transport-protocol-lab` — HTTP/1.1 vs HTTP/2 multiplexing vs HTTP/3 over QUIC (handshake, resumption, latency, throughput).

Interface and pooling guidance: [`docs/interfaces-and-connection-layers.md`](docs/interfaces-and-connection-layers.md).
Quality rules: [`implementations/QUALITY.md`](implementations/QUALITY.md) · Builder playbook:
[`implementations/builder-playbook.md`](implementations/builder-playbook.md) · Retrospective:
[`docs/lessons-learned-from-the-build.md`](docs/lessons-learned-from-the-build.md).

"""

p = ROOT / "README.md"
s = p.read_text(encoding="utf-8")
start = s.index("## Reference implementations (archetype × taste)")
end = s.index("## sqlparser (sqlparser-rs) vs pg_query")
s = s[:start] + block + s[end:]
s = s.replace(
    "docs/interfaces-and-connection-layers.md     ← API variants (pgwire, Flight SQL, HTTP+JSON/IPC/Avro) + pool & threading layers\n",
    "docs/interfaces-and-connection-layers.md     ← API variants (pgwire, Flight SQL, HTTP+JSON/IPC/Avro) + pool & threading layers\ndocs/lessons-learned-from-the-build.md        ← retrospective: DataFusion 46 gotchas, swarm process & version matrix\nimplementations/QUALITY.md                   ← 15 hard rules + quality gates\nscripts/quality-gate.sh / merge_manifest.py / render_matrix.py ← gate & manifest tooling\n",
)
s = s.replace(
    "**What does \"sqlparser2\" mean?**",
    "**Which Parquet compression codec or storage format should I use?**\n"
    "Parquet+zstd shrinks files a lot (see `parquet-codec-lab` PERF.md); for layout, columnar formats\n"
    "(Parquet, Arrow IPC) beat row formats (Avro OCF) on projected scans by orders of magnitude even when\n"
    "Avro compresses slightly smaller (`storage-format-lab` PERF.md). Measure on your own rows.\n\n"
    "**When should I serve SQL over HTTP/2 or HTTP/3 (QUIC) instead of HTTP/1.1 or pgwire?**\n"
    "HTTP/1.1 keep-alive pools are fine for low-concurrency clients; HTTP/2 multiplexes many streams on one\n"
    "connection; HTTP/3 over QUIC cuts cross-stream loss stalls and speeds up reconnects (0-RTT resumption).\n"
    "For columnar payloads, serialization (Arrow IPC vs JSON) matters more than transport — numbers in\n"
    "`implementations/transport-protocol-lab/docs/PERF.md`.\n\n"
    "**What does \"sqlparser2\" mean?**"
)
p.write_text(s, encoding="utf-8")
print("root README updated")
