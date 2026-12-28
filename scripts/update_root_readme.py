#!/usr/bin/env python3
"""Regenerate README.md's implementation section and tree links from manifest.json (idempotent)."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
m = json.loads((ROOT / "implementations/manifest.json").read_text(encoding="utf-8"))
proven = [i for i in m["implementations"] if i["status"] == "proven"]
total = len(m["implementations"])

block = f"""## Reference implementations (archetype × taste)

Working code lives in [`implementations/`](implementations/README.md) — **{len(proven)} of {total} proven** on myserver
(every proven impl passed fmt, clippy `-D warnings`, network-free tests, and a recorded live proof with
measured numbers in its `docs/PERF.md`). Run `bash scripts/quality-gate.sh --all` to verify locally.

**All 7 archetypes now have proven variants.** Original archetype representatives: `lakehouse-sql-node` (S3 Parquet + object_store),
`pgwire-sql-endpoint` (psql simple query over pgwire), `flight-sql-endpoint` (Arrow Flight SQL),
`http-json-api` (axum HTTP/JSON), `avro-over-http` (Avro binary over HTTP + AvroFormat tables),
`federation-proxy` (multi-source SQL joins + AST-level row-level security over pgwire),
`streaming-hybrid` (in-memory hot + Parquet cold with exact cross-seam queries),
`lakehouse-cached-node` (read-through cache ObjectStore decorator over S3),
`ai-vector-db` (vector top-k via DataFusion UDF; why lance didn't fit), `local-htap-embedded`
(fjall KV OLTP + Parquet OLAP mirror), `embedded-analytics-minimal`, `cli-repl` (rustyline SQL shell),
and `ballista-distributed-sql` (`distributed-analytics`: real multi-process Ballista scheduler + executors
with exact-match verification against local DataFusion).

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
    "docs/interfaces-and-connection-layers.md     ← API variants (pgwire, Flight SQL, HTTP+JSON/IPC/Avro) + pool & threading layers\n"
    "docs/lessons-learned-from-the-build.md        ← retrospective: DataFusion 46 gotchas, swarm process & version matrix\n"
    "implementations/QUALITY.md                   ← quality rules and gates\n"
    "scripts/quality-gate.sh / merge_manifest.py / render_matrix.py ← gate & manifest tooling\n",
)
seen_tree_paths = set()
clean_lines = []
for line in s.splitlines():
    stripped = line.strip()
    if " ← " in stripped or "  ← " in line or " ←" in line:
        if "←" in line:
            key = line.split("←", 1)[0].strip()
            if key in seen_tree_paths:
                continue
            seen_tree_paths.add(key)
            if key == "implementations/QUALITY.md":
                line = "implementations/QUALITY.md                   ← quality rules and gates"
    clean_lines.append(line)
s = "\n".join(clean_lines) + "\n"
p.write_text(s, encoding="utf-8")
print("root README updated (idempotent)")
