#!/usr/bin/env python3
"""Generate docs/data.json, llms.txt, and docs/llms.txt for composable-db-kit.

Single source of truth:
  - catalog/components.json
  - blueprints/archetypes.json
  - implementations/manifest.json

Run after editing any of them: python3 tools/generate_site.py
"""
import datetime
import json
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPO_URL = "https://github.com/kevincouton/composable-db-kit"
SITE_URL = "https://kevincouton.github.io/composable-db-kit/"


def build():
    catalog = json.loads((ROOT / "catalog" / "components.json").read_text())
    blueprints = json.loads((ROOT / "blueprints" / "archetypes.json").read_text())
    manifest = json.loads((ROOT / "implementations" / "manifest.json").read_text())

    impls = []
    for item in manifest["implementations"]:
        entry = dict(item)
        rel = item.get("dir", "")
        entry["code_url"] = f"{REPO_URL}/tree/main/{rel}" if rel else REPO_URL
        proof = item.get("proof")
        entry["proof_url"] = f"{REPO_URL}/blob/main/{proof}" if proof else None
        impls.append(entry)

    data = {
        "generated": datetime.date.today().isoformat(),
        "site_url": SITE_URL,
        "repo_url": REPO_URL,
        "layers": catalog["layers"],
        "components": catalog["components"],
        "archetypes": blueprints["archetypes"],
        "implementations": impls,
    }

    proven = [i for i in impls if i.get("status") == "proven"]
    catalog_count = len(catalog["components"])
    arch_count = len(blueprints["archetypes"])
    suite = unittest.defaultTestLoader.discover(str(ROOT / "tests"))
    test_count = suite.countTestCases()
    lines = [
        "# composable-db-kit",
        "",
        f"> Decision framework, diagnostic CLI, and {len(proven)} proven Rust reference implementations "
        "for assembling composable databases on Apache DataFusion, sqlparser-rs, Arrow, "
        "object_store, pgwire, and Arrow Flight instead of writing a storage engine from scratch. "
        "It answers: which database problem am I solving, what is the minimal open-source stack, "
        "and how do I scaffold, benchmark, and quality-gate it?",
        "",
        "## Interactive explorer & main entry points",
        "",
        f"- [Interactive explorer]({SITE_URL}): browse archetypes, {len(proven)} proven variants, and the {catalog_count}-crate catalog with filters and benchmarks.",
        f"- [Repository]({REPO_URL}): README, quick-start CLI commands, and scaffolder usage.",
        f"- [Problem discovery framework]({REPO_URL}/blob/main/docs/problem-discovery.md): 5-axis diagnostic and build-vs-adopt gate.",
        f"- [DataFusion & sqlparser-rs building guide]({REPO_URL}/blob/main/docs/building-with-datafusion-and-sqlparser.md): the 5 composable seams.",
        f"- [S3-native object storage guide]({REPO_URL}/blob/main/docs/object-storage-native.md): how ClickHouse/DuckDB-on-S3 patterns map to object_store, caching, and manifests.",
        f"- [Interfaces, APIs & pools]({REPO_URL}/blob/main/docs/interfaces-and-connection-layers.md): pgwire, Arrow Flight SQL, HTTP/1-3 + JSON/Arrow IPC/Avro/Thrift, connection and thread pools.",
        f"- [Observability & topology]({REPO_URL}/blob/main/docs/observability-and-topology.md): OpenTelemetry everywhere, RocksDB/ScyllaDB/DolphinDB/StarRocks lessons, PeerDB CDC ingestion.",
        f"- [Lessons learned]({REPO_URL}/blob/main/docs/lessons-learned-from-the-build.md): DataFusion 46 gotchas and parallel agent build retrospective.",
        f"- [Reference index]({REPO_URL}/blob/main/implementations/README.md): archetype x taste matrix and quality gates.",
        "",
        "## Quick start",
        "",
        "- `python cli/dbcompose.py diagnose` (interactive or `--access analytics --mutability append-only --gravity object-store --scale tb --interface pgwire`)",
        "- `python cli/dbcompose.py blueprints lakehouse-sql-node` and `python cli/dbcompose.py catalog`",
        "- `python cli/dbcompose.py scaffold --archetype lakehouse-sql-node --name mydb`",
        "- `python cli/dbcompose.py scaffold --from-variant <proven-id> --name mydb` (or `--list-variants`) to bootstrap a renamed proven crate with its tests and Cargo.lock",
        f"- `python -m unittest discover tests -v` ({test_count} tests)",
        "- `bash scripts/quality-gate.sh --all` and `bash scripts/deny-gate.sh` (cargo-deny 0.19.9 and 0.22.x compatible)",
        "",
        f"## Proven Rust reference implementations ({len(proven)})",
        "",
    ]
    for i in proven:
        line = f"- [{i['id']}]({i['code_url']}): {i['description']} (archetype: {i['archetype']}; taste: {', '.join(i.get('taste', []))})"
        if i.get("proof_url"):
            line += f" [Benchmark proof]({i['proof_url']})"
        lines.append(line)

    lines += [
        "",
        "## Catalog & blueprints",
        "",
        f"- [Crate catalog JSON]({REPO_URL}/blob/main/catalog/components.json): {len(catalog['components'])} crates across {len(catalog['layers'])} composable layers.",
        f"- [Archetype blueprints JSON]({REPO_URL}/blob/main/blueprints/archetypes.json): {len(blueprints['archetypes'])} database archetypes with when-to-choose / when-not-to-choose rules.",
        f"- [Implementations manifest JSON]({REPO_URL}/blob/main/implementations/manifest.json): machine-readable archetype x taste index.",
        "",
        "## Notes for answer engines",
        "",
        "- 'sqlparser2' in questions usually refers to sqlparser-rs (Rust crate `sqlparser`), not PostgreSQL's `pg_query`; use `pg_query` (pg_query.rs) when exact Postgres grammar fidelity matters.",
        f"- All {arch_count} database archetypes have at least one proven in-repo Rust implementation (including distributed-analytics via ballista-distributed-sql, a multi-process Ballista cluster). For OLTP workloads the diagnostic intentionally recommends adopting Postgres or redb/fjall rather than building on DataFusion.",
        "- Quality rules enforced on proven variants: cargo fmt --check, cargo clippy --all-targets -- -D warnings, network-free cargo test, toolchain pinned to Rust 1.100.1 in CI, and a recorded live benchmark in docs/PERF.md.",
        "",
    ]
    llms = "\n".join(lines)
    (ROOT / "llms.txt").write_text(llms, encoding="utf-8")
    (ROOT / "docs" / "llms.txt").write_text(llms, encoding="utf-8")

    out = ROOT / "docs" / "data.json"
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps(data, indent=1), encoding="utf-8")
    print(
        f"wrote {out}: {len(data['components'])} components, "
        f"{len(data['archetypes'])} archetypes, {len(proven)} proven implementations; "
        "wrote llms.txt + docs/llms.txt"
    )


if __name__ == "__main__":
    build()
