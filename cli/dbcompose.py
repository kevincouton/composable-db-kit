#!/usr/bin/env python3
"""dbcompose — decide first, build second: composable database toolkit.

Zero-dependency CLI around Apache DataFusion + sqlparser-rs.

Commands:
  diagnose     Run the 5-axis problem diagnostic -> recommended archetype (or adopt-first).
  catalog      List the machine-readable component catalog.
  blueprints   List composable database archetypes.
  scaffold     Generate a starter Rust project (--archetype) or copy a proven
               reference crate with --from-variant (renamed, Cargo.lock kept).

Exit codes: 0 = built/recommended an archetype, 2 = adopt-first recommendation,
3 = usage error. (2 is a SUCCESSFUL diagnosis that says "don't build".)
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CATALOG_PATH = ROOT / "catalog" / "components.json"
ARCHETYPES_PATH = ROOT / "blueprints" / "archetypes.json"
MANIFEST_PATH = ROOT / "implementations" / "manifest.json"

# Crate versions are deliberately conservative majors; verify at crates.io.
CRATE_VERSIONS = {
    "sqlparser-rs": ("sqlparser", "0.54"),
    "pg_query": ("pg_query", "6"),
    "datafusion": ("datafusion", "46"),
    "arrow-rs": ("arrow", "56"),
    "parquet-rs": ("parquet", "56"),
    "lance": ("lance", "0.32"),
    "vortex": ("vortex", "0.1"),
    "iceberg-rust": ("iceberg", "0.6"),
    "delta-rs": ("deltalake", "0.24"),
    "object_store": ("object_store", "0.12"),
    "opendal": ("opendal", "0.54"),
    "slatedb": ("slatedb", "0.4"),
    "fjall": ("fjall", "2"),
    "redb": ("redb", "3"),
    "pgwire": ("pgwire", "0.28"),
    "arrow-flight": ("arrow-flight", "56"),
    "datafusion-ballista": ("ballista", "0.12"),
    "tonic": ("tonic", "0.12"),
}

ALWAYS_DEPS = [
    ("tokio", ("1", ["full"])),
]


# ---------------------------------------------------------------- loading


def load_catalog() -> dict:
    return json.loads(CATALOG_PATH.read_text(encoding="utf-8"))


def load_archetypes() -> dict:
    return json.loads(ARCHETYPES_PATH.read_text(encoding="utf-8"))


def component_ids(catalog: dict) -> set:
    return {c["id"] for c in catalog["components"]}


def archetype_components(arch: dict) -> list:
    seen, out = set(), []
    for ids in arch["layers"].values():
        for i in ids:
            if i not in seen:
                seen.add(i)
                out.append(i)
    return out


# ---------------------------------------------------------------- diagnose


AXES = {
    "access": ("What is the dominant access pattern?", ["analytics", "oltp", "hybrid"]),
    "mutability": ("How mutable is the data?", ["append-only", "batch-rewrites", "row-updates"]),
    "gravity": ("Where does the data live (or belong)?", ["local", "object-store", "hybrid"]),
    "scale": ("Working-set scale?", ["gb", "tb", "pb"]),
    "interface": ("How do clients connect?", ["embedded", "pgwire", "flight", "http"]),
}

WORKLOADS = ["generic", "vector", "federation", "streaming"]


def recommend(answers: dict) -> dict:
    """Map 5-axis answers to an archetype or an adopt-first verdict. Pure & deterministic."""
    warnings, notes = [], []
    a = answers

    # Gate 0: OLTP dominance -> adopt, unless hybrid which earns a split-path warning.
    if a["access"] == "oltp":
        if a["interface"] == "embedded" and a["scale"] == "gb":
            return {
                "verdict": "build",
                "archetype": "local-htap",
                "warnings": [
                    "OLTP-dominant workload: PostgreSQL or an embedded KV (redb/fjall) is the safer default.",
                    "Build only if the analytical half of HTAP is the real differentiation.",
                ],
                "components": [],
                "rationale": "Small embedded footprint keeps the OLTP risk contained; DataFusion covers the analytical half.",
            }
        return {
            "verdict": "adopt",
            "archetype": None,
            "warnings": [
                "Access pattern is OLTP: point writes/reads are the hardest thing to get right "
                "(compaction, recovery, concurrency).",
                "Adopt PostgreSQL (network) or redb/fjall (embedded). DataFusion will not help here.",
            ],
            "components": [],
            "rationale": "The build-vs-adopt gate (docs/problem-discovery.md, axis 5) triggers on OLTP dominance.",
        }

    # Workload specializations (analytics family only).
    wl = a.get("workload", "generic")
    if wl == "vector":
        arch = "ai-vector-db"
    elif wl == "federation":
        arch = "sql-federation-proxy"
    elif wl == "streaming":
        arch = "hybrid-streaming-db"
    else:
        # Core analytics mapping.
        if a["access"] == "hybrid":
            arch = "local-htap"
            warnings.append("HTAP splits the path: KV is the record, Parquet is the analytical mirror.")
        elif a["gravity"] == "object-store":
            arch = "lakehouse-sql-node"
        elif a["gravity"] == "hybrid":
            arch = "hybrid-streaming-db"
            warnings.append("'Hybrid' gravity usually means events now, history later — treat ingest as micro-batches.")
        else:
            arch = "embedded-analytics"

    # Scale overlay.
    if a["scale"] == "pb":
        if a.get("distributed"):
            arch = "distributed-analytics"
            warnings.append("Distributed is a LAST resort: confirm a single node misses the SLA first (docs/problem-discovery.md pitfalls).")
        else:
            warnings.append(
                "PB scale: exhaust single-node DataFusion (NVMe + object_store) before adding a scheduler. "
                "Re-run with --distributed only with measurements in hand."
            )

    if a["mutability"] == "row-updates" and arch in ("lakehouse-sql-node", "embedded-analytics"):
        warnings.append(
            "Continuous row updates fight the columnar/object-storage shape. Buffer through an LSM KV "
            "(fjall/SlateDB) or reconsider the archetype."
        )

    if a["interface"] == "pgwire":
        notes.append("pgwire implies Postgres dialect expectations — prefer sqlparser-rs, escalate to pg_query if clients complain.")

    archetypes = {x["id"]: x for x in load_archetypes()["archetypes"]}
    return {
        "verdict": "build",
        "archetype": arch,
        "warnings": warnings,
        "components": archetype_components(archetypes[arch]),
        "rationale": archetypes[arch]["one_liner"],
        "notes": notes,
    }


def ask_interactive() -> dict:
    print("== dbcompose diagnose: which problem are you solving? ==\n")
    answers = {}
    for axis, (question, choices) in AXES.items():
        print(question)
        for i, c in enumerate(choices, 1):
            print(f"  {i}) {c}")
        while True:
            raw = input(f"{axis} [1-{len(choices)}]: ").strip()
            if raw.isdigit() and 1 <= int(raw) <= len(choices):
                answers[axis] = choices[int(raw) - 1]
                break
            print("  invalid choice")
        print()
    print("Specialized workload?")
    for i, w in enumerate(WORKLOADS, 1):
        print(f"  {i}) {w}")
    raw = input("workload [1-4, default 1]: ").strip() or "1"
    answers["workload"] = WORKLOADS[max(1, min(4, int(raw) if raw.isdigit() else 1)) - 1]
    answers["distributed"] = input("Distributed execution required? [y/N]: ").strip().lower() == "y"
    return answers


# ---------------------------------------------------------------- scaffold

CARGO_MAIN_TEMPLATE = """\
use datafusion::prelude::*;

/// {archetype}: {one_liner}
///
/// Generated by dbcompose scaffold. Run: cargo run
/// Next steps live in ARCHITECTURE.md.
#[tokio::main]
async fn main() -> datafusion::error::Result<()> {{
    let ctx = SessionContext::new();
{register_code}
    let df = ctx.sql("SELECT 1 AS hello").await?;
    df.show().await?;
    Ok(())
}}
"""

REGISTER_SNIPPETS = {
    "embedded-analytics": '    ctx.register_parquet("example", "data/example.parquet", Default::default()).await?;\n',
    "lakehouse-sql-node": (
        "    // Seam 4: S3 as the byte store\n"
        "    let s3 = std::sync::Arc::new(object_store::aws::AmazonS3Builder::from_env()\n"
        '        .with_bucket_name("my-lake").build()?);\n'
        "    ctx.runtime_env().register_object_store(\n"
        '        &url::Url::parse("s3://my-lake/")?, s3);\n'
        '    ctx.register_parquet("events", "s3://my-lake/events/", Default::default()).await?;\n'
    ),
    "sql-federation-proxy": '    // TODO: implement TableProvider for each upstream source (see docs/building-with-datafusion-and-sqlparser.md)\n',
    "hybrid-streaming-db": '    // TODO: register hot in-memory batches + cold Parquet via a custom TableProvider\n',
    "local-htap": '    // TODO: KV (fjall/redb) is the record; expose snapshots as a TableProvider\n',
    "ai-vector-db": '    // TODO: register Lance dataset; expose vector_distance() UDF\n',
    "distributed-analytics": '    // TODO: stand up Ballista scheduler+executor; keep this node as one executor\n',
}


def cargo_toml(name: str, comp_ids: list) -> str:
    deps = []
    for cid in comp_ids:
        crate, ver = CRATE_VERSIONS[cid]
        deps.append(f'{crate} = "{ver}"')
    for crate, (ver, feats) in ALWAYS_DEPS:
        feat = ", ".join(f'"{f}"' for f in feats)
        deps.append(f'{crate} = {{ version = "{ver}", features = [{feat}] }}')
    deps.append('url = "2"')
    deps.append('async-trait = "0.1"')
    body = "\n".join(f"    {d}" for d in sorted(set(deps)))
    return f"""\
[package]
name = "{name}"
version = "0.1.0"
edition = "2021"
description = "Composable database: {name} (generated by composable-db-kit)"

[dependencies]
{body}
"""


def architecture_md(name: str, arch: dict, catalog: dict) -> str:
    comp = {c["id"]: c for c in catalog["components"]}
    lines = [
        f"# {name} — Architecture",
        "",
        f"Archetype: **{arch['id']}** — {arch['one_liner']}",
        "",
        "## When to choose / not to choose",
        "",
        "**Choose when:**",
        *[f"- {w}" for w in arch["when_to_choose"]],
        "",
        "**Do NOT choose when:**",
        *[f"- {w}" for w in arch["when_not_to_choose"]],
        "",
        "## Component stack",
        "",
    ]
    for layer, ids in arch["layers"].items():
        if ids:
            pretty = ", ".join(f"`{comp[i]['crate']}`" for i in ids)
            lines.append(f"- **{layer}**: {pretty}")
    lines += [
        "",
        "## Integration seams",
        "",
        *[f"- {s}" for s in arch["seams"]],
        "",
        "## Build order",
        "",
        "Follow the 7-step incremental strategy in",
        "`../docs/building-with-datafusion-and-sqlparser.md` (or the repo docs if copied).",
        "",
        "Kill criteria: define before building (docs/problem-discovery.md, pitfalls).",
        "",
    ]
    return "\n".join(lines)


def scaffold(archetype_id: str, name: str, out: Path) -> list:
    validate_crate_name(name)
    out = Path(out)
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise SystemExit(f"error: output path '{out}' exists and is not an empty directory")
    archetypes = {x["id"]: x for x in load_archetypes()["archetypes"]}
    if archetype_id not in archetypes:
        raise SystemExit(f"error: unknown archetype '{archetype_id}'. Try: blueprints")
    arch = archetypes[archetype_id]
    catalog = load_catalog()

    (out / "src").mkdir(parents=True, exist_ok=True)
    comp_ids = archetype_components(arch)

    register = REGISTER_SNIPPETS.get(archetype_id, "")
    main_rs = CARGO_MAIN_TEMPLATE.format(
        archetype=arch["id"], one_liner=arch["one_liner"], register_code=register
    )

    files = {
        out / "Cargo.toml": cargo_toml(name, comp_ids),
        out / "src" / "main.rs": main_rs,
        out / "ARCHITECTURE.md": architecture_md(name, arch, catalog),
    }
    for path, content in files.items():
        path.write_text(content, encoding="utf-8")
    return list(files)


def load_manifest() -> dict:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


PROVEN_EXCLUDE_DIRS = {"target", ".git", "data", "__pycache__"}
TEXT_SUFFIXES = {
    ".rs", ".toml", ".md", ".lock", ".json", ".yml", ".yaml",
    ".py", ".sh", ".sql", ".txt", ".html", ".css", ".js",
}
CRATE_NAME_RE = re.compile(r"^[a-z][a-z0-9_-]*$")


def validate_crate_name(name: str) -> None:
    if (
        not isinstance(name, str)
        or not CRATE_NAME_RE.fullmatch(name)
        or name.endswith(("-", "_"))
        or "--" in name
        or "__" in name
    ):
        raise SystemExit(
            f"error: invalid crate name {name!r} — use lowercase letters, digits, '-' or '_' "
            "(must start with a letter, no trailing or doubled separators)"
        )


def proven_variants() -> list:
    """Return proven reference implementations from implementations/manifest.json, sorted by id."""
    manifest = load_manifest()
    proven = [i for i in manifest["implementations"] if i.get("status") == "proven"]
    return sorted(proven, key=lambda i: i["id"])


def _package_name_from_cargo_toml(cargo_text: str) -> str:
    if "[package]" not in cargo_text:
        raise SystemExit("error: source Cargo.toml has no [package] section")
    pkg_block = cargo_text.split("[package]", 1)[1].split("\n[", 1)[0]
    m = re.search(r'^name\s*=\s*"([^"]+)"', pkg_block, re.M)
    if not m:
        raise SystemExit("error: could not find package name in source Cargo.toml")
    return m.group(1)


def _kit_short_commit() -> str:
    try:
        proc = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=5, check=False,
        )
        if proc.returncode == 0:
            return proc.stdout.strip()
    except Exception:
        pass
    return "unknown"


def scaffold_from_variant(variant_id: str, name: str, out: Path) -> list:
    """Bootstrap a new crate by copying a proven reference crate and renaming it.

    Copies source, tests, examples, benches, docs, and Cargo.lock (preserving exact
    dependency pins) while excluding target/, data/, and symlinks. Renames the
    package, lib crate identifier, and binary references consistently.
    """
    validate_crate_name(name)
    out = Path(out)
    if out.exists() and (not out.is_dir() or any(out.iterdir())):
        raise SystemExit(f"error: output path '{out}' exists and is not an empty directory")

    variants = {v["id"]: v for v in proven_variants()}
    if variant_id not in variants:
        raise SystemExit(
            f"error: unknown proven variant '{variant_id}'. "
            f"Run 'python cli/dbcompose.py scaffold --list-variants' to see all {len(variants)}."
        )
    entry = variants[variant_id]
    manifest = load_manifest()

    impl_root = (ROOT / "implementations").resolve()
    src_dir = (ROOT / entry["dir"]).resolve()
    if not src_dir.is_relative_to(impl_root) or not (src_dir / "Cargo.toml").is_file():
        raise SystemExit(f"error: variant '{variant_id}' has no standalone crate at {entry['dir']}")

    old_name = _package_name_from_cargo_toml(src_dir.joinpath("Cargo.toml").read_text(encoding="utf-8"))
    old_snake = old_name.replace("-", "_")
    new_snake = name.replace("-", "_")

    sources = []
    for p in sorted(src_dir.rglob("*")):
        rel = p.relative_to(src_dir)
        if any(part in PROVEN_EXCLUDE_DIRS for part in rel.parts):
            continue
        if p.is_symlink() or not p.is_file():
            continue
        if p.name.endswith(".manifest.fragment.json"):
            continue
        sources.append((rel, p))

    written = []
    for rel, p in sources:
        dest = out / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        raw = p.read_bytes()
        if rel.suffix.lower() in TEXT_SUFFIXES or p.name in {"Cargo.toml", "Cargo.lock", ".gitignore"}:
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                dest.write_bytes(raw)
            else:
                text = text.replace(old_snake, new_snake).replace(old_name, name)
                dest.write_text(text, encoding="utf-8")
        else:
            dest.write_bytes(raw)
        written.append(dest)

    origin_md = (
        f"# Scaffolded from `{old_name}` (`{variant_id}`)\n\n"
        f"- **Source variant**: `{variant_id}` (archetype `{entry['archetype']}`)\n"
        f"- **Taste**: {', '.join(entry.get('taste', [])) or 'n/a'}\n"
        f"- **Description**: {entry.get('description', '')}\n"
        f"- **Kit version / commit**: manifest `{manifest.get('version', 'unknown')}`, git `{_kit_short_commit()}`\n"
        f"- **Kit repo**: https://github.com/kevincouton/composable-db-kit\n\n"
        "## Important notes\n\n"
        "- Renamed crate from `" + old_name + "` to `" + name + "` (lib ident `" + new_snake + "`), keeping `Cargo.lock` pins intact.\n"
        "- `docs/PERF.md` and `docs/bench-results-*.json` (if present) are the **original reference crate's** "
        "measurements from before renaming/customizing — re-run benchmarks on your modified code before citing numbers.\n"
        "- `target/` and generated `data/` directories were intentionally not copied; tests generate their own fixtures.\n"
        f"- Run `cargo test` and `cargo run` (or check `README.md` / `--help`) to start.\n"
    )
    origin_path = out / "DBCOMPOSE_ORIGIN.md"
    origin_path.write_text(origin_md, encoding="utf-8")
    written.append(origin_path)
    return sorted(written)


# ---------------------------------------------------------------- CLI


def cmd_diagnose(args) -> int:
    answers = {
        "access": args.access,
        "mutability": args.mutability,
        "gravity": args.gravity,
        "scale": args.scale,
        "interface": args.interface,
        "workload": args.workload,
        "distributed": args.distributed,
    }
    if not all(answers[k] for k in AXES):
        answers.update(ask_interactive())
    result = recommend(answers)
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(f"verdict:    {result['verdict']}")
        if result["archetype"]:
            print(f"archetype:  {result['archetype']}")
        print(f"rationale:  {result['rationale']}")
        for w in result["warnings"]:
            print(f"WARNING:    {w}")
        for n in result.get("notes", []):
            print(f"note:       {n}")
        if result["archetype"]:
            print(f"\nNext: python cli/dbcompose.py scaffold --archetype {result['archetype']} --name mydb")
    return 0 if result["verdict"] == "build" else 2


def cmd_catalog(args) -> int:
    catalog = load_catalog()
    if args.json:
        print(json.dumps(catalog, indent=2))
        return 0
    for layer, desc in catalog["layers"].items():
        comps = [c for c in catalog["components"] if c["layer"] == layer]
        if not comps:
            continue
        print(f"\n== {layer} ==  {desc}")
        for c in comps:
            print(f"  {c['id']:20} {c['maturity']:10} {c['role']}")
    return 0


def cmd_blueprints(args) -> int:
    data = load_archetypes()
    if args.json:
        print(json.dumps(data, indent=2))
        return 0
    for arch in data["archetypes"]:
        if args.name and arch["id"] != args.name:
            continue
        print(f"\n== {arch['id']} ==  [{arch['starter_difficulty']}]")
        print(f"  {arch['one_liner']}")
        for w in arch["when_to_choose"][:2]:
            print(f"  + {w}")
        for w in arch["when_not_to_choose"][:2]:
            print(f"  - {w}")
    return 0


def cmd_scaffold(args) -> int:
    if args.list_variants:
        for v in proven_variants():
            tastes = ", ".join(v.get("taste", [])[:4])
            print(f"  {v['id']:30} {v['archetype']:24} [{tastes}]")
            print(f"     {v.get('description', '')[:110]}")
        return 0
    modes = [bool(args.archetype), bool(args.from_variant)]
    if sum(modes) != 1:
        print("error: scaffold requires exactly one of --archetype or --from-variant (or --list-variants)", file=sys.stderr)
        return 3
    if not args.name:
        print("error: scaffold requires --name <crate-name>", file=sys.stderr)
        return 3
    out = Path(args.path) if args.path else Path(args.name)
    if args.from_variant:
        written = scaffold_from_variant(args.from_variant, args.name, out)
        origin = args.from_variant
    else:
        written = scaffold(args.archetype, args.name, out)
        origin = args.archetype
    print(f"scaffolded '{args.name}' from '{origin}' -> {out} ({len(written)} files)")
    print(f"\nNext: cd {out} && cargo test")
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="dbcompose", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)

    d = sub.add_parser("diagnose", help="5-axis problem diagnostic")
    d.add_argument("--access", choices=AXES["access"][1])
    d.add_argument("--mutability", choices=AXES["mutability"][1])
    d.add_argument("--gravity", choices=AXES["gravity"][1])
    d.add_argument("--scale", choices=AXES["scale"][1])
    d.add_argument("--interface", choices=AXES["interface"][1])
    d.add_argument("--workload", choices=WORKLOADS, default="generic")
    d.add_argument("--distributed", action="store_true")
    d.add_argument("--json", action="store_true")
    d.set_defaults(func=cmd_diagnose)

    c = sub.add_parser("catalog", help="list component catalog")
    c.add_argument("--json", action="store_true")
    c.set_defaults(func=cmd_catalog)

    b = sub.add_parser("blueprints", help="list archetypes")
    b.add_argument("name", nargs="?")
    b.add_argument("--json", action="store_true")
    b.set_defaults(func=cmd_blueprints)

    s = sub.add_parser("scaffold", help="generate starter project or copy a proven variant")
    s.add_argument("--archetype", help="archetype id for the minimal generic starter template")
    s.add_argument("--from-variant", help="proven implementation id to copy and rename (keeps Cargo.lock + tests)")
    s.add_argument("--list-variants", action="store_true", help="list proven variants usable with --from-variant")
    s.add_argument("--name", help="new Cargo package name (default for output directory)")
    s.add_argument("--path", help="output directory (default: ./<name>)")
    s.set_defaults(func=cmd_scaffold)

    args = p.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
