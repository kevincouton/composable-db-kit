#!/usr/bin/env python3
"""Render implementations/README.md's matrix from manifest.json (single source of truth)."""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
IMPL_DIR = ROOT / "implementations"
manifest = json.loads((IMPL_DIR / "manifest.json").read_text(encoding="utf-8"))
blueprints = json.loads(
    (ROOT / "blueprints" / "archetypes.json").read_text(encoding="utf-8")
)
arch_order = {a["id"]: idx for idx, a in enumerate(blueprints["archetypes"])}

STATUS_ICON = {"proven": "✅", "scaffolded": "🧪", "planned": "*(planned)*"}

def short_label(impl):
    iid = impl["id"]
    return f"`{iid}`" + (" ✅" if impl["status"] == "proven" else (" 🧪" if impl["status"] == "scaffolded" else " *(planned)*"))

by_arch = {}
for i in manifest["implementations"]:
    by_arch.setdefault(i["archetype"], []).append(i)

lines = [
    "# Implementations — Working Code per Archetype × Taste",
    "",
    "This directory holds **runnable reference implementations** of the kit's archetypes — the",
    "`scaffold` command generates a starter; these are the grown-ups, with tests, benchmarks,",
    "and measured numbers. Every entry below is generated from `manifest.json` by",
    "`scripts/render_matrix.py`.",
    "",
    "## The matrix",
    "",
    "Status: ✅ **proven** (gates green + live proof recorded in its `docs/PERF.md`) ·",
    "🧪 **scaffolded** (compiles, gates green, live proof pending) · *(planned)* (specced).",
    "",
]
for arch in sorted(by_arch, key=lambda a: arch_order.get(a, 999)):
    impls = by_arch[arch]
    lines.append(f"### `{arch}`")
    lines.append("")
    lines.append("| Implementation | Status | What it varies / demonstrates |")
    lines.append("|---|---|---|")
    for impl in sorted(impls, key=lambda x: x["id"]):
        st = "**proven** ✅" if impl["status"] == "proven" else ("scaffolded 🧪" if impl["status"] == "scaffolded" else "planned")
        desc = impl["description"].replace("|", "\\|")
        if len(desc) > 200:
            desc = desc[:197] + "..."
        name = f"[`{impl['id']}`]({impl['id']}/README.md)" if (IMPL_DIR / impl["id"] / "README.md").exists() else f"`{impl['id']}`"
        lines.append(f"| {name} | {st} | {desc} |")
    lines.append("")

proven = sum(1 for i in manifest["implementations"] if i["status"] == "proven")
lines += [
    f"**{proven} proven implementations** out of {len(manifest['implementations'])} listed.",
    "",
    "## Common commands",
    "",
    "```bash",
    "# Run the quality gates (fmt, clippy -D warnings, network-free tests, docs) for one or all impls",
    "bash scripts/quality-gate.sh implementations/lakehouse-sql-node",
    "bash scripts/quality-gate.sh --all",
    "",
    "# Regenerate manifest from per-implementation fragments + refresh this matrix",
    "python3 scripts/merge_manifest.py --apply",
    "python3 scripts/render_matrix.py",
    "",
    "# Validate manifest <-> archetype <-> directory integrity (34+ tests, CI-safe)",
    "python -m unittest discover tests",
    "```",
    "",
    "## Contributor rules (short version — read QUALITY.md and builder-playbook.md)",
    "",
    "- Never edit `manifest.json` directly for status changes: write `<id>.manifest.fragment.json` in your impl dir and run `scripts/merge_manifest.py --apply`.",
    "- Direct deps on `arrow`/`parquet` say `\"54\"` (DataFusion 46's pin). Tests are network-free (live/loopback tests behind `#[ignore]`).",
    "- `status: \"proven\"` requires `docs/PERF.md` with measured proof from a real client or real dataset run.",
    "",
    "## Reference",
    "",
    "- Quality gates & hard-won rules: [QUALITY.md](QUALITY.md)",
    "- Builder playbook (which reference impl to copy): [builder-playbook.md](builder-playbook.md)",
    "- Retrospective & ecosystem compatibility table: [docs/lessons-learned-from-the-build.md](../docs/lessons-learned-from-the-build.md)",
    "",
    "Machine-readable index: [`manifest.json`](manifest.json).",
    "",
]

(IMPL_DIR / "README.md").write_text("\n".join(lines), encoding="utf-8")
print("implementations/README.md regenerated")
