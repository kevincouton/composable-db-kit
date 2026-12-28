#!/usr/bin/env python3
"""Merge <id>.manifest.fragment.json files into implementations/manifest.json.

Parallel builder agents write per-implementation fragments rather than
editing the shared manifest. Each fragment has at least: id, status, taste,
notes, and optionally description, archetype, dir, proof.

For an id already in the manifest we preserve the curated `archetype`,
`dir`, `language`, `taste` (kebab tags) and curated `description` unless the
fragment explicitly supplies `description`. `status` is always taken from
the fragment (proven/scaffolded), and `proof` points at PERF.md when that
file exists for a proven impl. New ids get a sensible entry from the
fragment plus README's first paragraph.

Usage: python3 scripts/merge_manifest.py [--apply]   # default: dry-run
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MANIFEST = ROOT / "implementations" / "manifest.json"

# Fallback archetypes for new labs not yet listed in manifest.json.
NEW_IMPL_ARCHETYPES = {
    "parquet-codec-lab": "lakehouse-sql-node",
    "transport-protocol-lab": "lakehouse-sql-node",
    "storage-format-lab": "lakehouse-sql-node",
}


def readme_summary(d: Path) -> str:
    p = d / "README.md"
    if not p.exists():
        return ""
    lines = p.read_text(encoding="utf-8").splitlines()
    for line in lines:
        s = line.strip()
        if s and not s.startswith("#"):
            return s[:400]
    return ""


def main() -> int:
    apply = "--apply" in sys.argv[1:]
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    by_id = {i["id"]: i for i in manifest["implementations"]}

    merged = []
    for frag_path in sorted((ROOT / "implementations").glob("*/*.manifest.fragment.json")):
        frag = json.loads(frag_path.read_text(encoding="utf-8"))
        fid = frag["id"]
        d = ROOT / "implementations" / fid
        status = frag["status"]
        if status not in ("planned", "scaffolded", "proven"):
            raise SystemExit(f"bad status in {frag_path}: {status}")
        if status == "proven" and (not d.is_dir() or not (d / "Cargo.toml").exists()):
            raise SystemExit(f"proven fragment without a crate dir: {fid}")
        if status == "proven":
            perf = d / "docs" / "PERF.md"
            if not perf.exists() or perf.stat().st_size < 50:
                print(f"WARN: {fid} claims proven but docs/PERF.md is missing or tiny")

        if fid in by_id:
            entry = by_id[fid]
            entry["status"] = status
            if frag.get("description"):
                entry["description"] = frag["description"]
            if status == "proven" and (d / "docs" / "PERF.md").exists():
                entry["proof"] = f"implementations/{fid}/docs/PERF.md"
        else:
            entry = {
                "id": fid,
                "dir": frag.get("dir", f"implementations/{fid}"),
                "archetype": frag.get(
                    "archetype", NEW_IMPL_ARCHETYPES.get(fid, "lakehouse-sql-node")
                ),
                "status": status,
                "language": "rust",
                "taste": frag.get("taste") or ["datafusion-46"],
                "description": frag.get("description") or readme_summary(d) or fid,
            }
            if status == "proven" and (d / "docs" / "PERF.md").exists():
                entry["proof"] = f"implementations/{fid}/docs/PERF.md"
            manifest["implementations"].append(entry)
            by_id[fid] = entry
        merged.append(f"{fid} -> {status}")

    # Keep list sorted for stable diffs.
    manifest["implementations"].sort(key=lambda i: i["id"])
    print("\n".join(merged))
    print(f"total implementations in manifest: {len(manifest['implementations'])}")
    if apply:
        MANIFEST.write_text(
            json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        print("manifest.json written")
    return 0


if __name__ == "__main__":
    sys.exit(main())
