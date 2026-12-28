#!/usr/bin/env python3
"""Non-mutating dependency freshness report for reference implementations.

Reads direct `[dependencies]` version requirements from implementations/*/Cargo.toml,
queries the crates.io sparse index for the latest published stable version of each crate,
and writes a Markdown report. Never edits Cargo.toml/Cargo.lock and never opens PRs.

Usage:
    python3 scripts/check_freshness.py [--out report.md] [--json]
"""
import argparse
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
REPO_URL = "https://github.com/kevincouton/composable-db-kit"

# Crates that share trait/type identities and must be upgraded as a unit.
FAMILIES = {
    "datafusion-stack": ("datafusion", "arrow", "parquet"),
    "object-store": ("object_store",),
    "opentelemetry": ("opentelemetry", "tracing-opentelemetry"),
}

DEP_SIMPLE = re.compile(r'^([A-Za-z0-9_\-]+)\s*=\s*"([^"]+)"')
DEP_TABLE = re.compile(r'^([A-Za-z0-9_\-]+)\s*=\s*\{[^}]*\bversion\s*=\s*"([^"]+)"')


def sparse_index_path(crate):
    c = crate.lower()
    if len(c) == 1:
        return f"1/{c}"
    if len(c) == 2:
        return f"2/{c}"
    if len(c) == 3:
        return f"3/{c[0]}/{c}"
    return f"{c[0:2]}/{c[2:4]}/{c}"


def parse_cargo_deps(text):
    """Extract name -> version requirement from the top-level [dependencies] section."""
    deps = {}
    in_deps = False
    for raw in text.splitlines():
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if line.startswith("[") and line.endswith("]"):
            in_deps = line == "[dependencies]"
            continue
        if not in_deps:
            continue
        m = DEP_SIMPLE.match(line) or DEP_TABLE.match(line)
        if m:
            deps[m.group(1)] = m.group(2)
    return deps


def parse_version(v):
    base = re.split(r"[-+]", v.strip().lstrip("=^~>= "))[0]
    parts = []
    for part in base.split(".")[:3]:
        m = re.match(r"\d+", part)
        parts.append(int(m.group(0)) if m else 0)
    while len(parts) < 3:
        parts.append(0)
    return tuple(parts)


def family_for(crate):
    for fam, prefixes in FAMILIES.items():
        for p in prefixes:
            if crate == p or (p in ("arrow", "parquet", "opentelemetry") and crate.startswith(p + "-")):
                return fam
    return None


def classify(req, latest):
    """Return rough drift label: major, minor, patch, or current."""
    r = parse_version(req)
    l = parse_version(latest)
    if l <= r:
        return "current"
    if l[0] != r[0]:
        return "major"
    if l[1] != r[1]:
        return "minor"
    return "patch"


def fetch_latest_stable(crate, timeout=10):
    url = f"https://index.crates.io/{sparse_index_path(crate)}"
    req = urllib.request.Request(url, headers={"User-Agent": "composable-db-kit-freshness-check"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        lines = resp.read().decode("utf-8").splitlines()
    latest = None
    for line in lines:
        if not line.strip():
            continue
        entry = json.loads(line)
        if entry.get("yanked"):
            continue
        vers = entry.get("vers", "")
        if "-" in vers:  # skip pre-releases
            continue
        latest = vers  # sparse index lines are ordered oldest -> newest
    return latest


def collect_report(root=ROOT):
    rows = []
    seen = {}
    for toml_path in sorted((root / "implementations").glob("*/Cargo.toml")):
        impl = toml_path.parent.name
        for crate, req in parse_cargo_deps(toml_path.read_text(encoding="utf-8")).items():
            seen.setdefault(crate, set()).add((impl, req))
    latest_cache = {}
    for crate in sorted(seen):
        reqs = sorted({req for _, req in seen[crate]})
        if crate not in latest_cache:
            try:
                latest_cache[crate] = fetch_latest_stable(crate)
            except Exception as exc:  # network hiccup -> record and continue
                latest_cache[crate] = f"lookup-failed ({exc.__class__.__name__})"
        latest = latest_cache[crate]
        best_req = reqs[0]
        drift = classify(best_req, latest) if not latest.startswith("lookup-failed") else "unknown"
        impls = sorted({impl for impl, r in seen[crate] if r == best_req})
        rows.append({
            "crate": crate,
            "req": ", ".join(reqs),
            "latest": latest,
            "drift": drift,
            "family": family_for(crate) or "",
            "impls": len(seen[crate]),
            "sample_impl": impls[0] if impls else "",
        })

    major_minor = [r for r in rows if r["drift"] in ("major", "minor")]
    patch = [r for r in rows if r["drift"] == "patch"]
    fam_hits = sorted({r["family"] for r in major_minor if r["family"]})

    lines = [
        "## Monthly pin & dependency freshness report",
        "",
        f"Checked {len(rows)} distinct direct dependencies across "
        f"{len(list((root / 'implementations').glob('*/Cargo.toml')))} reference crates against the crates.io sparse index.",
        "This check is **read-only**: it never opens PRs or edits manifests. It exists so version bumps are deliberate.",
        "",
        f"- Behind by major/minor: **{len(major_minor)}** (patch-only behind: {len(patch)})",
        f"- Lockstep families with major/minor drift: **{', '.join(fam_hits) if fam_hits else 'none'}**",
        "",
        "### Family rules before bumping anything",
        "",
        "- Note: for `0.x` crates, `minor` often means breaking API changes (e.g. OpenTelemetry 0.28 → 0.29).",
        "- `datafusion` + `arrow` + `parquet` move together to DataFusion's matching Arrow line (e.g. DataFusion 46 ↔ Arrow/Parquet 54).",
        "- `opentelemetry` + `opentelemetry-otlp` + `opentelemetry_sdk` + `tracing-opentelemetry` move together (see AGENTS.md rule 8).",
        "- Bump on a branch, verify `cargo tree -i arrow_schema` / `-i opentelemetry_sdk` has no duplicate versions, run "
        "`bash scripts/quality-gate.sh --all` and `bash scripts/deny-gate.sh`, and re-run `PERF.md` benchmarks before claiming `proven` freshness.",
        "- Full procedure: [`docs/version-and-pin-policy.md`](" + REPO_URL + "/blob/main/docs/version-and-pin-policy.md).",
        "",
        "### Dependencies with major/minor updates available",
        "",
    ]
    if major_minor:
        lines += ["| Crate | Current req(s) | Latest stable | Drift | Lockstep family | Crates using |", "|---|---|---|---|---|---|"]
        for r in sorted(major_minor, key=lambda x: (x["family"], x["crate"])):
            lines.append(f"| `{r['crate']}` | {r['req']} | {r['latest']} | {r['drift']} | {r['family'] or '—'} | {r['impls']} |")
    else:
        lines.append("None — all direct dependencies are on the latest major/minor.")
    lines += [
        "",
        "<details><summary>All dependencies (including current / patch-only)</summary>",
        "",
        "| Crate | Current req(s) | Latest stable | Status |",
        "|---|---|---|---|",
    ]
    for r in sorted(rows, key=lambda x: x["crate"]):
        lines.append(f"| `{r['crate']}` | {r['req']} | {r['latest']} | {r['drift']} |")
    lines += ["", "</details>", ""]
    return "\n".join(lines), rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()
    report, rows = collect_report()
    if args.json:
        print(json.dumps(rows, indent=2))
    else:
        sys.stdout.write(report + "\n")
    if args.out:
        pathlib.Path(args.out).write_text(report + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
