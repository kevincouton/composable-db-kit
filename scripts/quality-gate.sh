#!/usr/bin/env bash
# quality-gate.sh — run the standard gate set for one implementation or all.
# Usage: scripts/quality-gate.sh implementations/<name> | scripts/quality-gate.sh --all
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

dirs=()
if [ "${1:-}" = "--all" ]; then
    for d in "$ROOT"/implementations/*/; do
        [ -f "$d/Cargo.toml" ] && dirs+=("$d")
    done
else
    [ -f "$ROOT/$1/Cargo.toml" ] || { echo "no Cargo.toml at $1" >&2; exit 2; }
    dirs+=("$ROOT/$1")
fi

fail=0
for d in "${dirs[@]}"; do
    name=$(basename "$d")
    echo "=== $name"
    (cd "$d" || exit 1
     cargo fmt --check >/dev/null 2>&1 || { echo "  FAIL fmt"; exit 1; }
     cargo clippy --all-targets -- -D warnings >/dev/null 2>&1 || { echo "  FAIL clippy"; exit 1; }
     cargo check --all-targets --all-features >/dev/null 2>&1 || { echo "  FAIL check --all-features"; exit 1; }
     cargo test >/dev/null 2>&1 || { echo "  FAIL test"; exit 1; }
     cargo doc --no-deps >/dev/null 2>&1 || { echo "  FAIL doc"; exit 1; }
     echo "  ok"
    ) || fail=1
done
exit $fail
