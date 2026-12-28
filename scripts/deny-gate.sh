#!/usr/bin/env bash
# Supply-chain gate (cargo-deny: advisories, licenses, sources, bans) for implementations/*.
# Usage:
#   bash scripts/deny-gate.sh                     # all proven crates in manifest.json
#   bash scripts/deny-gate.sh implementations/foo # one crate
#   bash scripts/deny-gate.sh --offline [...]     # skip fetching RustSec advisory DB
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="${HOME}/.cargo/bin:${PATH}"

if ! cargo deny --version >/dev/null 2>&1; then
  echo "error: cargo-deny is not installed (https://github.com/EmbarkStudios/cargo-deny)" >&2
  exit 127
fi

OFFLINE="${DENY_OFFLINE:-0}"
if [[ "${1:-}" == "--offline" ]]; then
  OFFLINE=1
  shift
fi

if [[ $# -gt 0 ]]; then
  DIRS=("$@")
else
  mapfile -t DIRS < <(python3 -c '
import json
for item in json.load(open("implementations/manifest.json"))["implementations"]:
    if item.get("status") == "proven":
        print(item["dir"])
')
fi

CONFIG="$ROOT/implementations/deny.toml"
failures=0
fetched=0
for dir in "${DIRS[@]}"; do
  if [[ ! -f "$dir/Cargo.toml" ]]; then
    echo "error: missing $dir/Cargo.toml" >&2
    failures=$((failures + 1))
    continue
  fi
  # Fetch advisory DB once per invocation; reuse cached DB for remaining crates.
  fetch_flag="-d"
  if [[ "$OFFLINE" != "1" && "$fetched" == "0" ]]; then
    fetch_flag=""
  fi
  echo "==> cargo deny: $dir"
  if ! cargo deny --manifest-path "$dir/Cargo.toml" check -c "$CONFIG" $fetch_flag advisories licenses sources bans; then
    echo "FAIL: $dir" >&2
    failures=$((failures + 1))
  fi
  fetched=1
done

if [[ "$failures" -gt 0 ]]; then
  echo "deny-gate FAILED ($failures crate(s))" >&2
  exit 1
fi
echo "deny-gate ok (${#DIRS[@]} crate(s))"
