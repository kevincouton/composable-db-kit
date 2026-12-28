#!/usr/bin/env bash
# Supply-chain gate (cargo-deny: advisories, licenses, sources, bans) for implementations/*.
# Usage:
#   bash scripts/deny-gate.sh                     # all proven crates in manifest.json
#   bash scripts/deny-gate.sh implementations/foo # one crate
#   bash scripts/deny-gate.sh --offline [...]     # skip fetching RustSec advisory DB
# Compatible with cargo-deny 0.19.x (CI pin: 0.19.9) and >=0.20 (e.g. 0.22.x on myserver):
#   - 0.19.x: `-c/--config` and `-d/--disable-fetch` are options of `check` (global `-c` is --color).
#   - >=0.20: `--config` and `--offline` moved to the top-level options before `check`.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
export PATH="${HOME}/.cargo/bin:${PATH}"

if ! cargo deny --version >/dev/null 2>&1; then
  echo "error: cargo-deny is not installed (https://github.com/EmbarkStudios/cargo-deny)" >&2
  exit 127
fi

CD_VERSION="$(cargo deny --version | awk "{print \$2}")"
CD_MAJOR="${CD_VERSION%%.*}"
CD_MINOR="$(echo "$CD_VERSION" | cut -d. -f2)"
NEW_CLI=0
if (( CD_MAJOR > 0 || CD_MINOR >= 20 )); then
  NEW_CLI=1
fi

OFFLINE="${DENY_OFFLINE:-0}"
if [[ "${1:-}" == "--offline" ]]; then
  OFFLINE=1
  shift
fi

if [[ $# -gt 0 ]]; then
  DIRS=("$@")
else
  mapfile -t DIRS < <(python3 -c "
import json
for item in json.load(open(\"implementations/manifest.json\"))[\"implementations\"]:
    if item.get(\"status\") == \"proven\":
        print(item[\"dir\"])
")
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
  skip_fetch=0
  if [[ "$OFFLINE" == "1" || "$fetched" == "1" ]]; then
    skip_fetch=1
  fi
  echo "==> cargo deny (v$CD_VERSION): $dir"
  if (( NEW_CLI == 1 )); then
    args=(--manifest-path "$dir/Cargo.toml" --config "$CONFIG")
    if (( skip_fetch == 1 )); then args+=(--offline); fi
    if ! cargo deny "${args[@]}" check advisories licenses sources bans; then
      echo "FAIL: $dir" >&2
      failures=$((failures + 1))
    fi
  else
    args=(--manifest-path "$dir/Cargo.toml" check -c "$CONFIG")
    if (( skip_fetch == 1 )); then args+=(-d); fi
    if ! cargo deny "${args[@]}" advisories licenses sources bans; then
      echo "FAIL: $dir" >&2
      failures=$((failures + 1))
    fi
  fi
  fetched=1
done

if [[ "$failures" -gt 0 ]]; then
  echo "deny-gate FAILED ($failures crate(s))" >&2
  exit 1
fi
echo "deny-gate ok (${#DIRS[@]} crate(s), cargo-deny $CD_VERSION)"
