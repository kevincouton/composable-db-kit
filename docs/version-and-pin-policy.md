# Version pinning & intentional upgrade policy

`composable-db-kit` ships **reference implementations**, not rolling-latest examples.
Pinning is a feature: it keeps benchmarks comparable, prevents dual-version type errors, and
makes "15 proven variants" mean something repeatable. At the same time, frozen pins rot if
nobody ever upgrades them on purpose. This document is the contract between the two.

## 1. Current pin baseline (v0.2.x)

| Stack | Pinned line | Why it is coupled |
|---|---|---|
| DataFusion query engine | `datafusion = "46"` | SQL planner, optimizer, `SessionContext`, `TableProvider` APIs |
| Arrow / Parquet in DataFusion crates | `arrow*` = `"54"`, `parquet` = `"54"` (or `arrow-flight = "54"`) | DataFusion 46's `TableProvider` and record batches use `arrow` 54 types. Mixing Arrow 54 and 56 in one crate's provider API causes `E0308` duplicate-crate type mismatches. Standalone format/codec labs (`parquet-codec-lab`, `storage-format-lab`, etc.) that explore newer format features pin their own `arrow 56` / `parquet 56` pair — never pass those 56 types into a DataFusion 46 provider without a cast/boundary. |
| `object_store` | per crate manifest (`0.11` line where paired with DataFusion 46 listing/s3) | Must match DataFusion 46's `object_store` version for `ObjectStore` trait registration |
| OpenTelemetry (optional `otel` feature) | `opentelemetry*` `0.32` + `tracing-opentelemetry` `0.33` | Trait-coupled family (`opentelemetry`, `opentelemetry-otlp`, `opentelemetry_sdk`, `tracing-opentelemetry`). Never bump one alone — see retrospective lesson #6. |
| Rust toolchain in CI | `1.100.1` (`.github/workflows/implementations.yml`) | Server rustfmt/clippy must match CI formatting bit-for-bit |

## 2. Automated update rules (what Dependabot is allowed to do)

- **Scheduled version-update PRs: OFF.** `.github/dependabot.yml` sets `open-pull-requests-limit: 0`
  across all 15 Cargo directories. You will never wake up to 15 PRs bumping DataFusion or Arrow.
- **Security-fix PRs: ON, minimum patched version.** When a real advisory has a fix compatible with
  our constraints, Dependabot opens a PR to the *minimum* fixed version — not latest major.
- **Never merge a security PR blindly just because default CI is green.** The 2026-12-28 incident
  (`opentelemetry_sdk` alone bumped to `0.32` while `tracing-opentelemetry` stayed on `0.29`) passed
  16/16 default checks while breaking `--features otel`. Safeguards now in place:
  - `cargo check --all-targets --all-features` runs in CI and `scripts/quality-gate.sh`;
  - OpenTelemetry security updates are grouped in `dependabot.yml`;
  - Check `Cargo.lock` for leftover old major versions (`cargo tree -i <crate>`) after merging a bump.

## 3. Monthly freshness signal (non-PR, non-mutating)

- GitHub Actions workflow `.github/workflows/pin-freshness.yml` runs on the 1st of every month
  (or manually via *Actions → pin-freshness → Run workflow*).
- It runs `scripts/check_freshness.py` (pure stdlib: parses `Cargo.toml` requirements and queries
  the crates.io sparse index). It **never** edits code, lockfiles, or opens PRs.
- It creates or updates **one** standing issue titled
  `Monthly pin & dependency freshness report` (label `freshness-report`), separating ordinary
  crates from lockstep families (`datafusion-stack`, `object-store`, `opentelemetry`).

## 4. How to do an intentional family upgrade (runbook)

Pick a quarterly (or post-advisory) window, not ad-hoc single-crate bumps:

1. **Choose the target generation on a branch** — e.g. DataFusion 46 → next release and the Arrow /
   Parquet version DataFusion's `Cargo.toml` actually depends on (check DataFusion's source
   `Cargo.toml`, not `cargo add`'s guess). Keep standalone format labs' `arrow 56`/`parquet 56`
   experiments consistent with their own pair.
2. **Bump family members together in `Cargo.toml`**, never via bare `cargo add` (which grabs latest
   major). Then regenerate lockfiles with `cargo update` inside each bumped crate directory.
3. **Check for duplicate type trees** before compiling:
   ```bash
   cargo tree -i arrow_schema        # expect ONE version in DataFusion-facing crates
   cargo tree -i parquet             # expect ONE version when both arrow+parquet are used together
   cargo tree -i opentelemetry_sdk   # expect ONE version (with --features otel)
   cargo tree -i object_store
   ```
   Also grep direct `Cargo.lock` / run `cargo check --all-targets --all-features` to catch optional
   features (like `otel`) that default builds skip.
4. **Run the full local gates on `myserver` (Rust 1.100.1)**:
   ```bash
   bash scripts/quality-gate.sh --all     # fmt, clippy -D warnings, --all-features check, tests, doc
   bash scripts/deny-gate.sh              # advisories, licenses, sources, bans
   python3 -m unittest discover tests -v  # CLI/catalog/manifest contracts
   ```
   Re-check `implementations/deny.toml`: prune ignores that now emit `advisory-not-detected`
   warnings, and never widen ignores without documenting a mitigation + exit condition.
5. **Re-measure before calling the new line "proven".** Run the benchmarks and live proofs in each
   bumped crate's `docs/PERF.md`. If numbers changed materially, update `PERF.md` and README/matrix
   claims; if a variant has not been re-benchmarked on the new line, say so explicitly in `PERF.md`
   rather than leaving old numbers implied to belong to the new version.
6. **Update the kit's source-of-truth docs**: pin table in this file, `implementations/manifest.json`
   taste/version notes if any, `AGENTS.md` if hard rules changed, and `docs/lessons-learned-from-the-build.md`
   if new gotchas were found. Run `python3 tools/generate_site.py` and the render scripts so the site
   and matrix stay in sync (CI `kit-tests` checks drift).
7. **Open a PR and cut a new tag on merge** — never move an existing release tag. Upgrades of the
   core engine line warrant a minor/major release bump (e.g. `v0.3.0`) so users who pin `v0.2.0`
   keep their reproducible snapshot.
