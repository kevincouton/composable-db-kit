# Security Policy

## Scope

`composable-db-kit` is a **decision framework, Python scaffolding CLI, and set of reference
database implementations** for learning and prototyping. The code under `implementations/`
is reference-grade, not an audited production database engine.

**Do not expose the reference servers (`pgwire-sql-endpoint`, `http-json-api`,
`flight-sql-endpoint`, `federation-proxy`, etc.) directly to untrusted networks without your
own authentication, TLS termination, rate limiting, and input-hardening layer.**

## Supported versions

Security fixes are applied to the latest tagged release and `main`. Currently supported:
`v0.2.x` and `main`.

## Reporting a vulnerability

Please **do not open a public GitHub issue** for a suspected vulnerability.

Use GitHub's private vulnerability reporting:
**[Report a vulnerability](https://github.com/kevincouton/composable-db-kit/security/advisories/new)**

Include:
- affected crate/directory or `cli/dbcompose.py` command,
- minimal reproduction steps,
- expected impact (e.g. local file read/write outside target dir during scaffold, SQL/authz bypass in a proxy example, denial of service).

We aim to acknowledge reports within 7 days.

## Supply-chain & known transitive advisories

- Every proven crate is gated in CI by `scripts/deny-gate.sh` (`cargo-deny@0.19.9` in CI;
  script supports both cargo-deny 0.19.x and >=0.20) plus `cargo fmt`, `cargo clippy -D warnings`,
  and network-free tests.
- Transitive advisories that cannot yet be resolved without breaking the pinned DataFusion 46 /
  Arrow 54 stack are listed explicitly in `implementations/deny.toml` with documented mitigations
  and exit conditions. Those ignores are intentional and narrowly scoped — do not copy them
  into a production service's config without re-evaluating them.
- Dependabot vulnerability alerts and automated security fixes are enabled on this repository.
