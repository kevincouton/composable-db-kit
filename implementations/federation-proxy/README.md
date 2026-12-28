# federation-proxy

One SQL endpoint over multiple heterogeneous sources, with AST-level security
rewriting — the `sql-federation-proxy` archetype from the composable-db-kit
blueprints. Clients think it is Postgres.

## What it does

- **Federates** a Parquet source (local dir/file or `s3://` prefix) and an
  in-memory "HTTP-JSON API" source (`JsonApiTableProvider` over an `ApiClient`
  trait — a fake in tests, a JSON file on the CLI, reqwest-ready in production)
  into one DataFusion catalog.
- **Rewrites** every statement's sqlparser AST before planning: configured
  row-level-security predicates are injected as parenthesized `WHERE`
  conjunctions, with columns auto-qualified by the effective relation name
  (alias-aware), derived tables handled one level deep.
- **Audits** one tracing INFO event per statement: user, tables touched,
  policies applied, original and rewritten SQL text.
- **Serves** it all over the Postgres wire protocol (pgwire 0.28, simple-query
  protocol; extended protocol and transactions get honest errors).

## Run it

```bash
cargo run --example mkfixture -- /tmp/fedproxy-demo
cargo run -- serve \
  --parquet orders=/tmp/fedproxy-demo \
  --api tenants=/tmp/fedproxy-demo/tenants.json \
  --rls "orders=tenant_id = 'acme'" \
  --addr 127.0.0.1:5444
psql -h 127.0.0.1 -p 5444 -c \
  "SELECT t.tenant_name, COUNT(*) FROM orders o JOIN tenants t USING (tenant_id) GROUP BY 1"
# -> Acme Corp only; globex's rows were filtered by the RLS rewrite
```

## Documented trade-offs

- **Round-trip fidelity**: the rewrite is text -> AST -> rewritten text.
  sqlparser's `Display` is faithful for the SELECT-only surface this proxy
  accepts (there is a fixed-point test); exotic dialect syntax is the known
  constraint, and every rewritten statement is emitted to the audit log.
- **Subquery depth**: RLS injection recurses into derived tables one level
  deep; audit table collection is complete at any depth.
- **No cross-source transactions**: federated sources cannot promise them, so
  the proxy does not pretend (`BEGIN` -> `0A000`).
