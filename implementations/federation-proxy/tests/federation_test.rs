//! Federation tests: two heterogeneous sources (Parquet dir + in-memory JSON
//! API source), RLS applied end-to-end, and the guard rails. Network-free:
//! the API source is a fake client serving a baked payload.

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::parquet::arrow::ArrowWriter;
use federation_proxy::engine;
use federation_proxy::rewrite::RlsPolicy;
use federation_proxy::sources::{self, ApiClient};

/// Two tenants' rows: 'acme' must see only its own rows under the RLS policy.
const TENANT_ORDERS: &[(&str, i64)] = &[("acme", 100), ("acme", 200), ("globex", 999)];

const TENANTS_PAYLOAD: &str = r#"[
  {"tenant_id": "acme", "tenant_name": "Acme Corp", "plan": "pro"},
  {"tenant_id": "globex", "tenant_name": "Globex", "plan": "free"}
]"#;

/// Network-free stand-in for the HTTP-JSON source.
struct FakeApiClient;

#[async_trait]
impl ApiClient for FakeApiClient {
    async fn fetch(&self) -> Result<serde_json::Value> {
        Ok(serde_json::from_str(TENANTS_PAYLOAD)?)
    }
}

fn orders_schema() -> Schema {
    Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ])
}

/// Write a small Parquet fixture (two tenants) into a temp dir.
fn write_orders_parquet(dir: &std::path::Path) -> Result<std::path::PathBuf> {
    let schema = Arc::new(orders_schema());
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                TENANT_ORDERS.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                TENANT_ORDERS.iter().map(|(_, a)| *a).collect::<Vec<_>>(),
            )),
        ],
    )?;
    let path = dir.join("orders.parquet");
    let file = std::fs::File::create(&path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(path)
}

async fn build_federated() -> Result<datafusion::execution::context::SessionContext> {
    let dir = tempfile::tempdir()?;
    let parquet = write_orders_parquet(dir.path())?;
    // Keep the tempdir alive by leaking it into the table location's parent —
    // the test process is short-lived; simplest correct option.
    let location = parquet.parent().unwrap().to_path_buf();
    std::mem::forget(dir);

    let ctx = datafusion::execution::context::SessionContext::new();
    sources::register_parquet(&ctx, "orders", location.to_str().unwrap()).await?;
    let client: Arc<dyn ApiClient> = Arc::new(FakeApiClient);
    sources::register_api_source(
        &ctx,
        "tenants",
        sources::tenants_api_schema(),
        client,
        "mock://tenants",
    )?;
    Ok(ctx)
}

#[tokio::test]
async fn rls_restricts_rows_visible_from_parquet_source() -> Result<()> {
    let ctx = build_federated().await?;
    let policies = vec![RlsPolicy::new("orders", "tenant_id = 'acme'")];
    let (batches, outcome, _) =
        engine::execute(&ctx, "SELECT * FROM orders", &policies, "tester").await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        rows,
        2,
        "only acme's two rows may be visible:\n{}",
        pretty_format_batches(&batches)?
    );
    assert_eq!(outcome.policies_applied, vec!["orders: tenant_id = 'acme'"]);
    Ok(())
}

#[tokio::test]
async fn federated_join_across_parquet_and_api_source() -> Result<()> {
    let ctx = build_federated().await?;
    let policies = vec![RlsPolicy::new("orders", "tenant_id = 'acme'")];
    // Joins the Parquet source with the in-memory API source; GROUP BY keys
    // come back dictionary-encoded — the wire seam canonicalizes them, but
    // here we assert on row content via pretty formatting.
    let (batches, outcome, _) = engine::execute(
        &ctx,
        "SELECT t.tenant_name, COUNT(*) AS n, SUM(o.amount) AS total \
         FROM orders o JOIN tenants t ON o.tenant_id = t.tenant_id \
         GROUP BY t.tenant_name ORDER BY t.tenant_name",
        &policies,
        "tester",
    )
    .await?;
    let text = pretty_format_batches(&batches)?.to_string();
    assert!(
        text.contains("Acme Corp"),
        "joined result missing acme:\n{text}"
    );
    assert!(
        !text.contains("Globex"),
        "RLS must hide globex rows even after the join:\n{text}"
    );
    assert!(outcome.tables_touched.contains(&"orders".to_string()));
    assert!(outcome.tables_touched.contains(&"tenants".to_string()));
    Ok(())
}

#[tokio::test]
async fn api_source_alone_is_queryable() -> Result<()> {
    let ctx = build_federated().await?;
    let (batches, _, _) =
        engine::execute(&ctx, "SELECT tenant_id, plan FROM tenants", &[], "tester").await?;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2);
    Ok(())
}

#[tokio::test]
async fn rejects_writes_and_transactions() {
    let ctx = build_federated().await;
    let ctx = match ctx {
        Ok(ctx) => ctx,
        Err(e) => panic!("setup failed: {e:#}"),
    };
    let err = engine::execute(&ctx, "DELETE FROM orders", &[], "tester")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("read-only"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn federated_query_without_rls_sees_all_tenants() -> Result<()> {
    let ctx = build_federated().await?;
    let (batches, _, _) =
        engine::execute(&ctx, "SELECT COUNT(*) FROM orders", &[], "tester").await?;
    let text = pretty_format_batches(&batches)?.to_string();
    assert!(text.contains('3'), "no RLS -> all 3 rows:\n{text}");
    Ok(())
}
