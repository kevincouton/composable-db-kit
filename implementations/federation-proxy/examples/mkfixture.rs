//! Demo fixture generator: writes the two heterogeneous sources used by the
//! README walkthrough — a Parquet dir (`orders`) and a JSON payload the
//! file-backed API source serves (`tenants`).
//!
//!   cargo run --example mkfixture -- /tmp/fedproxy-demo

use std::sync::Arc;

use datafusion::arrow::array::{Int64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let dir = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/tmp/fedproxy-demo".to_owned());
    std::fs::create_dir_all(&dir)?;

    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["acme", "acme", "globex"])),
            Arc::new(Int64Array::from(vec![100_i64, 200, 999])),
        ],
    )?;
    let parquet_path = format!("{dir}/orders.parquet");
    let file = std::fs::File::create(&parquet_path)?;
    let mut writer = ArrowWriter::try_new(file, schema, None)?;
    writer.write(&batch)?;
    writer.close()?;

    let tenants = r#"[
  {"tenant_id": "acme", "tenant_name": "Acme Corp", "plan": "pro"},
  {"tenant_id": "globex", "tenant_name": "Globex", "plan": "free"}
]"#;
    let tenants_path = format!("{dir}/tenants.json");
    std::fs::write(&tenants_path, tenants)?;

    println!("wrote {parquet_path} and {tenants_path}");
    Ok(())
}
