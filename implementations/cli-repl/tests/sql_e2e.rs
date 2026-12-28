//! End-to-end tests over real Parquet/CSV fixtures in temp dirs: register
//! via [`open_path`], drive queries through the same
//! `handle_line` → `run_action` path the REPL uses, and assert exact rows.
//!
//! Network-free and deterministic: 6 rows, `name = i % 3` over
//! `["ann", "bob", "cy"]`, so per-name counts and sums are fixed.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field, Schema};
use cli_repl::{open_path, run_action, DotCommand, Engine, ReplAction, ReplState};
use parquet::arrow::ArrowWriter;

const ROWS: usize = 6;
const NAMES: [&str; 3] = ["ann", "bob", "cy"];

fn events_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("value", DataType::Float64, false),
    ]))
}

/// Write `ROWS` deterministic events to `path`: `name = i % 3`,
/// `value = i * 1.5`.
fn write_fixture(path: &Path) -> Result<()> {
    let file = File::create(path).with_context(|| format!("creating {}", path.display()))?;
    let mut writer = ArrowWriter::try_new(file, events_schema(), None)?;

    let ids: Vec<i64> = (0..ROWS as i64).collect();
    let names: Vec<&str> = (0..ROWS).map(|i| NAMES[i % NAMES.len()]).collect();
    let values: Vec<f64> = (0..ROWS).map(|i| i as f64 * 1.5).collect();

    let batch = RecordBatch::try_new(
        events_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
            Arc::new(Float64Array::from(values)),
        ],
    )?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

/// The full REPL path: type one line, get an action, execute it,
/// return the result batches.
async fn query_through_core(engine: &Engine, line: &str) -> Result<Vec<RecordBatch>> {
    let mut state = ReplState::new();
    let action = state.handle_line(line);
    let ReplAction::Execute(sql) = action else {
        panic!("expected Execute for '{line}', got {action:?}");
    };
    engine.sql(&sql).await
}

#[tokio::test]
async fn group_by_over_parquet_returns_exact_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("events.parquet");
    write_fixture(&path)?;

    let engine = Engine::new();
    let name = open_path(&engine, path.to_str().context("non-utf8 temp path")?).await?;
    assert_eq!(name, "events", "table name derived from file stem");

    let line = "SELECT name, COUNT(*) AS n, SUM(value) AS total \
                FROM events GROUP BY name ORDER BY name;";
    let batches = query_through_core(&engine, line).await?;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), NAMES.len());

    // QUALITY.md rule 2: GROUP BY keys come back dictionary-encoded (or
    // Utf8View) — canonicalize to plain Utf8 before comparing strings.
    let names_col = cast(batch.column(0), &DataType::Utf8)?;
    let names = names_col
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("explicit cast to Utf8 must yield StringArray");
    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) should be Int64");
    let totals = batch
        .column(2)
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("SUM(value) should be Float64");

    // name i appears at rows i and i + 3: values i*1.5 and (i+3)*1.5.
    let expected_totals = [4.5_f64, 7.5, 10.5];
    for (i, expected_name) in NAMES.iter().enumerate() {
        assert_eq!(names.value(i), *expected_name, "name order mismatch");
        assert_eq!(counts.value(i), 2, "{expected_name} count mismatch");
        assert!(
            (totals.value(i) - expected_totals[i]).abs() < 1e-9,
            "{expected_name} total mismatch"
        );
    }

    // run_action pretty-prints the same rows to any sink.
    let sql = "SELECT name, COUNT(*) AS n, SUM(value) AS total \
               FROM events GROUP BY name ORDER BY name;"
        .to_string();
    let mut out: Vec<u8> = Vec::new();
    assert!(run_action(ReplAction::Execute(sql), &engine, &mut out).await?);
    let text = String::from_utf8(out)?;
    for expected_name in NAMES {
        assert!(
            text.contains(expected_name),
            "output missing {expected_name}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn open_csv_registers_and_queries() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("names.csv");
    std::fs::write(&path, "id,name\n1,ann\n2,bob\n3,cy\n")?;

    let engine = Engine::new();
    let name = open_path(&engine, path.to_str().context("non-utf8 temp path")?).await?;
    assert_eq!(name, "names");

    let batches = engine.sql("SELECT COUNT(*) AS n FROM names").await?;
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("COUNT(*) should be Int64");
    assert_eq!(counts.value(0), 3);
    Ok(())
}

#[tokio::test]
async fn tables_command_lists_registered_tables() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("events.parquet");
    write_fixture(&path)?;

    let engine = Engine::new();
    open_path(&engine, path.to_str().context("non-utf8 temp path")?).await?;

    let mut out: Vec<u8> = Vec::new();
    assert!(run_action(ReplAction::Command(DotCommand::Tables), &engine, &mut out).await?);
    assert_eq!(String::from_utf8(out)?.trim(), "events");
    Ok(())
}

#[tokio::test]
async fn tables_command_empty_state_is_friendly() -> Result<()> {
    let engine = Engine::new();
    let mut out: Vec<u8> = Vec::new();
    assert!(run_action(ReplAction::Command(DotCommand::Tables), &engine, &mut out).await?);
    assert!(String::from_utf8(out)?.contains("no tables"));
    Ok(())
}

#[tokio::test]
async fn missing_file_is_an_error_not_a_panic() -> Result<()> {
    let engine = Engine::new();
    let err = open_path(&engine, "/definitely/not/here.parquet")
        .await
        .expect_err("opening a missing file must fail");
    assert!(err.to_string().contains("no such file or directory"));
    Ok(())
}
