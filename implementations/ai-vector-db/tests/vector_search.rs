//! Integration tests, all network-free.
//!
//! The planted-neighbor fixture: `count` uniform random vectors plus `k`
//! vectors at `query + (i+1)*1e-7`. Their squared L2 distances are
//! `dim * ((i+1)*1e-7)^2` — strictly increasing and orders of magnitude
//! below anything the random background can produce — so top-k must return
//! exactly `planted-0..planted-k-1` in that order, deterministically.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::Result;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use ai_vector_db::store::{InMemoryStore, VectorStore};
use ai_vector_db::VectorEngine;

const DIM: usize = 8;
const SEED: u64 = 42;
const COUNT: usize = 500;
const K: usize = 5;

static TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Unique temp dir per call (counter + pid, per QUALITY.md temp-dir rule).
fn unique_dir(tag: &str) -> PathBuf {
    let n = TMP_COUNTER.fetch_add(1, Ordering::SeqCst);
    std::env::temp_dir().join(format!("ai-vector-db-{tag}-{}-{n}", std::process::id()))
}

/// Build the planted fixture; returns (ids, vectors, query, expected ids).
fn planted_fixture() -> (Vec<String>, Vec<Vec<f32>>, Vec<f32>, Vec<String>) {
    let mut rng = StdRng::seed_from_u64(SEED);
    let query: Vec<f32> = (0..DIM).map(|_| rng.gen::<f32>()).collect();
    let mut vectors: Vec<Vec<f32>> = (0..COUNT - K)
        .map(|_| (0..DIM).map(|_| rng.gen::<f32>()).collect())
        .collect();
    let mut ids: Vec<String> = (0..COUNT - K).map(|i| format!("noise-{i:06}")).collect();
    let mut expected = Vec::with_capacity(K);
    for i in 0..K {
        let jitter = (i + 1) as f32 * 1e-7;
        vectors.push(query.iter().map(|q| q + jitter).collect());
        let id = format!("planted-{i}");
        ids.push(id.clone());
        expected.push(id);
    }
    (ids, vectors, query, expected)
}

async fn planted_engine() -> Result<(VectorEngine, Vec<f32>, Vec<String>)> {
    let (ids, vectors, query, expected) = planted_fixture();
    let engine = VectorEngine::in_memory(DIM)?;
    let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    let payloads: Vec<Option<String>> = ids.iter().map(|_| None).collect();
    engine.insert(&id_refs, &vectors, &payloads).await?;
    Ok((engine, query, expected))
}

#[tokio::test]
async fn top_k_returns_planted_ids_in_order() -> Result<()> {
    let (engine, query, expected) = planted_engine().await?;
    let hits = engine.search(&query, K)?;
    assert_eq!(hits.len(), K, "expected exactly {K} hits");
    let got: Vec<&str> = hits.iter().map(|h| h.id.as_str()).collect();
    let want: Vec<&str> = expected.iter().map(String::as_str).collect();
    assert_eq!(got, want, "planted ids must come back in distance order");
    let distances: Vec<f32> = hits.iter().map(|h| h.distance).collect();
    let mut sorted = distances.clone();
    sorted.sort_by(f32::total_cmp);
    assert_eq!(distances, sorted, "distances must be ascending");
    // Distance of planted-i is dim * ((i+1)*1e-7)^2.
    for (i, h) in hits.iter().enumerate() {
        let want = DIM as f32 * (((i + 1) as f32) * 1e-7).powi(2);
        assert!(
            (h.distance - want).abs() < 1e-12,
            "planted-{i} distance {} != {want}",
            h.distance
        );
    }
    Ok(())
}

#[tokio::test]
async fn sql_distance_udf_matches_engine_search() -> Result<()> {
    let (engine, query, expected) = planted_engine().await?;
    let literal = query
        .iter()
        .map(|v| format!("{v:.9}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "SELECT id, distance(vec, [{literal}]) AS d \
         FROM items ORDER BY d ASC LIMIT {K}"
    );
    let batches = engine.sql(&sql).await?;
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_rows(), K);
    // String columns from DataFusion are Utf8View or dictionary-encoded
    // (QUALITY.md rule 2) — canonicalize before downcasting.
    use arrow::array::StringArray;
    use arrow::compute::cast;
    use arrow::datatypes::DataType;
    let id_col = cast(batch.column(0), &DataType::Utf8)?;
    let ids: Vec<&str> = id_col
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|v| v.unwrap())
        .collect();
    let want: Vec<&str> = expected.iter().map(String::as_str).collect();
    assert_eq!(
        ids, want,
        "SQL top-{K} must return the planted ids in order"
    );
    let d_col = batch
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    assert!(
        d_col.value(0) < 1e-9,
        "nearest planted distance via SQL must be ~0, got {}",
        d_col.value(0)
    );
    Ok(())
}

#[tokio::test]
async fn sql_l2_distance_alias_and_where_filter() -> Result<()> {
    let (engine, query, _expected) = planted_engine().await?;
    let literal = query
        .iter()
        .map(|v| format!("{v:.9}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql =
        format!("SELECT COUNT(*) AS near FROM items WHERE l2_distance(vec, [{literal}]) < 0.01");
    let batches = engine.sql(&sql).await?;
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(
        col.value(0),
        K as i64,
        "only the {K} planted vectors are near"
    );
    Ok(())
}

#[tokio::test]
async fn ipc_roundtrip_preserves_search_results() -> Result<()> {
    let (ids, vectors, query, _expected) = planted_fixture();
    let dir = unique_dir("ipc");
    std::fs::create_dir_all(&dir)?;
    let file = dir.join("store.arrow");
    let store = InMemoryStore::new(DIM);
    let schema = store.schema();
    let batch = ai_vector_db::store::make_batch(
        &schema,
        &ids.iter().map(String::as_str).collect::<Vec<_>>(),
        &vectors,
        &ids.iter().map(|_| None).collect::<Vec<_>>(),
    )?;
    store.insert(batch)?;
    let before = store.top_k(&query, K)?;
    store.save_ipc(&file)?;

    let loaded = InMemoryStore::load_ipc(&file)?;
    assert_eq!(loaded.len(), COUNT);
    assert_eq!(loaded.dim(), DIM);
    let after = loaded.top_k(&query, K)?;
    assert_eq!(before, after, "IPC roundtrip must not change top-{K}");

    std::fs::remove_dir_all(&dir)?;
    Ok(())
}

#[tokio::test]
async fn dim_mismatch_is_an_error_not_a_panic() -> Result<()> {
    let (engine, _, _) = planted_engine().await?;
    let short_query = vec![0.1f32; DIM - 1];
    assert!(engine.search(&short_query, K).is_err());
    let long_query = vec![0.1f32; DIM + 1];
    assert!(engine.search(&long_query, K).is_err());
    Ok(())
}

#[tokio::test]
async fn sql_query_literal_dim_mismatch_is_reported() -> Result<()> {
    let (engine, _, _) = planted_engine().await?;
    let sql = "SELECT id FROM items ORDER BY distance(vec, [0.1, 0.2]) ASC LIMIT 5";
    assert!(engine.sql(sql).await.is_err());
    Ok(())
}

#[tokio::test]
async fn empty_engine_sql_returns_no_rows() -> Result<()> {
    let engine = VectorEngine::in_memory(DIM)?;
    let batches = engine.sql("SELECT id FROM items WHERE").await;
    assert!(batches.is_err(), "garbage SQL must fail");
    let batches = engine
        .sql("SELECT id, distance(vec, [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]) AS d FROM items LIMIT 10")
        .await?;
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 0, "empty store selects zero rows");
    Ok(())
}

#[tokio::test]
async fn store_snapshots_are_concatenated_across_inserts() -> Result<()> {
    let engine = VectorEngine::in_memory(DIM)?;
    let ids1: Vec<String> = (0..10).map(|i| format!("a-{i}")).collect();
    let v1: Vec<Vec<f32>> = (0..10).map(|_| vec![0.0; DIM]).collect();
    let refs1: Vec<&str> = ids1.iter().map(String::as_str).collect();
    let none: Vec<Option<String>> = (0..10).map(|_| None).collect();
    engine.insert(&refs1, &v1, &none).await?;
    let ids2: Vec<String> = (0..5).map(|i| format!("b-{i}")).collect();
    let v2: Vec<Vec<f32>> = (0..5).map(|_| vec![1.0; DIM]).collect();
    let refs2: Vec<&str> = ids2.iter().map(String::as_str).collect();
    let none2: Vec<Option<String>> = (0..5).map(|_| None).collect();
    engine.insert(&refs2, &v2, &none2).await?;
    assert_eq!(engine.store().len(), 15);
    let batches = engine.sql("SELECT COUNT(*) AS n FROM items").await?;
    let col = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .unwrap();
    assert_eq!(col.value(0), 15, "SQL must see both appends");
    Ok(())
}
