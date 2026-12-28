//! Embedded HTAP engine: single-writer OLTP on fjall (embedded LSM KV) +
//! OLAP mirror in Parquet read by DataFusion 46.
//!
//! Composable seams (see composable-db-kit docs):
//!
//! ```text
//! write  -> upsert(key, payload) -> fjall partition (WAL-durable LSM)
//! point  -> get(key) -> fjall (read-your-writes, always fresh)
//! flush  -> fjall snapshot -> validate/decode -> Parquet file in olap dir
//!        -> ctx.register_parquet (DataFusion sees data as of this flush)
//! query  -> SQL -> DataFusion planner -> Parquet scan over olap dir
//! ```
//!
//! Freshness seam: point gets see every acknowledged write immediately;
//! analytics see data as of the last successful flush. The gap is the
//! archetype's dial — see README "Freshness seam".
//!
//! Archetype: `local-htap-embedded` (OLTP+OLAP in one process).

#![warn(missing_docs)]

pub mod flush;
pub mod kv;
pub mod observability;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::datasource::file_format::options::ParquetReadOptions;
use datafusion::execution::context::SessionContext;
use serde::{Deserialize, Serialize};
use tracing::{info, instrument};

use crate::kv::KvStore;

/// SQL table name of the OLAP mirror.
pub const TABLE_NAME: &str = "htap";

/// One analytics row. This is the structure the OLAP mirror understands;
/// the OLTP side stores it as opaque JSON-encoded bytes under the caller's key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Row {
    /// Monotonic sequence number (also the Parquet `seq` column).
    pub seq: i64,
    /// Integer measure (the Parquet `qty` column — exact SUM test target).
    pub qty: i64,
    /// Float measure (the Parquet `price` column).
    pub price: f64,
    /// String dimension (the Parquet `category` column).
    pub category: String,
}

impl Row {
    /// Encode a row as the JSON payload stored in the KV value.
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).context("serializing row payload")
    }

    /// Decode a row from a KV value. Every value in the store must decode —
    /// the flush path refuses to export a partition holding non-row payloads.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        serde_json::from_slice(bytes).context("decoding row payload (value is not a Row JSON)")
    }
}

/// Result of one flush: where the Parquet file landed and how much it holds.
#[derive(Debug, Clone)]
pub struct FlushInfo {
    /// Path of the written Parquet file.
    pub path: PathBuf,
    /// Rows exported from the fjall snapshot.
    pub rows: usize,
    /// File size in bytes.
    pub bytes: u64,
}

/// Point-in-time view of both tiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Status {
    /// Live key/value pairs in the fjall OLTP store.
    pub kv_keys: usize,
    /// Parquet files in the OLAP mirror directory.
    pub olap_files: usize,
    /// Total bytes of the OLAP mirror.
    pub olap_bytes: u64,
}

/// The HTAP engine: owns the fjall store, the OLAP directory, and the
/// DataFusion session. CLI and tests both drive these operations — the CLI
/// is a thin shell.
pub struct HtapEngine {
    kv: KvStore,
    ctx: SessionContext,
    data_dir: PathBuf,
    olap_dir: PathBuf,
}

impl std::fmt::Debug for HtapEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HtapEngine")
            .field("data_dir", &self.data_dir)
            .field("olap_dir", &self.olap_dir)
            .finish_non_exhaustive()
    }
}

impl HtapEngine {
    /// Open (or initialize) the database rooted at `data_dir`: the KV store
    /// lives in `data_dir/kv`, the OLAP mirror in `data_dir/olap`.
    ///
    /// If a previous run left Parquet files behind, the mirror is re-registered
    /// so analytics continue across restarts.
    #[instrument(skip(data_dir), fields(data_dir = %data_dir.display()))]
    pub async fn open(data_dir: &Path) -> Result<Arc<Self>> {
        let kv_dir = data_dir.join("kv");
        let olap_dir = data_dir.join("olap");
        std::fs::create_dir_all(&olap_dir)
            .with_context(|| format!("creating olap dir {}", olap_dir.display()))?;
        let kv = KvStore::open(&kv_dir)?;
        let ctx = SessionContext::new();
        if has_parquet_files(&olap_dir) {
            register_olap(&ctx, &olap_dir).await?;
        }
        info!(data_dir = %data_dir.display(), "htap engine open");
        Ok(Arc::new(Self {
            kv,
            ctx,
            data_dir: data_dir.to_path_buf(),
            olap_dir,
        }))
    }

    /// Generic OLTP write: upsert opaque payload bytes under `key`.
    /// Durable via the fjall WAL (see [`KvStore::persist`] for forced fsync).
    #[instrument(skip(self, key, payload), fields(key = %String::from_utf8_lossy(key)))]
    pub fn upsert(&self, key: &[u8], payload: &[u8]) -> Result<()> {
        self.kv.upsert(key, payload)
    }

    /// Typed write: validate and store one analytics row under `key`.
    #[instrument(skip(self, key, row), fields(key = %key))]
    pub fn put_row(&self, key: &str, row: &Row) -> Result<()> {
        let payload = row.to_bytes()?;
        self.kv.upsert(key.as_bytes(), &payload)
    }

    /// Bulk generated load through the real write path. Row `i` lands under
    /// `key-{i}` with `qty = i % 100 + 1`, `price = qty as f64`, deterministic
    /// closed-form sums (documented in tests and PERF.md).
    #[instrument(skip(self), fields(rows))]
    pub fn load_generated(&self, rows: usize) -> Result<usize> {
        for i in 0..rows as i64 {
            let qty = i % 100 + 1;
            let row = Row {
                seq: i,
                qty,
                price: qty as f64,
                category: format!("cat{}", i % 3),
            };
            self.put_row(&format!("key-{i}"), &row)?;
        }
        Ok(rows)
    }

    /// Point get from the OLTP store: read-your-writes, always fresh.
    /// Returns `None` when the key is absent.
    #[instrument(skip(self, key), fields(key = %String::from_utf8_lossy(key)))]
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.kv.get(key)
    }

    /// Typed point get: decode the stored row payload.
    #[instrument(skip(self), fields(key = %key))]
    pub fn get_row(&self, key: &str) -> Result<Option<Row>> {
        match self.kv.get(key.as_bytes())? {
            Some(bytes) => Ok(Some(Row::from_bytes(&bytes)?)),
            None => Ok(None),
        }
    }

    /// Flush seam: snapshot the fjall partition, decode every value as a Row
    /// (a non-row payload fails the flush loudly, before anything is written),
    /// write one Parquet file into the OLAP dir and **replace** the previous
    /// mirror files with it, then re-register the mirror with DataFusion.
    /// Analytics queries after this call see exactly this snapshot.
    ///
    /// The KV store is not modified: this is a snapshot export, so point gets
    /// keep serving fresh data regardless of flush cadence. Replacement (not
    /// accumulation) is what keeps COUNT/SUM exact: successive snapshots
    /// overlap, and the mirror must hold each row once.
    #[instrument(skip(self))]
    pub async fn flush(&self) -> Result<FlushInfo> {
        let start = Instant::now();
        self.kv.persist()?;
        let entries = self.kv.scan()?;
        let mut rows = Vec::with_capacity(entries.len());
        for (key, value) in &entries {
            let row = Row::from_bytes(value).with_context(|| {
                format!(
                    "flush aborted: value under key '{}' is not a Row payload",
                    String::from_utf8_lossy(key)
                )
            })?;
            rows.push((String::from_utf8_lossy(key).into_owned(), row));
        }
        let info = flush::write_flush(&self.olap_dir, &rows)?;
        // Replace: drop every other Parquet file so the mirror holds exactly
        // one snapshot. The new file is already closed and readable.
        for (path, _) in olap_files(&self.olap_dir)? {
            if path != info.path {
                std::fs::remove_file(&path)
                    .with_context(|| format!("removing stale mirror file {}", path.display()))?;
            }
        }
        register_olap(&self.ctx, &self.olap_dir).await?;
        let elapsed = start.elapsed();
        info!(
            file = %info.path.display(),
            rows = info.rows,
            bytes = info.bytes,
            ?elapsed,
            "flush complete: kv snapshot exported to olap mirror"
        );
        Ok(info)
    }

    /// Run a SQL statement against the OLAP mirror. Returns the collected
    /// batches and wall time (planning included). Before the first flush the
    /// `htap` table does not exist and this errors — that is the freshness
    /// seam, made visible.
    #[instrument(skip(self), fields(sql = %sql))]
    pub async fn query(&self, sql: &str) -> Result<(Vec<RecordBatch>, Duration)> {
        let start = Instant::now();
        let df = self.ctx.sql(sql).await?;
        let batches = df.collect().await?;
        let elapsed = start.elapsed();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        info!(rows, ?elapsed, "olap query complete");
        Ok((batches, elapsed))
    }

    /// Snapshot of both tiers.
    #[instrument(skip(self))]
    pub fn status(&self) -> Result<Status> {
        let kv_keys = self.kv.len()?;
        let files = olap_files(&self.olap_dir)?;
        let olap_bytes = files.iter().map(|(_, s)| s).sum();
        Ok(Status {
            kv_keys,
            olap_files: files.len(),
            olap_bytes,
        })
    }

    /// Close: force the fjall WAL to stable storage so a reopen test (or a
    /// crash) loses nothing that was acknowledged.
    #[instrument(skip(self))]
    pub fn close(&self) -> Result<()> {
        self.kv.persist()
    }
}

impl Drop for HtapEngine {
    fn drop(&mut self) {
        // Best-effort durability on every shutdown path; `close` reports errors.
        let _ = self.kv.persist();
    }
}

/// True when `dir` holds at least one Parquet file.
fn has_parquet_files(dir: &Path) -> bool {
    std::fs::read_dir(dir)
        .map(|mut rd| {
            rd.by_ref().any(|e| {
                e.ok()
                    .is_some_and(|e| e.path().extension().is_some_and(|x| x == "parquet"))
            })
        })
        .unwrap_or(false)
}

/// Parquet files currently in `dir`, with sizes. Read errors surface as
/// empty (a missing mirror dir means "nothing flushed yet").
fn olap_files(dir: &Path) -> Result<Vec<(PathBuf, u64)>> {
    let files = std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                .map(|p| {
                    let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                    (p, size)
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(files)
}

/// (Re-)register the OLAP Parquet directory as table [`TABLE_NAME`].
///
/// `register_parquet` refuses to replace an existing table in DataFusion 46,
/// so any previous registration is dropped first. Re-registration after each
/// flush is what makes new files visible to the planner; `ListingTable`
/// re-lists the directory per query, so one registration would suffice, but
/// re-registering keeps schema inference honest if the schema ever evolves.
async fn register_olap(ctx: &SessionContext, olap_dir: &Path) -> Result<()> {
    let dir = olap_dir
        .to_str()
        .with_context(|| format!("olap dir is not valid UTF-8: {olap_dir:?}"))?;
    // Ignore "not registered" — first registration has nothing to drop.
    // (Sync in DataFusion 46.)
    let _ = ctx.deregister_table(TABLE_NAME);
    ctx.register_parquet(TABLE_NAME, dir, ParquetReadOptions::default())
        .await
        .with_context(|| format!("registering olap mirror table '{TABLE_NAME}'"))?;
    Ok(())
}
