//! OLTP seam: thin wrapper over one fjall keyspace.
//!
//! fjall is the embedded LSM KV: single-writer `upsert`/`get`/`remove` are
//! durable (WAL + memtable flush), and the whole keyspace can be iterated
//! snapshot-stable for the OLAP flush. Keys and values are opaque bytes —
//! the row encoding lives at the engine layer.
//!
//! fjall 3.x API notes (verified from registry source, v3.1.13):
//!   - open via `Database::builder(path).open()`, not `Database::open(path)`
//!   - keyspaces via `db.keyspace(name, || KeyspaceCreateOptions::default())`,
//!     not `open_partition`
//!   - full scans via `keyspace.range::<&[u8], _>(..)`; each item is a
//!     `fjall::Guard` — call `.into_inner()?` to get the `(key, value)` pair

use std::path::Path;

use anyhow::{Context, Result};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, PersistMode};
use tracing::instrument;

/// Name of the single fjall keyspace holding the OLTP rows.
pub const KEYSPACE_NAME: &str = "htap";

/// Handle over the embedded KV store.
pub struct KvStore {
    db: Database,
    keyspace: Keyspace,
}

impl std::fmt::Debug for KvStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KvStore").finish_non_exhaustive()
    }
}

impl KvStore {
    /// Open (or initialize) the KV store rooted at `path`.
    #[instrument(skip(path), fields(path = %path.display()))]
    pub fn open(path: &Path) -> Result<Self> {
        std::fs::create_dir_all(path)
            .with_context(|| format!("creating kv dir {}", path.display()))?;
        let db = Database::builder(path)
            .open()
            .context("opening fjall database")?;
        let keyspace = db
            .keyspace(KEYSPACE_NAME, KeyspaceCreateOptions::default)
            .context("opening fjall keyspace")?;
        Ok(Self { db, keyspace })
    }

    /// Upsert one key/value pair. Durable once the WAL batch lands.
    #[instrument(skip(self, key, value), fields(key_len = key.len(), value_len = value.len()))]
    pub fn upsert(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.keyspace
            .insert(key, value)
            .context("fjall insert failed")?;
        Ok(())
    }

    /// Point get: the read-your-writes path. `None` when the key is absent.
    #[instrument(skip(self, key), fields(key_len = key.len()))]
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self
            .keyspace
            .get(key)
            .context("fjall get failed")?
            .map(|v| v.to_vec()))
    }

    /// Remove a key. Returns true when a value existed.
    #[instrument(skip(self, key), fields(key_len = key.len()))]
    pub fn remove(&self, key: &[u8]) -> Result<bool> {
        let existed = self
            .keyspace
            .contains_key(key)
            .context("fjall contains_key failed")?;
        self.keyspace.remove(key).context("fjall remove failed")?;
        Ok(existed)
    }

    /// Number of live key/value pairs.
    #[instrument(skip(self))]
    pub fn len(&self) -> Result<usize> {
        self.keyspace.len().context("fjall len failed")
    }

    /// True when the store holds no keys.
    pub fn is_empty(&self) -> Result<bool> {
        self.keyspace.is_empty().context("fjall is_empty failed")
    }

    /// Snapshot iterator over all key/value pairs, in key order. The iterator
    /// is isolated from concurrent writes (fjall snapshot semantics).
    #[instrument(skip(self))]
    pub fn scan(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        for guard in self.keyspace.range::<&[u8], _>(..) {
            let (k, v) = guard.into_inner().context("fjall scan failed")?;
            out.push((k.to_vec(), v.to_vec()));
        }
        Ok(out)
    }

    /// Force WAL + memtable to stable storage. Called by `close` and before
    /// each flush so a crash cannot lose acknowledged writes.
    #[instrument(skip(self))]
    pub fn persist(&self) -> Result<()> {
        self.db
            .persist(PersistMode::SyncAll)
            .context("fjall persist failed")?;
        Ok(())
    }
}
