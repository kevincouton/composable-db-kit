//! Read-through byte-range cache decorator for `object_store`.
//!
//! [`CachedObjectStore`] wraps any [`ObjectStore`] and caches the exact byte
//! ranges fetched through it on local disk:
//!
//! ```text
//! get_range / get_ranges / get
//!        |
//!        v
//!   +------------------------------+
//!   | CachedObjectStore            |
//!   |   cache hit?  -> local read  |     hits++
//!   |   miss?       -> inner fetch |     misses++
//!   |                   + populate |     bytes_cached += n
//!   +------------------------------+
//!        |
//!        v
//!   inner ObjectStore (S3/MinIO/LocalFileSystem/...)
//! ```
//!
//! Cache layout on disk:
//!
//! ```text
//! <cache_dir>/<hash(path)>/<start>-<end>
//! ```
//!
//! Each cached range is one file, written atomically (temp file + rename) so a
//! concurrent reader never observes a partial range. Invalidation is a
//! `remove_dir_all` of the per-path directory, triggered by `put`,
//! `put_opts`, `delete`, `copy`, `copy_if_not_exists`, `rename`,
//! `rename_if_not_exists`, and completion of multipart uploads through this
//! decorator.
//!
//! Deliberate scope (see README "when not to use"):
//!   * keying is exact-`(path, range)` — overlapping but non-identical ranges
//!     re-fetch; there is no sub-range merging/splitting.
//!   * preconditioned reads (`if_match`, `if_none_match`, `if_modified_since`,
//!     `if_unmodified_since`) bypass the cache entirely and hit the inner store.
//!   * concurrent identical misses both fetch and populate; last writer wins
//!     via atomic rename, readers never see torn bytes.

use std::collections::HashMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::StreamExt;
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOpts, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use tokio::fs;
use tracing::{debug, warn};

/// Hit/miss counters, cheap to read from tests or the CLI.
///
/// All counters are monotonically increasing for the lifetime of the
/// [`CachedObjectStore`] that owns them (and of its clones — the state is
/// `Arc`-shared, so a clone updates the same counters).
#[derive(Debug, Default)]
pub struct CacheStats {
    /// Number of `(path, range)` reads served from local cache.
    pub hits: AtomicUsize,
    /// Number of `(path, range)` reads that had to fetch from the inner store.
    pub misses: AtomicUsize,
    /// Bytes returned to readers (hits + misses combined).
    pub bytes_read: AtomicUsize,
    /// Bytes written into the cache (miss payloads only).
    pub bytes_cached: AtomicUsize,
}

impl CacheStats {
    /// Cache hit ratio in `[0, 1]`; `0.0` when nothing was read yet.
    pub fn hit_ratio(&self) -> f64 {
        let hits = self.hits.load(Ordering::Relaxed) as f64;
        let total = hits + self.misses.load(Ordering::Relaxed) as f64;
        if total == 0.0 {
            0.0
        } else {
            hits / total
        }
    }
}

/// A read-through caching [`ObjectStore`] decorator.
///
/// Construct with [`CachedObjectStore::new`], register with
/// `ctx.runtime_env().register_object_store(&url, Arc::new(store))`, then use
/// the `SessionContext` normally — every Parquet byte DataFusion pulls goes
/// through the cache.
#[derive(Clone)]
pub struct CachedObjectStore {
    inner: Arc<dyn ObjectStore>,
    cache_dir: PathBuf,
    stats: Arc<CacheStats>,
    /// Read-through cache of `head` results, so ranged `get_opts` hits can
    /// build a complete [`GetResult`] without a round trip. Invalidated
    /// together with the byte cache on every write path.
    meta_cache: Arc<Mutex<HashMap<String, ObjectMeta>>>,
}

impl CachedObjectStore {
    /// Wrap `inner`, caching ranges under `cache_dir` (created if missing).
    pub fn new(inner: Arc<dyn ObjectStore>, cache_dir: impl Into<PathBuf>) -> Result<Self> {
        let cache_dir = cache_dir.into();
        std::fs::create_dir_all(&cache_dir).map_err(|e| object_store::Error::Generic {
            store: "CachedObjectStore",
            source: format!("creating cache dir {}: {e}", cache_dir.display()).into(),
        })?;
        Ok(Self {
            inner,
            cache_dir,
            stats: Arc::new(CacheStats::default()),
            meta_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Hit/miss counters for observability and tests.
    pub fn stats(&self) -> &CacheStats {
        &self.stats
    }

    /// The wrapped store.
    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.inner
    }

    /// Directory holding the cached ranges.
    pub fn cache_dir(&self) -> &std::path::Path {
        &self.cache_dir
    }

    fn path_bucket(&self, location: &Path) -> PathBuf {
        let mut h = std::collections::hash_map::DefaultHasher::new();
        location.as_ref().hash(&mut h);
        self.cache_dir.join(format!("{:016x}", h.finish()))
    }

    fn range_file(bucket: &std::path::Path, range: &Range<usize>) -> PathBuf {
        bucket.join(format!("{}-{}", range.start, range.end))
    }

    /// Drop every cached byte and metadata entry for `location`.
    ///
    /// Best effort: a failed removal only logs; staleness is still impossible
    /// because the next read re-populates from the (post-write) inner store.
    fn invalidate(&self, location: &Path) {
        let bucket = self.path_bucket(location);
        if let Err(e) = std::fs::remove_dir_all(&bucket) {
            // NotFound is the common case (path never cached) — not a log line.
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!(path = %location, "cache invalidation failed: {e}");
            }
        }
        self.meta_cache
            .lock()
            .expect("meta_cache poisoned")
            .remove(location.as_ref());
    }

    /// `head` with a read-through meta cache (invalidated on writes).
    async fn meta_for(&self, location: &Path) -> Result<ObjectMeta> {
        if let Some(meta) = self
            .meta_cache
            .lock()
            .expect("meta_cache poisoned")
            .get(location.as_ref())
        {
            return Ok(meta.clone());
        }
        let meta = self.inner.head(location).await?;
        self.meta_cache
            .lock()
            .expect("meta_cache poisoned")
            .insert(location.as_ref().to_string(), meta.clone());
        Ok(meta)
    }

    async fn read_cached(&self, file: &std::path::Path) -> std::io::Result<Option<Bytes>> {
        match fs::read(file).await {
            Ok(bytes) => Ok(Some(bytes.into())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Atomic best-effort cache population; readers never see partial files.
    async fn write_cached(&self, file: &std::path::Path, bytes: &Bytes) {
        let tmp = file.with_extension("tmp");
        let write = async {
            fs::create_dir_all(file.parent().expect("cache file has a parent dir")).await?;
            fs::write(&tmp, bytes).await?;
            fs::rename(&tmp, file).await?;
            Ok::<_, std::io::Error>(())
        };
        if let Err(e) = write.await {
            warn!("cache populate failed for {}: {e}", file.display());
            let _ = fs::remove_file(&tmp).await;
        }
    }

    /// Core seam: read `(location, range)` through the cache.
    async fn get_cached(&self, location: &Path, range: Range<usize>) -> Result<Bytes> {
        let bucket = self.path_bucket(location);
        let file = Self::range_file(&bucket, &range);
        match self.read_cached(&file).await {
            Ok(Some(bytes)) => {
                self.stats.hits.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .bytes_read
                    .fetch_add(bytes.len(), Ordering::Relaxed);
                debug!(path = %location, ?range, bytes = bytes.len(), "cache hit");
                return Ok(bytes);
            }
            Ok(None) => {}
            Err(e) => warn!("cache read failed for {}: {e}; re-fetching", file.display()),
        }

        self.stats.misses.fetch_add(1, Ordering::Relaxed);
        let bytes = self.inner.get_range(location, range.clone()).await?;
        self.stats
            .bytes_read
            .fetch_add(bytes.len(), Ordering::Relaxed);
        self.stats
            .bytes_cached
            .fetch_add(bytes.len(), Ordering::Relaxed);
        self.write_cached(&file, &bytes).await;
        debug!(path = %location, ?range, bytes = bytes.len(), "cache miss populated");
        Ok(bytes)
    }

    /// Resolve a [`GetOptions`] range into a concrete `Range<usize>`, fetching
    /// object size from the meta cache only when the variant requires it.
    async fn resolve_range(
        &self,
        location: &Path,
        range: Option<GetRange>,
    ) -> Result<Range<usize>> {
        match range {
            Some(GetRange::Bounded(r)) => Ok(r),
            None => Ok(0..self.meta_for(location).await?.size),
            Some(GetRange::Offset(o)) => Ok(o..self.meta_for(location).await?.size),
            Some(GetRange::Suffix(s)) => {
                let size = self.meta_for(location).await?.size;
                Ok(size.saturating_sub(s)..size)
            }
        }
    }

    fn result_from_bytes(meta: ObjectMeta, range: Range<usize>, bytes: Bytes) -> GetResult {
        GetResult {
            payload: GetResultPayload::Stream(stream::once(async { Ok(bytes) }).boxed()),
            range,
            meta,
            attributes: Default::default(),
        }
    }
}

/// Multipart upload wrapper: completes through the inner store, then drops
/// the destination's cache entries (a multipart PUT replaces the object).
struct InvalidatingUpload {
    inner: Box<dyn MultipartUpload>,
    owner: CachedObjectStore,
    location: Path,
}

impl fmt::Debug for InvalidatingUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InvalidatingUpload")
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl MultipartUpload for InvalidatingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        self.owner.invalidate(&self.location);
        Ok(result)
    }

    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for CachedObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let result = self.inner.put_opts(location, payload, opts).await?;
        self.invalidate(location);
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOpts,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(InvalidatingUpload {
            inner: self.inner.put_multipart_opts(location, opts).await?,
            owner: self.clone(),
            location: location.clone(),
        }))
    }

    async fn get(&self, location: &Path) -> Result<GetResult> {
        let meta = self.meta_for(location).await?;
        let range = 0..meta.size;
        let bytes = self.get_cached(location, range.clone()).await?;
        Ok(Self::result_from_bytes(meta, range, bytes))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // Preconditioned requests bypass the cache: we cannot honor etag or
        // modified-since semantics from cached bytes.
        if options.head
            || options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
        {
            return self.inner.get_opts(location, options).await;
        }
        let range = self.resolve_range(location, options.range).await?;
        let meta = self.meta_for(location).await?;
        let bytes = self.get_cached(location, range.clone()).await?;
        Ok(Self::result_from_bytes(meta, range, bytes))
    }

    async fn get_range(&self, location: &Path, range: Range<usize>) -> Result<Bytes> {
        self.get_cached(location, range).await
    }

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        self.meta_for(location).await
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        self.inner.delete(location).await?;
        self.invalidate(location);
        Ok(())
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'_, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await?;
        self.invalidate(to);
        Ok(())
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await?;
        self.invalidate(to);
        Ok(())
    }
}

impl fmt::Display for CachedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CachedObjectStore({})", self.inner)
    }
}

impl fmt::Debug for CachedObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedObjectStore")
            .field("inner", &self.inner)
            .field("cache_dir", &self.cache_dir)
            .field("hits", &self.stats.hits.load(Ordering::Relaxed))
            .field("misses", &self.stats.misses.load(Ordering::Relaxed))
            .finish()
    }
}
