//! Integration tests for the read-through cache seam — network-free.
//!
//! The "remote" store is faked by wrapping `LocalFileSystem` (inside a
//! `tempfile::TempDir`), which exercises the full `ObjectStore` trait seam
//! without any network dependency (CI-safe per QUALITY.md).

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use lakehouse_cached_node::cache::CachedObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOpts,
    PutOptions, PutPayload, PutResult, Result,
};
use tempfile::TempDir;

/// Counting decorator around an inner store: proves "zero inner-store
/// requests" on warm reads, which hit/miss counters alone cannot show.
struct CountingStore {
    inner: LocalFileSystem,
    get_range_calls: AtomicUsize,
    get_calls: AtomicUsize,
    head_calls: AtomicUsize,
}

impl CountingStore {
    fn new(root: &std::path::Path) -> Result<Self> {
        Ok(Self {
            inner: LocalFileSystem::new_with_prefix(root)?,
            get_range_calls: AtomicUsize::new(0),
            get_calls: AtomicUsize::new(0),
            head_calls: AtomicUsize::new(0),
        })
    }

    /// Root the fake "remote" at the filesystem root, so absolute-path
    /// locations (as DataFusion constructs them for file:// tables) resolve.
    fn fs_root() -> Self {
        Self {
            inner: LocalFileSystem::new(),
            get_range_calls: AtomicUsize::new(0),
            get_calls: AtomicUsize::new(0),
            head_calls: AtomicUsize::new(0),
        }
    }
}

impl fmt::Display for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

impl fmt::Debug for CountingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountingStore").finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOpts,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.get_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_opts(location, options).await
    }

    async fn get_range(&self, location: &Path, range: Range<usize>) -> Result<Bytes> {
        self.get_range_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.get_range(location, range).await
    }

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        self.head_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.head(location).await
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'_, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// `(inner root, cache dir, counting store, cached store)` — everything a test needs.
struct Fixture {
    _inner: TempDir,
    _cache: TempDir,
    counting: Arc<CountingStore>,
    cached: Arc<CachedObjectStore>,
}

fn fixture() -> Fixture {
    let inner = TempDir::new().expect("inner temp dir");
    let cache = TempDir::new().expect("cache temp dir");
    let counting = Arc::new(CountingStore::new(inner.path()).expect("counting store"));
    let cached =
        Arc::new(CachedObjectStore::new(counting.clone(), cache.path()).expect("cached store"));
    Fixture {
        _inner: inner,
        _cache: cache,
        counting,
        cached,
    }
}

#[tokio::test]
async fn first_read_populates_cache_and_counts_a_miss() {
    let f = fixture();
    f.cached
        .put(
            &Path::from("obj"),
            Bytes::from_static(b"hello cached world").into(),
        )
        .await
        .unwrap();

    let bytes = f.cached.get_range(&Path::from("obj"), 0..18).await.unwrap();
    assert_eq!(bytes.as_ref(), b"hello cached world");
    assert_eq!(f.cached.stats().misses.load(Ordering::SeqCst), 1);
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 0);
    assert_eq!(f.cached.stats().bytes_cached.load(Ordering::SeqCst), 18);
    // The miss must have gone to the inner store exactly once.
    assert_eq!(f.counting.get_range_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn second_read_hits_cache_with_zero_inner_store_requests() {
    let f = fixture();
    f.cached
        .put(
            &Path::from("obj"),
            Bytes::from_static(b"hello cached world").into(),
        )
        .await
        .unwrap();

    let first = f.cached.get_range(&Path::from("obj"), 0..18).await.unwrap();
    assert_eq!(first.as_ref(), b"hello cached world");
    let inner_after_cold = f.counting.get_range_calls.load(Ordering::SeqCst);

    let second = f.cached.get_range(&Path::from("obj"), 0..18).await.unwrap();
    assert_eq!(
        second.as_ref(),
        b"hello cached world",
        "bytes must be exact"
    );
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 1);
    assert_eq!(f.cached.stats().misses.load(Ordering::SeqCst), 1);
    assert_eq!(
        f.counting.get_range_calls.load(Ordering::SeqCst),
        inner_after_cold,
        "warm read must not touch the inner store"
    );
}

#[tokio::test]
async fn put_invalidates_cached_bytes() {
    let f = fixture();
    let location = Path::from("obj");
    f.cached
        .put(&location, Bytes::from_static(b"version-one").into())
        .await
        .unwrap();
    let first = f.cached.get_range(&location, 0..11).await.unwrap();
    assert_eq!(first.as_ref(), b"version-one");

    // Overwrite through the decorator: the exact same range must NOT be served
    // from the stale cache entry.
    f.cached
        .put(&location, Bytes::from_static(b"version-two").into())
        .await
        .unwrap();
    let second = f.cached.get_range(&location, 0..11).await.unwrap();
    assert_eq!(second.as_ref(), b"version-two", "stale bytes after put");
    assert_eq!(f.cached.stats().misses.load(Ordering::SeqCst), 2);
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 0);

    // The post-put read re-populated the cache: a third read is a hit.
    let third = f.cached.get_range(&location, 0..11).await.unwrap();
    assert_eq!(third.as_ref(), b"version-two");
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn delete_invalidates_cached_bytes() {
    let f = fixture();
    let location = Path::from("obj");
    f.cached
        .put(&location, Bytes::from_static(b"bye-bye-...").into())
        .await
        .unwrap();
    let _ = f.cached.get_range(&location, 0..11).await.unwrap();
    assert_eq!(f.cached.stats().misses.load(Ordering::SeqCst), 1);

    f.cached.delete(&location).await.unwrap();
    // Re-create different content at the same path: no stale cache read allowed.
    f.cached
        .put(&location, Bytes::from_static(b"new-content").into())
        .await
        .unwrap();
    let bytes = f.cached.get_range(&location, 0..11).await.unwrap();
    assert_eq!(bytes.as_ref(), b"new-content");
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn range_keying_is_exact_overlapping_ranges_miss() {
    let f = fixture();
    let location = Path::from("obj");
    let payload: Bytes = (0..100u8).collect::<Vec<_>>().into();
    f.cached
        .put(&location, payload.clone().into())
        .await
        .unwrap();

    let _ = f.cached.get_range(&location, 0..10).await.unwrap();
    // Overlapping but non-identical range: exact-key cache => a new miss.
    let wider = f.cached.get_range(&location, 0..20).await.unwrap();
    assert_eq!(wider.as_ref(), &payload[..20]);
    assert_eq!(f.cached.stats().misses.load(Ordering::SeqCst), 2);

    // Identical repeat of the wider range: hit.
    let again = f.cached.get_range(&location, 0..20).await.unwrap();
    assert_eq!(again.as_ref(), &payload[..20]);
    assert_eq!(f.cached.stats().hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn get_whole_object_and_suffix_reads_are_exact() {
    let f = fixture();
    let location = Path::from("obj");
    let payload: Bytes = b"object-store-decorator".as_slice().into();
    f.cached
        .put(&location, payload.clone().into())
        .await
        .unwrap();

    let whole = f.cached.get(&location).await.unwrap();
    assert_eq!(whole.meta.size, payload.len());
    assert_eq!(whole.range, 0..payload.len());
    assert_eq!(whole.bytes().await.unwrap().as_ref(), payload.as_ref());

    // Warm repeat of `get` must be a cache hit (no inner fetch).
    let inner_after_cold = f.counting.get_range_calls.load(Ordering::SeqCst);
    let warm = f.cached.get(&location).await.unwrap();
    assert_eq!(warm.bytes().await.unwrap().as_ref(), payload.as_ref());
    assert_eq!(
        f.counting.get_range_calls.load(Ordering::SeqCst),
        inner_after_cold
    );

    // Suffix resolution goes through the meta cache; bytes must be exact.
    use object_store::GetRange;
    let opts = GetOptions {
        range: Some(GetRange::Suffix(10)),
        ..Default::default()
    };
    let tail = f.cached.get_opts(&location, opts).await.unwrap();
    assert_eq!(tail.range, payload.len() - 10..payload.len());
    assert_eq!(
        tail.bytes().await.unwrap().as_ref(),
        &payload[payload.len() - 10..]
    );
}

#[tokio::test]
async fn stats_hit_ratio_tracks_reads() {
    let f = fixture();
    let location = Path::from("obj");
    f.cached
        .put(&location, Bytes::from_static(b"0123456789").into())
        .await
        .unwrap();

    assert_eq!(f.cached.stats().hit_ratio(), 0.0, "no reads yet");
    let _ = f.cached.get_range(&location, 0..10).await.unwrap();
    assert_eq!(f.cached.stats().hit_ratio(), 0.0, "first read is a miss");
    let _ = f.cached.get_range(&location, 0..10).await.unwrap();
    assert_eq!(f.cached.stats().hit_ratio(), 0.5);
    let _ = f.cached.get_range(&location, 0..10).await.unwrap();
    assert!((f.cached.stats().hit_ratio() - 2.0 / 3.0).abs() < 1e-9);
}

#[tokio::test]
async fn parquet_query_through_cache_second_run_is_all_hits() {
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::compute::cast;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::prelude::SessionContext;
    use lakehouse_cached_node::engine;
    use parquet::arrow::ArrowWriter;

    // DataFusion addresses files by absolute path, so the fake "remote" must
    // be rooted at the filesystem root for this test (object locations are
    // absolute); the cache still gets its own temp dir.
    let inner = TempDir::new().expect("inner temp dir");
    let cache = TempDir::new().expect("cache temp dir");
    let counting = Arc::new(CountingStore::fs_root());
    let cached =
        Arc::new(CachedObjectStore::new(counting.clone(), cache.path()).expect("cached store"));

    // Write a real Parquet file into the "remote" (the CountingStore's root).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec!["a", "b", "a", "b"])),
        ],
    )
    .unwrap();
    let file = std::fs::File::create(inner.path().join("events.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    // Register the decorator for file:// — DataFusion 46 returns the *previous*
    // store (Some), it is an Option, NOT a Result.
    let ctx = SessionContext::new();
    let url = url::Url::parse("file:///").unwrap();
    let previous = ctx
        .runtime_env()
        .register_object_store(&url, cached.clone());
    assert!(
        previous.is_some(),
        "registering must return the replaced local store"
    );

    engine::register_parquet(&ctx, "events", inner.path().to_str().unwrap())
        .await
        .unwrap();

    let sql = "SELECT label, SUM(id) AS s FROM events GROUP BY label ORDER BY label";
    let (b1, _) = engine::run_query(&ctx, sql).await.unwrap();
    let misses_after_cold = cached.stats().misses.load(Ordering::SeqCst);
    assert!(
        misses_after_cold > 0,
        "first query must fetch from the inner store"
    );
    let inner_after_cold = counting.get_range_calls.load(Ordering::SeqCst);
    assert!(inner_after_cold > 0);

    // Exact results, canonicalizing the dictionary-encoded group key (QUALITY.md rule 2).
    let rows: usize = b1.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 2);
    let mut got = Vec::new();
    for batch in &b1 {
        let names = cast(batch.column(0), &DataType::Utf8).unwrap();
        let names = names.as_any().downcast_ref::<StringArray>().unwrap();
        let sums = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            got.push((names.value(i).to_string(), sums.value(i)));
        }
    }
    assert_eq!(got, vec![("a".to_string(), 4), ("b".to_string(), 6)]);

    // Warm run: every byte comes from cache — zero inner-store range fetches,
    // no new misses, hits strictly positive.
    let (b2, _) = engine::run_query(&ctx, sql).await.unwrap();
    let _ = b2;
    assert!(
        cached.stats().hits.load(Ordering::SeqCst) > 0,
        "warm query must serve ranges from cache"
    );
    assert_eq!(
        cached.stats().misses.load(Ordering::SeqCst),
        misses_after_cold,
        "warm query must not add misses"
    );
    assert_eq!(
        counting.get_range_calls.load(Ordering::SeqCst),
        inner_after_cold,
        "warm query must issue zero inner-store range requests"
    );
}
