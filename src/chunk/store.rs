//! Storage backends: asynchronous block-level IO traits and in-memory implementations.

use crate::cadapter::read_observer::{
    FailureClass, Ledger, Origin, ReadClass, ReadEvent, ReadWork, TerminalGuard,
};
use crate::chunk::bandwidth::BandwidthLimiter;
use crate::chunk::compress::{
    Compression, PERSISTED_HEADER_LEN, PersistedHeader, decompress_bytes, decompress_framed_bytes,
    parse_persisted_header, prepare_persisted_upload,
};
use crate::chunk::page_cache::{DEFAULT_PAGE_CAPACITY, DEFAULT_PAGE_SIZE, PageKey, ReadPageCache};
use crate::chunk::singleflight::SingleFlight;
use crate::utils::NumCastExt;
use crate::utils::zero::make_zero_bytes;
use crate::vfs::diagnostic::Instant;
use crate::{
    cadapter::client::{ObjectBackend, ObjectClient},
    chunk::cache::{ChunksCache, ChunksCacheConfig},
};
use anyhow::{self, Context};
use async_trait::async_trait;
use bytes::Bytes;
use futures::executor::block_on;
use hex::encode;
use moka::{Entry, future::Cache, ops::compute::Op};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs,
    io::SeekFrom,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::{
    io::{self, AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::{RwLock, Semaphore},
};

pub(crate) mod coalesce;

/// Abstract block store interface (cadapter/S3/etc. can implement this).
#[async_trait]
// ensure offset_in_block + data.len() <= block_size
pub trait BlockStore: Send + Sync {
    fn write_coalesce_limit(&self) -> usize {
        0
    }

    async fn write_coalesced(
        self: Arc<Self>,
        _seed: u64,
        _chunk_id: u64,
        _parts: Vec<Bytes>,
        _meta: Arc<dyn crate::meta::MetaLayer>,
        _upload_limit: Arc<Semaphore>,
    ) -> anyhow::Result<u64> {
        anyhow::bail!("block store does not support write coalescing")
    }

    /// Called only after the metadata ledger proves all members retired.
    async fn delete_coalesced_group(&self, _group: u64) -> anyhow::Result<()> {
        anyhow::bail!("block store does not support shared object retirement")
    }

    /// Select the object bucket for this store's writable namespace.
    fn set_data_bucket(&self, _bucket: &str) -> anyhow::Result<()> {
        anyhow::bail!("block store does not support bucket selection")
    }

    /// Best-effort mount-time connection warmup to avoid cold TCP/HTTP setup on
    /// the first write/fsync or read after mount.
    async fn warm_connection(&self) {}

    /// Write a new block without reading any existing data.
    ///
    /// All writes use copy-on-write semantics: every write targets a fresh
    /// object/key.  There is no read-modify-write path — callers must ensure
    /// the target key is fresh; using this on an existing object would drop
    /// any previous content outside the written range.
    #[tracing::instrument(level = "trace", skip(self, chunks), fields(key = ?key, offset, chunk_count = chunks.len()))]
    async fn write_fresh_vectored(
        &self,
        key: BlockKey,
        offset: u64,
        chunks: Vec<Bytes>,
    ) -> anyhow::Result<u64> {
        let data = chunks
            .into_iter()
            .flat_map(|e| e.to_vec())
            .collect::<Vec<_>>();
        self.write_fresh_range(key, offset, &data).await
    }

    /// Write a new block without reading any existing data.
    /// Required — every store must implement COW writes directly.
    async fn write_fresh_range(
        &self,
        key: BlockKey,
        offset: u64,
        data: &[u8],
    ) -> anyhow::Result<u64>;

    /// Read exactly `buf.len()` bytes from a metadata-referenced block.
    ///
    /// Sparse holes are represented by the absence of slice metadata, so a
    /// missing block or a block that does not cover the requested range is
    /// corruption and must return [`IncompleteBlockRead`].
    async fn read_range(&self, key: BlockKey, offset: u64, buf: &mut [u8]) -> anyhow::Result<()>;

    /// Borrow a complete range already in memory. A miss uses the normal read path.
    async fn read_cached_range(&self, _key: BlockKey, _offset: u64, _len: usize) -> Option<Bytes> {
        None
    }

    /// Copy a complete range already in local block/page cache into `buf`.
    async fn try_read_cached_range(&self, _key: BlockKey, _offset: u64, _buf: &mut [u8]) -> bool {
        false
    }

    /// Warm a block range into the store's read cache without copying into a caller buffer.
    async fn warm_range(&self, key: BlockKey, offset: u64, len: usize) -> anyhow::Result<()> {
        let mut buf = vec![0u8; len];
        self.read_range(key, offset, &mut buf).await
    }

    /// Delete `block_count` blocks starting from `key.1` (block_index) for slice `key.0`.
    async fn delete_range(&self, key: BlockKey, block_count: u64) -> anyhow::Result<()>;

    /// Preserve a native slice's complete range before targeted GC removes a
    /// layer that still shares it with another layer. This is a durable range
    /// bound, never a reachability or deletion authorization proof.
    async fn retain_gc_slice_upper_bound(
        &self,
        _slice_id: u64,
        _slice_end: u64,
    ) -> anyhow::Result<()> {
        anyhow::bail!("block store has no durable targeted-GC range ledger")
    }

    /// Read the persisted monotonic range bound. Unsupported block stores
    /// refuse targeted GC rather than silently losing a larger former extent.
    async fn gc_slice_upper_bound(
        &self,
        _slice_id: u64,
        _observed_end: u64,
    ) -> anyhow::Result<u64> {
        anyhow::bail!("block store has no durable targeted-GC range ledger")
    }

    /// Return whether a previously dispatched targeted-GC range is completely
    /// durable. Implementations use this as a progress hint only after the
    /// caller has rebuilt the current orphan set and retained range bound.
    async fn gc_slice_deletion_complete(
        &self,
        _slice_id: u64,
        _block_count: u64,
    ) -> anyhow::Result<bool> {
        Ok(false)
    }

    /// Proactively insert a block into the read cache after upload.
    /// Default is a no-op; ObjectBlockStore overrides to populate ChunksCache.
    #[allow(dead_code)]
    async fn cache_block(&self, _key: BlockKey, _data: &[u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn begin_read_operation(&self, _requested: u64) -> Option<TerminalGuard> {
        None
    }

    /// Returns shared cache hit/miss counters for diagnostics (.stats file).
    /// Default returns (None, None); ObjectBlockStore overrides.
    fn cache_counters(&self) -> (Option<Arc<AtomicU64>>, Option<Arc<AtomicU64>>) {
        (None, None)
    }

    /// Returns object-store request counters for diagnostics.
    /// Default returns None; ObjectBlockStore overrides.
    fn object_store_metrics(&self) -> Option<Arc<ObjectStoreMetrics>> {
        None
    }
}

pub type BlockKey = (u64 /*slice_id*/, u32 /*block_index*/);

/// Identifies one contiguous page span within an immutable block.
///
/// Range reads use this key instead of a page key so concurrent callers that
/// need the same span share one object-store request.
type PageRangeKey = (BlockKey, u32 /*start_page*/, u32 /*end_page*/);

/// Layout classification is immutable for a committed block. Keep enough
/// entries for large small-file scans so repeated opens do not reprobe object
/// headers, while still bounding the process-local index.
const DEFAULT_FORMAT_CACHE_CAPACITY: u64 = 65536;
const SPARSE_STREAM_CAPACITY: u64 = 4096;
/// Sparse page misses on one slice within this window that make the slice
/// "dense": its random reads reuse blocks, so whole-block prefetch pays off.
const SPARSE_DENSE_SLICE_MISSES: u32 = 10;
const SPARSE_DENSITY_WINDOW: std::time::Duration = std::time::Duration::from_secs(1);
/// FUSE reads this large come from kernel readahead, i.e. a sequential stream.
const SPARSE_SEQUENTIAL_READ_BYTES: usize = 128 * 1024;
/// A metadata-referenced block did not contain the complete requested range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "incomplete block read for slice {slice_id} block {block_index}: requested {expected} bytes at offset {offset}, received {actual}"
)]
pub struct IncompleteBlockRead {
    pub slice_id: u64,
    pub block_index: u32,
    pub offset: u64,
    pub expected: usize,
    pub actual: usize,
}

fn require_complete_read(
    key: BlockKey,
    offset: u64,
    expected: usize,
    actual: usize,
) -> anyhow::Result<()> {
    if actual == expected {
        return Ok(());
    }

    Err(IncompleteBlockRead {
        slice_id: key.0,
        block_index: key.1,
        offset,
        expected,
        actual,
    }
    .into())
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjectStoreStatsSnapshot {
    pub get_ops: u64,
    pub get_bytes: u64,
    pub get_lat_us: u64,
    pub put_ops: u64,
    pub put_bytes: u64,
    pub put_lat_us: u64,
    pub put_prepare_lat_us: u64,
    pub put_cache_lat_us: u64,
    pub del_ops: u64,
    pub read_block_cache_hits: u64,
    pub read_page_cache_hits: u64,
    pub read_page_cache_misses: u64,
    pub read_range_gets: u64,
    pub read_full_gets: u64,
    pub read_piggyback_full: u64,
    pub read_background_prefetches: u64,
    pub read_background_prefetch_dropped: u64,
    pub read_background_prefetch_suppressed: u64,
}

#[derive(Debug, Default)]
pub struct ObjectStoreMetrics {
    get_ops: crate::vfs::diagnostic::Counter,
    get_bytes: crate::vfs::diagnostic::Counter,
    get_lat_us: crate::vfs::diagnostic::Counter,
    put_ops: crate::vfs::diagnostic::Counter,
    put_bytes: crate::vfs::diagnostic::Counter,
    put_lat_us: crate::vfs::diagnostic::Counter,
    put_prepare_lat_us: crate::vfs::diagnostic::Counter,
    put_cache_lat_us: crate::vfs::diagnostic::Counter,
    del_ops: crate::vfs::diagnostic::Counter,
    read_block_cache_hits: crate::vfs::diagnostic::Counter,
    read_page_cache_hits: crate::vfs::diagnostic::Counter,
    read_page_cache_misses: crate::vfs::diagnostic::Counter,
    read_range_gets: crate::vfs::diagnostic::Counter,
    read_full_gets: crate::vfs::diagnostic::Counter,
    read_piggyback_full: crate::vfs::diagnostic::Counter,
    read_background_prefetches: crate::vfs::diagnostic::Counter,
    read_background_prefetch_dropped: crate::vfs::diagnostic::Counter,
    read_background_prefetch_suppressed: crate::vfs::diagnostic::Counter,
}

impl ObjectStoreMetrics {
    pub fn snapshot(&self) -> ObjectStoreStatsSnapshot {
        ObjectStoreStatsSnapshot {
            get_ops: self.get_ops.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            get_lat_us: self.get_lat_us.load(Ordering::Relaxed),
            put_ops: self.put_ops.load(Ordering::Relaxed),
            put_bytes: self.put_bytes.load(Ordering::Relaxed),
            put_lat_us: self.put_lat_us.load(Ordering::Relaxed),
            put_prepare_lat_us: self.put_prepare_lat_us.load(Ordering::Relaxed),
            put_cache_lat_us: self.put_cache_lat_us.load(Ordering::Relaxed),
            del_ops: self.del_ops.load(Ordering::Relaxed),
            read_block_cache_hits: self.read_block_cache_hits.load(Ordering::Relaxed),
            read_page_cache_hits: self.read_page_cache_hits.load(Ordering::Relaxed),
            read_page_cache_misses: self.read_page_cache_misses.load(Ordering::Relaxed),
            read_range_gets: self.read_range_gets.load(Ordering::Relaxed),
            read_full_gets: self.read_full_gets.load(Ordering::Relaxed),
            read_piggyback_full: self.read_piggyback_full.load(Ordering::Relaxed),
            read_background_prefetches: self.read_background_prefetches.load(Ordering::Relaxed),
            read_background_prefetch_dropped: self
                .read_background_prefetch_dropped
                .load(Ordering::Relaxed),
            read_background_prefetch_suppressed: self
                .read_background_prefetch_suppressed
                .load(Ordering::Relaxed),
        }
    }

    #[inline(always)]
    fn record_get(&self, bytes: u64, duration: Duration) {
        self.get_ops.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.get_lat_us
            .fetch_add(duration.as_micros() as u64, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_put(&self, bytes: u64, duration: Duration) {
        self.put_ops.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.put_lat_us
            .fetch_add(duration.as_micros() as u64, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_put_prepare(&self, duration: Duration) {
        self.put_prepare_lat_us
            .fetch_add(duration.as_micros() as u64, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_put_cache(&self, duration: Duration) {
        self.put_cache_lat_us
            .fetch_add(duration.as_micros() as u64, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_delete(&self) {
        self.del_ops.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_block_cache_hit(&self) {
        self.read_block_cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_page_cache_hit(&self) {
        self.read_page_cache_hits.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_page_cache_miss(&self) {
        self.read_page_cache_misses.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_range_get(&self) {
        self.read_range_gets.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_full_get(&self) {
        self.read_full_gets.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_piggyback_full(&self) {
        self.read_piggyback_full.fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_background_prefetch(&self) {
        self.read_background_prefetches
            .fetch_add(1, Ordering::Relaxed);
    }

    #[inline(always)]
    fn record_read_background_prefetch_dropped(&self) {
        self.read_background_prefetch_dropped
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_read_background_prefetch_suppressed(&self) {
        self.read_background_prefetch_suppressed
            .fetch_add(1, Ordering::Relaxed);
    }
}

/// Simple in-memory implementation for local development/testing.
#[derive(Default)]
#[allow(dead_code)]
pub struct InMemoryBlockStore {
    map: RwLock<HashMap<BlockKey, Vec<u8>>>,
}

#[allow(dead_code)]
impl InMemoryBlockStore {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self {
            map: RwLock::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl BlockStore for InMemoryBlockStore {
    async fn write_fresh_range(
        &self,
        key: BlockKey,
        offset: u64,
        data: &[u8],
    ) -> anyhow::Result<u64> {
        let mut guard = self.map.write().await;
        let entry = guard.entry(key).or_insert_with(Vec::new);
        let start = offset.as_usize();
        let end = start + data.len();
        if entry.len() < end {
            entry.resize(end, 0);
        }
        entry[start..end].copy_from_slice(data);
        Ok(data.len() as u64)
    }

    async fn read_range(&self, key: BlockKey, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let guard = self.map.read().await;
        let Some(src) = guard.get(&key) else {
            return require_complete_read(key, offset, buf.len(), 0);
        };
        let start = offset.as_usize();
        let available = src.len().saturating_sub(start).min(buf.len());
        if available > 0 {
            buf[..available].copy_from_slice(&src[start..start + available]);
        }
        require_complete_read(key, offset, buf.len(), available)
    }

    async fn delete_range(&self, key: BlockKey, block_count: u64) -> anyhow::Result<()> {
        let (chunk_id, block_index) = key;
        let mut guard = self.map.write().await;
        let start = block_index;
        let end = start + block_count.as_u32();
        for i in start..end {
            guard.remove(&(chunk_id, i));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ObjectLayout {
    /// Versioned objects are self-describing because their namespace commits
    /// them to the framed layout.
    Versioned(Compression),
    /// Legacy objects have no unambiguous encoding marker. Their decoding is
    /// governed by the mount's legacy compatibility policy.
    Legacy,
}

/// BlockStore backed by cadapter::client.
///
/// Ordinary new blocks use `chunks-v2/{slice_id}/{block_index}` and a framed
/// payload. Eligible flat small slices may share an indexed object in
/// `chunks-coalesced-v1`. Existing `chunks/{slice_id}/{block_index}` objects
/// remain readable through an explicit legacy fallback.
pub struct ObjectBlockStore<B: ObjectBackend> {
    coalescer: coalesce::Coalescer,
    client: Arc<ObjectClient<B>>,
    block_cache: ChunksCache,
    /// Page-granularity (64KB) read cache for small range reads that would
    /// otherwise be discarded.  Intercepts repeated small random reads so they
    /// hit memory instead of making a network round-trip every time.
    page_cache: ReadPageCache,
    /// SingleFlight controller for coalescing contiguous page-cache misses.
    ///
    /// A request may cover many 64 KiB pages. Fetching the whole missing span
    /// under one flight avoids one object-store range request per page while
    /// retaining page-granularity cache admission.
    range_flight: SingleFlight<PageRangeKey, Bytes>,
    /// Per-object layout classification. Chunk object keys are immutable, so a
    /// classification remains valid for the lifetime of this store.
    format_cache: Cache<BlockKey, ObjectLayout>,
    /// Coalesces concurrent versioned-layout probes for an uncached object.
    format_flight: SingleFlight<BlockKey, ObjectLayout>,
    /// SingleFlight controller for coalescing concurrent reads to the same block
    /// Thread-safe and shared across the store lifetime so concurrent requests can coalesce.
    read_flight: Arc<SingleFlight<BlockKey, Bytes>>,
    /// Limits range-triggered background full-block prefetches. JuiceFS defaults
    /// to a single prefetch worker; foreground reads are still allowed to use
    /// read_flight directly and are not throttled by this semaphore.
    range_prefetch_limit: Arc<Semaphore>,
    /// Runtime fetch/prefetch override; never part of the persisted layout.
    read_fetch_policy: ReadFetchPolicy,
    /// End offset of the last sparse range read per block, used to recognize
    /// sequential streams that sparse fetching would otherwise split into
    /// one range GET per kernel readahead window.
    sparse_streams: moka::sync::Cache<BlockKey, u64>,
    /// Sparse page misses per slice in the current density window.
    sparse_slice_misses: moka::sync::Cache<u64, (std::time::Instant, u32)>,
    /// End offset of the last range read per block, used to recognize a
    /// forward stream for the background prefetch admission check.
    ///
    /// A read that continues exactly where the previous read of the block
    /// ended is about to consume the rest of the block, so the whole-block
    /// prefetch serves the data the caller is about to ask for.
    prefetch_streams: moka::sync::Cache<BlockKey, u64>,
    /// Distinct blocks recently fetched, used to estimate the working set.
    ///
    /// A speculative whole-block prefetch only pays off while the working set
    /// fits in the block cache. This estimator bounds the read amplification a
    /// random small-read workload can cause.
    working_set: working_set::WorkingSetEstimator,
    /// Configuration for read strategy
    config: BlockStoreConfig,
    /// Network bandwidth rate limiter for uploads/downloads
    bandwidth: BandwidthLimiter,
    /// Object store request counters exposed through VFS `.stats`.
    object_metrics: Arc<ObjectStoreMetrics>,
    /// Native-v2 volumes must route private deletion through the lifecycle
    /// cleaner, so the legacy block-range entry point is fail-closed.
    legacy_delete_allowed: bool,
}

/// Read-side policy, independent of object encoding and EC write geometry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReadFetchPolicy {
    /// Preserve the backend's existing fetch and prefetch behavior.
    #[default]
    BackendDefault,
    /// Coalesce misses into whole-object downloads.
    WholeObject,
    /// Fetch small uncompressed misses in pages, without speculative full GETs
    /// for random reads. A read continuing exactly where the previous read of
    /// the block (or the previous block of the slice) ended prefetches the
    /// whole block in the background, as does a read of at least
    /// `SPARSE_SEQUENTIAL_READ_BYTES` (kernel readahead) and a miss on a slice
    /// that had at least `SPARSE_DENSE_SLICE_MISSES` page misses within one
    /// second. Compressed objects and large reads still use the whole-object
    /// flight.
    Sparse,
}

/// Configuration for ObjectBlockStore read strategy
#[derive(Debug, Clone)]
pub struct BlockStoreConfig {
    /// Zero disables new coalesced writes, without disabling their reader.
    pub write_coalesce_bytes: usize,
    /// Zero uses the mandatory 100 ms queue safety deadline.
    pub write_coalesce_ms: u64,
    /// Block size in bytes (default: 4MB)
    pub block_size: usize,
    /// For ranges smaller than this threshold, use direct range read instead of full block read
    /// Default is 25% of block size (1MB for 4MB blocks)
    pub range_read_threshold: f32,
    /// Page size for the page-granularity read cache (default: 64KB).
    /// Small range reads are aligned to page boundaries, fetched, and cached at this granularity.
    pub page_size: usize,
    /// Maximum number of pages in the read cache (default: 32768 → 2GiB with 64KiB pages).
    pub page_cache_capacity: usize,
    /// Whether a page-cache range miss should schedule a best-effort full-block prefetch.
    pub range_background_prefetch: bool,
    /// Factor applied to the block cache's memory budget to derive the
    /// estimated working set that still justifies a speculative whole-block
    /// background prefetch.
    ///
    /// A range miss that reads a single page downloads the whole block in the
    /// background. That pays off only when the block is read again while it is
    /// still cached, i.e. when the working set is small relative to the cache.
    /// Once the working set exceeds the cache by this factor, a prefetched
    /// block is evicted before it is reused, so the download is pure waste: it
    /// transfers `block_size` bytes to serve one page and competes with
    /// foreground range GETs for bandwidth.
    ///
    /// Zero disables the estimate and keeps the unconditional prefetch, which
    /// is the legacy behavior.
    pub range_prefetch_working_set_factor: u32,
    /// Block compression algorithm for storage and transfer.
    /// Blocks are compressed before S3 upload and decompressed on read.
    pub compression: Compression,
    /// Whether freshly uploaded write blocks should be inserted into the read cache.
    pub populate_write_cache_after_upload: bool,
    /// Whether uploaded write blocks should also be persisted into the disk read cache.
    pub persist_write_cache_after_upload: bool,
    /// Directory containing zero-copy promoted writeback slices.
    ///
    /// When configured, a block-cache miss can be served from the immutable
    /// slice staged by commit-before-upload writeback.
    pub persistent_slice_cache_dir: Option<PathBuf>,
    /// Require atomic create-only object writes. Workspace volumes enable this
    /// so a key collision can never overwrite a block reachable from a lower.
    pub create_only_writes: bool,
    /// Treat every referenced block as a framed object in the `chunks-v2`
    /// namespace. Read-only packed snapshots carry immutable references and
    /// therefore do not need the legacy namespace probe on every cold block.
    /// Keep this disabled for ordinary mounts, where legacy `chunks/` objects
    /// remain a supported compatibility path.
    pub versioned_objects_only: bool,
    /// When set with `versioned_objects_only`, the packed snapshot has
    /// declared that its framed data blocks use the `None` encoding.  Without
    /// this declaration the reader keeps the versioned namespace selection but
    /// uses a full GET so the frame header can select the actual decoder.
    pub versioned_objects_uncompressed: bool,
    /// Coalesce the 4-byte versioned frame header probe and first-page range
    /// read into one object-store Range GET on cold small reads.
    pub coalesce_cold_header_range: bool,
}

impl Default for BlockStoreConfig {
    fn default() -> Self {
        Self {
            write_coalesce_bytes: std::env::var("BREWFS_WRITE_COALESCE_BYTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(65536),
            write_coalesce_ms: std::env::var("BREWFS_WRITE_COALESCE_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            block_size: 4 * 1024 * 1024,                // 4MB
            range_read_threshold: 0.25,                 // 25% = 1MB for 4MB blocks
            page_size: DEFAULT_PAGE_SIZE,               // 64KiB
            page_cache_capacity: DEFAULT_PAGE_CAPACITY, // 32768 pages × 64KiB = 2GiB
            range_background_prefetch: true,
            range_prefetch_working_set_factor:
                crate::vfs::cache::config::DEFAULT_RANGE_PREFETCH_WORKING_SET_FACTOR,
            compression: Compression::Lz4,
            populate_write_cache_after_upload: true,
            persist_write_cache_after_upload: false,
            persistent_slice_cache_dir: None,
            create_only_writes: false,
            versioned_objects_only: false,
            versioned_objects_uncompressed: false,
            coalesce_cold_header_range: false,
        }
    }
}

pub(crate) fn persistent_slice_cache_path(root: &Path, slice_id: u64) -> PathBuf {
    root.join(format!(".writeback-slice-{slice_id}"))
}

impl BlockStoreConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.write_coalesce_bytes <= 1 << 20,
            "write coalesce window exceeds 1 MiB"
        );
        anyhow::ensure!(
            self.write_coalesce_ms <= 5000,
            "write coalesce deadline exceeds 5 seconds"
        );
        if self.block_size == 0 {
            anyhow::bail!("block_size must be greater than 0");
        }
        if !(0.0..=1.0).contains(&self.range_read_threshold) {
            anyhow::bail!("range_read_threshold must be between 0.0 and 1.0");
        }
        if self.page_size == 0 {
            anyhow::bail!("page_size must be greater than 0");
        }
        Ok(())
    }

    fn range_size_threshold(&self) -> usize {
        (self.block_size as f32 * self.range_read_threshold) as usize
    }
}

impl<B: ObjectBackend + 'static> ObjectBlockStore<B> {
    pub fn set_data_bucket(&self, bucket: &str) -> anyhow::Result<()> {
        self.client.set_bucket(bucket)
    }

    async fn cache_for_client(
        client: &ObjectClient<B>,
        config: ChunksCacheConfig,
    ) -> anyhow::Result<ChunksCache> {
        // Whole-object fetches must survive the following FUSE fragments.
        // Frequency admission can keep completed blocks and reject a fresh
        // download; LRU admits it within the same configured byte budget.
        let policy = if client.prefers_full_object_reads() {
            moka::policy::EvictionPolicy::lru()
        } else {
            moka::policy::EvictionPolicy::default()
        };
        ChunksCache::new_with_eviction_policy(config, policy).await
    }

    #[allow(dead_code)]
    pub fn new(client: ObjectClient<B>) -> Self {
        let cache_dir = dirs::cache_dir().unwrap().join("brewfs");

        let _ = fs::create_dir_all(cache_dir.clone());

        let block_cache = block_on(Self::cache_for_client(
            &client,
            ChunksCacheConfig::default(),
        ))
        .map_err(|e| anyhow::anyhow!("Failed to create cache: {}", e))
        .unwrap();
        let config = BlockStoreConfig::default();
        config.validate().expect("default config must be valid");
        let page_cache = ReadPageCache::new(config.page_cache_capacity, config.page_size);
        let working_set = working_set::WorkingSetEstimator::new(working_set::window_blocks_for(
            block_cache.max_hot_bytes(),
            config.block_size,
            config.range_prefetch_working_set_factor,
        ));
        Self {
            client: Arc::new(client),
            coalescer: coalesce::Coalescer::new(),
            block_cache,
            page_cache,
            range_flight: SingleFlight::new(),
            format_cache: Cache::new(DEFAULT_FORMAT_CACHE_CAPACITY),
            format_flight: SingleFlight::new(),
            read_flight: Arc::new(SingleFlight::new()),
            range_prefetch_limit: Arc::new(Semaphore::new(8)),
            read_fetch_policy: ReadFetchPolicy::default(),
            sparse_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            sparse_slice_misses: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            prefetch_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            working_set,
            config,
            bandwidth: BandwidthLimiter::unlimited(),
            object_metrics: Arc::new(ObjectStoreMetrics::default()),
            legacy_delete_allowed: true,
        }
    }

    #[allow(dead_code)]
    pub async fn new_async(client: ObjectClient<B>) -> anyhow::Result<Self> {
        Self::new_with_configs_async(
            client,
            ChunksCacheConfig::default(),
            BlockStoreConfig::default(),
        )
        .await
    }

    /// Creates a new ObjectBlockStore with custom cache configuration
    #[allow(unused)]
    pub fn new_with_config(
        client: ObjectClient<B>,
        cache_config: ChunksCacheConfig,
    ) -> anyhow::Result<Self> {
        Self::new_with_configs(client, cache_config, BlockStoreConfig::default())
    }

    /// Creates a new ObjectBlockStore with custom cache and block store configurations
    #[allow(unused)]
    pub fn new_with_configs(
        client: ObjectClient<B>,
        cache_config: ChunksCacheConfig,
        store_config: BlockStoreConfig,
    ) -> anyhow::Result<Self> {
        store_config.validate()?;
        let cache_dir = dirs::cache_dir().unwrap().join("brewfs");
        let _ = fs::create_dir_all(cache_dir.clone());

        let block_cache = block_on(Self::cache_for_client(&client, cache_config))
            .map_err(|e| anyhow::anyhow!("Failed to create cache: {}", e))?;
        let page_cache =
            ReadPageCache::new(store_config.page_cache_capacity, store_config.page_size);
        let working_set = working_set::WorkingSetEstimator::new(working_set::window_blocks_for(
            block_cache.max_hot_bytes(),
            store_config.block_size,
            store_config.range_prefetch_working_set_factor,
        ));
        Ok(Self {
            client: Arc::new(client),
            coalescer: coalesce::Coalescer::new(),
            block_cache,
            page_cache,
            range_flight: SingleFlight::new(),
            format_cache: Cache::new(DEFAULT_FORMAT_CACHE_CAPACITY),
            format_flight: SingleFlight::new(),
            read_flight: Arc::new(SingleFlight::new()),
            range_prefetch_limit: Arc::new(Semaphore::new(8)),
            read_fetch_policy: ReadFetchPolicy::default(),
            sparse_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            sparse_slice_misses: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            prefetch_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            working_set,
            config: store_config,
            bandwidth: BandwidthLimiter::unlimited(),
            object_metrics: Arc::new(ObjectStoreMetrics::default()),
            legacy_delete_allowed: true,
        })
    }

    pub async fn new_with_configs_async(
        client: ObjectClient<B>,
        cache_config: ChunksCacheConfig,
        store_config: BlockStoreConfig,
    ) -> anyhow::Result<Self> {
        store_config.validate()?;
        let cache_dir = dirs::cache_dir().unwrap().join("brewfs");
        let _ = fs::create_dir_all(cache_dir.clone());

        let block_cache = Self::cache_for_client(&client, cache_config).await?;
        let page_cache =
            ReadPageCache::new(store_config.page_cache_capacity, store_config.page_size);
        let working_set = working_set::WorkingSetEstimator::new(working_set::window_blocks_for(
            block_cache.max_hot_bytes(),
            store_config.block_size,
            store_config.range_prefetch_working_set_factor,
        ));
        Ok(Self {
            client: Arc::new(client),
            coalescer: coalesce::Coalescer::new(),
            block_cache,
            page_cache,
            range_flight: SingleFlight::new(),
            format_cache: Cache::new(DEFAULT_FORMAT_CACHE_CAPACITY),
            format_flight: SingleFlight::new(),
            read_flight: Arc::new(SingleFlight::new()),
            range_prefetch_limit: Arc::new(Semaphore::new(8)),
            read_fetch_policy: ReadFetchPolicy::default(),
            sparse_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            sparse_slice_misses: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            prefetch_streams: moka::sync::Cache::new(SPARSE_STREAM_CAPACITY),
            working_set,
            config: store_config,
            bandwidth: BandwidthLimiter::unlimited(),
            object_metrics: Arc::new(ObjectStoreMetrics::default()),
            legacy_delete_allowed: true,
        })
    }

    /// Set the bandwidth limiter for this store
    #[allow(unused)]
    pub fn with_bandwidth(mut self, limiter: BandwidthLimiter) -> Self {
        self.bandwidth = limiter;
        self
    }

    /// Select read fetch/prefetch behavior independently of EC write geometry.
    /// This preserves the backend's existing block-cache admission policy.
    pub fn with_read_fetch_policy(mut self, policy: ReadFetchPolicy) -> Self {
        self.read_fetch_policy = policy;
        self
    }

    /// Restrict reads to the framed `chunks-v2` object namespace.
    ///
    /// This is intended for immutable packed snapshots whose manifest already
    /// authenticates the data namespace. Ordinary mutable/legacy mounts must
    /// leave the option disabled so the legacy fallback remains available.
    pub fn with_versioned_objects_only(mut self, enabled: bool) -> Self {
        self.config.versioned_objects_only = enabled;
        self
    }

    /// Allow payload-only range reads for a packed snapshot whose manifest
    /// explicitly declares uncompressed framed data blocks.
    pub fn with_versioned_objects_uncompressed(mut self, enabled: bool) -> Self {
        self.config.versioned_objects_uncompressed = enabled;
        self
    }

    /// Bind this store to a volume format. Native-v2 rejects all legacy
    /// block-range deletion; its domain cleaner is the only deletion owner.
    #[allow(dead_code)]
    pub fn with_volume_format(mut self, volume_format: impl AsRef<str>) -> Self {
        self.legacy_delete_allowed = volume_format.as_ref() != "native-workspace";
        self
    }

    async fn observed_range(
        client: &ObjectClient<B>,
        class: ReadClass,
        key: &str,
        offset: u64,
        target: &mut [u8],
    ) -> anyhow::Result<usize> {
        if client.read_observer().is_none() {
            return client.get_object_range(key, offset, target).await;
        }
        let bytes = client
            .typed_bounded_range(class, key, offset, target.len() as u64)
            .await?;
        target[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }

    async fn observed_full(
        client: &ObjectClient<B>,
        key: &str,
        layout: ObjectLayout,
        compression: Compression,
        block_size: usize,
    ) -> anyhow::Result<Option<(usize, ObjectLayout, Bytes)>> {
        Self::observed_full_with_layout_from(
            client,
            key,
            layout,
            compression,
            block_size,
            Origin::Demand,
        )
        .await
    }

    #[cfg(test)]
    async fn observed_full_from(
        client: &ObjectClient<B>,
        key: &str,
        layout: ObjectLayout,
        compression: Compression,
        block_size: usize,
        origin: Origin,
    ) -> anyhow::Result<Option<(usize, Bytes)>> {
        Ok(Self::observed_full_with_layout_from(
            client,
            key,
            layout,
            compression,
            block_size,
            origin,
        )
        .await?
        .map(|(stored, _, decoded)| (stored, decoded)))
    }

    async fn observed_full_with_layout_from(
        client: &ObjectClient<B>,
        key: &str,
        layout: ObjectLayout,
        compression: Compression,
        block_size: usize,
        origin: Origin,
    ) -> anyhow::Result<Option<(usize, ObjectLayout, Bytes)>> {
        // Framed LZ4/Zstd can be slightly larger than raw. Two raw blocks plus
        // 1 MiB admits valid writer output and prevents unbounded full bodies.
        let limit = (block_size as u64)
            .checked_mul(2)
            .and_then(|n| n.checked_add(1 << 20))
            .ok_or_else(|| anyhow::anyhow!("native block stored bound overflows"))?;
        client
            .typed_full_with_origin(
                ReadClass::NativePayload,
                origin,
                key,
                None,
                limit,
                |bytes| {
                    let stored = bytes.len();
                    let _decode = client.measure_read_work_with_origin(
                        ReadClass::NativePayload,
                        origin,
                        ReadWork::Decode,
                    );
                    let resolved_layout = Self::actual_object_layout(layout, &bytes);
                    let decoded =
                        Self::decode_object(layout, compression, Bytes::from(bytes), block_size)
                            .map_err(|error| (FailureClass::Decode, error))?;
                    if decoded.len() > block_size {
                        return Err((
                            FailureClass::Schema,
                            anyhow::anyhow!(
                                "native block decoded length exceeds metadata block size"
                            ),
                        ));
                    }
                    Ok((stored, resolved_layout, decoded))
                },
            )
            .await
    }

    /// Records a sparse range read and reports whether it continues a forward
    /// stream: it starts where the previous read of this block ended, or at
    /// the start of a block whose predecessor in the slice was read to its end.
    /// Random reads, re-reads and adjacent-page reads never match exactly.
    fn sparse_read_continues_stream(&self, key: BlockKey, offset: u64, len: usize) -> bool {
        let previous_end = self.sparse_streams.get(&key);
        self.sparse_streams.insert(key, offset + len as u64);
        previous_end == Some(offset)
            || (offset == 0
                && key.1 > 0
                && self.sparse_streams.get(&(key.0, key.1 - 1))
                    == Some(self.config.block_size as u64))
    }

    /// Records a sparse page miss on `slice_id` and reports whether the slice
    /// reached the density threshold within the current window. Random reads
    /// spread over a working set larger than the cache stay below it.
    fn sparse_miss_makes_slice_dense(&self, slice_id: u64) -> bool {
        let now = std::time::Instant::now();
        let entry =
            self.sparse_slice_misses
                .entry(slice_id)
                .and_upsert_with(|current| match current.map(|entry| entry.into_value()) {
                    Some((start, misses)) if now.duration_since(start) < SPARSE_DENSITY_WINDOW => {
                        (start, misses.saturating_add(1))
                    }
                    _ => (now, 1),
                });
        entry.into_value().1 >= SPARSE_DENSE_SLICE_MISSES
    }

    fn key_for(key: BlockKey) -> String {
        let (chunk_id, block_index) = key;
        format!("chunks/{chunk_id}/{block_index}")
    }

    fn versioned_key_for(key: BlockKey) -> String {
        let (chunk_id, block_index) = key;
        format!("chunks-v2/{chunk_id}/{block_index}")
    }

    fn object_key_for(key: BlockKey, layout: ObjectLayout) -> String {
        match layout {
            ObjectLayout::Versioned(_) => Self::versioned_key_for(key),
            ObjectLayout::Legacy => Self::key_for(key),
        }
    }

    /// Resolve the object's namespace and, for versioned objects, its encoding.
    ///
    /// A non-empty `chunks-v2` object is required to contain a complete valid
    /// frame. Only a zero-byte read is treated as "not versioned" and allowed
    /// to fall back to the legacy namespace. This avoids classifying short or
    /// malformed frames as raw data.
    async fn resolve_object_layout(&self, key: BlockKey) -> anyhow::Result<ObjectLayout> {
        if let Some(layout) = self.format_cache.get(&key).await {
            self.client
                .read_event(ReadClass::NativeIndex, ReadEvent::CacheHit);
            return Ok(layout);
        }

        // Packed read-only snapshots reference only immutable framed blocks in
        // `chunks-v2`. Their manifest is the namespace contract, so probing
        // `chunks-v2` and then falling back to `chunks` would add one object
        // request per cold block without providing any compatibility value.
        if self.config.versioned_objects_only {
            // Compression is a property of the persisted frame, not of the
            // mount's write configuration.  Only the explicit packed-format
            // declaration permits the range path to assume `None`; otherwise
            // use a non-range variant and let the full GET parse the header.
            let compression = if self.config.versioned_objects_uncompressed {
                Compression::None
            } else {
                Compression::Lz4
            };
            let layout = ObjectLayout::Versioned(compression);
            self.format_cache.insert(key, layout).await;
            return Ok(layout);
        }

        self.client
            .read_event(ReadClass::NativeIndex, ReadEvent::CacheLookupMiss);
        let versioned_key = Self::versioned_key_for(key);
        let client = self.client.clone();
        let bandwidth = self.bandwidth.clone();
        let object_metrics = self.object_metrics.clone();
        let format_cache = self.format_cache.clone();
        let layout = self
            .format_flight
            .execute(key, || async move {
                client.read_event(ReadClass::NativeIndex, ReadEvent::FetchLeader);
                let mut header = [0u8; PERSISTED_HEADER_LEN];
                let mut read = 0;

                loop {
                    bandwidth
                        .acquire_download(PERSISTED_HEADER_LEN.saturating_sub(read))
                        .await;
                    let started = Instant::now();
                    let read_len = Self::observed_range(&client, ReadClass::NativeIndex,
                        &versioned_key, read as u64, &mut header[read..])
                        .await
                        .map_err(|error| {
                            anyhow::anyhow!(
                                "object store versioned header read failed: {versioned_key}, {error:?}"
                            )
                        })?;
                    object_metrics.record_get(read_len as u64, started.elapsed());

                    if read_len == 0 {
                        if read == 0 {
                            let layout = ObjectLayout::Legacy;
                            format_cache.insert(key, layout).await;
                            return Ok::<ObjectLayout, anyhow::Error>(layout);
                        }
                        anyhow::bail!(
                            "truncated versioned block header for {versioned_key}: read {read} of {PERSISTED_HEADER_LEN} bytes"
                        );
                    }

                    read += read_len;
                    if read == PERSISTED_HEADER_LEN {
                        break;
                    }
                }

                let validation = client.begin_validation(ReadClass::NativeIndex);
                let compression = match parse_persisted_header(&header) {
                    PersistedHeader::Framed(compression) => compression,
                    PersistedHeader::Incomplete => unreachable!("header buffer is complete"),
                    PersistedHeader::NotFramed => {
                        if let Some(validation) = validation { validation.fail(FailureClass::Schema); }
                        anyhow::bail!("missing versioned block header for {versioned_key}")
                    }
                    PersistedHeader::Invalid => {
                        if let Some(validation) = validation { validation.fail(FailureClass::Schema); }
                        anyhow::bail!("unsupported versioned block header for {versioned_key}")
                    }
                };
                if let Some(validation) = validation { validation.succeed(); }
                let layout = ObjectLayout::Versioned(compression);
                format_cache.insert(key, layout).await;
                Ok(layout)
            })
            .await
            .map_err(|error| anyhow::anyhow!("object layout probe failed: {error}"))?;
        Ok(*layout)
    }

    async fn try_coalesced_cold_header_range(
        &self,
        key: BlockKey,
        key_str: &str,
        offset: u64,
        buf: &mut [u8],
        prefetch_sequential: bool,
        allow_range_prefetch: bool,
    ) -> anyhow::Result<bool> {
        let len = buf.len();
        let page_size = self.page_cache.page_size();
        if page_size == 0 || len == 0 {
            return Ok(false);
        }
        let end_page = (offset as usize + len - 1) / page_size;
        let range_end = ((end_page + 1) * page_size).min(self.config.block_size);
        let versioned_key = Self::versioned_key_for(key);
        let mut raw = vec![0u8; PERSISTED_HEADER_LEN + range_end];
        self.bandwidth.acquire_download(raw.len()).await;
        let started = Instant::now();
        let read_len = Self::observed_range(
            &self.client,
            ReadClass::NativePayload,
            &versioned_key,
            0,
            &mut raw,
        )
        .await
        .map_err(|error| {
            anyhow::anyhow!("object store range read failed: {versioned_key}, {error:?}")
        })?;
        self.object_metrics
            .record_get(read_len as u64, started.elapsed());
        if read_len == 0 {
            self.format_cache.insert(key, ObjectLayout::Legacy).await;
            return Ok(false);
        }
        if read_len < PERSISTED_HEADER_LEN {
            anyhow::bail!(
                "truncated versioned block header for {versioned_key}: read {read_len} of {PERSISTED_HEADER_LEN} bytes"
            );
        }
        let validation = self.client.begin_validation(ReadClass::NativeIndex);
        let compression = match parse_persisted_header(&raw[..PERSISTED_HEADER_LEN]) {
            PersistedHeader::Framed(compression) => compression,
            PersistedHeader::Incomplete => unreachable!("header buffer is complete"),
            PersistedHeader::NotFramed => {
                if let Some(validation) = validation {
                    validation.fail(FailureClass::Schema);
                }
                anyhow::bail!("missing versioned block header for {versioned_key}")
            }
            PersistedHeader::Invalid => {
                if let Some(validation) = validation {
                    validation.fail(FailureClass::Schema);
                }
                anyhow::bail!("unsupported versioned block header for {versioned_key}")
            }
        };
        if let Some(validation) = validation {
            validation.succeed();
        }
        let layout = ObjectLayout::Versioned(compression);
        self.format_cache.insert(key, layout).await;
        if !matches!(compression, Compression::None) {
            return Ok(false);
        }

        let payload = Bytes::copy_from_slice(&raw[PERSISTED_HEADER_LEN..read_len]);
        let start_usize = offset as usize;
        let total_read = payload.len().saturating_sub(start_usize).min(len);
        if total_read > 0 {
            buf[..total_read].copy_from_slice(&payload[start_usize..start_usize + total_read]);
        }
        self.client
            .read_event(ReadClass::NativePayload, ReadEvent::FetchLeader);
        self.object_metrics.record_read_range_get();
        self.object_metrics.record_read_page_cache_miss();
        require_complete_read(key, offset, len, total_read)?;

        for page_idx in 0..=end_page {
            let page_start = page_idx * page_size;
            if page_start < payload.len() {
                let page_end = (page_start + page_size).min(payload.len());
                self.page_cache
                    .insert(
                        (key.0, key.1, page_idx as u32),
                        payload.slice(page_start..page_end),
                    )
                    .await;
            }
        }
        let dense_slice = self.read_fetch_policy == ReadFetchPolicy::Sparse
            && self.sparse_miss_makes_slice_dense(key.0);
        if self.allow_range_background_prefetch(key, prefetch_sequential)
            && !self.try_promote_page_cache_to_block_cache(key).await
            && (allow_range_prefetch || dense_slice)
        {
            self.prefetch_full_block_background(key, key_str.to_string(), versioned_key, layout);
        }
        Ok(true)
    }

    fn actual_object_layout(layout: ObjectLayout, bytes: &[u8]) -> ObjectLayout {
        match layout {
            ObjectLayout::Versioned(_) => match parse_persisted_header(bytes) {
                PersistedHeader::Framed(compression) => ObjectLayout::Versioned(compression),
                _ => layout,
            },
            ObjectLayout::Legacy => ObjectLayout::Legacy,
        }
    }

    fn decode_object(
        layout: ObjectLayout,
        current_compression: Compression,
        bytes: Bytes,
        block_size: usize,
    ) -> anyhow::Result<Bytes> {
        match layout {
            ObjectLayout::Versioned(_) => decompress_framed_bytes(bytes, block_size),
            // Legacy `None` objects were written as arbitrary raw bytes. Do
            // not inspect a magic-like prefix, since that would corrupt valid
            // user data such as `SF\0\0payload`.
            ObjectLayout::Legacy if matches!(current_compression, Compression::None) => Ok(bytes),
            // Legacy compressed mounts retain the historical compatibility
            // convention: valid legacy frames are decoded and non-frame bytes
            // remain raw.
            ObjectLayout::Legacy => decompress_bytes(bytes, block_size),
        }
    }

    fn range_base_offset(layout: ObjectLayout, current_compression: Compression) -> Option<u64> {
        match layout {
            ObjectLayout::Versioned(Compression::None) => Some(PERSISTED_HEADER_LEN as u64),
            ObjectLayout::Versioned(_) => None,
            ObjectLayout::Legacy if matches!(current_compression, Compression::None) => Some(0),
            ObjectLayout::Legacy => None,
        }
    }

    async fn populate_write_cache_after_upload(&self, key: String, data: Bytes) {
        // Make freshly uploaded data immediately visible through a protected
        // read-after-write tier. The normal hot cache uses admission control,
        // and older read-hot blocks can otherwise reject newly written data
        // before it has built read frequency.
        self.block_cache
            .insert_recent_write_hot(&key, data.clone())
            .await;

        if !self.config.persist_write_cache_after_upload {
            return;
        }

        // This opt-in mode promises that data uploaded before a clean drain is
        // available from the disk cache after remount. Await the atomic cache
        // publication instead of spawning a best-effort task: teardown can
        // otherwise terminate that task before it publishes its rename, and a
        // saturated disk semaphore would silently skip the entry altogether.
        // Cache failures must not fail an already-successful object upload;
        // they only fall back to the object store on the next read.
        if let Err(err) = self.block_cache.store_to_disk(&key, data).await {
            tracing::warn!(key = %key, error = %err, "uploaded block was not persisted to disk read cache");
        }
    }

    async fn read_persistent_slice_cache(
        &self,
        key: BlockKey,
        offset: u64,
        buf: &mut [u8],
    ) -> Option<usize> {
        let root = self.config.persistent_slice_cache_dir.as_ref()?;
        let path = persistent_slice_cache_path(root, key.0);
        let mut file = tokio::fs::File::open(path).await.ok()?;
        let file_offset = (key.1 as u64)
            .checked_mul(self.config.block_size as u64)?
            .checked_add(offset)?;
        file.seek(SeekFrom::Start(file_offset)).await.ok()?;

        let mut read_len = 0;
        while read_len < buf.len() {
            match file.read(&mut buf[read_len..]).await {
                Ok(0) => break,
                Ok(n) => read_len += n,
                Err(_) => return None,
            }
        }
        (read_len == buf.len()).then_some(read_len)
    }

    async fn try_promote_page_cache_to_block_cache(&self, key: BlockKey) -> bool {
        let page_size = self.page_cache.page_size();
        let page_count = self.config.block_size.div_ceil(page_size);
        let mut block = Vec::with_capacity(self.config.block_size);

        for page_idx in 0..page_count {
            let Some(page) = self.page_cache.get(&(key.0, key.1, page_idx as u32)).await else {
                return false;
            };
            if page_idx + 1 < page_count && page.len() < page_size {
                return false;
            }
            block.extend_from_slice(page.as_ref());
        }
        if block.len() < self.config.block_size {
            return false;
        }
        block.truncate(self.config.block_size);

        self.block_cache
            .insert_opportunistic(Self::key_for(key), bytes::Bytes::from(block))
            .await;
        true
    }

    /// Records a range read and reports whether it continues a forward stream:
    /// it starts exactly where the previous read of this block ended, or at the
    /// start of a block whose predecessor in the slice was read to its end.
    ///
    /// Random reads, re-reads and adjacent-page reads never match, so they
    /// never classify as a stream. A stream is about to consume the rest of
    /// the block, which is precisely what a whole-block prefetch provides.
    fn range_read_continues_stream(&self, key: BlockKey, offset: u64, len: usize) -> bool {
        let previous_end = self.prefetch_streams.get(&key);
        self.prefetch_streams.insert(key, offset + len as u64);
        previous_end == Some(offset)
            || (offset == 0
                && key.1 > 0
                && self.prefetch_streams.get(&(key.0, key.1 - 1))
                    == Some(self.config.block_size as u64))
    }

    /// Decides whether a range miss may schedule a whole-block background
    /// prefetch.
    ///
    /// The prefetch is only worth its `block_size` of traffic when the block
    /// is read again before it leaves the block cache. That requires the
    /// working set to fit in the cache. Once the working set grows past the
    /// configured limit, the prefetched block is evicted before it is reused,
    /// so the download is pure waste: it moves a whole block to serve one
    /// page and competes with foreground range GETs for bandwidth.
    ///
    /// `key` is the block the read missed, which the estimator records as a
    /// cold touch before deciding. `sequential` marks a read that continues a
    /// forward stream, which the prefetch serves by definition.
    fn allow_range_background_prefetch(&self, key: BlockKey, sequential: bool) -> bool {
        if !self.config.range_background_prefetch {
            return false;
        }
        let factor = self.config.range_prefetch_working_set_factor;
        if factor == 0 {
            // No estimate configured: keep the legacy unconditional prefetch.
            return true;
        }
        self.working_set.touch(key);
        let estimated = self.working_set.estimated_bytes(self.config.block_size);
        let limit = self
            .block_cache
            .max_hot_bytes()
            .saturating_mul(factor as u64);
        if sequential || estimated <= limit {
            return true;
        }
        self.object_metrics
            .record_read_background_prefetch_suppressed();
        tracing::debug!(
            ?key,
            estimated_working_set_bytes = estimated,
            limit_bytes = limit,
            "background block prefetch suppressed: working set exceeds the cache budget"
        );
        false
    }

    fn prefetch_full_block_background(
        &self,
        key: BlockKey,
        cache_key: String,
        object_key: String,
        layout: ObjectLayout,
    ) {
        self.object_metrics.record_read_background_prefetch();
        let cache = self.block_cache.clone();
        let format_cache = self.format_cache.clone();
        let client = self.client.clone();
        let read_flight = self.read_flight.clone();
        let prefetch_limit = self.range_prefetch_limit.clone();
        let bandwidth = self.bandwidth.clone();
        let block_size = self.config.block_size;
        let compression = self.config.compression;
        let object_metrics = self.object_metrics.clone();

        tokio::spawn(async move {
            if cache.get(&cache_key).await.is_some() {
                return;
            }

            let Ok(_permit) = prefetch_limit.try_acquire_owned() else {
                object_metrics.record_read_background_prefetch_dropped();
                return;
            };
            let block_data = read_flight
                .execute(key, || async move {
                    // Another leader may have published after our first miss.
                    if let Some(data) = cache.get_recheck(&cache_key).await {
                        return Ok::<_, anyhow::Error>(data);
                    }
                    bandwidth.acquire_download(block_size).await;
                    let started = Instant::now();
                    client.read_event_with_origin(
                        ReadClass::NativePayload,
                        Origin::Prefetch,
                        ReadEvent::FetchLeader,
                    );
                    let fetched = Self::observed_full_with_layout_from(
                        &client,
                        &object_key,
                        layout,
                        compression,
                        block_size,
                        Origin::Prefetch,
                    )
                    .await?;
                    match fetched {
                        Some((stored, resolved_layout, data)) => {
                            object_metrics.record_get(stored as u64, started.elapsed());
                            if !data.is_empty() {
                                format_cache.insert(key, resolved_layout).await;
                                cache.insert_opportunistic(cache_key, data.clone()).await;
                            }
                            Ok::<_, anyhow::Error>(data)
                        }
                        None => {
                            object_metrics.record_get(0, started.elapsed());
                            Ok(Bytes::new())
                        }
                    }
                })
                .await;

            if let Err(err) = block_data {
                tracing::debug!(error = %err, ?key, "background block prefetch failed");
            }
        });
    }
}

impl<B: ObjectBackend + Send + Sync + 'static> ObjectBlockStore<B> {
    async fn write_fresh_vectored_inner(
        &self,
        key: BlockKey,
        offset: u64,
        chunks: Vec<Bytes>,
    ) -> anyhow::Result<u64> {
        let prepare_started = Instant::now();
        let cache_key = Self::key_for(key);
        let object_key = Self::versioned_key_for(key);
        let total_len = chunks.iter().map(|c| c.len()).sum::<usize>();
        let diagnostic = super::upload_diagnostic::BlockDiagnostic::for_key(
            key.0,
            key.1,
            offset,
            total_len as u64,
        );
        let prepare = diagnostic.map(|context| context.stage("backend_prepare"));
        if total_len == 0 {
            return Ok(0);
        }

        let offset_usize = offset.as_usize();
        let mut parts: Vec<Bytes> = Vec::new();
        if offset_usize > 0 {
            parts.extend(make_zero_bytes(offset_usize));
        }
        parts.extend(chunks);

        let prepared = prepare_persisted_upload(
            &parts,
            self.config.compression,
            self.config.populate_write_cache_after_upload || self.config.create_only_writes,
        );
        let upload_len = prepared.chunks.iter().map(Bytes::len).sum::<usize>();
        self.bandwidth.acquire_upload(upload_len).await;
        if let Some(prepare) = prepare {
            prepare.finish(true);
        }
        self.object_metrics
            .record_put_prepare(prepare_started.elapsed());

        let started = Instant::now();
        let put = diagnostic.map(|context| context.stage("object_put"));
        let result = if self.config.create_only_writes {
            self.client
                .put_object_create_only(&object_key, &prepared.chunks[0])
                .await
                .map_err(|e| anyhow::anyhow!("create-only object put failed: {object_key}, {e:?}"))
        } else {
            self.client
                .put_object_vectored(&object_key, prepared.chunks)
                .await
                .map_err(|e| anyhow::anyhow!("object store put failed: {object_key}, {e:?}"))
        };
        if let Some(put) = put {
            put.finish(result.is_ok());
        }
        result?;
        self.object_metrics
            .record_put(upload_len as u64, started.elapsed());
        self.format_cache
            .insert(key, ObjectLayout::Versioned(prepared.compression))
            .await;

        if self.config.populate_write_cache_after_upload
            && let Some(cache_block) = prepared.cache_block
            && cache_block.len() <= self.config.block_size
        {
            let cache_started = Instant::now();
            self.populate_write_cache_after_upload(cache_key, cache_block)
                .await;
            self.object_metrics
                .record_put_cache(cache_started.elapsed());
        }

        Ok(total_len as u64)
    }
}

#[async_trait]
impl<B: ObjectBackend + Send + Sync + 'static> BlockStore for ObjectBlockStore<B> {
    fn write_coalesce_limit(&self) -> usize {
        if self.supports_coalesced_objects() && self.config.write_coalesce_bytes != 0 {
            coalesce::MAX_MEMBER_BYTES.min(self.config.block_size)
        } else {
            0
        }
    }

    async fn write_coalesced(
        self: Arc<Self>,
        seed: u64,
        chunk_id: u64,
        parts: Vec<Bytes>,
        meta: Arc<dyn crate::meta::MetaLayer>,
        upload_limit: Arc<Semaphore>,
    ) -> anyhow::Result<u64> {
        self.enqueue_coalesced(seed, chunk_id, parts, meta, upload_limit)
            .await
    }

    async fn delete_coalesced_group(&self, group: u64) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.legacy_delete_allowed,
            "native deletion requires lifecycle authorization"
        );
        self.client
            .delete_object(&coalesce::object_key(group))
            .await?;
        self.coalescer.index.invalidate(&group).await;
        self.object_metrics.record_delete();
        Ok(())
    }

    fn set_data_bucket(&self, bucket: &str) -> anyhow::Result<()> {
        ObjectBlockStore::set_data_bucket(self, bucket)
    }

    async fn warm_connection(&self) {
        self.client.warm_connection().await;
    }

    #[tracing::instrument(name = "ObjectBlockStore.write_fresh_vectored", level = "trace", skip(self, chunks), fields(key = ?key, offset, chunk_count = chunks.len()))]
    async fn write_fresh_vectored(
        &self,
        key: BlockKey,
        offset: u64,
        chunks: Vec<Bytes>,
    ) -> anyhow::Result<u64> {
        self.write_fresh_vectored_inner(key, offset, chunks).await
    }

    async fn write_fresh_range(
        &self,
        key: BlockKey,
        offset: u64,
        data: &[u8],
    ) -> anyhow::Result<u64> {
        let chunks = vec![Bytes::copy_from_slice(data)];
        self.write_fresh_vectored_inner(key, offset, chunks)
            .await
            .map(|_| data.len() as u64)
    }

    async fn read_cached_range(&self, key: BlockKey, offset: u64, len: usize) -> Option<Bytes> {
        let data = self
            .block_cache
            .get_cached_range(&Self::key_for(key), offset as usize, len)
            .await?;
        self.client
            .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
        self.object_metrics.record_read_block_cache_hit();
        Some(data)
    }

    async fn try_read_cached_range(&self, key: BlockKey, offset: u64, buf: &mut [u8]) -> bool {
        let len = buf.len();
        if len == 0 {
            return true;
        }
        let key_str = Self::key_for(key);
        let full_block_read = offset == 0 && len >= self.config.block_size;
        if !full_block_read
            && self
                .block_cache
                .get_range_into(&key_str, offset as usize, buf)
                .await
                .is_some()
        {
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
            self.object_metrics.record_read_block_cache_hit();
            return true;
        }
        if full_block_read && let Some(cached) = self.block_cache.get(&key_str).await {
            let offset_usize = offset as usize;
            if cached.len().saturating_sub(offset_usize) >= len {
                self.client
                    .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
                self.object_metrics.record_read_block_cache_hit();
                buf.copy_from_slice(&cached[offset_usize..offset_usize + len]);
                return true;
            }
        }
        if self
            .read_persistent_slice_cache(key, offset, buf)
            .await
            .is_some()
        {
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
            self.object_metrics.record_read_block_cache_hit();
            return true;
        }
        let page_size = self.page_cache.page_size();
        if page_size > 0 && len <= self.config.range_size_threshold() {
            let start_page = offset as usize / page_size;
            let end_page = (offset as usize + len - 1) / page_size;
            let mut cached_pages = Vec::with_capacity(end_page - start_page + 1);
            for page_idx in start_page..=end_page {
                let page_start = page_idx * page_size;
                let requested_end = if page_idx == end_page {
                    (offset as usize + len).saturating_sub(page_start)
                } else {
                    (page_start + page_size).min(self.config.block_size) - page_start
                };
                let Some(page) = self.page_cache.get(&(key.0, key.1, page_idx as u32)).await else {
                    cached_pages.clear();
                    break;
                };
                if page.len() < requested_end {
                    cached_pages.clear();
                    break;
                }
                cached_pages.push(page);
            }
            if !cached_pages.is_empty() {
                for (page_idx, page_data) in (start_page..=end_page).zip(cached_pages) {
                    let page_start = page_idx * page_size;
                    let copy_start = if page_idx == start_page {
                        offset as usize - page_start
                    } else {
                        0
                    };
                    let requested_end = if page_idx == end_page {
                        (offset as usize + len).saturating_sub(page_start)
                    } else {
                        (page_start + page_size).min(self.config.block_size) - page_start
                    };
                    let copy_len = requested_end - copy_start;
                    let output_start = page_start + copy_start - offset as usize;
                    buf[output_start..output_start + copy_len]
                        .copy_from_slice(&page_data[copy_start..requested_end]);
                }
                self.object_metrics.record_read_page_cache_hit();
                return true;
            }
        }
        false
    }

    async fn warm_range(&self, key: BlockKey, offset: u64, len: usize) -> anyhow::Result<()> {
        if len == 0 {
            return Ok(());
        }
        if offset != 0
            || len < self.config.block_size
            || self.config.persistent_slice_cache_dir.is_some()
            || (self.supports_coalesced_objects() && coalesce::decode_id(key.0).is_some())
        {
            let mut buf = vec![0u8; len];
            return self.read_range(key, offset, &mut buf).await;
        }

        let key_str = Self::key_for(key);
        if let Some(cached) = self.block_cache.get(&key_str).await
            && cached.len() >= len
        {
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
            self.object_metrics.record_read_block_cache_hit();
            return Ok(());
        }

        self.client
            .read_event(ReadClass::NativePayload, ReadEvent::CacheLookupMiss);
        let prefer_full_objects = match self.read_fetch_policy {
            ReadFetchPolicy::BackendDefault => self.client.prefers_full_object_reads(),
            ReadFetchPolicy::WholeObject => true,
            ReadFetchPolicy::Sparse => false,
        };
        let skip_full_read_probe = prefer_full_objects
            || self.client.skip_full_read_layout_probe()
            || self.read_fetch_policy == ReadFetchPolicy::Sparse;
        let client = &self.client;
        let object_metrics = self.object_metrics.clone();
        let compression = self.config.compression;

        let block_data = self
            .read_flight
            .execute(key, || async move {
                if let Some(data) = self.block_cache.get_recheck(&key_str).await {
                    return Ok::<_, anyhow::Error>(data);
                }
                let layout = if skip_full_read_probe {
                    self.format_cache
                        .get(&key)
                        .await
                        .unwrap_or(ObjectLayout::Versioned(Compression::None))
                } else {
                    self.resolve_object_layout(key).await?
                };
                let object_key = Self::object_key_for(key, layout);
                self.bandwidth
                    .acquire_download(self.config.block_size)
                    .await;
                let mut started = Instant::now();
                client.read_event(ReadClass::NativePayload, ReadEvent::FetchLeader);
                let mut fetched = Self::observed_full(
                    client,
                    &object_key,
                    layout,
                    compression,
                    self.config.block_size,
                )
                .await?;
                object_metrics.record_read_full_get();
                if fetched.is_none()
                    && skip_full_read_probe
                    && !self.config.versioned_objects_only
                    && matches!(layout, ObjectLayout::Versioned(_))
                {
                    object_metrics.record_get(0, started.elapsed());
                    started = Instant::now();
                    fetched = Self::observed_full(
                        client,
                        &Self::key_for(key),
                        ObjectLayout::Legacy,
                        compression,
                        self.config.block_size,
                    )
                    .await?;
                    object_metrics.record_read_full_get();
                    self.format_cache.insert(key, ObjectLayout::Legacy).await;
                }
                match fetched {
                    Some((stored, resolved_layout, data)) => {
                        object_metrics.record_get(stored as u64, started.elapsed());
                        if !data.is_empty() {
                            if skip_full_read_probe {
                                self.format_cache.insert(key, resolved_layout).await;
                            }
                            self.block_cache
                                .insert_opportunistic(key_str, data.clone())
                                .await;
                        }
                        Ok::<_, anyhow::Error>(data)
                    }
                    None => {
                        object_metrics.record_get(0, started.elapsed());
                        Ok(Bytes::new())
                    }
                }
            })
            .await
            .map_err(|e| anyhow::anyhow!("SingleFlight read failed: {e}"))?;

        let copy_len = block_data.len().min(len);
        require_complete_read(key, 0, len, copy_len)
    }

    async fn read_range(&self, key: BlockKey, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let len = buf.len();
        if len == 0 {
            return Ok(());
        }

        if self.supports_coalesced_objects()
            && coalesce::decode_id(key.0).is_some()
            && self.read_coalesced(key, offset, buf).await?
        {
            return Ok(());
        }

        let key_str = Self::key_for(key);

        // Try cache first — blocks are immutable once committed, so a cache
        // hit is always valid regardless of read size or offset.
        let full_block_read = offset == 0 && len >= self.config.block_size;
        if !full_block_read
            && let Some(read_len) = self
                .block_cache
                .get_range_into(&key_str, offset as usize, buf)
                .await
        {
            tracing::trace!(key = %key_str, len = read_len, "block_cache range HIT");
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
            self.object_metrics.record_read_block_cache_hit();
            return Ok(());
        }

        if full_block_read && let Some(cached) = self.block_cache.get(&key_str).await {
            let offset_usize = offset as usize;
            if cached.len().saturating_sub(offset_usize) >= len {
                tracing::trace!(key = %key_str, len = cached.len(), "block_cache HIT");
                self.client
                    .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
                self.object_metrics.record_read_block_cache_hit();
                buf.copy_from_slice(&cached[offset_usize..offset_usize + len]);
                return Ok(());
            }
            tracing::trace!(
                key = %key_str,
                cached_len = cached.len(),
                offset,
                len,
                "block_cache entry does not cover requested range"
            );
        }

        if let Some(read_len) = self.read_persistent_slice_cache(key, offset, buf).await {
            tracing::trace!(key = %key_str, len = read_len, "persistent writeback slice HIT");
            tracing::Span::current().record("strategy", "writeback_slice_hit");
            tracing::Span::current().record("read_len", read_len);
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::CacheHit);
            self.object_metrics.record_read_block_cache_hit();
            if full_block_read {
                self.block_cache
                    .insert_recent_write_opportunistic(
                        key_str.clone(),
                        Bytes::copy_from_slice(&buf[..read_len]),
                    )
                    .await;
            }
            return Ok(());
        }

        self.client
            .read_event(ReadClass::NativePayload, ReadEvent::CacheLookupMiss);
        let range_size_threshold = self.config.range_size_threshold();
        // Uncompressed objects are byte-addressable from their first payload
        // byte as well.  Requiring offset > 0 made every small-file read at
        // the beginning of a block download the complete block, which is
        // especially costly when the data cache is intentionally cold.
        let prefer_full_objects = match self.read_fetch_policy {
            ReadFetchPolicy::BackendDefault => self.client.prefers_full_object_reads(),
            ReadFetchPolicy::WholeObject => true,
            ReadFetchPolicy::Sparse => false,
        };
        // Explicit policies can classify a full response from its own header.
        // In particular, opting into sparse misses must not add a header GET
        // to complete-object scans. Preserve the legacy default exactly.
        let skip_full_read_probe = prefer_full_objects
            || self.client.skip_full_read_layout_probe()
            || self.read_fetch_policy == ReadFetchPolicy::Sparse;
        let can_try_object_ranges = len > 0 && len <= range_size_threshold && !prefer_full_objects;
        // A sparse sequential stream regains the whole-block background
        // prefetch that sparse mode otherwise suppresses. The stream record is
        // updated on every sparse read, including readahead-sized ones.
        let sparse_sequential = self.read_fetch_policy == ReadFetchPolicy::Sparse
            && can_try_object_ranges
            && (self.sparse_read_continues_stream(key, offset, len)
                || len >= SPARSE_SEQUENTIAL_READ_BYTES);
        let allow_range_prefetch =
            self.read_fetch_policy != ReadFetchPolicy::Sparse || sparse_sequential;
        // A read that continues a forward stream is about to consume the rest
        // of the block, so the whole-block background prefetch serves data the
        // caller asks for instead of speculating. The stream record is
        // separate from the sparse one: it gates the prefetch admission for
        // every fetch policy.
        //
        // Only an exact continuation counts. A large read is not evidence of a
        // stream: kernel readahead also produces large requests for a random
        // access, and treating those as sequential would restore exactly the
        // read amplification this guard removes.
        let prefetch_sequential =
            can_try_object_ranges && self.range_read_continues_stream(key, offset, len);

        // Serve fully cached pages before joining a full-object download or
        // resolving the remote object layout. Committed block keys are
        // immutable, so an in-flight download cannot supersede cached pages.
        // The format cache has an independent eviction policy, so a page-cache
        // hit must not become a network dependency when its format entry ages
        // out.
        if can_try_object_ranges {
            let page_size = self.page_cache.page_size();
            let start_page = offset as usize / page_size;
            let end_page = (offset as usize + len - 1) / page_size;
            let mut cached_pages = Vec::with_capacity(end_page - start_page + 1);
            for page_idx in start_page..=end_page {
                let page_start = page_idx * page_size;
                let requested_end = if page_idx == end_page {
                    (offset as usize + len).saturating_sub(page_start)
                } else {
                    (page_start + page_size).min(self.config.block_size) - page_start
                };
                let cache_key: PageKey = (key.0, key.1, page_idx as u32);
                let Some(page) = self.page_cache.get(&cache_key).await else {
                    cached_pages.clear();
                    break;
                };
                if page.len() < requested_end {
                    cached_pages.clear();
                    break;
                }
                cached_pages.push(page);
            }

            if !cached_pages.is_empty() {
                let mut total_read = 0;
                for (page_idx, page_data) in (start_page..=end_page).zip(cached_pages) {
                    let page_start = page_idx * page_size;
                    let copy_start = if page_idx == start_page {
                        offset as usize - page_start
                    } else {
                        0
                    };
                    let requested_end = if page_idx == end_page {
                        (offset as usize + len).saturating_sub(page_start)
                    } else {
                        page_size
                    };
                    let copy_end = requested_end.min(page_data.len());
                    if copy_end > copy_start {
                        let copy_len = copy_end - copy_start;
                        let output_start = page_start + copy_start - offset as usize;
                        buf[output_start..output_start + copy_len]
                            .copy_from_slice(&page_data[copy_start..copy_end]);
                        total_read += copy_len;
                    }
                }
                tracing::Span::current().record("strategy", "page_cache_hit");
                tracing::Span::current().record("read_len", total_read);
                self.object_metrics.record_read_page_cache_hit();
                return require_complete_read(key, offset, len, total_read);
            }
        }

        if can_try_object_ranges
            && let Some(block_data) = self.read_flight.try_piggyback(&key).await
        {
            tracing::Span::current().record("strategy", "piggyback_full");
            self.client
                .read_event(ReadClass::NativePayload, ReadEvent::SharedResultAfterMiss);
            self.object_metrics.record_read_piggyback_full();
            let block_data = block_data
                .map_err(|e| anyhow::anyhow!("SingleFlight piggyback read failed: {e}"))?;

            let offset_usize = offset as usize;
            let end = offset_usize + len;
            let mut copy_len = 0;
            if offset_usize < block_data.len() {
                let copy_end = end.min(block_data.len());
                copy_len = copy_end - offset_usize;
                buf[..copy_len].copy_from_slice(&block_data.as_ref()[offset_usize..copy_end]);
            }
            tracing::Span::current().record("read_len", copy_len);
            return require_complete_read(key, offset, len, copy_len);
        }

        if can_try_object_ranges
            && self.config.coalesce_cold_header_range
            && !self.config.versioned_objects_only
            && (offset as usize) < self.page_cache.page_size()
            && self.format_cache.get(&key).await.is_none()
            && self
                .try_coalesced_cold_header_range(
                    key,
                    &key_str,
                    offset,
                    buf,
                    prefetch_sequential,
                    allow_range_prefetch,
                )
                .await?
        {
            return Ok(());
        }

        // Only small reads need a layout decision before joining the full-read
        // flight. Keeping the full-read probe inside that flight lets a
        // concurrent small read piggyback instead of issuing its own probe.
        let layout = if can_try_object_ranges {
            Some(self.resolve_object_layout(key).await?)
        } else {
            None
        };
        let range_base =
            layout.and_then(|layout| Self::range_base_offset(layout, self.config.compression));
        let can_read_object_ranges = range_base.is_some();

        if can_read_object_ranges {
            let layout = layout.expect("range path resolved an object layout");
            let object_key = Self::object_key_for(key, layout);
            // Small range reads are cached at page granularity, but fetch
            // contiguous missing pages in one object-store request. The
            // previous implementation performed one range request per page,
            // multiplying S3 request overhead for every multi-page FUSE read.
            let page_size = self.page_cache.page_size();
            let start_page = offset as usize / page_size;
            // end_page is inclusive
            let end_page = (offset as usize + len - 1) / page_size;

            let client = &self.client;
            let page_cache = &self.page_cache;
            let object_metrics = self.object_metrics.clone();
            let mut range_missed = false;
            let mut pages: Vec<Option<Bytes>> = Vec::with_capacity(end_page - start_page + 1);

            for page_idx in start_page..=end_page {
                let page_start = page_idx * page_size;
                let requested_end = if page_idx == end_page {
                    (offset as usize + len).saturating_sub(page_start)
                } else {
                    (page_start + page_size).min(self.config.block_size) - page_start
                };
                let cache_key: PageKey = (key.0, key.1, page_idx as u32);
                if let Some(cached) = page_cache.get(&cache_key).await
                    && cached.len() >= requested_end
                {
                    tracing::Span::current().record("strategy", "page_cache_hit");
                    pages.push(Some(cached));
                } else {
                    tracing::Span::current().record("strategy", "page_cache_miss");
                    range_missed = true;
                    pages.push(None);
                }
            }

            let range_base = range_base.expect("range path has a base offset");

            // When the request is page-aligned and every page is cold, the
            // backend can stream the contiguous response straight into the
            // caller's buffer. The shared Bytes result is retained for
            // waiters; page-cache admission copies independently owned pages.
            // Concurrent callers still issue only one object-store request.
            let direct_target_read = (offset as usize).is_multiple_of(page_size)
                && len.is_multiple_of(page_size)
                && pages.iter().all(Option::is_none);
            if direct_target_read {
                let range_key: PageRangeKey = (key, start_page as u32, end_page as u32);
                let object_key = object_key.clone();
                let object_metrics = object_metrics.clone();
                let bandwidth = &self.bandwidth;
                let object_key_for_read = object_key.clone();
                let (is_leader, fetched) = self
                    .range_flight
                    .execute_with_status(range_key, || {
                        let target = &mut *buf;
                        async move {
                            let range_offset = range_base + offset;
                            bandwidth.acquire_download(len).await;
                            let started = Instant::now();
                            let read_len = Self::observed_range(
                                client,
                                ReadClass::NativePayload,
                                &object_key_for_read,
                                range_offset,
                                target,
                            )
                            .await
                            .map_err(|e| {
                                anyhow::anyhow!(
                                    "object store range read failed: {object_key_for_read}, {e:?}"
                                )
                            })?;
                            object_metrics.record_get(read_len as u64, started.elapsed());
                            let fetched = Bytes::copy_from_slice(&target[..read_len]);
                            Ok::<_, anyhow::Error>(fetched)
                        }
                    })
                    .await;
                let fetched = fetched
                    .map_err(|e| anyhow::anyhow!("SingleFlight direct range read failed: {e}"))?;

                self.client.read_event(
                    ReadClass::NativePayload,
                    if is_leader {
                        ReadEvent::FetchLeader
                    } else {
                        ReadEvent::SharedResultAfterMiss
                    },
                );
                let total_read = if is_leader {
                    fetched.len()
                } else {
                    let copy_len = fetched.len().min(buf.len());
                    buf[..copy_len].copy_from_slice(&fetched[..copy_len]);
                    copy_len
                };
                tracing::Span::current().record("read_len", total_read);
                self.object_metrics.record_read_range_get();
                self.object_metrics.record_read_page_cache_miss();
                require_complete_read(key, offset, len, total_read)?;
                if is_leader {
                    for page_idx in start_page..=end_page {
                        let page_start = (page_idx - start_page) * page_size;
                        if page_start < fetched.len() {
                            let page_end = (page_start + page_size).min(fetched.len());
                            page_cache
                                .insert(
                                    (key.0, key.1, page_idx as u32),
                                    fetched.slice(page_start..page_end),
                                )
                                .await;
                        }
                    }
                }
                let dense_slice = self.read_fetch_policy == ReadFetchPolicy::Sparse
                    && self.sparse_miss_makes_slice_dense(key.0);
                if self.allow_range_background_prefetch(key, prefetch_sequential)
                    && !self.try_promote_page_cache_to_block_cache(key).await
                    && (allow_range_prefetch || dense_slice)
                {
                    self.prefetch_full_block_background(key, key_str, object_key, layout);
                }
                return Ok(());
            }

            let mut cold_pages: Vec<(usize, Bytes)> = Vec::new();
            let mut page_idx = start_page;
            while page_idx <= end_page {
                if pages[page_idx - start_page].is_some() {
                    page_idx += 1;
                    continue;
                }

                let run_start = page_idx;
                while page_idx < end_page && pages[page_idx + 1 - start_page].is_none() {
                    page_idx += 1;
                }
                let run_end = page_idx;
                let range_key: PageRangeKey = (key, run_start as u32, run_end as u32);
                let object_key = object_key.clone();
                let object_metrics = object_metrics.clone();
                let bandwidth = &self.bandwidth;
                let block_size = self.config.block_size;
                let fetched = self
                    .range_flight
                    .execute(range_key, || async move {
                        let range_start = run_start * page_size;
                        let range_end = ((run_end + 1) * page_size).min(block_size);
                        let range_len = range_end - range_start;
                        let range_offset = range_base + range_start as u64;
                        let mut range_buf = vec![0u8; range_len];

                        bandwidth.acquire_download(range_len).await;
                        let started = Instant::now();
                        let read_len = Self::observed_range(
                            client,
                            ReadClass::NativePayload,
                            &object_key,
                            range_offset,
                            &mut range_buf,
                        )
                        .await
                        .map_err(|e| {
                            anyhow::anyhow!("object store range read failed: {object_key}, {e:?}")
                        })?;
                        object_metrics.record_get(read_len as u64, started.elapsed());
                        range_buf.truncate(read_len);
                        let fetched = Bytes::from(range_buf);
                        Ok::<_, anyhow::Error>(fetched)
                    })
                    .await
                    .map_err(|e| anyhow::anyhow!("SingleFlight range read failed: {e}"))?;

                // A disabled/evicted page cache still gets a correct response
                // from the shared contiguous result.
                for page_idx in run_start..=run_end {
                    let page_start = page_idx * page_size;
                    let page_end = (page_start + page_size).min(self.config.block_size);
                    let local_start = page_start - run_start * page_size;
                    let page_len = page_end - page_start;
                    let page = if local_start < fetched.len() {
                        let local_end = (local_start + page_len).min(fetched.len());
                        let slice = fetched.slice(local_start..local_end);
                        cold_pages.push((page_idx, slice.clone()));
                        slice
                    } else {
                        Bytes::new()
                    };
                    pages[page_idx - start_page] = Some(page);
                }

                page_idx += 1;
            }

            let mut total_read: usize = 0;
            for (page_offset, page_data) in pages.into_iter().enumerate() {
                let page_idx = start_page + page_offset;
                let page_start = page_idx * page_size;
                let Some(page_data) = page_data else {
                    continue;
                };
                let copy_start = if page_idx == start_page {
                    offset as usize - page_start
                } else {
                    0
                };
                let requested_end = if page_idx == end_page {
                    (offset as usize + len).saturating_sub(page_start)
                } else {
                    (page_start + page_size).min(self.config.block_size) - page_start
                };
                let copy_end = requested_end.min(page_data.len());
                if copy_end > copy_start {
                    let copy_len = copy_end - copy_start;
                    let output_start = page_start + copy_start - offset as usize;
                    buf[output_start..output_start + copy_len]
                        .copy_from_slice(&page_data[copy_start..copy_end]);
                    total_read += copy_len;
                }
            }

            tracing::Span::current().record("read_len", total_read);
            if range_missed {
                self.object_metrics.record_read_range_get();
                self.object_metrics.record_read_page_cache_miss();
            } else {
                self.object_metrics.record_read_page_cache_hit();
            }
            require_complete_read(key, offset, len, total_read)?;
            for (page_idx, page) in cold_pages {
                page_cache
                    .insert((key.0, key.1, page_idx as u32), page)
                    .await;
            }
            let dense_slice = range_missed
                && self.read_fetch_policy == ReadFetchPolicy::Sparse
                && self.sparse_miss_makes_slice_dense(key.0);
            if range_missed
                && self.allow_range_background_prefetch(key, prefetch_sequential)
                && !self.try_promote_page_cache_to_block_cache(key).await
                && (allow_range_prefetch || dense_slice)
            {
                self.prefetch_full_block_background(key, key_str, object_key, layout);
            }
            return Ok(());
        }

        // Keep cache publication inside the flight: late arrivals must see
        // either the shared download or its cached result, without a gap.
        tracing::Span::current().record("strategy", "coalesced_full");
        let client = &self.client;
        let object_metrics = self.object_metrics.clone();
        let compression = self.config.compression;

        let block_data = self
            .read_flight
            .execute(key, || async move {
                if let Some(data) = self.block_cache.get_recheck(&key_str).await {
                    return Ok::<_, anyhow::Error>(data);
                }
                let layout = match layout {
                    Some(layout) => layout,
                    // The full response carries its own frame header. A
                    // separate probe would read the same EC frame twice.
                    None if skip_full_read_probe => self
                        .format_cache
                        .get(&key)
                        .await
                        .unwrap_or(ObjectLayout::Versioned(Compression::None)),
                    None => self.resolve_object_layout(key).await?,
                };
                let object_key = Self::object_key_for(key, layout);
                self.bandwidth
                    .acquire_download(self.config.block_size)
                    .await;
                let mut started = Instant::now();
                client.read_event(ReadClass::NativePayload, ReadEvent::FetchLeader);
                let mut fetched = Self::observed_full(
                    client,
                    &object_key,
                    layout,
                    compression,
                    self.config.block_size,
                )
                .await?;
                object_metrics.record_read_full_get();
                if fetched.is_none()
                    && skip_full_read_probe
                    && !self.config.versioned_objects_only
                    && matches!(layout, ObjectLayout::Versioned(_))
                {
                    object_metrics.record_get(0, started.elapsed());
                    started = Instant::now();
                    fetched = Self::observed_full(
                        client,
                        &Self::key_for(key),
                        ObjectLayout::Legacy,
                        compression,
                        self.config.block_size,
                    )
                    .await?;
                    object_metrics.record_read_full_get();
                    self.format_cache.insert(key, ObjectLayout::Legacy).await;
                }
                match fetched {
                    Some((stored, resolved_layout, data)) => {
                        object_metrics.record_get(stored as u64, started.elapsed());
                        if !data.is_empty() {
                            if skip_full_read_probe {
                                self.format_cache.insert(key, resolved_layout).await;
                            }
                            self.block_cache
                                .insert_opportunistic(key_str, data.clone())
                                .await;
                        }
                        Ok::<_, anyhow::Error>(data)
                    }
                    None => {
                        object_metrics.record_get(0, started.elapsed());
                        Ok(Bytes::new())
                    }
                }
            })
            .await
            .map_err(|e| anyhow::anyhow!("SingleFlight read failed: {e}"))?;

        // Each caller validates its own range, including shared short objects.
        let offset_usize = offset as usize;
        let end = offset_usize + len;
        let mut copy_len = 0;
        if offset_usize < block_data.len() {
            let copy_end = end.min(block_data.len());
            copy_len = copy_end - offset_usize;
            buf[..copy_len].copy_from_slice(&block_data.as_ref()[offset_usize..copy_end]);
        }
        tracing::Span::current().record("read_len", copy_len);

        require_complete_read(key, offset, len, copy_len)?;

        Ok(())
    }

    async fn delete_range(&self, key: BlockKey, block_count: u64) -> anyhow::Result<()> {
        if !self.legacy_delete_allowed {
            anyhow::bail!(
                "legacy block deletion is disabled for native-workspace; use private-domain cleanup"
            );
        }
        if let Some((group, _)) = coalesce::decode_id(key.0) {
            let shared = self
                .client
                .typed_full(
                    ReadClass::NativePayload,
                    &coalesce::object_key(group),
                    None,
                    4 << 20,
                    Ok,
                )
                .await?;
            anyhow::ensure!(
                shared.is_none(),
                "shared object deletion requires metadata retirement proof"
            );
        }
        let (chunk_id, block_index) = key;
        let start = block_index;
        let end = start + block_count.as_u32();
        for i in start..end {
            let block_key = (chunk_id, i);
            let versioned_key = Self::versioned_key_for(block_key);
            self.client
                .delete_object(&versioned_key)
                .await
                .map_err(|e| {
                    anyhow::anyhow!("object store delete failed: {versioned_key}, {e:?}")
                })?;
            let legacy_key = Self::key_for(block_key);
            self.client
                .delete_object(&legacy_key)
                .await
                .map_err(|e| anyhow::anyhow!("object store delete failed: {legacy_key}, {e:?}"))?;
            self.format_cache.invalidate(&block_key).await;
            self.object_metrics.record_delete();
        }
        Ok(())
    }

    #[allow(dead_code)]
    async fn cache_block(&self, key: BlockKey, data: &[u8]) -> anyhow::Result<()> {
        let key_str = Self::key_for(key);
        let _ = self.block_cache.insert(&key_str, &data.to_vec()).await;
        Ok(())
    }

    fn cache_counters(&self) -> (Option<Arc<AtomicU64>>, Option<Arc<AtomicU64>>) {
        (
            Some(self.block_cache.cache_hits.clone()),
            Some(self.block_cache.cache_misses.clone()),
        )
    }

    fn begin_read_operation(&self, requested: u64) -> Option<TerminalGuard> {
        Some(self.client.read_observer()?.start(
            Ledger::LogicalOperation,
            self.client.read_context(ReadClass::LogicalRead)?,
            requested,
        ))
    }

    fn object_store_metrics(&self) -> Option<Arc<ObjectStoreMetrics>> {
        Some(self.object_metrics.clone())
    }
}

/// Convenience alias: BlockStore backed by the real S3 backend.
#[allow(dead_code)]
pub type S3BlockStore = ObjectBlockStore<crate::cadapter::s3::S3Backend>;
/// Convenience alias: BlockStore backed by the LocalFs mock backend.
#[allow(dead_code)]
pub type LocalFsBlockStore = ObjectBlockStore<crate::cadapter::localfs::LocalFsBackend>;

#[cfg(test)]
mod framed_write_tests;

#[cfg(test)]
mod read_amplification_tests;

#[cfg(test)]
mod read_policy_tests;

pub(crate) mod working_set;

#[cfg(all(test, feature = "rustfs-ec-block-size-hint"))]
mod read_policy_s3_evidence;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cadapter::client::ObjectClient;
    use crate::cadapter::localfs::LocalFsBackend;
    use crate::chunk::compress::encode_persisted_block;
    use crate::chunk::layout::ChunkLayout;

    #[tokio::test]
    async fn whole_object_download_stays_shared_until_cache_publication() -> anyhow::Result<()> {
        struct ImmediateBackend {
            data: Vec<u8>,
            gets: Arc<AtomicU64>,
        }
        #[async_trait]
        impl ObjectBackend for ImmediateBackend {
            fn prefers_full_object_reads(&self) -> bool {
                true
            }
            async fn get_object(&self, _: &str) -> anyhow::Result<Option<Vec<u8>>> {
                self.gets.fetch_add(1, Ordering::SeqCst);
                Ok(Some(self.data.clone()))
            }
            async fn put_object(&self, _: &str, _: &[u8]) -> anyhow::Result<()> {
                unreachable!()
            }
            async fn get_object_range(
                &self,
                _: &str,
                _: u64,
                _: &mut [u8],
            ) -> anyhow::Result<usize> {
                unreachable!()
            }
            async fn get_etag(&self, _: &str) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn delete_object(&self, _: &str) -> anyhow::Result<()> {
                unreachable!()
            }
        }
        let cache_dir = tempfile::tempdir()?;
        let raw = vec![37; 4096];
        let gets = Arc::new(AtomicU64::new(0));
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(ImmediateBackend {
                data: encode_persisted_block(&raw, Compression::None).to_vec(),
                gets: gets.clone(),
            }),
            ChunksCacheConfig::with_budgets(65536, 0, cache_dir.path().to_path_buf()),
            BlockStoreConfig {
                block_size: 4096,
                compression: Compression::None,
                ..Default::default()
            },
        )
        .await?;
        let key = (700, 0);
        let cache_key = ObjectBlockStore::<ImmediateBackend>::key_for(key);
        // Hold the real cache publication gate, not the object fetch. A caller
        // arriving after download must still share that completed download.
        let gate = store.block_cache.hold_publication(&cache_key).await;
        let mut first = vec![0; 4096];
        let mut second = vec![0; 128];
        let mut leader = Box::pin(store.read_range(key, 0, &mut first));
        assert!(futures::poll!(&mut leader).is_pending());
        assert_eq!(gets.load(Ordering::SeqCst), 1);
        let mut follower = Box::pin(store.read_range(key, 256, &mut second));
        assert!(futures::poll!(&mut follower).is_pending());
        assert_eq!(
            gets.load(Ordering::SeqCst),
            1,
            "cache publication must remain inside the shared download"
        );
        drop(gate);
        let (a, b) = tokio::join!(leader, follower);
        a?;
        b?;
        assert_eq!(first, raw);
        assert_eq!(second, raw[256..384]);
        store.read_range(key, 512, &mut second).await?;
        assert_eq!(gets.load(Ordering::SeqCst), 1);
        // A cached short object must not satisfy a request beyond its end.
        assert!(store.read_range(key, 4090, &mut second).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn whole_object_policy_coalesces_payload_and_header_reads() -> anyhow::Result<()> {
        use std::sync::Mutex;

        struct WholeObjectBackend {
            inner: LocalFsBackend,
            gets: Arc<Mutex<Vec<String>>>,
        }
        #[async_trait]
        impl ObjectBackend for WholeObjectBackend {
            fn prefers_full_object_reads(&self) -> bool {
                true
            }
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.inner.put_object(key, data).await
            }
            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                self.gets.lock().unwrap().push(key.to_owned());
                tokio::task::yield_now().await;
                self.inner.get_object(key).await
            }
            async fn get_object_range(
                &self,
                _: &str,
                _: u64,
                _: &mut [u8],
            ) -> anyhow::Result<usize> {
                anyhow::bail!(
                    "whole-object reads must not issue a separate header or payload Range"
                )
            }
            async fn get_etag(&self, key: &str) -> anyhow::Result<String> {
                self.inner.get_etag(key).await
            }
            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.inner.delete_object(key).await
            }
        }

        let objects = tempfile::tempdir()?;
        let cache = tempfile::tempdir()?;
        let gets = Arc::new(Mutex::new(Vec::new()));
        let backend = WholeObjectBackend {
            inner: LocalFsBackend::new(objects.path()),
            gets: gets.clone(),
        };
        let raw: Vec<u8> = (0..262144).map(|i| (i % 251) as u8).collect();
        for (id, compression) in [
            (1, Compression::None),
            (2, Compression::Lz4),
            (3, Compression::Zstd(1)),
        ] {
            backend
                .put_object(
                    &format!("chunks-v2/{id}/0"),
                    &encode_persisted_block(&raw, compression),
                )
                .await?;
        }
        backend.put_object("chunks/4/0", &raw).await?;
        backend.put_object("chunks-v2/5/0", b"bad").await?;
        backend.put_object("chunks/5/0", &raw).await?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend),
            ChunksCacheConfig::with_budgets(8 * 1024 * 1024, 0, cache.path().to_path_buf()),
            BlockStoreConfig {
                compression: Compression::None,
                ..Default::default()
            },
        )
        .await?;
        for id in 1..=4 {
            let mut first = vec![0; 65536];
            let mut second = vec![0; 65536];
            let (a, b) = tokio::join!(
                store.read_range((id, 0), 0, &mut first),
                store.read_range((id, 0), 65536, &mut second),
            );
            a?;
            b?;
            assert_eq!(first, raw[..65536]);
            assert_eq!(second, raw[65536..131072]);
            store.read_range((id, 0), 131072, &mut first).await?;
            assert_eq!(first, raw[131072..196608]);
        }
        assert_eq!(
            *gets.lock().unwrap(),
            vec![
                "chunks-v2/1/0",
                "chunks-v2/2/0",
                "chunks-v2/3/0",
                "chunks-v2/4/0",
                "chunks/4/0"
            ]
        );
        let mut bad = [0; 1];
        assert!(store.read_range((5, 0), 0, &mut bad).await.is_err());
        assert_eq!(
            gets.lock().unwrap().last().unwrap(),
            "chunks-v2/5/0",
            "invalid frame must not fall back to legacy data"
        );
        Ok(())
    }

    async fn local_object_store(
        object_dir: &Path,
        cache_dir: &Path,
        block_size: usize,
    ) -> ObjectBlockStore<LocalFsBackend> {
        ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir)),
            ChunksCacheConfig::with_budgets(1024 * 1024, 1024 * 1024, cache_dir.to_path_buf()),
            BlockStoreConfig {
                block_size,
                range_read_threshold: 1.0,
                compression: Compression::None,
                populate_write_cache_after_upload: false,
                range_background_prefetch: false,
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn zstd_blocks_above_64_mib_roundtrip_from_object_backend() -> anyhow::Result<()> {
        for block_size in [64 * 1024 * 1024 + 1, 128 * 1024 * 1024] {
            let object_dir = tempfile::tempdir()?;
            let writer_cache = tempfile::tempdir()?;
            let config = BlockStoreConfig {
                block_size,
                compression: Compression::Zstd(3),
                page_cache_capacity: 0,
                populate_write_cache_after_upload: false,
                range_background_prefetch: false,
                ..Default::default()
            };
            let writer = ObjectBlockStore::new_with_configs_async(
                ObjectClient::new(LocalFsBackend::new(object_dir.path())),
                ChunksCacheConfig::with_budgets(0, 0, writer_cache.path().to_path_buf()),
                config,
            )
            .await?;
            let raw = vec![42; block_size];
            writer.write_fresh_range((229, 0), 0, &raw).await?;
            drop(writer);

            // A fresh reader must decode the persisted frame, even for a small
            // read and when the mount's current compression setting is None.
            let reader_cache = tempfile::tempdir()?;
            let reader =
                local_object_store(object_dir.path(), reader_cache.path(), block_size).await;
            let mut output = vec![0; 4096];
            reader
                .read_range((229, 0), (block_size - output.len()) as u64, &mut output)
                .await?;
            assert_eq!(output, raw[block_size - output.len()..]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn native_object_store_full_and_partial_reads_export_real_nonzero_traffic() {
        use crate::cadapter::read_observer::{
            Engine, Ledger, Origin, Phase, ReadContext, ReadObserver,
        };
        let object_dir = tempfile::tempdir().unwrap();
        let writer_cache = tempfile::tempdir().unwrap();
        let raw: Vec<u8> = (0..65536).map(|i| (i % 251) as u8).collect();
        for (index, compression) in [Compression::None, Compression::Zstd(3)]
            .into_iter()
            .enumerate()
        {
            let config = BlockStoreConfig {
                block_size: raw.len(),
                page_cache_capacity: 0,
                range_background_prefetch: false,
                populate_write_cache_after_upload: false,
                compression,
                ..BlockStoreConfig::default()
            };
            let writer = ObjectBlockStore::new_with_configs_async(
                ObjectClient::new(LocalFsBackend::new(object_dir.path())),
                ChunksCacheConfig::with_budgets(0, 0, writer_cache.path().to_path_buf()),
                config.clone(),
            )
            .await
            .unwrap();
            writer
                .write_fresh_range((index as u64 + 1, 0), 0, &raw)
                .await
                .unwrap();
            for (offset, length) in [(13u64, 71usize), (0, raw.len())] {
                let reader_cache = tempfile::tempdir().unwrap();
                let observer = Arc::new(ReadObserver::default());
                let client = ObjectClient::new(LocalFsBackend::new(object_dir.path()))
                    .with_read_observer(
                        observer.clone(),
                        Engine::Native,
                        Phase::Runtime,
                        Origin::Demand,
                    );
                let reader = ObjectBlockStore::new_with_configs_async(
                    client,
                    ChunksCacheConfig::with_budgets(0, 0, reader_cache.path().to_path_buf()),
                    config.clone(),
                )
                .await
                .unwrap();
                let operation = reader.begin_read_operation(length as u64).unwrap();
                let mut output = vec![0; length];
                reader
                    .read_range((index as u64 + 1, 0), offset, &mut output)
                    .await
                    .unwrap();
                assert_eq!(&output, &raw[offset as usize..offset as usize + length]);
                operation.deliver(length as u64);
                let snapshot = observer.snapshot();
                for class in [ReadClass::NativeIndex, ReadClass::NativePayload] {
                    let context = ReadContext {
                        engine: Engine::Native,
                        phase: Phase::Runtime,
                        class,
                        origin: Origin::Demand,
                    };
                    let row = &snapshot.rows[&(Ledger::BackendBody, context)];
                    assert!(
                        row.received > 0,
                        "native {class:?} traffic was silently zero"
                    );
                    assert!(row.conserved());
                }
                let context = ReadContext {
                    engine: Engine::Native,
                    phase: Phase::Runtime,
                    class: ReadClass::LogicalRead,
                    origin: Origin::Demand,
                };
                let logical = &snapshot.rows[&(Ledger::LogicalOperation, context)];
                assert_eq!(logical.logical_delivered, length as u64);
                assert_eq!(
                    (logical.success, logical.failed, logical.cancelled),
                    (1, 0, 0)
                );
                assert!(logical.conserved());
            }
        }
    }

    #[test]
    fn block_store_config_allows_disabled_page_cache() {
        let mut config = BlockStoreConfig::default();
        assert_eq!(config.page_size, DEFAULT_PAGE_SIZE);
        assert_eq!(config.page_cache_capacity, DEFAULT_PAGE_CAPACITY);
        config.page_cache_capacity = 0;
        config.validate().unwrap();
    }

    #[tokio::test]
    async fn native_prefetch_full_fetch_and_decode_keep_prefetch_origin() {
        use crate::cadapter::read_observer::{Engine, Ledger, Phase, ReadContext, ReadObserver};
        let directory = tempfile::tempdir().unwrap();
        let backend = LocalFsBackend::new(directory.path());
        let raw = b"native prefetch origin";
        let bytes = encode_persisted_block(raw, Compression::Zstd(3));
        backend.put_object("prefetch", &bytes).await.unwrap();
        let observer = Arc::new(ReadObserver::default());
        let client = ObjectClient::new(backend).with_read_observer(
            observer.clone(),
            Engine::Native,
            Phase::Runtime,
            Origin::Demand,
        );
        let (_, decoded) = ObjectBlockStore::<LocalFsBackend>::observed_full_from(
            &client,
            "prefetch",
            ObjectLayout::Versioned(Compression::Zstd(3)),
            Compression::Zstd(3),
            4096,
            Origin::Prefetch,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(decoded.as_ref(), raw);
        let context = ReadContext {
            engine: Engine::Native,
            phase: Phase::Runtime,
            class: ReadClass::NativePayload,
            origin: Origin::Prefetch,
        };
        let snapshot = observer.snapshot();
        assert_eq!(snapshot.rows[&(Ledger::BackendBody, context)].success, 1);
        assert_eq!(snapshot.rows[&(Ledger::ValidatedFetch, context)].success, 1);
        assert!(snapshot.work.contains_key(&(context, ReadWork::Decode)));
        let demand = ReadContext {
            origin: Origin::Demand,
            ..context
        };
        assert!(!snapshot.rows.contains_key(&(Ledger::BackendBody, demand)));
        assert!(!snapshot.work.contains_key(&(demand, ReadWork::Decode)));
    }

    fn assert_incomplete_read(
        error: &anyhow::Error,
        key: BlockKey,
        offset: u64,
        expected: usize,
        actual: usize,
    ) {
        let error = error
            .downcast_ref::<IncompleteBlockRead>()
            .expect("read must return a typed incomplete-block error");
        assert_eq!(error.slice_id, key.0);
        assert_eq!(error.block_index, key.1);
        assert_eq!(error.offset, offset);
        assert_eq!(error.expected, expected);
        assert_eq!(error.actual, actual);
    }

    #[tokio::test]
    async fn missing_and_truncated_referenced_blocks_fail_exact_reads() {
        const BLOCK_SIZE: usize = 4096;
        let object_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let store = local_object_store(object_dir.path(), cache_dir.path(), BLOCK_SIZE).await;

        let mut full = vec![0u8; BLOCK_SIZE];
        let missing_full = store.read_range((600, 0), 0, &mut full).await.unwrap_err();
        assert_incomplete_read(&missing_full, (600, 0), 0, BLOCK_SIZE, 0);

        let mut range = [0u8; 32];
        let missing_range = store
            .read_range((601, 0), 2048, &mut range)
            .await
            .unwrap_err();
        assert_incomplete_read(&missing_range, (601, 0), 2048, range.len(), 0);

        for slice_id in [602, 603] {
            let object_path =
                object_dir
                    .path()
                    .join(ObjectBlockStore::<LocalFsBackend>::versioned_key_for((
                        slice_id, 0,
                    )));
            tokio::fs::create_dir_all(object_path.parent().unwrap())
                .await
                .unwrap();
            let mut framed = encode_persisted_block(&vec![7u8; BLOCK_SIZE], Compression::None);
            framed.truncate(PERSISTED_HEADER_LEN + 1024);
            tokio::fs::write(object_path, framed).await.unwrap();
        }

        full.fill(0);
        let truncated_full = store.read_range((602, 0), 0, &mut full).await.unwrap_err();
        assert_incomplete_read(&truncated_full, (602, 0), 0, BLOCK_SIZE, 1024);

        range.fill(0);
        let truncated_range = store
            .read_range((603, 0), 2048, &mut range)
            .await
            .unwrap_err();
        assert_incomplete_read(&truncated_range, (603, 0), 2048, range.len(), 0);
        assert!(
            store.page_cache.get(&(603, 0, 0)).await.is_none(),
            "a short object-store response must not enter the page cache"
        );
    }

    #[tokio::test]
    async fn valid_short_tail_block_still_serves_covered_ranges() {
        const BLOCK_SIZE: usize = 4096;
        let object_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let store = local_object_store(object_dir.path(), cache_dir.path(), BLOCK_SIZE).await;
        let data = vec![9u8; 1024];

        for slice_id in [604, 605] {
            let object_path =
                object_dir
                    .path()
                    .join(ObjectBlockStore::<LocalFsBackend>::versioned_key_for((
                        slice_id, 0,
                    )));
            tokio::fs::create_dir_all(object_path.parent().unwrap())
                .await
                .unwrap();
            tokio::fs::write(
                object_path,
                encode_persisted_block(&data, Compression::None),
            )
            .await
            .unwrap();
        }

        let mut full_tail = vec![0u8; data.len()];
        store.read_range((604, 0), 0, &mut full_tail).await.unwrap();
        assert_eq!(full_tail, data);

        let mut tail_range = [0u8; 24];
        store
            .read_range((605, 0), 1000, &mut tail_range)
            .await
            .unwrap();
        assert_eq!(tail_range, [9u8; 24]);

        let ops_after_cold = store.object_metrics.snapshot().get_ops;
        let mut warm_tail = [0u8; 24];
        assert!(
            store
                .try_read_cached_range((605, 0), 1000, &mut warm_tail)
                .await
        );
        assert_eq!(warm_tail, [9u8; 24]);
        assert_eq!(store.object_metrics.snapshot().get_ops, ops_after_cold);
    }

    #[tokio::test]
    async fn coalesced_cold_header_range_serves_uncompressed_in_one_get_and_falls_back_safely() {
        let object_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(8 << 20, 0, cache_dir.path().to_path_buf()),
            BlockStoreConfig {
                compression: Compression::None,
                range_background_prefetch: false,
                coalesce_cold_header_range: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let uncompressed = vec![42u8; 3000];
        let p1 = object_dir
            .path()
            .join(ObjectBlockStore::<LocalFsBackend>::versioned_key_for((
                701, 0,
            )));
        tokio::fs::create_dir_all(p1.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(
            &p1,
            encode_persisted_block(&uncompressed, Compression::None),
        )
        .await
        .unwrap();

        let mut out = vec![0u8; 1024];
        store.read_range((701, 0), 0, &mut out).await.unwrap();
        assert_eq!(out, vec![42u8; 1024]);
        assert_eq!(
            store.object_metrics.snapshot().get_ops,
            1,
            "cold uncompressed small read must issue a single range GET"
        );
        let mut out_warm = vec![0u8; 512];
        store
            .read_range((701, 0), 2048, &mut out_warm)
            .await
            .unwrap();
        assert_eq!(out_warm, vec![42u8; 512]);
        assert_eq!(
            store.object_metrics.snapshot().get_ops,
            1,
            "second read within cached short page must avoid object storage"
        );

        let compressed = vec![55u8; 8192];
        let p2 = object_dir
            .path()
            .join(ObjectBlockStore::<LocalFsBackend>::versioned_key_for((
                702, 0,
            )));
        tokio::fs::create_dir_all(p2.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&p2, encode_persisted_block(&compressed, Compression::Lz4))
            .await
            .unwrap();
        let mut out_lz4 = vec![0u8; 1024];
        store.read_range((702, 0), 0, &mut out_lz4).await.unwrap();
        assert_eq!(out_lz4, vec![55u8; 1024]);
    }

    #[tokio::test]
    async fn test_localfs_block_store_put_get() {
        let tmp = tempfile::tempdir().unwrap();
        let client = ObjectClient::new(LocalFsBackend::new(tmp.path()));
        let store = ObjectBlockStore::new_async(client).await.unwrap();
        let layout = ChunkLayout::default();

        let data = vec![7u8; layout.block_size as usize / 2];
        store
            .write_fresh_range((42, 3), (layout.block_size / 4) as u64, &data)
            .await
            .unwrap();

        let mut out = vec![0u8; data.len()];
        store
            .read_range((42, 3), (layout.block_size / 4) as u64, &mut out)
            .await
            .unwrap();
        assert_eq!(out, data);
    }

    #[tokio::test]
    async fn test_versioned_raw_magic_survives_none_remount() {
        let object_dir = tempfile::tempdir().unwrap();
        let writer_cache_dir = tempfile::tempdir().unwrap();
        let reader_cache_dir = tempfile::tempdir().unwrap();
        let raw = Bytes::from_static(b"SF\x00\x00payload that must remain byte-for-byte intact");
        let config = BlockStoreConfig {
            block_size: raw.len(),
            compression: Compression::None,
            range_background_prefetch: false,
            ..Default::default()
        };

        let writer = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(
                1024 * 1024,
                1024 * 1024,
                writer_cache_dir.path().to_path_buf(),
            ),
            config.clone(),
        )
        .await
        .unwrap();
        writer.write_fresh_range((314, 0), 0, &raw).await.unwrap();

        let reader = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(
                1024 * 1024,
                1024 * 1024,
                reader_cache_dir.path().to_path_buf(),
            ),
            config,
        )
        .await
        .unwrap();
        let mut actual = vec![0u8; raw.len()];
        reader.read_range((314, 0), 0, &mut actual).await.unwrap();

        assert_eq!(actual, raw);
        assert!(object_dir.path().join("chunks-v2/314/0").exists());
        assert!(!object_dir.path().join("chunks/314/0").exists());
    }

    #[tokio::test]
    async fn test_legacy_raw_magic_survives_none_read() {
        let object_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let raw = b"SF\x00\x00legacy bytes must remain byte-for-byte intact";
        let legacy_path = object_dir.path().join("chunks/316/0");
        tokio::fs::create_dir_all(legacy_path.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&legacy_path, raw).await.unwrap();

        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(
                1024 * 1024,
                1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: raw.len(),
                compression: Compression::None,
                range_background_prefetch: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let mut actual = vec![0u8; raw.len()];
        store.read_range((316, 0), 0, &mut actual).await.unwrap();
        assert_eq!(actual, raw);
    }

    #[tokio::test]
    async fn test_page_cache_hit_does_not_reprobe_evicted_layout() {
        let object_dir = tempfile::tempdir().unwrap();
        let writer_cache_dir = tempfile::tempdir().unwrap();
        let reader_cache_dir = tempfile::tempdir().unwrap();
        let raw = Bytes::from_static(b"SF\x00\x00page-cache-must-not-need-the-object-store");
        let config = BlockStoreConfig {
            block_size: raw.len(),
            range_read_threshold: 1.0,
            compression: Compression::None,
            range_background_prefetch: false,
            ..Default::default()
        };

        let writer = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(
                1024 * 1024,
                1024 * 1024,
                writer_cache_dir.path().to_path_buf(),
            ),
            config.clone(),
        )
        .await
        .unwrap();
        writer.write_fresh_range((315, 0), 0, &raw).await.unwrap();

        let reader = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(LocalFsBackend::new(object_dir.path())),
            ChunksCacheConfig::with_budgets(
                1024 * 1024,
                1024 * 1024,
                reader_cache_dir.path().to_path_buf(),
            ),
            config,
        )
        .await
        .unwrap();
        let mut first = [0u8; 8];
        reader.read_range((315, 0), 4, &mut first).await.unwrap();
        assert_eq!(&first[..], &raw[4..12]);

        tokio::fs::remove_file(object_dir.path().join("chunks-v2/315/0"))
            .await
            .unwrap();
        reader.format_cache.invalidate(&(315, 0)).await;

        let mut second = [0u8; 8];
        reader.read_range((315, 0), 4, &mut second).await.unwrap();
        assert_eq!(&second[..], &raw[4..12]);
    }

    #[tokio::test]
    async fn test_cache_effectiveness() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let client = ObjectClient::new(LocalFsBackend::new(tmp.path()));
        let store = ObjectBlockStore::new_async(client)
            .await
            .map_err(io::Error::other)?;
        let layout = ChunkLayout::default();
        let data = vec![7u8; layout.block_size as usize / 2];
        store
            .write_fresh_range((42, 3), (layout.block_size / 4) as u64, &data)
            .await
            .unwrap();
        // First read should miss the cache.
        let mut data1 = vec![0u8; data.len()];
        store
            .read_range((42, 3), (layout.block_size / 4) as u64, &mut data1)
            .await
            .unwrap();

        // Second read of the same data should hit the cache.
        let mut data2 = vec![0u8; data.len()];
        store
            .read_range((42, 3), (layout.block_size / 4) as u64, &mut data2)
            .await
            .unwrap();
        assert_eq!(data1, data2);

        Ok(())
    }

    #[tokio::test]
    async fn test_intelligent_read_strategy() -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use futures::future;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };
        use tokio::time::{Duration, sleep};

        #[derive(Debug, Clone)]
        struct MockStats {
            get_object_calls: usize,
            get_object_range_calls: usize,
        }

        #[derive(Clone)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            stats: Arc<Mutex<MockStats>>,
        }

        impl MockBackend {
            fn new() -> Self {
                let mut data = HashMap::new();
                // Create a 4MB block with known pattern
                let block_data: Vec<u8> = (0..4_194_304).map(|i| (i % 256) as u8).collect();
                data.insert("chunks/42/3".to_string(), block_data.clone());
                data.insert("chunks/42/4".to_string(), block_data.clone());
                data.insert("chunks/42/5".to_string(), block_data);

                Self {
                    data: Arc::new(Mutex::new(data)),
                    stats: Arc::new(Mutex::new(MockStats {
                        get_object_calls: 0,
                        get_object_range_calls: 0,
                    })),
                }
            }

            fn get_stats(&self) -> MockStats {
                self.stats.lock().unwrap().clone()
            }

            fn reset_stats(&self) {
                let mut stats = self.stats.lock().unwrap();
                stats.get_object_calls = 0;
                stats.get_object_range_calls = 0;
            }
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                // Simulate some latency so SingleFlight can coalesce concurrent requests
                sleep(Duration::from_millis(10)).await;
                self.stats.lock().unwrap().get_object_calls += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                self.stats.lock().unwrap().get_object_range_calls += 1;
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        Ok(copy_len)
                    } else {
                        Ok(0)
                    }
                } else {
                    Ok(0)
                }
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        // Test small range uses direct read
        let backend = MockBackend::new();
        let client = ObjectClient::new(backend.clone());
        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25, // 1MB threshold
            compression: Compression::None,
            ..Default::default()
        };
        let cache_dir = tempfile::tempdir()?;
        let store = Arc::new(
            ObjectBlockStore::new_with_configs_async(
                client,
                ChunksCacheConfig::with_budgets(
                    16 * 1024 * 1024,
                    16 * 1024 * 1024,
                    cache_dir.path().to_path_buf(),
                ),
                config,
            )
            .await?,
        );

        backend.reset_stats();

        // Small read at block start should use the byte-addressable range path.
        // This is important for workloads made of many small files where each
        // read begins at offset zero.
        let mut small_buf = vec![0u8; 512 * 1024];
        store.read_range((42, 3), 0, &mut small_buf).await?;

        // Account for this read's asynchronous prefetch before resetting the
        // counters; otherwise its completion can be charged to the cache hit.
        for _ in 0..200 {
            if backend.get_stats().get_object_calls >= 1 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        let stats = backend.get_stats();
        assert_eq!(
            stats.get_object_calls, 1,
            "Small read at block start should issue one background full read"
        );
        assert_eq!(
            stats.get_object_range_calls, 2,
            "A cold legacy block probes the versioned namespace then fetches one range"
        );

        // Same read again should use cached data or the existing prefetch.
        backend.reset_stats();
        let mut small_buf2 = vec![0u8; 512 * 1024];
        store.read_range((42, 3), 0, &mut small_buf2).await?;
        assert_eq!(small_buf, small_buf2);

        let stats = backend.get_stats();
        assert_eq!(
            stats.get_object_range_calls, 0,
            "Re-read of same range should hit page cache (no new range reads)"
        );
        assert_eq!(
            stats.get_object_calls, 0,
            "Re-read should not issue a full block read"
        );

        // Non-zero small read still uses the page range path.
        backend.reset_stats();
        let mut range_buf = vec![0u8; 512 * 1024];
        store.read_range((42, 4), 64 * 1024, &mut range_buf).await?;

        let stats = backend.get_stats();
        let snapshot = store
            .object_store_metrics()
            .expect("ObjectBlockStore exposes object metrics")
            .snapshot();
        assert_eq!(
            snapshot.read_range_gets, 2,
            "Both small reads should record one range-read strategy event"
        );
        assert_eq!(
            snapshot.read_page_cache_misses, 2,
            "Both small reads should record one page-cache miss event per request"
        );
        assert_eq!(
            snapshot.read_background_prefetches, 2,
            "Each range miss should schedule one background full-block prefetch"
        );
        assert_eq!(
            stats.get_object_range_calls, 2,
            "Non-zero 512KB read should probe the format then fetch one contiguous range"
        );
        for _ in 0..200 {
            if backend.get_stats().get_object_calls >= 1 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            backend.get_stats().get_object_calls,
            1,
            "The second cold range miss should trigger one background full-block prefetch"
        );

        let disabled_backend = MockBackend::new();
        let disabled_client = ObjectClient::new(disabled_backend.clone());
        let disabled_config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            range_background_prefetch: false,
            ..Default::default()
        };
        let disabled_cache_dir = tempfile::tempdir()?;
        let disabled_store = ObjectBlockStore::new_with_configs_async(
            disabled_client,
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                disabled_cache_dir.path().to_path_buf(),
            ),
            disabled_config,
        )
        .await?;

        let mut disabled_range_buf = vec![0u8; 512 * 1024];
        disabled_store
            .read_range((42, 4), 64 * 1024, &mut disabled_range_buf)
            .await?;
        sleep(Duration::from_millis(50)).await;

        let disabled_stats = disabled_backend.get_stats();
        let disabled_snapshot = disabled_store
            .object_store_metrics()
            .expect("ObjectBlockStore exposes object metrics")
            .snapshot();
        assert_eq!(
            disabled_stats.get_object_range_calls, 2,
            "Disabled background prefetch should probe the format then serve one contiguous range"
        );
        assert_eq!(
            disabled_stats.get_object_calls, 0,
            "Disabled background prefetch should not issue a full-object GET"
        );
        assert_eq!(
            disabled_snapshot.read_background_prefetches, 0,
            "Disabled background prefetch should not schedule prefetch work"
        );

        backend.reset_stats();

        // Large read (2MB > 1MB threshold) — should use full block read.
        let mut large_buf = vec![0u8; 2 * 1024 * 1024];
        store.read_range((42, 5), 0, &mut large_buf).await?;

        let stats = backend.get_stats();
        assert_eq!(stats.get_object_calls, 1, "Large read should use full read");
        assert_eq!(
            stats.get_object_range_calls, 1,
            "Large read should probe the versioned layout before its full read"
        );

        // Concurrent large reads for a DIFFERENT (uncached) block should
        // coalesce to a single backend call via SingleFlight.
        backend.reset_stats();
        let handles: Vec<_> = (0..5)
            .map(|_| {
                let store = store.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 2 * 1024 * 1024];
                    store.read_range((99, 1), 0, &mut buf).await
                })
            })
            .collect();

        future::try_join_all(handles).await?;

        let stats = backend.get_stats();
        assert_eq!(
            stats.get_object_calls, 1,
            "Concurrent reads should coalesce to 1 call"
        );
        assert_eq!(
            stats.get_object_range_calls, 1,
            "Concurrent full reads should share one versioned-layout probe",
        );

        // A packed snapshot already commits its data references to the
        // framed namespace.  That contract should remove the legacy probe and
        // leave one range request for a cold uncompressed block.
        let versioned_block = vec![0x3c_u8; 4 * 1024 * 1024];
        backend.data.lock().unwrap().insert(
            "chunks-v2/100/0".to_string(),
            encode_persisted_block(&versioned_block, Compression::None).to_vec(),
        );
        let versioned_cache_dir = tempfile::tempdir()?;
        let versioned_store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(0, 0, versioned_cache_dir.path().to_path_buf()),
            BlockStoreConfig {
                block_size: 4 * 1024 * 1024,
                range_read_threshold: 0.25,
                compression: Compression::None,
                page_cache_capacity: 0,
                range_background_prefetch: false,
                versioned_objects_only: true,
                versioned_objects_uncompressed: true,
                ..Default::default()
            },
        )
        .await?;
        backend.reset_stats();
        let mut versioned_out = vec![0u8; 512 * 1024];
        versioned_store
            .read_range((100, 0), 0, &mut versioned_out)
            .await?;
        assert_eq!(versioned_out, vec![0x3c_u8; 512 * 1024]);
        let versioned_stats = backend.get_stats();
        assert_eq!(
            versioned_stats.get_object_range_calls, 1,
            "packed framed reads should not issue a separate namespace probe"
        );
        assert_eq!(
            versioned_stats.get_object_calls, 0,
            "an uncompressed packed range should not fall back to a full GET"
        );

        // Without the manifest capability bit, a framed compressed object
        // must use a full GET so its actual header selects the decoder.  The
        // packed namespace optimization must never turn this into a range
        // read of compressed bytes.
        backend.data.lock().unwrap().insert(
            "chunks-v2/101/0".to_string(),
            encode_persisted_block(&versioned_block, Compression::Lz4).to_vec(),
        );
        let conservative_cache_dir = tempfile::tempdir()?;
        let conservative_store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(0, 0, conservative_cache_dir.path().to_path_buf()),
            BlockStoreConfig {
                block_size: 4 * 1024 * 1024,
                range_read_threshold: 0.25,
                compression: Compression::None,
                page_cache_capacity: 0,
                range_background_prefetch: false,
                versioned_objects_only: true,
                versioned_objects_uncompressed: false,
                ..Default::default()
            },
        )
        .await?;
        backend.reset_stats();
        let mut conservative_out = vec![0u8; 512 * 1024];
        conservative_store
            .read_range((101, 0), 0, &mut conservative_out)
            .await?;
        assert_eq!(conservative_out, vec![0x3c_u8; 512 * 1024]);
        let conservative_stats = backend.get_stats();
        assert_eq!(
            conservative_stats.get_object_range_calls, 0,
            "compressed packed blocks without a capability bit must avoid range reads"
        );
        assert_eq!(
            conservative_stats.get_object_calls, 1,
            "compressed packed blocks should be decoded from one full GET"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_compressed_full_read_populates_only_block_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use crate::chunk::compress::{Compression, compress};
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<Mutex<usize>>,
            get_object_range_calls: Arc<Mutex<usize>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                *self.get_object_range_calls.lock().unwrap() += 1;
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let raw = vec![0u8; 4 * 1024 * 1024];
        let stored = compress(&raw, Compression::Lz4).into_owned();
        assert!(stored.len() < raw.len() / 8);
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/7/0".to_string(), stored);

        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::Lz4,
            ..Default::default()
        };
        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            config,
        )
        .await?;

        let mut out = vec![1u8; 512 * 1024];
        store.read_range((7, 0), 2 * 1024 * 1024, &mut out).await?;

        assert_eq!(out, vec![0u8; 512 * 1024]);
        assert_eq!(*backend.get_object_calls.lock().unwrap(), 1);
        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            1,
            "a versioned-namespace probe precedes the legacy full-object read"
        );
        assert!(
            store.page_cache.get(&(7, 0, 32)).await.is_none(),
            "full-block reads already populate block_cache, so duplicating the decompressed block into page_cache only adds copy/cache overhead"
        );

        *backend.get_object_calls.lock().unwrap() = 0;
        *backend.get_object_range_calls.lock().unwrap() = 0;
        let mut cached = vec![1u8; 128 * 1024];
        store.read_range((7, 0), 64 * 1024, &mut cached).await?;
        assert_eq!(cached, vec![0u8; 128 * 1024]);
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            0,
            "subsequent reads should hit block_cache without another full GET"
        );
        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            0,
            "subsequent reads should hit block_cache without range GETs"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_remount_without_compression_decodes_persisted_compressed_block()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use crate::chunk::compress::Compression;
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            full_gets: Arc<Mutex<usize>>,
            range_gets: Arc<Mutex<usize>>,
            max_range_bytes: Arc<Mutex<Option<usize>>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.full_gets.lock().unwrap() += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                *self.range_gets.lock().unwrap() += 1;
                let objects = self.data.lock().unwrap();
                let Some(data) = objects.get(key) else {
                    return Ok(0);
                };
                let offset = offset as usize;
                if offset >= data.len() {
                    return Ok(0);
                }
                let mut len = (data.len() - offset).min(buf.len());
                if let Some(max_range_bytes) = *self.max_range_bytes.lock().unwrap() {
                    len = len.min(max_range_bytes);
                }
                buf[..len].copy_from_slice(&data[offset..offset + len]);
                Ok(len)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test-etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let raw: Vec<u8> = (0..(256 * 1024)).map(|index| (index % 16) as u8).collect();
        let write_cache_dir = tempfile::tempdir()?;
        let writer = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                write_cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: raw.len(),
                compression: Compression::Lz4,
                range_background_prefetch: false,
                ..Default::default()
            },
        )
        .await?;
        writer.write_fresh_range((17, 0), 0, &raw).await?;

        // ObjectBackend permits a partial range result. The versioned header
        // must be collected completely instead of caching this first fragment
        // as a raw-object classification.
        *backend.max_range_bytes.lock().unwrap() = Some(2);

        // Simulate a remount whose current write setting is none after this
        // block was committed with LZ4.
        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: raw.len(),
                compression: Compression::None,
                range_background_prefetch: false,
                ..Default::default()
            },
        )
        .await?;

        let offset = 16 * 1024;
        let mut actual = vec![0xa5; 4096];
        store
            .read_range((17, 0), offset as u64, &mut actual)
            .await?;

        assert_eq!(actual, raw[offset..offset + actual.len()]);
        assert_eq!(*backend.full_gets.lock().unwrap(), 1);
        assert_eq!(
            *backend.range_gets.lock().unwrap(),
            2,
            "the short versioned-header reads must be completed before the full-object read"
        );
        Ok(())
    }

    #[test]
    fn sibling_upload_failure_does_not_orphan_pending_disk_publication() {
        fn cache_files(dir: &Path) -> Vec<std::fs::DirEntry> {
            let mut files = Vec::new();
            for entry in std::fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    files.extend(cache_files(&entry.path()));
                } else {
                    files.push(entry);
                }
            }
            files
        }

        struct FailSecondUpload;
        #[async_trait]
        impl ObjectBackend for FailSecondUpload {
            async fn put_object(&self, key: &str, _: &[u8]) -> anyhow::Result<()> {
                anyhow::ensure!(!key.ends_with("/1"), "injected sibling upload failure");
                Ok(())
            }
            async fn get_object(&self, _: &str) -> anyhow::Result<Option<Vec<u8>>> {
                unreachable!()
            }
            async fn get_object_range(
                &self,
                _: &str,
                _: u64,
                _: &mut [u8],
            ) -> anyhow::Result<usize> {
                unreachable!()
            }
            async fn get_etag(&self, _: &str) -> anyhow::Result<String> {
                unreachable!()
            }
            async fn delete_object(&self, _: &str) -> anyhow::Result<()> {
                unreachable!()
            }
        }

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(1)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(
                ObjectBlockStore::new_with_configs_async(
                    ObjectClient::new(FailSecondUpload),
                    ChunksCacheConfig::with_budgets(0, 16 * 1024 * 1024, dir.path().to_path_buf()),
                    BlockStoreConfig {
                        block_size: 4096,
                        compression: Compression::None,
                        persist_write_cache_after_upload: true,
                        ..Default::default()
                    },
                )
                .await
                .unwrap(),
            );
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                ready_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            ready_rx.await.unwrap();

            let mut uploads = tokio::task::JoinSet::new();
            let successful = store.clone();
            uploads.spawn(async move {
                successful
                    .write_fresh_range((700, 0), 0, &vec![42; 4096])
                    .await
            });
            tokio::time::timeout(Duration::from_secs(2), async {
                while store.block_cache.stats().disk_bytes == 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("successful upload must reach disk-cache persistence");

            // The hot-cache insertion has finished and the disk writer is
            // blocked. Hold publication, then allow its temporary file to finish.
            let key = ObjectBlockStore::<FailSecondUpload>::key_for((700, 0));
            let gate = store.block_cache.hold_publication(&key).await;
            release_tx.send(()).unwrap();
            blocker.await.unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    if cache_files(dir.path()).into_iter().any(|entry| {
                        entry.file_name().to_string_lossy().ends_with(".tmp")
                            && entry.metadata().unwrap().len()
                                == store.block_cache.stats().disk_bytes
                    }) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("temporary file must finish before cancelling publication");

            let failing = store.clone();
            uploads
                .spawn(async move { failing.write_fresh_range((700, 1), 0, &vec![7; 4096]).await });
            let failure = uploads.join_next().await.unwrap().unwrap().unwrap_err();
            assert!(
                failure
                    .to_string()
                    .contains("injected sibling upload failure")
            );
            uploads.abort_all();
            assert!(
                uploads
                    .join_next()
                    .await
                    .unwrap()
                    .unwrap_err()
                    .is_cancelled()
            );
            drop(gate);

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let entries = cache_files(dir.path());
                    if entries.len() == 1
                        && !entries[0].file_name().to_string_lossy().ends_with(".tmp")
                    {
                        assert_eq!(
                            store.block_cache.stats().disk_bytes,
                            entries[0].metadata().unwrap().len()
                        );
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("cancelled upload must finish cache publication without leaking its temp file");
            assert_eq!(
                store.block_cache.get(&key).await,
                Some(Bytes::from(vec![42; 4096]))
            );
        });
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_write_fresh_range_write_cache_population_is_configurable()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<Mutex<u64>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let default_cache_dir = tempfile::tempdir()?;
        let block_size = 128 * 1024;
        let default_store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(MockBackend::default()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                default_cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size,
                compression: Compression::None,
                ..Default::default()
            },
        )
        .await?;

        let data = vec![3u8; block_size / 2];
        default_store.write_fresh_range((122, 0), 0, &data).await?;
        assert_eq!(
            default_store.block_cache.stats().write_hot_entries,
            1,
            "partial-block uploads should populate the recent-write hot tier by default"
        );
        assert!(
            !default_store
                .block_cache
                .is_disk_cached("chunks/122/0")
                .await,
            "default upload-time read cache population should not persist blocks to disk"
        );

        let mut out = vec![0u8; data.len()];
        default_store.read_range((122, 0), 0, &mut out).await?;
        assert_eq!(
            out, data,
            "default upload-time read cache population must preserve read-after-write"
        );

        let large_data = vec![5u8; block_size];
        default_store
            .write_fresh_range((122, 1), 0, &large_data)
            .await?;
        assert_eq!(
            default_store.block_cache.stats().write_hot_entries,
            2,
            "full-block-sized writes should populate the upload-time recent-write hot tier"
        );
        let mut large_out = vec![0u8; large_data.len()];
        default_store
            .read_range((122, 1), 0, &mut large_out)
            .await?;
        assert_eq!(large_out, large_data);

        let disabled_cache_dir = tempfile::tempdir()?;
        let disabled_store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(MockBackend::default()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                disabled_cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size,
                compression: Compression::None,
                populate_write_cache_after_upload: false,
                ..Default::default()
            },
        )
        .await?;

        disabled_store.write_fresh_range((123, 0), 0, &data).await?;

        assert_eq!(
            disabled_store.block_cache.stats().write_hot_entries,
            0,
            "write_fresh_range should skip upload-time read cache population when disabled"
        );

        let backend = MockBackend::default();
        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size,
                compression: Compression::None,
                populate_write_cache_after_upload: true,
                persist_write_cache_after_upload: true,
                persistent_slice_cache_dir: Some(cache_dir.path().to_path_buf()),
                ..Default::default()
            },
        )
        .await?;

        store.write_fresh_range((123, 0), 0, &large_data).await?;

        assert_eq!(
            store.block_cache.stats().write_hot_entries,
            1,
            "write_fresh_range should synchronously populate the recent-write hot tier before returning"
        );
        assert_eq!(
            store.block_cache.get(&"chunks/123/0".to_string()).await,
            Some(large_data.clone().into())
        );
        assert!(
            store.block_cache.is_disk_cached("chunks/123/0").await,
            "explicit disk persistence must complete before the upload path returns"
        );

        let remounted_store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size,
                compression: Compression::None,
                populate_write_cache_after_upload: true,
                persist_write_cache_after_upload: true,
                persistent_slice_cache_dir: Some(cache_dir.path().to_path_buf()),
                ..Default::default()
            },
        )
        .await?;
        let mut remounted_out = vec![0u8; large_data.len()];
        remounted_store
            .read_range((123, 0), 0, &mut remounted_out)
            .await?;
        assert_eq!(remounted_out, large_data);
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            0,
            "a remounted store must serve persisted uploaded blocks without an object GET"
        );

        let promoted_slice = persistent_slice_cache_path(cache_dir.path(), 124);
        tokio::fs::write(&promoted_slice, &large_data).await?;
        let mut promoted_out = vec![0u8; large_data.len()];
        remounted_store
            .read_range((124, 0), 0, &mut promoted_out)
            .await?;
        assert_eq!(promoted_out, large_data);
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            0,
            "a remounted store must serve a promoted writeback slice without an object GET"
        );

        tokio::fs::remove_file(&promoted_slice).await?;
        promoted_out.fill(0);
        remounted_store
            .read_range((124, 0), 0, &mut promoted_out)
            .await?;
        assert_eq!(promoted_out, large_data);
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            0,
            "a promoted slice block must remain in memory after its first disk hit"
        );
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_object_store_metrics_record_backend_ops() -> Result<(), Box<dyn std::error::Error>>
    {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: 64 * 1024,
                page_size: 4 * 1024,
                compression: Compression::None,
                range_background_prefetch: false,
                ..Default::default()
            },
        )
        .await?;
        let metrics = store
            .object_store_metrics()
            .expect("ObjectBlockStore exposes object metrics");

        let uploaded = vec![5u8; 8 * 1024];
        store.write_fresh_range((10, 0), 0, &uploaded).await?;
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.put_ops, 1);
        assert_eq!(
            snapshot.put_bytes,
            uploaded.len() as u64 + PERSISTED_HEADER_LEN as u64
        );
        assert_eq!(snapshot.get_ops, 0);

        let full_block = vec![7u8; 64 * 1024];
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/11/0".to_string(), full_block.clone());
        let mut out = vec![0u8; 4096];
        store.read_range((11, 0), 0, &mut out).await?;
        assert_eq!(out, vec![7u8; 4096]);

        store.delete_range((11, 0), 1).await?;

        let snapshot = metrics.snapshot();
        assert_eq!(
            snapshot.get_ops, 2,
            "a legacy range read probes the versioned namespace before fetching legacy data"
        );
        assert_eq!(snapshot.get_bytes, out.len() as u64);
        assert_eq!(snapshot.put_ops, 1);
        assert_eq!(snapshot.del_ops, 1);
        assert_eq!(snapshot.read_full_gets, 0);
        assert_eq!(snapshot.read_block_cache_hits, 0);
        assert_eq!(snapshot.read_range_gets, 1);

        let mut cached_out = vec![0u8; 4096];
        store.read_range((11, 0), 0, &mut cached_out).await?;
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.read_block_cache_hits, 0);
        assert_eq!(snapshot.read_page_cache_hits, 1);
        assert_eq!(snapshot.get_ops, 2);

        Ok(())
    }

    #[tokio::test]
    async fn test_complete_page_cache_promotes_to_block_cache()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;

        #[derive(Clone, Default)]
        struct MockBackend;

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, _key: &str, _data: &[u8]) -> anyhow::Result<()> {
                Ok(())
            }

            async fn get_object(&self, _key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                Ok(None)
            }

            async fn get_object_range(
                &self,
                _key: &str,
                _offset: u64,
                _buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, _key: &str) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(MockBackend),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: 128 * 1024,
                page_size: 64 * 1024,
                compression: Compression::None,
                ..Default::default()
            },
        )
        .await?;

        let first = Bytes::from(vec![1u8; 64 * 1024]);
        let second = Bytes::from(vec![2u8; 64 * 1024]);
        store.page_cache.insert((200, 0, 0), first).await;
        store.page_cache.insert((200, 0, 1), second).await;

        assert!(store.try_promote_page_cache_to_block_cache((200, 0)).await);

        let cached = store
            .block_cache
            .get(&"chunks/200/0".to_string())
            .await
            .expect("complete page cache should promote to full block cache");
        assert_eq!(cached[..64 * 1024], vec![1u8; 64 * 1024]);
        assert_eq!(cached[64 * 1024..], vec![2u8; 64 * 1024]);

        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_small_reads_coalesce_same_page_miss()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use futures::future;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };
        use tokio::time::{Duration, sleep};

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<Mutex<usize>>,
            get_object_range_calls: Arc<Mutex<usize>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                sleep(Duration::from_millis(25)).await;
                *self.get_object_range_calls.lock().unwrap() += 1;
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/55/0".to_string(), block);

        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            ..Default::default()
        };
        let cache_dir = tempfile::tempdir()?;
        let store = Arc::new(
            ObjectBlockStore::new_with_configs_async(
                ObjectClient::new(backend.clone()),
                ChunksCacheConfig::with_budgets(
                    16 * 1024 * 1024,
                    16 * 1024 * 1024,
                    cache_dir.path().to_path_buf(),
                ),
                config,
            )
            .await?,
        );

        let handles: Vec<_> = (0..8)
            .map(|_| {
                let store = store.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    store.read_range((55, 0), 1024, &mut buf).await?;
                    anyhow::Ok(buf)
                })
            })
            .collect();

        let results = future::try_join_all(handles).await?;
        for result in results {
            assert_eq!(
                result?,
                (1024..1024 + 4096)
                    .map(|i| (i % 251) as u8)
                    .collect::<Vec<_>>()
            );
        }

        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            2,
            "concurrent small reads should share one format probe and one page range GET"
        );

        for _ in 0..100 {
            if *backend.get_object_calls.lock().unwrap() >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            *backend.get_object_calls.lock().unwrap() <= 8,
            "concurrent small range misses should be bounded by prefetch concurrency limit"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_small_read_piggybacks_in_flight_full_block_read()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use futures::future;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };
        use tokio::{
            sync::Notify,
            time::{Duration, sleep, timeout},
        };

        #[derive(Clone)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<Mutex<usize>>,
            get_object_range_calls: Arc<Mutex<usize>>,
            full_read_started: Arc<Notify>,
            release_full_read: Arc<Notify>,
        }

        impl Default for MockBackend {
            fn default() -> Self {
                Self {
                    data: Arc::new(Mutex::new(HashMap::new())),
                    get_object_calls: Arc::new(Mutex::new(0)),
                    get_object_range_calls: Arc::new(Mutex::new(0)),
                    full_read_started: Arc::new(Notify::new()),
                    release_full_read: Arc::new(Notify::new()),
                }
            }
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                self.full_read_started.notify_one();
                self.release_full_read.notified().await;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                *self.get_object_range_calls.lock().unwrap() += 1;
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/77/0".to_string(), block);

        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            ..Default::default()
        };
        let cache_dir = tempfile::tempdir()?;
        let store = Arc::new(
            ObjectBlockStore::new_with_configs_async(
                ObjectClient::new(backend.clone()),
                ChunksCacheConfig::with_budgets(
                    16 * 1024 * 1024,
                    16 * 1024 * 1024,
                    cache_dir.path().to_path_buf(),
                ),
                config,
            )
            .await?,
        );

        let page_size = store.page_cache.page_size();
        let cached_page = Bytes::from((0..page_size).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        store
            .page_cache
            .insert((77, 0, 0), cached_page.clone())
            .await;
        let metrics = store.object_metrics.clone();
        let before_cached_read = metrics.snapshot();

        let large_store = store.clone();
        let mut large_read = tokio::spawn(async move {
            let mut buf = vec![0u8; 2 * 1024 * 1024];
            large_store.read_range((77, 0), 0, &mut buf).await?;
            anyhow::Ok(buf)
        });

        let get_started_before_timeout =
            timeout(Duration::from_secs(1), backend.full_read_started.notified())
                .await
                .is_ok();
        if !get_started_before_timeout {
            backend.release_full_read.notify_one();
            let _ = timeout(Duration::from_secs(1), &mut large_read).await;
            assert!(get_started_before_timeout, "full-object GET did not start");
        }

        let cached_store = store.clone();
        let mut cached_read = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            cached_store.read_range((77, 0), 1024, &mut buf).await?;
            anyhow::Ok(buf)
        });
        let cached_read_before_release = timeout(Duration::from_secs(1), &mut cached_read).await;
        let cached_read_completed_before_release = cached_read_before_release.is_ok();
        let metrics_after_cached_read = metrics.snapshot();

        let small_store = store.clone();
        let small_read = tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            small_store
                .read_range((77, 0), page_size as u64 + 1024, &mut buf)
                .await?;
            anyhow::Ok(buf)
        });

        sleep(Duration::from_millis(20)).await;
        backend.release_full_read.notify_one();

        let large_buf = large_read.await??;
        let small_buf = small_read.await??;
        let cached_buf = match cached_read_before_release {
            Ok(result) => result??,
            Err(_) => timeout(Duration::from_secs(1), &mut cached_read)
                .await
                .expect("cached page read did not finish after GET release")??,
        };

        assert!(
            cached_read_completed_before_release,
            "a cached page read waited for the in-flight full-object GET"
        );
        assert_eq!(cached_buf, cached_page[1024..1024 + 4096]);
        assert_eq!(
            metrics_after_cached_read.read_page_cache_hits,
            before_cached_read.read_page_cache_hits + 1
        );
        assert_eq!(
            metrics_after_cached_read.read_piggyback_full, before_cached_read.read_piggyback_full,
            "a cached page hit must not be counted as a full-read piggyback"
        );
        assert_eq!(
            large_buf[..4096],
            (0..4096).map(|i| (i % 251) as u8).collect::<Vec<_>>()
        );
        assert_eq!(
            small_buf,
            (page_size + 1024..page_size + 1024 + 4096)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>()
        );
        assert_eq!(*backend.get_object_calls.lock().unwrap(), 1);
        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            1,
            "the full read should issue one shared layout probe; the small read should piggyback without another range GET"
        );

        Ok(())
    }

    #[tokio::test]
    async fn overlapping_fresh_slice_write_does_not_return_old_slice_page() -> anyhow::Result<()> {
        let objects = tempfile::tempdir()?;
        let cache = tempfile::tempdir()?;
        let store = local_object_store(objects.path(), cache.path(), 4 * 1024 * 1024).await;

        let old_key = (813, 0);
        let new_key = (814, 0);
        let page_size = store.page_cache.page_size();
        let old_page = vec![0x31; page_size];
        let replacement_page = vec![0xc4; page_size];

        store.write_fresh_range(old_key, 0, &old_page).await?;
        store
            .page_cache
            .insert((old_key.0, old_key.1, 0), Bytes::copy_from_slice(&old_page))
            .await;

        // The replacement covers the same byte range but belongs to a fresh
        // COW slice, so it must not be served from the old slice's page key.
        store
            .write_fresh_range(new_key, 0, &replacement_page)
            .await?;

        let mut output = vec![0; 4096];
        store.read_range(new_key, 1024, &mut output).await?;
        assert_eq!(output, replacement_page[1024..1024 + 4096]);
        assert_eq!(
            store
                .page_cache
                .get(&(old_key.0, old_key.1, 0))
                .await
                .unwrap(),
            Bytes::copy_from_slice(&old_page),
            "the immutable old-slice page remains associated with its original key"
        );

        Ok(())
    }

    #[tokio::test]
    #[ignore = "diagnostic timing comparison for cached reads during a full-read flight"]
    async fn diagnostic_cached_page_latency_during_full_read_flight() -> anyhow::Result<()> {
        use std::sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        };
        use tokio::{
            sync::Notify,
            time::{Duration, Instant, sleep, timeout},
        };

        const ITERATIONS: usize = 30;
        const FLIGHT_BYTES: usize = 4 * 1024 * 1024;
        const RELEASE_DELAY: Duration = Duration::from_millis(100);

        let objects = tempfile::tempdir()?;
        let cache = tempfile::tempdir()?;
        let store = Arc::new(
            local_object_store(objects.path(), cache.path(), FLIGHT_BYTES)
                .await
                .with_read_fetch_policy(ReadFetchPolicy::Sparse),
        );
        let metrics = store.object_metrics.clone();
        let before = metrics.snapshot();
        let simulated_get_ops = Arc::new(AtomicU64::new(0));
        let simulated_get_bytes = Arc::new(AtomicU64::new(0));
        let mut latencies_us = Vec::with_capacity(ITERATIONS);

        for iteration in 0..ITERATIONS {
            let key = (900 + iteration as u64, 0);
            let page_size = store.page_cache.page_size();
            let cached_page = Bytes::from(vec![iteration as u8; page_size]);
            store
                .page_cache
                .insert((key.0, key.1, 0), cached_page.clone())
                .await;

            let started = Arc::new(Notify::new());
            let release = Arc::new(Notify::new());
            let started_wait = started.notified();
            tokio::pin!(started_wait);

            let flight = store.read_flight.clone();
            let flight_started = started.clone();
            let flight_release = release.clone();
            let get_ops = simulated_get_ops.clone();
            let get_bytes = simulated_get_bytes.clone();
            let payload = Bytes::from(vec![iteration as u8; FLIGHT_BYTES]);
            let mut full_read = tokio::spawn(async move {
                flight
                    .execute(key, || async move {
                        get_ops.fetch_add(1, Ordering::Relaxed);
                        get_bytes.fetch_add(FLIGHT_BYTES as u64, Ordering::Relaxed);
                        flight_started.notify_one();
                        flight_release.notified().await;
                        Ok::<_, anyhow::Error>(payload)
                    })
                    .await
            });

            let flight_started_before_timeout = timeout(Duration::from_secs(1), &mut started_wait)
                .await
                .is_ok();
            if !flight_started_before_timeout {
                release.notify_one();
                let _ = timeout(Duration::from_secs(1), &mut full_read).await;
                anyhow::bail!("diagnostic full-read flight failed to start");
            }

            let delayed_release = release.clone();
            let mut release_task = tokio::spawn(async move {
                sleep(RELEASE_DELAY).await;
                delayed_release.notify_one();
            });
            let mut output = vec![0; 4096];
            let started_at = Instant::now();
            let read_result = timeout(
                Duration::from_secs(1),
                store.read_range(key, 1024, &mut output),
            )
            .await;
            latencies_us.push(started_at.elapsed().as_micros() as u64);

            // Keep the flight cleanup deterministic even if the read times out.
            if read_result.is_err() {
                release.notify_one();
            }
            let output_result = match read_result {
                Ok(result) => result,
                Err(_) => Err(anyhow::anyhow!("diagnostic cached-page read timed out")),
            };
            let flight_result = timeout(Duration::from_secs(1), &mut full_read).await;
            let release_result = timeout(Duration::from_secs(1), &mut release_task).await;

            anyhow::ensure!(
                flight_result.is_ok(),
                "diagnostic full-read flight did not finish"
            );
            anyhow::ensure!(
                flight_result.as_ref().is_ok_and(|result| result.is_ok()),
                "diagnostic full-read flight failed"
            );
            anyhow::ensure!(
                release_result.is_ok(),
                "diagnostic release task did not finish"
            );
            assert_eq!(output, cached_page[1024..1024 + 4096]);
            output_result?;
            release_result??;
        }

        latencies_us.sort_unstable();
        let median_us = (latencies_us[14] + latencies_us[15]) / 2;
        let p99_us = latencies_us[ITERATIONS - 1];
        let after = metrics.snapshot();
        println!(
            "READ_CACHE_BEFORE_FLIGHT_DIAGNOSTIC={{\"iterations\":{ITERATIONS},\"release_delay_ms\":{},\"simulated_get_ops\":{},\"simulated_get_bytes\":{},\"median_us\":{median_us},\"p99_us\":{p99_us},\"page_cache_hits\":{},\"full_read_piggybacks\":{},\"sorted_latencies_us\":{:?}}}",
            RELEASE_DELAY.as_millis(),
            simulated_get_ops.load(Ordering::Relaxed),
            simulated_get_bytes.load(Ordering::Relaxed),
            after.read_page_cache_hits - before.read_page_cache_hits,
            after.read_piggyback_full - before.read_piggyback_full,
            latencies_us,
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_small_range_read_prefetches_full_block_in_background()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{Arc, Mutex},
        };
        use tokio::time::Duration;

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<Mutex<usize>>,
            get_object_range_calls: Arc<Mutex<usize>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                *self.get_object_range_calls.lock().unwrap() += 1;
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/88/0".to_string(), block);

        let cache_dir = tempfile::tempdir()?;
        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            ..Default::default()
        };
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            config,
        )
        .await?;

        let mut small = vec![0u8; 4096];
        store.read_range((88, 0), 1024, &mut small).await?;
        assert_eq!(
            small,
            (1024..1024 + 4096)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            2,
            "one format probe and one page range GET are expected"
        );

        for _ in 0..100 {
            if *backend.get_object_calls.lock().unwrap() >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            1,
            "range read should asynchronously prefetch the full block"
        );
        let block_cache_key = "chunks/88/0".to_string();
        for _ in 0..50 {
            if store.block_cache.get(&block_cache_key).await.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            store.block_cache.get(&block_cache_key).await.is_some(),
            "range read should asynchronously prefetch and cache the full block"
        );
        assert_eq!(*backend.get_object_calls.lock().unwrap(), 1);

        let mut large = vec![0u8; 2 * 1024 * 1024];
        store.read_range((88, 0), 0, &mut large).await?;
        assert_eq!(
            large[..4096],
            (0..4096).map(|i| (i % 251) as u8).collect::<Vec<_>>()
        );
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            1,
            "large read after background prefetch should hit block cache"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_partial_read_uses_disk_cache_range_when_unrequested_block_is_corrupt()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use std::{
            io::{Seek, SeekFrom, Write},
            sync::{Arc, Mutex},
        };

        const HEADER_LEN: u64 = 8;
        const CHECKSUM_BLOCK: usize = 32 * 1024;

        #[derive(Clone, Default)]
        struct MockBackend {
            get_object_calls: Arc<Mutex<usize>>,
            get_object_range_calls: Arc<Mutex<usize>>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, _key: &str, _data: &[u8]) -> anyhow::Result<()> {
                Ok(())
            }

            async fn get_object(&self, _key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                *self.get_object_calls.lock().unwrap() += 1;
                Ok(None)
            }

            async fn get_object_range(
                &self,
                _key: &str,
                _offset: u64,
                _buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                *self.get_object_range_calls.lock().unwrap() += 1;
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, _key: &str) -> anyhow::Result<()> {
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        let cache_dir = tempfile::tempdir()?;
        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            ..Default::default()
        };
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            config,
        )
        .await?;

        let cache_key = "chunks/89/0".to_string();
        store
            .block_cache
            .store_to_disk(&cache_key, Bytes::from(block.clone()))
            .await?;

        let cache_file = std::fs::read_dir(cache_dir.path().join("v2-crc32c"))?
            .filter_map(Result::ok)
            .find(|entry| entry.path().is_file())
            .expect("disk cache file should exist")
            .path();
        let mut file = std::fs::OpenOptions::new().write(true).open(&cache_file)?;
        file.seek(SeekFrom::Start(HEADER_LEN + (CHECKSUM_BLOCK * 2) as u64))?;
        file.write_all(&[0xFF])?;

        let mut out = vec![0u8; 4096];
        store.read_range((89, 0), 1024, &mut out).await?;

        assert_eq!(out, block[1024..1024 + 4096]);
        assert_eq!(
            *backend.get_object_calls.lock().unwrap(),
            0,
            "partial disk cache hit should not fall back to full object read"
        );
        assert_eq!(
            *backend.get_object_range_calls.lock().unwrap(),
            0,
            "partial disk cache hit should not fall back to object range read"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_background_range_prefetch_is_serialized() -> Result<(), Box<dyn std::error::Error>>
    {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use futures::future;
        use std::{
            collections::HashMap,
            sync::{
                Arc, Mutex,
                atomic::{AtomicBool, AtomicUsize, Ordering},
            },
        };
        use tokio::time::Duration;

        #[derive(Clone)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<AtomicUsize>,
            get_object_range_calls: Arc<AtomicUsize>,
            current_full_gets: Arc<AtomicUsize>,
            max_full_gets: Arc<AtomicUsize>,
            block_full_gets: Arc<AtomicBool>,
        }

        impl Default for MockBackend {
            fn default() -> Self {
                Self {
                    data: Arc::new(Mutex::new(HashMap::new())),
                    get_object_calls: Arc::new(AtomicUsize::new(0)),
                    get_object_range_calls: Arc::new(AtomicUsize::new(0)),
                    current_full_gets: Arc::new(AtomicUsize::new(0)),
                    max_full_gets: Arc::new(AtomicUsize::new(0)),
                    block_full_gets: Arc::new(AtomicBool::new(true)),
                }
            }
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                self.get_object_calls.fetch_add(1, Ordering::SeqCst);
                let active = self.current_full_gets.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_full_gets.fetch_max(active, Ordering::SeqCst);

                while self.block_full_gets.load(Ordering::SeqCst) {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }

                self.current_full_gets.fetch_sub(1, Ordering::SeqCst);
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                self.get_object_range_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        {
            let mut data = backend.data.lock().unwrap();
            data.insert("chunks/90/0".to_string(), block.clone());
            data.insert("chunks/91/0".to_string(), block);
        }

        let cache_dir = tempfile::tempdir()?;
        let config = BlockStoreConfig {
            block_size: 4 * 1024 * 1024,
            range_read_threshold: 0.25,
            compression: Compression::None,
            ..Default::default()
        };
        let store = Arc::new(
            ObjectBlockStore::new_with_configs_async(
                ObjectClient::new(backend.clone()),
                ChunksCacheConfig::with_budgets(
                    16 * 1024 * 1024,
                    16 * 1024 * 1024,
                    cache_dir.path().to_path_buf(),
                ),
                config,
            )
            .await?,
        );

        let reads = [(90, 0), (91, 0)]
            .into_iter()
            .map(|key| {
                let store = store.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    store.read_range(key, 1024, &mut buf).await?;
                    anyhow::Ok(())
                })
            })
            .collect::<Vec<_>>();
        future::try_join_all(reads).await?;
        assert_eq!(
            backend.get_object_range_calls.load(Ordering::SeqCst),
            4,
            "each immutable object needs one cached format probe and one page range GET"
        );

        for _ in 0..100 {
            if backend.get_object_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        backend.block_full_gets.store(false, Ordering::SeqCst);
        for _ in 0..100 {
            if backend.get_object_calls.load(Ordering::SeqCst) >= 2
                && backend.current_full_gets.load(Ordering::SeqCst) == 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert!(
            backend.max_full_gets.load(Ordering::SeqCst) <= 8,
            "background range prefetch should respect concurrency limit (max 8)"
        );
        assert_eq!(backend.get_object_calls.load(Ordering::SeqCst), 2);
        assert_eq!(backend.current_full_gets.load(Ordering::SeqCst), 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_background_range_prefetch_drops_when_limit_saturated()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::cadapter::client::{ObjectBackend, ObjectClient};
        use async_trait::async_trait;
        use std::{
            collections::HashMap,
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
        };
        use tokio::time::Duration;

        #[derive(Clone, Default)]
        struct MockBackend {
            data: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            get_object_calls: Arc<AtomicUsize>,
            get_object_range_calls: Arc<AtomicUsize>,
        }

        #[async_trait]
        impl ObjectBackend for MockBackend {
            async fn put_object(&self, key: &str, data: &[u8]) -> anyhow::Result<()> {
                self.data
                    .lock()
                    .unwrap()
                    .insert(key.to_string(), data.to_vec());
                Ok(())
            }

            async fn get_object(&self, key: &str) -> anyhow::Result<Option<Vec<u8>>> {
                self.get_object_calls.fetch_add(1, Ordering::SeqCst);
                Ok(self.data.lock().unwrap().get(key).cloned())
            }

            async fn get_object_range(
                &self,
                key: &str,
                offset: u64,
                buf: &mut [u8],
            ) -> anyhow::Result<usize> {
                self.get_object_range_calls.fetch_add(1, Ordering::SeqCst);
                if let Some(data) = self.data.lock().unwrap().get(key) {
                    let offset = offset as usize;
                    let end = (offset + buf.len()).min(data.len());
                    if offset < data.len() {
                        let copy_len = end - offset;
                        buf[..copy_len].copy_from_slice(&data[offset..end]);
                        return Ok(copy_len);
                    }
                }
                Ok(0)
            }

            async fn get_etag(&self, _key: &str) -> anyhow::Result<String> {
                Ok("test_etag".to_string())
            }

            async fn delete_object(&self, key: &str) -> anyhow::Result<()> {
                self.data.lock().unwrap().remove(key);
                Ok(())
            }
        }

        let backend = MockBackend::default();
        let block: Vec<u8> = (0..4 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
        backend
            .data
            .lock()
            .unwrap()
            .insert("chunks/92/0".to_string(), block);

        let cache_dir = tempfile::tempdir()?;
        let store = ObjectBlockStore::new_with_configs_async(
            ObjectClient::new(backend.clone()),
            ChunksCacheConfig::with_budgets(
                16 * 1024 * 1024,
                16 * 1024 * 1024,
                cache_dir.path().to_path_buf(),
            ),
            BlockStoreConfig {
                block_size: 4 * 1024 * 1024,
                range_read_threshold: 0.25,
                compression: Compression::None,
                ..Default::default()
            },
        )
        .await?;

        let _permits = store
            .range_prefetch_limit
            .clone()
            .acquire_many_owned(8)
            .await?;

        let mut buf = vec![0u8; 4096];
        store.read_range((92, 0), 1024, &mut buf).await?;
        assert_eq!(
            backend.get_object_range_calls.load(Ordering::SeqCst),
            2,
            "one format probe and one page range GET are expected"
        );

        for _ in 0..20 {
            let snapshot = store
                .object_store_metrics()
                .expect("ObjectBlockStore exposes object metrics")
                .snapshot();
            if snapshot.read_background_prefetch_dropped >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let snapshot = store
            .object_store_metrics()
            .expect("ObjectBlockStore exposes object metrics")
            .snapshot();
        assert_eq!(snapshot.read_background_prefetches, 1);
        assert_eq!(
            snapshot.read_background_prefetch_dropped, 1,
            "background prefetch should be dropped immediately when all permits are busy"
        );
        assert_eq!(
            backend.get_object_calls.load(Ordering::SeqCst),
            0,
            "dropped background prefetch should not issue a full-object GET"
        );

        Ok(())
    }

    #[tokio::test]
    async fn native_v2_rejects_legacy_block_range_deletion() {
        let object_dir = tempfile::tempdir().unwrap();
        let cache_dir = tempfile::tempdir().unwrap();
        let store = local_object_store(object_dir.path(), cache_dir.path(), 4096)
            .await
            .with_volume_format("native-workspace");
        let error = store.delete_range((1, 0), 1).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("legacy block deletion is disabled")
        );
    }
}
