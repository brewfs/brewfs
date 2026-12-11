//! FUSE/SDK-friendly VFS with path-based metadata ops and handle-based IO.

#[cfg(feature = "workspace")]
mod packed_mutation_gate;
#[cfg(feature = "workspace")]
use packed_mutation_gate::PackedMutationGate;
#[cfg(feature = "workspace")]
#[allow(unused_imports)] // Typed factory integration follows this local boundary.
pub(crate) use packed_mutation_gate::PackedVfsDrainFence;

use crate::chunk::store::BlockStore;
use crate::chunk::{BlockGcConfig, ChunkLayout, CompactionWorker, CompactionWorkerConfig};
use crate::meta::MetaLayer;
use crate::meta::client::MetaClient;
use crate::meta::config::CompactConfig;
use crate::meta::config::MetaClientConfig;
use crate::meta::file_lock::{FileLockInfo, FileLockQuery, FileLockRange, FileLockType};
use crate::meta::store::{
    AclRule, CreateEntryResult, MetaError, MetaStore, SetAttrFlags, SetAttrRequest, StatFsSnapshot,
};
use crate::posix::NAME_MAX;
use asyncfuse::notify::Notify as FuseNotify;
use dashmap::{DashMap, Entry};
use std::collections::{BTreeMap, BTreeSet, HashSet};
#[cfg(feature = "native-packed-base")]
use std::sync::OnceLock;
#[cfg(test)]
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

// Re-export types from meta::store for convenience
pub use crate::meta::store::{DirEntry, FileAttr, FileType};

const SPARSE_ZERO_MAX_SCAN_BYTES: usize = 128 * 1024;
// Remote metadata backends can require a paged scan for statfs. A short shared
// window keeps process-heavy workloads from repeating that scan for every call.
const FUSE_STATFS_CACHE_TTL: Duration = Duration::from_secs(5);
const FALLOCATE_STATFS_CACHE_TTL: Duration = Duration::from_secs(5);
const FALLOCATE_ALLOCATION_UNIT: u64 = 4096;
const FUSE_SPLIT_WRITE_ALIGNMENT: u64 = 4096;
const FUSE_SPLIT_WRITE_BARRIER_TTL: Duration = Duration::from_millis(10);
const FUSE_LOCKED_SPLIT_WRITE_BARRIER_TTL: Duration = Duration::from_millis(50);
// FUSE_NOTIFY_INVAL_INODE uses len=0 to invalidate all cached pages for an inode.
const FUSE_KERNEL_INVALIDATE_ALL_LEN: i64 = 0;

#[cfg(test)]
fn write_diagnostic(stage: &str, ino: i64, fh: u64, offset: u64, len: usize) {
    if len == 57 {
        eprintln!("[packed-write-diag] stage={stage} ino={ino} fh={fh} offset={offset} len={len}");
    }
}

/// Rename operation flags (similar to Linux renameat2 flags)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RenameFlags {
    /// Don't overwrite the destination if it exists (RENAME_NOREPLACE)
    pub noreplace: bool,
    /// Atomically exchange the source and destination (RENAME_EXCHANGE)
    pub exchange: bool,
    /// Remove the destination if it's a whiteout (RENAME_WHITEOUT)
    pub whiteout: bool,
}

/// Configuration for VFS background tasks
#[derive(Debug, Clone)]
pub struct VfsBackgroundConfig {
    pub compaction: CompactionWorkerConfig,
    pub gc: BlockGcConfig,
    pub compact_config: CompactConfig,
    pub enabled: bool,
}

impl VfsBackgroundConfig {
    pub fn from_compact_config(
        layout: &ChunkLayout,
        compact_config: CompactConfig,
        enabled: bool,
    ) -> Self {
        let compaction = CompactionWorkerConfig {
            scan_interval: compact_config.interval,
            max_chunks_per_run: compact_config.max_chunks_per_run,
            enabled,
        };

        let gc = BlockGcConfig {
            block_size: layout.block_size as u64,
            interval: compact_config.interval,
            ..Default::default()
        };

        Self {
            compaction,
            gc,
            compact_config,
            enabled,
        }
    }
}

impl Default for VfsBackgroundConfig {
    fn default() -> Self {
        Self {
            compaction: CompactionWorkerConfig::default(),
            gc: BlockGcConfig::default(),
            compact_config: CompactConfig::default(),
            enabled: true,
        }
    }
}

struct VfsBackgroundTasks {
    compaction_handle: tokio::task::JoinHandle<()>,
    gc_handle: tokio::task::JoinHandle<()>,
}

const RECENTLY_UNLINKED_ATTR_TTL: Duration = Duration::from_secs(5);
const RECENTLY_UNLINKED_ATTR_CLEANUP_THRESHOLD: usize = 4096;
const RECENTLY_UNLINKED_ATTR_CLEANUP_INTERVAL: u64 =
    RECENTLY_UNLINKED_ATTR_CLEANUP_THRESHOLD as u64;

fn vfs_timing_enabled_from_env() -> bool {
    std::env::var("BREWFS_VFS_TIMING")
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

#[cfg(feature = "native-packed-base")]
use crate::native_base::runtime::NativeDataRuntime;
use crate::vfs::Inode;
use crate::vfs::backend::Backend;
use crate::vfs::cache::config::CacheConfig;
use crate::vfs::chunk_id_for;
use crate::vfs::config::VFSConfig;
use crate::vfs::error::{PathHint, VfsError};
use crate::vfs::handles::{
    DirHandle, FileHandle, HandleFlags, PinnedFileHandle, RawDirEntry, WriteDirtyState,
};
use crate::vfs::io::{DataReader, DataWriter, split_chunk_spans};
use crate::vfs::memory::MemoryBudget;

struct HandleRegistry<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    handles: DashMap<u64, Arc<FileHandle<B, M>>>,
    inode_handles: DashMap<i64, Vec<u64>>,
    dir_handles: DashMap<u64, Arc<DirHandle>>,
    stats_handles: DashMap<u64, bytes::Bytes>,
    next_fh: AtomicU64,
}

impl<B, M> HandleRegistry<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn new() -> Self {
        Self {
            handles: DashMap::new(),
            inode_handles: DashMap::new(),
            dir_handles: DashMap::new(),
            stats_handles: DashMap::new(),
            next_fh: AtomicU64::new(1),
        }
    }

    fn next_handle(&self) -> Result<u64, VfsError> {
        self.next_fh
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                if next == 0 { None } else { next.checked_add(1) }
            })
            .map_err(|_| VfsError::Anyhow(anyhow::anyhow!("FUSE handle namespace exhausted")))
    }

    // The caller reserves a unique nonzero fh before admission/metadata work.
    // Failed opens may leave gaps; a reserved value is never rolled back/reused.
    fn allocate(
        &self,
        fh: u64,
        ino: i64,
        attr: FileAttr,
        flags: HandleFlags,
        memory_guard: Option<crate::meta::layer::MetadataMemoryGuard>,
    ) -> Arc<FileHandle<B, M>> {
        let handle = Arc::new(FileHandle::new_owned(fh, ino, attr, flags, memory_guard));
        self.handles.insert(fh, handle.clone());
        self.inode_handles.entry(ino).or_default().push(fh);
        handle
    }

    fn release(&self, fh: u64) -> Option<(Arc<FileHandle<B, M>>, bool)> {
        let handle = self.handles.remove(&fh)?.1;
        let ino = handle.ino;
        let mut last = false;
        if let Some(mut entry) = self.inode_handles.get_mut(&ino) {
            if let Some(idx) = entry.iter().position(|id| *id == fh) {
                entry.remove(idx);
            }
            let empty = entry.is_empty();
            drop(entry);
            if empty {
                self.inode_handles.remove(&ino);
                last = true;
            }
        }
        Some((handle, last))
    }

    fn get(&self, fh: u64) -> Option<Arc<FileHandle<B, M>>> {
        self.handles.get(&fh).map(|entry| Arc::clone(entry.value()))
    }

    fn mark_write_dirty(&self, fh: u64) -> bool {
        let Some(handle) = self.handles.get(&fh) else {
            return false;
        };
        handle.mark_write_dirty();
        true
    }

    fn mark_write_dirty_extending_size(&self, fh: u64) -> bool {
        let Some(handle) = self.handles.get(&fh) else {
            return false;
        };
        handle.mark_write_dirty_extending_size();
        true
    }

    fn take_write_dirty_for_inode(&self, ino: i64) -> WriteDirtyState {
        let mut state = WriteDirtyState::clean();
        for fh in self.handles_for(ino) {
            if let Some(handle) = self.handles.get(&fh) {
                state.merge(handle.take_write_dirty());
            }
        }
        state
    }

    fn mark_write_dirty_for_inode(&self, ino: i64) {
        for fh in self.handles_for(ino) {
            if let Some(handle) = self.handles.get(&fh) {
                handle.mark_write_dirty();
            }
        }
    }

    fn take_write_dirty(&self, fh: u64) -> WriteDirtyState {
        self.handles
            .get(&fh)
            .map(|handle| handle.take_write_dirty())
            .unwrap_or_default()
    }

    fn handles_for(&self, ino: i64) -> Vec<u64> {
        self.inode_handles
            .get(&ino)
            .map(|entry| entry.value().clone())
            .unwrap_or_default()
    }

    fn attr_for(&self, fh: u64) -> Option<FileAttr> {
        self.handles.get(&fh).map(|entry| entry.attr()).or_else(|| {
            self.dir_handles
                .get(&fh)
                .and_then(|entry| entry.attr.clone())
        })
    }

    fn attr_for_inode(&self, ino: i64) -> Option<FileAttr> {
        let fhs = self.handles_for(ino);
        for fh in fhs {
            if let Some(handle) = self.handles.get(&fh) {
                return Some(handle.attr());
            }
        }
        for entry in self.dir_handles.iter() {
            if entry.ino == ino
                && let Some(attr) = entry.attr.clone()
            {
                return Some(attr);
            }
        }
        None
    }

    fn update_attr_for_inode(&self, ino: i64, attr: &FileAttr) {
        let fhs = self.handles_for(ino);
        for fh in fhs {
            if let Some(handle) = self.handles.get(&fh) {
                handle.update_attr(attr);
            }
        }
    }

    /// Check if any handle for this inode was opened for writing
    fn has_write_handle(&self, ino: i64) -> bool {
        let fhs = self.handles_for(ino);
        fhs.iter()
            .any(|fh| self.handles.get(fh).map(|h| h.flags.write).unwrap_or(false))
    }

    fn has_no_handle(&self, ino: i64) -> bool {
        self.handles_for(ino).is_empty()
    }

    fn allocate_stats(&self, fh: u64, snapshot: bytes::Bytes) -> u64 {
        self.stats_handles.insert(fh, snapshot);
        fh
    }

    fn stats_snapshot(&self, fh: u64) -> Option<bytes::Bytes> {
        self.stats_handles
            .get(&fh)
            .map(|entry| entry.value().clone())
    }

    fn release_stats(&self, fh: u64) {
        self.stats_handles.remove(&fh);
    }

    fn allocate_dir(&self, fh: u64, handle: DirHandle) -> u64 {
        self.dir_handles.insert(fh, Arc::new(handle));
        fh
    }

    fn release_dir(&self, fh: u64) -> Option<Arc<DirHandle>> {
        self.dir_handles.remove(&fh).map(|(_, handle)| handle)
    }

    /// Replace the DirHandle at an existing fh with a fresh one.
    /// Used for rewinddir: keep the same fh but swap in new entries.
    fn replace_dir(&self, fh: u64, handle: DirHandle) -> bool {
        if self.dir_handles.contains_key(&fh) {
            self.dir_handles.insert(fh, Arc::new(handle));
            true
        } else {
            false
        }
    }

    fn get_dir(&self, fh: u64) -> Option<Arc<DirHandle>> {
        self.dir_handles
            .get(&fh)
            .map(|entry| Arc::clone(entry.value()))
    }
}

struct VfsState<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    handles: HandleRegistry<S, M>,
    inodes: DashMap<i64, Arc<Inode>>,
    recently_unlinked: DashMap<i64, (FileAttr, Instant)>,
    recently_unlinked_cleanup_tick: AtomicU64,
    reader: Arc<DataReader<S, M>>,
    writer: Arc<DataWriter<S, M>>,
    #[cfg(test)]
    truncate_flush_test_hook: TruncateFlushTestHook,
    #[cfg(feature = "workspace")]
    packed_mutation_gate: Arc<PackedMutationGate>,
    append_locks: DashMap<i64, Arc<Mutex<()>>>,
    split_write_barriers: DashMap<i64, SplitWriteBarrier>,
    fuse_write_order: Arc<FuseWriteOrder>,
    fuse_read_cancel: crate::vfs::fuse_read_cancel::ReadRegistry,
    fuse_notify: StdMutex<Option<FuseNotify>>,
    fuse_cache_ttl: std::sync::OnceLock<Duration>,
    #[cfg(target_os = "linux")]
    fuse_mount_device: StdMutex<Option<(u32, u32)>>,
    statfs_cache: StdMutex<Option<StatFsCache>>,
    fallocate_statfs_cache: StdMutex<Option<FallocateStatFsCache>>,
    posix_lock_owners: DashMap<(i64, i64), ()>,
    fuse_lock_owners_by_handle: DashMap<(i64, u64, i64), ()>,
    shared_open_stamps: DashMap<i64, (u64, i64, i64, Option<u64>)>,
    pub(crate) stats: Arc<crate::vfs::stats::FsStats>,
    memory_budget: Option<MemoryBudget>,
    vfs_timing_enabled: bool,
}

#[derive(Clone)]
struct SplitWriteBarrier {
    boundary: u64,
    until: Instant,
    notify: Arc<Notify>,
}

#[cfg(test)]
struct TruncateFlushTestHook {
    enabled: AtomicBool,
    reached: Notify,
    release: Notify,
}

#[cfg(test)]
impl TruncateFlushTestHook {
    fn new() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            reached: Notify::new(),
            release: Notify::new(),
        }
    }

    fn arm(&self) {
        self.enabled.store(true, Ordering::SeqCst);
    }

    async fn pause_once(&self) {
        if self.enabled.swap(false, Ordering::SeqCst) {
            self.reached.notify_one();
            self.release.notified().await;
        }
    }

    async fn wait_until_reached(&self) {
        self.reached.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

struct FallocateStatFsCache {
    snapshot: StatFsSnapshot,
    cached_at: Instant,
}

struct StatFsCache {
    snapshot: StatFsSnapshot,
    cached_at: Instant,
}

#[derive(Default)]
pub(crate) struct FuseWriteOrder {
    pending: StdMutex<BTreeMap<i64, BTreeSet<u64>>>,
    notify: Notify,
}

pub(crate) struct FuseWriteGuard {
    order: Arc<FuseWriteOrder>,
    ino: i64,
    unique: u64,
}

impl FuseWriteOrder {
    fn begin(self: &Arc<Self>, ino: i64, unique: u64) -> FuseWriteGuard {
        self.pending
            .lock()
            .expect("fuse write order lock poisoned")
            .entry(ino)
            .or_default()
            .insert(unique);
        FuseWriteGuard {
            order: Arc::clone(self),
            ino,
            unique,
        }
    }

    async fn wait_for_prior(&self, ino: i64, unique: u64) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if !self.has_prior(ino, unique) {
                return;
            }

            notified.await;
        }
    }

    fn has_prior(&self, ino: i64, unique: u64) -> bool {
        self.pending
            .lock()
            .expect("fuse write order lock poisoned")
            .get(&ino)
            .and_then(|pending| pending.iter().next().copied())
            .is_some_and(|first| first < unique)
    }

    fn finish(&self, ino: i64, unique: u64) {
        let removed = {
            let mut pending = self.pending.lock().expect("fuse write order lock poisoned");
            let Some(writes) = pending.get_mut(&ino) else {
                return;
            };
            let removed = writes.remove(&unique);
            if writes.is_empty() {
                pending.remove(&ino);
            }
            removed
        };
        if removed {
            self.notify.notify_waiters();
        }
    }
}

impl Drop for FuseWriteGuard {
    fn drop(&mut self) {
        self.order.finish(self.ino, self.unique);
    }
}

impl<S, M> VfsState<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn new(
        config: Arc<VFSConfig>,
        backend: Arc<Backend<S, M>>,
        fuse_read_cancel: crate::vfs::fuse_read_cancel::ReadRegistry,
        #[cfg(feature = "workspace")] packed_mutation_gate: Arc<PackedMutationGate>,
    ) -> Result<Self, VfsError> {
        let stats = Arc::new(crate::vfs::stats::FsStats::new());
        let request_observation = stats.request_observation();
        if request_observation.enabled() {
            backend
                .meta()
                .set_request_observation(request_observation.clone());
        }
        let memory_budget = (config.cache.memory_budget_bytes > 0)
            .then(|| MemoryBudget::new(config.cache.memory_budget_bytes));

        let prefetcher = if config.cache.prefetch_enabled {
            let prefetch_backend = backend.clone();
            let prefetch_layout = config.read.layout;
            let prefetch_concurrency = config.cache.prefetch_concurrency.max(1);
            let prefetch_queue_depth = prefetch_concurrency.saturating_mul(16).max(1024);
            Some(Arc::new(crate::vfs::cache::prefetch::GlobalPrefetcher::new(
                prefetch_concurrency,
                prefetch_queue_depth,
                move |ino, start, len| {
                    let backend = prefetch_backend.clone();
                    let layout = prefetch_layout;
                    async move {
                        use crate::chunk::reader::DataFetcher;
                        use crate::vfs::chunk_id_for;
                        use crate::vfs::io::split_chunk_spans;

                        let spans = split_chunk_spans(layout, start, len as usize);
                        // Issue all spans concurrently — each span fetches
                        // its blocks via SingleFlight so parallelism is bounded
                        // by the prefetch semaphore, not serialized here.
                        let mut tasks = Vec::with_capacity(spans.len());
                        for span in spans {
                            let cid = match chunk_id_for(ino, span.index) {
                                Ok(c) => c,
                                Err(_) => continue,
                            };
                            let backend = backend.clone();
                            tasks.push(tokio::spawn(async move {
                                #[cfg(feature = "workspace")]
                                if let Some(provider) = backend.workspace_read_plan() {
                                    if provider.supports_prepared_unified_read() {
                                        let Ok(Some(prepared)) = provider
                                            .prepare_unified_read(
                                                ino,
                                                span.index,
                                                span.offset,
                                                span.len,
                                            )
                                            .await
                                        else {
                                            return;
                                        };
                                        let _ = crate::chunk::read_plan::warm_unified(
                                            prepared.fetcher.as_ref(),
                                            span.offset,
                                            span.len,
                                            &prepared.plan,
                                        )
                                        .await;
                                        // Retain prepared child owners through
                                        // warming. Prefetch has no caller delivery credit.
                                        return;
                                    }
                                    let Ok(plan) = provider
                                        .read_plan(ino, span.index, span.offset, span.len)
                                        .await
                                    else {
                                        return;
                                    };
                                    let _ = crate::chunk::read_plan::warm_resolved(
                                        backend.store(),
                                        layout,
                                        span.offset,
                                        span.len,
                                        &plan,
                                    )
                                    .await;
                                    return;
                                }

                                let mut fetcher = DataFetcher::new(layout, cid, &*backend);
                                if fetcher.prepare_slices().await.is_err() {
                                    return;
                                }
                                let _ =
                                    fetcher.warm_at(span.offset.into(), span.len as usize).await;
                            }));
                        }
                        for t in tasks {
                            let _ = t.await;
                        }
                    }
                },
            ))
                as Arc<dyn crate::vfs::cache::prefetch::Prefetcher>)
        } else {
            None
        };

        let mut reader_builder = DataReader::new(config.read.clone(), backend.clone());
        if let Some(memory_budget) = memory_budget.clone() {
            reader_builder = reader_builder.with_memory_budget(memory_budget);
        }
        if let Some(prefetcher) = prefetcher {
            reader_builder = reader_builder.with_prefetcher(prefetcher);
        }
        let reader = Arc::new(reader_builder);

        let write_back = if matches!(
            config.cache.writeback_mode,
            crate::vfs::cache::config::WriteBackMode::CommitBeforeUpload
        ) {
            #[cfg(feature = "workspace")]
            let cache_root = config
                .workspace_writeback_root
                .clone()
                .unwrap_or_else(|| config.cache.cache_root.join("writeback"));
            #[cfg(not(feature = "workspace"))]
            let cache_root = config.cache.cache_root.join("writeback");
            let _ = std::fs::create_dir_all(&cache_root);
            let wb = if config.cache.persist_write_cache_after_upload {
                crate::vfs::cache::write_back::FsWriteBackCache::new_with_sync_and_read_cache(
                    cache_root,
                    config.cache.writeback_persist_sync,
                    config.cache.cache_root.join("chunks"),
                    u64::from(config.write.layout.block_size),
                )
            } else {
                crate::vfs::cache::write_back::FsWriteBackCache::new_with_sync(
                    cache_root,
                    config.cache.writeback_persist_sync,
                )
            };
            let wb = Arc::new(wb.with_volume_scope(config.cache.volume_scope.clone()));

            // Crash recovery is only needed when metadata can be committed
            // before object upload completes.
            #[cfg(not(test))]
            {
                let wb_clone = wb.clone();
                let backend_clone = backend.clone();
                let layout = config.write.layout;
                #[cfg(feature = "workspace")]
                if packed_mutation_gate.enabled() {
                    let recovery_owner = backend_clone
                        .meta()
                        .reserve_memory(crate::meta::layer::MetadataMemoryKind::Request, 4 << 20)
                        .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
                    let driver = packed_mutation_gate.admit(recovery_owner)?;
                    packed_mutation_gate.begin_recovery();
                    let recovery_gate = packed_mutation_gate.clone();
                    // Tokio task-local state does not cross spawn. Capture the
                    // private owner here and explicitly scope the actual I/O driver.
                    let mounted_recovery_owner = crate::workspace::stores::kv_store::packed_admin::capture_mounted_recovery_owner();
                    tokio::spawn(async move {
                        let result = driver
                            .run(async move {
                                let replay = Self::recover_dirty_slices(
                                    &wb_clone,
                                    &backend_clone,
                                    layout,
                                    true,
                                );
                                let result = if let Some(owner) = mounted_recovery_owner {
                                    owner.scope(replay).await
                                } else {
                                    replay.await
                                };
                                recovery_gate.finish_recovery(result.is_ok());
                                result
                            })
                            .await;
                        if let Err(error) = result.and_then(|result| result.map_err(VfsError::from))
                        {
                            tracing::warn!(?error, "packed writeback recovery failed");
                        }
                    });
                } else {
                    tokio::spawn(async move {
                        let _ =
                            Self::recover_dirty_slices(&wb_clone, &backend_clone, layout, false)
                                .await;
                    });
                }
                #[cfg(not(feature = "workspace"))]
                tokio::spawn(async move {
                    let _ =
                        Self::recover_dirty_slices(&wb_clone, &backend_clone, layout, false).await;
                });
            }

            // Production's constructor starts the same owned replay. Tests
            // opt in only through a genuinely minted typed recovery owner;
            // ordinary test VFS construction retains its existing behavior.
            #[cfg(all(test, feature = "workspace"))]
            if let Some(owner) =
                crate::workspace::stores::kv_store::packed_admin::capture_mounted_recovery_owner()
            {
                let recovery_owner = backend
                    .meta()
                    .reserve_memory(crate::meta::layer::MetadataMemoryKind::Request, 4 << 20)
                    .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
                let driver = packed_mutation_gate.admit(recovery_owner)?;
                packed_mutation_gate.begin_recovery();
                let gate = packed_mutation_gate.clone();
                let cache = wb.clone();
                let recovery_backend = backend.clone();
                let layout = config.write.layout;
                tokio::spawn(async move {
                    let result = driver
                        .run(async move {
                            let result = owner
                                .scope(Self::recover_dirty_slices(
                                    &cache,
                                    &recovery_backend,
                                    layout,
                                    true,
                                ))
                                .await;
                            gate.finish_recovery(result.is_ok());
                            result
                        })
                        .await;
                    if let Err(error) = result.and_then(|result| result.map_err(VfsError::from)) {
                        tracing::warn!(?error, "typed packed writeback recovery failed");
                    }
                });
            }
            Some(wb)
        } else {
            None
        };

        let mut writer_builder =
            DataWriter::new(config.write.clone(), backend, reader.clone(), write_back);
        if request_observation.enabled() {
            writer_builder = writer_builder.with_request_observation(request_observation);
        }
        #[cfg(feature = "workspace")]
        {
            writer_builder = writer_builder.with_writeback_epoch(config.workspace_writer_epoch);
            writer_builder =
                writer_builder.with_packed_publication_tracking(packed_mutation_gate.enabled());
        }
        if let Some(memory_budget) = memory_budget.clone() {
            writer_builder = writer_builder.with_memory_budget(memory_budget);
        }
        let writer = Arc::new(writer_builder);
        writer.start_flush_background();
        Ok(Self {
            handles: HandleRegistry::new(),
            inodes: DashMap::new(),
            recently_unlinked: DashMap::new(),
            recently_unlinked_cleanup_tick: AtomicU64::new(0),
            reader,
            writer,
            #[cfg(test)]
            truncate_flush_test_hook: TruncateFlushTestHook::new(),
            #[cfg(feature = "workspace")]
            packed_mutation_gate,
            append_locks: DashMap::new(),
            split_write_barriers: DashMap::new(),
            fuse_write_order: Arc::new(FuseWriteOrder::default()),
            fuse_read_cancel,
            fuse_notify: StdMutex::new(None),
            fuse_cache_ttl: std::sync::OnceLock::new(),
            #[cfg(target_os = "linux")]
            fuse_mount_device: StdMutex::new(None),
            statfs_cache: StdMutex::new(None),
            fallocate_statfs_cache: StdMutex::new(None),
            posix_lock_owners: DashMap::new(),
            fuse_lock_owners_by_handle: DashMap::new(),
            shared_open_stamps: DashMap::new(),
            stats,
            memory_budget,
            vfs_timing_enabled: vfs_timing_enabled_from_env(),
        })
    }

    /// Scan local SSD for dirty slices from a previous session.
    /// Re-uploads recoverable slices and cleans up stale records.
    async fn recover_dirty_slices(
        wb: &crate::vfs::cache::write_back::FsWriteBackCache,
        backend: &Arc<Backend<S, M>>,
        layout: crate::chunk::ChunkLayout,
        packed_publication: bool,
    ) -> anyhow::Result<()> {
        use crate::vfs::cache::keys::DirtySliceState;
        use crate::vfs::cache::write_back::WriteBackCache;

        #[cfg(feature = "workspace")]
        let recovery = if packed_publication {
            wb.recover_packed_publication().await
        } else {
            wb.recover().await
        };
        #[cfg(not(feature = "workspace"))]
        let recovery = {
            let _ = packed_publication;
            wb.recover().await
        };
        let records = match recovery {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = ?e, "write-back cache recovery scan failed");
                return Err(e);
            }
        };

        if records.is_empty() {
            return Ok(());
        }

        tracing::info!(
            count = records.len(),
            "recovered dirty slices from previous session"
        );

        for record in records {
            #[cfg(feature = "workspace")]
            if let Some(owner) =
                crate::workspace::stores::kv_store::packed_admin::capture_mounted_recovery_owner()
            {
                // A different mount generation's record is a recovery
                // obligation, never a disposable orphan of this PVC replay.
                owner.validate_dirty_epoch(record.key.epoch)?;
            }
            if !record.path.exists() {
                anyhow::ensure!(
                    !packed_publication,
                    "packed recovery data disappeared after inventory"
                );
                let result = wb.remove(&record.key).await;
                if packed_publication {
                    result?;
                }
                continue;
            }

            match record.state {
                DirtySliceState::Sealed | DirtySliceState::Failed | DirtySliceState::Uploading => {
                    tracing::info!(
                        ino = record.ino,
                        chunk_id = record.chunk_id,
                        length = record.length,
                        state = ?record.state,
                        "re-uploading recovered slice"
                    );
                    let result = Self::reupload_recovered_slice(
                        wb,
                        backend,
                        layout,
                        &record,
                        packed_publication,
                    )
                    .await;
                    if packed_publication {
                        result?;
                    }
                }
                _ => {
                    let result = wb.remove(&record.key).await;
                    if packed_publication {
                        result?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn record_recovery_orphan(
        backend: &Arc<Backend<S, M>>,
        slice_id: u64,
        slice_end: u64,
    ) -> bool {
        #[cfg(not(feature = "workspace"))]
        let _ = (backend, slice_id, slice_end);
        #[cfg(feature = "workspace")]
        if let Some(provider) = backend.workspace_read_plan()
            && let Err(error) = provider.record_orphan_slice(slice_id, slice_end).await
        {
            tracing::error!(
                slice_id,
                slice_end,
                error = ?error,
                "failed to persist recovered workspace orphan; retaining dirty record"
            );
            return false;
        }
        true
    }

    async fn reupload_recovered_slice(
        wb: &crate::vfs::cache::write_back::FsWriteBackCache,
        backend: &Arc<Backend<S, M>>,
        layout: crate::chunk::ChunkLayout,
        record: &crate::vfs::cache::write_back::DirtySliceRecord,
        packed_publication: bool,
    ) -> anyhow::Result<()> {
        use crate::chunk::writer::DataUploader;
        use crate::vfs::cache::write_back::WriteBackCache;

        let (ino, chunk_index) = crate::vfs::extract_ino_and_chunk_index(record.chunk_id);
        if packed_publication {
            anyhow::ensure!(
                ino == record.ino
                    && record
                        .chunk_offset
                        .checked_add(record.length)
                        .is_some_and(|end| end <= layout.chunk_size),
                "packed recovery inode or chunk range mismatch"
            );
        }

        #[cfg(feature = "workspace")]
        let _data_owner = if packed_publication {
            anyhow::ensure!(
                record.length <= crate::vfs::cache::write_back::MAX_PACKED_RECOVERY_SLICE_BYTES,
                "packed recovery data byte cap"
            );
            backend.meta().reserve_memory(
                crate::meta::layer::MetadataMemoryKind::Request,
                record
                    .length
                    .checked_add(4096)
                    .ok_or_else(|| anyhow::anyhow!("recovery byte overflow"))?,
            )?
        } else {
            None
        };
        let read = if packed_publication {
            use tokio::io::AsyncReadExt;
            let file = tokio::fs::File::open(&record.path).await?;
            let mut data = Vec::with_capacity(usize::try_from(record.length)? + 1);
            file.take(
                record
                    .length
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("recovery byte overflow"))?,
            )
            .read_to_end(&mut data)
            .await?;
            anyhow::ensure!(
                u64::try_from(data.len())? == record.length,
                "packed recovery data size changed"
            );
            Ok(data)
        } else {
            tokio::fs::read(&record.path).await
        };
        let data = match read {
            Ok(d) => d,
            Err(e) => {
                tracing::warn!(path = ?record.path, error = ?e, "cannot read recovered slice");
                return Err(e.into());
            }
        };

        let slice_id = match backend.meta().next_id(crate::meta::SLICE_ID_KEY).await {
            Ok(id) => id as u64,
            Err(e) => {
                tracing::warn!(error = ?e, "failed to allocate slice_id for recovery");
                return Err(e.into());
            }
        };

        let uploader = DataUploader::new(layout, backend);
        let chunks = vec![bytes::Bytes::from(data)];
        if let Err(e) = uploader
            .write_at_vectored(slice_id, 0u64.into(), &chunks)
            .await
        {
            tracing::warn!(slice_id, error = ?e, "recovery upload failed");
            return Err(e);
        }

        let desc = crate::chunk::SliceDesc {
            chunk_id: record.chunk_id,
            slice_id,
            offset: record.chunk_offset,
            length: record.length,
        };
        let file_offset = chunk_index
            .checked_mul(layout.chunk_size)
            .and_then(|offset| offset.checked_add(desc.offset))
            .ok_or_else(|| anyhow::anyhow!("recovery file offset overflow"))?;
        let new_size = file_offset
            .checked_add(desc.length)
            .ok_or_else(|| anyhow::anyhow!("recovery file size overflow"))?;

        // Check if the inode still exists before committing.  If the file was
        // deleted before the crash, the dirty record is orphaned and should be
        // cleaned up rather than entering an infinite recovery retry loop.
        match backend.meta().stat(ino).await {
            Ok(None) | Err(MetaError::NotFound(_)) => {
                tracing::warn!(
                    ino,
                    slice_id,
                    "recovery skipped: inode deleted, removing orphan dirty record"
                );
                if Self::record_recovery_orphan(backend, slice_id, record.length).await {
                    wb.remove(&record.key).await?;
                    return Ok(());
                }
                anyhow::bail!("recovery orphan retention failed");
            }
            Err(e) => {
                tracing::warn!(ino, slice_id, error = ?e, "recovery stat check failed, will retry commit");
            }
            Ok(Some(_)) => {}
        }

        if let Err(e) = backend
            .meta()
            .write(ino, record.chunk_id, desc, new_size)
            .await
        {
            // If the inode disappeared or this workspace generation was fenced,
            // the uploaded object can never be attached to this mutation.
            #[cfg(feature = "workspace")]
            let workspace_fenced = backend.workspace_read_plan().is_some()
                && matches!(&e, MetaError::Io(error) if error.raw_os_error() == Some(libc::ESTALE));
            #[cfg(not(feature = "workspace"))]
            let workspace_fenced = false;
            #[cfg(feature = "workspace")]
            if workspace_fenced
                && packed_publication
                && crate::workspace::stores::kv_store::packed_admin::capture_mounted_recovery_owner(
                )
                .is_some()
            {
                // Losing this recovery generation cannot authorize deletion
                // of its pending data, even if the upload already completed.
                return Err(e.into());
            }
            if matches!(&e, MetaError::NotFound(_)) || workspace_fenced {
                tracing::warn!(
                    ino,
                    slice_id,
                    workspace_fenced,
                    "recovery metadata commit is terminal; recording uploaded orphan"
                );
                if Self::record_recovery_orphan(backend, slice_id, record.length).await {
                    wb.remove(&record.key).await?;
                    return Ok(());
                }
                anyhow::bail!("recovery orphan retention failed");
            }
            tracing::warn!(ino, slice_id, error = ?e, "recovery metadata commit failed");
            return Err(e.into());
        }

        tracing::info!(
            ino,
            slice_id,
            length = record.length,
            "recovery commit success"
        );
        wb.remove(&record.key).await?;
        Ok(())
    }

    fn append_lock(&self, ino: i64) -> Arc<Mutex<()>> {
        self.append_locks
            .entry(ino)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }
}

#[allow(dead_code)]
pub(crate) struct VfsCore<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    layout: ChunkLayout,
    pub(crate) backend: Arc<Backend<S, M>>,
    pub(crate) meta_layer: Arc<M>,
    root: i64,
    #[cfg(feature = "native-packed-base")]
    native_runtime: OnceLock<Arc<NativeDataRuntime>>,
}

impl<S, M> VfsCore<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    pub(crate) fn new(
        layout: ChunkLayout,
        backend: Arc<Backend<S, M>>,
        meta_layer: Arc<M>,
        root: i64,
    ) -> Self {
        Self {
            layout,
            backend,
            meta_layer,
            root,
            #[cfg(feature = "native-packed-base")]
            native_runtime: OnceLock::new(),
        }
    }
}

#[allow(unused)]
#[allow(clippy::upper_case_acronyms)]
pub struct VFS<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    core: Arc<VfsCore<S, M>>,
    state: Arc<VfsState<S, M>>,
    /// Mount-local override; None preserves the legacy environment setting.
    fuse_keep_cache: Option<bool>,
    /// Mount-local override for FUSE_POSIX_ACL negotiation; None uses meta capability.
    fuse_posix_acl: Option<bool>,
    pub(crate) packed_snapshot_cache_ttl: Option<Duration>,
    /// Background tasks (compaction and gc) - only present when enabled
    #[allow(dead_code)]
    background_tasks: Option<VfsBackgroundTasks>,
}

impl<S, M> Drop for VFS<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn drop(&mut self) {
        if let Some(tasks) = self.background_tasks.take() {
            tasks.compaction_handle.abort();
            tasks.gc_handle.abort();
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CreateFileAtResult {
    pub(crate) ino: i64,
    pub(crate) attr: Option<FileAttr>,
    pub(crate) created: bool,
    pub(crate) attrs_applied: bool,
}

impl<S, M> Clone for VFS<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            core: Arc::clone(&self.core),
            state: Arc::clone(&self.state),
            fuse_keep_cache: self.fuse_keep_cache,
            fuse_posix_acl: self.fuse_posix_acl,
            packed_snapshot_cache_ttl: self.packed_snapshot_cache_ttl,
            // Note: background tasks are not cloned as they should be unique per VFS instance
            background_tasks: None,
        }
    }
}

impl<S, R> VFS<S, MetaClient<R>>
where
    S: BlockStore + Send + Sync + 'static,
    R: MetaStore + Send + Sync + 'static,
{
    pub async fn new(layout: ChunkLayout, store: S, meta: R) -> Result<Self, VfsError> {
        Self::with_meta_client_config(layout, store, meta, MetaClientConfig::default()).await
    }

    pub(crate) async fn with_meta_client_config(
        layout: ChunkLayout,
        store: S,
        meta: R,
        config: MetaClientConfig,
    ) -> Result<Self, VfsError> {
        let store = Arc::new(store);
        let meta = Arc::new(meta);

        let ttl = config.effective_ttl();

        let meta_client = MetaClient::with_options(
            Arc::clone(&meta),
            config.capacity.clone(),
            ttl,
            config.options.clone(),
        );

        meta_client.initialize().await.map_err(VfsError::from)?;

        Self::with_meta_layer_with_compact_config(layout, store, meta_client, config.compact)
    }
}

impl<S, R> VFS<S, MetaClient<R>>
where
    S: BlockStore + Send + Sync + 'static,
    R: MetaStore + Send + Sync + ?Sized + 'static,
{
    pub(crate) fn with_meta_layer_with_compact_config(
        layout: ChunkLayout,
        store: Arc<S>,
        meta_layer: Arc<MetaClient<R>>,
        compact_config: CompactConfig,
    ) -> Result<Self, VfsError> {
        Self::with_meta_layer_with_cache_config(
            layout,
            store,
            meta_layer,
            compact_config,
            CacheConfig::default(),
        )
    }

    pub(crate) fn with_meta_layer_with_cache_config(
        layout: ChunkLayout,
        store: Arc<S>,
        meta_layer: Arc<MetaClient<R>>,
        compact_config: CompactConfig,
        cache_config: CacheConfig,
    ) -> Result<Self, VfsError> {
        let enabled = !meta_layer.options().no_background_jobs;
        let bg_config = VfsBackgroundConfig::from_compact_config(&layout, compact_config, enabled);
        let background_tasks =
            Self::start_background_tasks(&meta_layer, Arc::clone(&store), layout, bg_config);

        Self::from_components_with_background(
            VFSConfig::new_with_cache_config(layout, cache_config),
            store,
            meta_layer,
            background_tasks,
        )
    }

    pub(crate) fn with_meta_layer_with_default_background(
        layout: ChunkLayout,
        store: Arc<S>,
        meta_layer: Arc<MetaClient<R>>,
    ) -> Result<Self, VfsError> {
        Self::with_meta_layer_with_compact_config(
            layout,
            store,
            meta_layer,
            CompactConfig::default(),
        )
    }

    /// Start background compaction and gc tasks
    fn start_background_tasks(
        meta_client: &Arc<MetaClient<R>>,
        block_store: Arc<S>,
        layout: ChunkLayout,
        config: VfsBackgroundConfig,
    ) -> Option<VfsBackgroundTasks> {
        if !config.enabled {
            return None;
        }

        let meta_store = meta_client.store();

        let mut worker = CompactionWorker::with_config(
            meta_store,
            block_store,
            layout,
            config.compact_config.clone(),
            config.compact_config.lock_ttl.clone(),
        );

        let client = Arc::clone(meta_client);
        worker = worker.with_compaction_hook(Arc::new(move |chunk_id| {
            let client = Arc::clone(&client);
            tokio::spawn(async move {
                client.invalidate_chunk_slices(chunk_id).await;
            });
        }));
        let (compaction_handle, gc_handle) = worker.start(config.compaction, config.gc);

        Some(VfsBackgroundTasks {
            compaction_handle,
            gc_handle,
        })
    }
}

#[allow(dead_code)]
impl<S, M> VFS<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn validate_entry_name(name: &str) -> Result<(), VfsError> {
        if name.is_empty() || name.contains('/') || name.contains('\0') {
            return Err(VfsError::InvalidFilename);
        }

        if name.len() > NAME_MAX {
            return Err(VfsError::FilenameTooLong {
                path: PathHint::none(),
            });
        }

        Ok(())
    }

    fn from_components_with_background(
        config: VFSConfig,
        store: Arc<S>,
        meta_layer: Arc<M>,
        background_tasks: Option<VfsBackgroundTasks>,
    ) -> Result<Self, VfsError> {
        let backend = Arc::new(Backend::new(store.clone(), meta_layer.clone()));
        Self::from_components_with_backend(config, store, meta_layer, background_tasks, backend)
    }

    /// Create a workspace VFS with the default cache configuration.
    #[cfg(feature = "workspace")]
    pub fn new_workspace(
        layout: ChunkLayout,
        store: S,
        meta_layer: Arc<M>,
    ) -> Result<Self, VfsError>
    where
        M: crate::chunk::read_plan::WorkspaceReadPlanProvider,
    {
        Self::from_workspace_components(VFSConfig::new(layout), Arc::new(store), meta_layer)
    }

    #[cfg(feature = "workspace")]
    pub(crate) fn from_workspace_components(
        config: VFSConfig,
        store: Arc<S>,
        meta_layer: Arc<M>,
    ) -> Result<Self, VfsError>
    where
        M: crate::chunk::read_plan::WorkspaceReadPlanProvider,
    {
        let provider: Arc<dyn crate::chunk::read_plan::WorkspaceReadPlanProvider> =
            meta_layer.clone();
        let backend = Arc::new(Backend::new_workspace(
            store.clone(),
            meta_layer.clone(),
            provider,
        ));
        Self::from_components_with_backend(config, store, meta_layer, None, backend)
    }

    /// Use a native namespace with a separately bound immutable placement provider.
    #[cfg(feature = "workspace")]
    pub(crate) fn from_readonly_components_with_provider(
        config: VFSConfig,
        store: Arc<S>,
        meta_layer: Arc<M>,
        provider: Arc<dyn crate::chunk::read_plan::WorkspaceReadPlanProvider>,
    ) -> Result<Self, VfsError> {
        let backend = Arc::new(Backend::new_workspace(
            store.clone(),
            meta_layer.clone(),
            provider,
        ));
        Self::from_components_with_backend(config, store, meta_layer, None, backend)
    }

    /// Build a VFS over an immutable metadata facade.  Frozen snapshots do
    /// not implement the workspace read-plan provider because their extent
    /// resolution is owned by the packed-base reader; keeping this entry
    /// point separate prevents a read-only snapshot from being coerced into
    /// the mutable workspace overlay path.
    pub(crate) fn from_readonly_components(
        config: VFSConfig,
        store: Arc<S>,
        meta_layer: Arc<M>,
    ) -> Result<Self, VfsError> {
        let backend = Arc::new(Backend::new(store.clone(), meta_layer.clone()));
        Self::from_components_with_backend(config, store, meta_layer, None, backend)
    }

    fn from_components_with_backend(
        config: VFSConfig,
        _store: Arc<S>,
        meta_layer: Arc<M>,
        background_tasks: Option<VfsBackgroundTasks>,
        backend: Arc<Backend<S, M>>,
    ) -> Result<Self, VfsError> {
        let layout = config.write.layout;
        let root_ino = meta_layer.root_ino();
        #[cfg(any(test, feature = "observability"))]
        let meta_metrics = meta_layer.metrics();
        // Acquire the actual packed mount Roots owner before either initial
        // registry Arc is allocated. Generic unbudgeted mounts preserve Default.
        let fuse_read_cancel = if meta_layer.supports_fuse_read_cancellation() {
            let bytes = crate::vfs::fuse_read_cancel::ReadRegistry::roots_requested_layout_bytes()
                .checked_add(Self::client_roots_owner_bytes())
                .ok_or_else(|| VfsError::Anyhow(anyhow::anyhow!("client Roots size overflow")))?;
            let owner = meta_layer
                .reserve_memory(crate::meta::layer::MetadataMemoryKind::Roots, bytes)
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
            crate::vfs::fuse_read_cancel::ReadRegistry::new_owned(owner)
        } else {
            crate::vfs::fuse_read_cancel::ReadRegistry::default()
        };
        let core = Arc::new(VfsCore::new(layout, backend.clone(), meta_layer, root_ino));
        let config = Arc::new(config);
        #[cfg(feature = "workspace")]
        let packed_mutation_gate = {
            let enabled = backend
                .workspace_read_plan()
                .is_some_and(|provider| provider.requires_unified_read_request_fence());
            let owner = if enabled {
                core.meta_layer
                    .reserve_memory(
                        crate::meta::layer::MetadataMemoryKind::Roots,
                        PackedMutationGate::requested_layout_bytes(),
                    )
                    .map_err(|error| VfsError::from_meta(PathHint::none(), error))?
            } else {
                None
            };
            PackedMutationGate::new(enabled, owner)
        };
        let state = Arc::new(VfsState::new(
            config,
            backend,
            fuse_read_cancel,
            #[cfg(feature = "workspace")]
            packed_mutation_gate,
        )?);

        // Statistics observe the mount; they must not keep its writer, metadata,
        // reader, or stats extension alive after the final VFS owner disappears.
        #[cfg(any(test, feature = "observability"))]
        let stats_state = Arc::downgrade(&state);
        #[cfg(any(test, feature = "observability"))]
        let (cache_hits, cache_misses) = _store.cache_counters();
        #[cfg(any(test, feature = "observability"))]
        let object_metrics = _store.object_store_metrics();
        #[cfg(any(test, feature = "observability"))]
        if cache_hits.is_some()
            || cache_misses.is_some()
            || object_metrics.is_some()
            || meta_metrics.is_some()
            || state.memory_budget.is_some()
        {
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_millis(100));
                let mut prev_reads: u64 = 0;
                let mut prev_bytes: u64 = 0;
                let mut prev_lat_us: u64 = 0;
                loop {
                    interval.tick().await;
                    let Some(state) = stats_state.upgrade() else {
                        break;
                    };
                    let fuse_stats = &state.stats;
                    if let (Some(hits), Some(misses)) = (&cache_hits, &cache_misses) {
                        fuse_stats.sync_cache_counters(
                            hits.load(std::sync::atomic::Ordering::Relaxed),
                            misses.load(std::sync::atomic::Ordering::Relaxed),
                        );
                    }
                    if let Some(memory_budget) = &state.memory_budget {
                        fuse_stats.sync_buffer_bytes(
                            memory_budget.writer_bytes(),
                            memory_budget.reader_bytes(),
                        );
                        fuse_stats.sync_memory_allocator_metrics(
                            memory_budget.cas_retries(),
                            memory_budget.allocation_rejections(),
                        );
                    }
                    let dirty = state.writer.dirty_breakdown().await;
                    fuse_stats.sync_writeback_dirty_breakdown(
                        dirty.live_bytes,
                        dirty.live_slices,
                        dirty.recently_committed_pending_upload_bytes,
                        dirty.recently_committed_pending_upload_slices,
                        dirty.recently_committed_uploaded_bytes,
                        dirty.recently_committed_uploaded_slices,
                    );
                    fuse_stats.sync_writeback_live_origin_metrics(
                        dirty.live_normal_only_bytes,
                        dirty.live_normal_only_slices,
                        dirty.live_cached_only_bytes,
                        dirty.live_cached_only_slices,
                        dirty.live_mixed_origin_bytes,
                        dirty.live_mixed_origin_slices,
                        dirty.live_unknown_origin_bytes,
                        dirty.live_unknown_origin_slices,
                    );
                    fuse_stats.sync_writeback_backpressure_metrics(
                        dirty.backpressure_soft_sleep_ops,
                        dirty.backpressure_soft_sleep_us,
                        dirty.backpressure_hard_wait_ops,
                        dirty.backpressure_hard_wait_us,
                    );
                    fuse_stats.sync_writeback_buffer_backpressure_metrics(
                        dirty.buffer_soft_sleep_ops,
                        dirty.buffer_soft_sleep_us,
                        dirty.buffer_moderate_sleep_ops,
                        dirty.buffer_moderate_sleep_us,
                        dirty.buffer_hard_sleep_ops,
                        dirty.buffer_hard_sleep_us,
                    );
                    fuse_stats.sync_writeback_phase_metrics(
                        dirty.stage_inflight_bytes,
                        dirty.remote_upload_inflight_bytes,
                        dirty.stage_ops,
                        dirty.stage_bytes,
                        dirty.stage_us,
                        dirty.stage_failures,
                        dirty.commit_before_stage_ops,
                    );
                    fuse_stats.sync_writeback_metadata_inflight(dirty.metadata_inflight);
                    fuse_stats.sync_writeback_commit_wait_metrics(
                        dirty.commit_wait_upload_ops,
                        dirty.commit_wait_upload_us,
                        dirty.commit_wait_retry_ops,
                        dirty.commit_wait_retry_us,
                    );
                    fuse_stats.sync_writeback_flush_wait_metrics(
                        dirty.flush_wait_ops,
                        dirty.flush_wait_us,
                        dirty.flush_wait_slices,
                    );
                    fuse_stats.sync_writeback_flush_fragmentation_metrics(
                        dirty.flush_fragmentation_ops,
                        dirty.flush_fragmentation_slices,
                        dirty.flush_fragmentation_bytes,
                        dirty.flush_fragmentation_cached_sub_block_slices,
                        dirty.flush_fragmentation_cached_sub_block_bytes,
                        dirty.flush_fragmentation_full_block_slices,
                        dirty.flush_fragmentation_full_block_bytes,
                    );
                    fuse_stats.sync_writeback_commit_wait_breakdown_metrics(
                        dirty.commit_wait_upload_size_ops,
                        dirty.commit_wait_upload_size_us,
                        dirty.commit_wait_upload_max_unflushed_ops,
                        dirty.commit_wait_upload_max_unflushed_us,
                        dirty.commit_wait_upload_explicit_flush_ops,
                        dirty.commit_wait_upload_explicit_flush_us,
                        dirty.commit_wait_upload_auto_ops,
                        dirty.commit_wait_upload_auto_us,
                        dirty.commit_wait_upload_commit_age_ops,
                        dirty.commit_wait_upload_commit_age_us,
                        dirty.commit_wait_upload_unknown_reason_ops,
                        dirty.commit_wait_upload_unknown_reason_us,
                        dirty.commit_wait_upload_normal_only_ops,
                        dirty.commit_wait_upload_normal_only_us,
                        dirty.commit_wait_upload_cached_only_ops,
                        dirty.commit_wait_upload_cached_only_us,
                        dirty.commit_wait_upload_mixed_origin_ops,
                        dirty.commit_wait_upload_mixed_origin_us,
                        dirty.commit_wait_upload_unknown_origin_ops,
                        dirty.commit_wait_upload_unknown_origin_us,
                    );
                    fuse_stats.sync_writeback_slice_selection_metrics(
                        dirty.slice_create_ops,
                        dirty.slice_reuse_ops,
                        dirty.slice_reject_older_unique_ops,
                        dirty.slice_reject_dispatched_prefix_ops,
                    );
                    fuse_stats.sync_writeback_freeze_metrics(
                        dirty.freeze_size_ops,
                        dirty.freeze_size_bytes,
                        dirty.freeze_max_unflushed_ops,
                        dirty.freeze_max_unflushed_bytes,
                        dirty.freeze_explicit_flush_ops,
                        dirty.freeze_explicit_flush_bytes,
                        dirty.freeze_auto_ops,
                        dirty.freeze_auto_bytes,
                        dirty.freeze_commit_age_ops,
                        dirty.freeze_commit_age_bytes,
                    );
                    fuse_stats.sync_writeback_upload_batch_metrics(
                        dirty.upload_batch_ops,
                        dirty.upload_batch_bytes,
                        dirty.upload_batch_blocks,
                        dirty.upload_partial_tail_ops,
                        dirty.upload_partial_tail_size_ops,
                        dirty.upload_partial_tail_max_unflushed_ops,
                        dirty.upload_partial_tail_explicit_flush_ops,
                        dirty.upload_partial_tail_auto_ops,
                        dirty.upload_partial_tail_auto_age_ops,
                        dirty.upload_partial_tail_auto_idle_ops,
                        dirty.upload_partial_tail_auto_pressure_ops,
                        dirty.upload_partial_tail_auto_too_many_ops,
                        dirty.upload_partial_tail_auto_buffer_high_ops,
                        dirty.upload_partial_tail_auto_flush_duration_ops,
                        dirty.upload_partial_tail_auto_unknown_ops,
                        dirty.upload_partial_tail_commit_age_ops,
                    );
                    fuse_stats.sync_writeback_upload_batch_shape_metrics(
                        dirty.upload_batch_single_block_ops,
                        dirty.upload_batch_multi_block_ops,
                    );
                    fuse_stats.sync_writeback_upload_origin_metrics(
                        dirty.upload_partial_tail_normal_only_ops,
                        dirty.upload_partial_tail_cached_only_ops,
                        dirty.upload_partial_tail_mixed_origin_ops,
                        dirty.upload_partial_tail_unknown_origin_ops,
                        dirty.upload_partial_tail_auto_normal_only_ops,
                        dirty.upload_partial_tail_auto_cached_only_ops,
                        dirty.upload_partial_tail_auto_mixed_origin_ops,
                        dirty.upload_partial_tail_auto_unknown_origin_ops,
                    );
                    if let Some(object_metrics) = &object_metrics {
                        let object = object_metrics.snapshot();
                        fuse_stats.sync_object_store_metrics(
                            object.get_ops,
                            object.get_bytes,
                            object.get_lat_us,
                            object.put_ops,
                            object.put_bytes,
                            object.put_lat_us,
                            object.put_prepare_lat_us,
                            object.put_cache_lat_us,
                            object.del_ops,
                        );
                        fuse_stats.sync_read_strategy_metrics(
                            object.read_block_cache_hits,
                            object.read_page_cache_hits,
                            object.read_page_cache_misses,
                            object.read_range_gets,
                            object.read_full_gets,
                            object.read_piggyback_full,
                            object.read_background_prefetches,
                            object.read_background_prefetch_dropped,
                            object.read_background_prefetch_suppressed,
                        );
                    }
                    if let Some(meta_metrics) = &meta_metrics {
                        let meta = meta_metrics.snapshot();
                        fuse_stats.sync_meta_client_metrics(
                            meta.stat_cache_hit,
                            meta.stat_cache_miss,
                            meta.stat_fresh_store_hit,
                            meta.lookup_cache_hit,
                            meta.lookup_cache_miss,
                            meta.get_slices_cache_hit,
                            meta.get_slices_cache_miss,
                            meta.open_fresh_stat,
                            meta.open_file_cache_hit,
                            meta.open_file_cache_miss,
                            meta.lookup_attr_fused_hit,
                            meta.lookup_attr_fused_miss,
                            meta.lookup_attr_fused_error,
                        );
                    }

                    let snapshot = fuse_stats.snapshot();
                    let reads = snapshot.fuse_read_ops;
                    let bytes = snapshot.fuse_read_bytes;
                    let lat_us = snapshot.fuse_read_lat_us;
                    let reads_delta = reads.saturating_sub(prev_reads);
                    let bytes_delta = bytes.saturating_sub(prev_bytes);
                    let lat_delta = lat_us.saturating_sub(prev_lat_us);
                    let avg_sz = bytes_delta.checked_div(reads_delta).unwrap_or(0);
                    let avg_lat_us = lat_delta.checked_div(reads_delta).unwrap_or(0);
                    prev_reads = reads;
                    prev_bytes = bytes;
                    prev_lat_us = lat_us;
                    tracing::info!(
                        hits = snapshot.cache_hits,
                        misses = snapshot.cache_misses,
                        total = snapshot.cache_requests(),
                        hit_pct = snapshot.cache_hit_ratio() * 100.0,
                        dirty_bytes = snapshot.buf_dirty_bytes,
                        read_buffer_bytes = snapshot.buf_read_bytes,
                        s3_get_ops = snapshot.s3_get_ops,
                        s3_put_ops = snapshot.s3_put_ops,
                        s3_del_ops = snapshot.s3_del_ops,
                        fuse_reads = reads,
                        fuse_rd_bytes = bytes,
                        avg_read_sz = avg_sz,
                        avg_read_lat_us = avg_lat_us,
                        "stats"
                    );
                    // Never carry a strong mount owner across the next timer wait.
                    drop(state);
                }
            });
        }

        Ok(Self {
            core,
            state,
            fuse_keep_cache: None,
            fuse_posix_acl: None,
            packed_snapshot_cache_ttl: None,
            background_tasks,
        })
    }

    /// Configure kernel data-page retention before mounting this VFS.
    /// None keeps the legacy BREWFS_FUSE_KEEP_CACHE fallback. Explicit values
    /// apply only to this mount and are inherited by its session clones.
    pub(crate) fn with_fuse_keep_cache(mut self, keep_cache: Option<bool>) -> Self {
        self.fuse_keep_cache = keep_cache;
        self
    }

    #[cfg(any(feature = "workspace", test))]
    pub(crate) fn with_packed_snapshot_cache(
        mut self,
        keep_cache: Option<bool>,
        ttl: Duration,
    ) -> Self {
        self.fuse_keep_cache = keep_cache;
        self.packed_snapshot_cache_ttl = Some(ttl);
        self
    }

    pub(crate) fn fuse_keep_cache_setting(&self) -> Option<bool> {
        self.fuse_keep_cache
    }

    pub(crate) fn with_fuse_posix_acl(mut self, posix_acl: Option<bool>) -> Self {
        self.fuse_posix_acl = posix_acl;
        self
    }

    pub(crate) fn fuse_posix_acl_setting(&self) -> Option<bool> {
        self.fuse_posix_acl
    }

    pub(crate) fn root_ino(&self) -> i64 {
        self.core.root
    }

    /// Access the shared statistics counters.
    pub fn stats(&self) -> &Arc<crate::vfs::stats::FsStats> {
        &self.state.stats
    }

    /// Admit before rendering; bytes and both guards stay owned through the
    /// last handle/reply clone. Rendering never silently truncates telemetry.
    pub(crate) fn create_virtual_stats_snapshot(
        &self,
        handle: bool,
    ) -> Result<bytes::Bytes, VfsError> {
        for _ in 0..3 {
            let limit = self.stats().render_allocation_limit();
            let output = self
                .meta_layer()
                .reserve_memory(crate::meta::layer::MetadataMemoryKind::Reply, limit as u64)?;
            let control = if handle {
                self.meta_layer()
                    .reserve_memory(crate::meta::layer::MetadataMemoryKind::Handle, 8192)?
            } else {
                None
            };
            match self.stats().render_bounded(limit) {
                Ok(text) => {
                    return Ok(bytes::Bytes::from_owner(
                        crate::vfs::stats::VirtualStatsSnapshot {
                            text,
                            _output: output,
                            _control: control,
                        },
                    ));
                }
                Err(_) => {
                    drop(output);
                    drop(control);
                }
            }
        }
        Err(crate::meta::store::MetaError::Internal(
            "statistics snapshot changed beyond its admitted bound".into(),
        )
        .into())
    }

    pub(crate) fn open_virtual_stats(&self) -> Result<u64, VfsError> {
        let fh = self.state.handles.next_handle()?;
        let snapshot = self.create_virtual_stats_snapshot(true)?;
        Ok(self.state.handles.allocate_stats(fh, snapshot))
    }

    pub(crate) fn virtual_stats_snapshot(&self, fh: u64) -> Option<bytes::Bytes> {
        self.state.handles.stats_snapshot(fh)
    }

    pub(crate) fn release_virtual_stats(&self, fh: u64) {
        self.state.handles.release_stats(fh);
    }

    fn vfs_timing_timer<'a>(
        &'a self,
        ops_counter: &'a crate::vfs::diagnostic::Counter,
        lat_counter: &'a crate::vfs::diagnostic::Counter,
    ) -> crate::vfs::stats::MaybeOpTimer<'a> {
        crate::vfs::stats::MaybeOpTimer::new(
            self.state.vfs_timing_enabled,
            ops_counter,
            lat_counter,
        )
    }

    pub(crate) fn meta_layer(&self) -> &M {
        self.core.meta_layer.as_ref()
    }

    pub(crate) fn register_fuse_read(
        &self,
        unique: u64,
    ) -> Result<
        (
            crate::vfs::fuse_read_cancel::ReadRegistration,
            futures_util::future::AbortRegistration,
        ),
        asyncfuse::Errno,
    > {
        let owner = self
            .meta_layer()
            .reserve_memory(crate::meta::layer::MetadataMemoryKind::Control, 1024)
            .map_err(|error| {
                asyncfuse::Errno::from(VfsError::from_meta(PathHint::none(), error))
            })?;
        self.state.fuse_read_cancel.register(unique, owner)
    }

    pub(crate) fn interrupt_fuse_read(&self, unique: u64) -> Result<(), asyncfuse::Errno> {
        self.state.fuse_read_cancel.interrupt(unique)
    }

    // Current packed MetadataMemoryGuard holds Arc<SnapshotOwnedPermit>. This charges
    // its requested allocation without changing Roots capacity or generic API.
    // Its final Arc deallocation/allocator padding proof remains an OPEN gate.
    fn client_roots_owner_bytes() -> u64 {
        #[cfg(feature = "workspace")]
        {
            (2 * std::mem::size_of::<usize>()
                + std::mem::size_of::<crate::workspace::packed::snapshot::SnapshotOwnedPermit>())
                as u64
        }
        #[cfg(not(feature = "workspace"))]
        {
            0
        }
    }

    pub(crate) fn begin_fuse_client_open(
        &self,
        ino: u64,
        kind: crate::vfs::fuse_read_cancel::ClientKind,
        unique: u64,
    ) -> Result<Option<crate::vfs::fuse_read_cancel::PendingClientOpen<'_>>, asyncfuse::Errno> {
        if !self.meta_layer().supports_fuse_read_cancellation() {
            return Ok(None);
        }
        // Preserve ENODEV for an already closed mount even if Roots is full.
        // begin_client_open repeats this check atomically after admission.
        self.state.fuse_read_cancel.check_client_open()?;
        let bytes = crate::vfs::fuse_read_cancel::ReadRegistry::client_requested_layout_bytes()
            .checked_add(Self::client_roots_owner_bytes())
            .ok_or(asyncfuse::Errno::from(libc::EOVERFLOW))?;
        let owner = self
            .meta_layer()
            .reserve_memory(crate::meta::layer::MetadataMemoryKind::Roots, bytes)
            .map_err(|error| {
                asyncfuse::Errno::from(VfsError::from_meta(PathHint::none(), error))
            })?;
        self.state
            .fuse_read_cancel
            .begin_client_open(ino, kind, unique, owner)
            .map(Some)
    }

    pub(crate) fn begin_fuse_client_release(
        &self,
        ino: u64,
        fh: u64,
        kind: crate::vfs::fuse_read_cancel::ClientKind,
    ) -> Result<Option<crate::vfs::fuse_read_cancel::ClientRelease<'_>>, asyncfuse::Errno> {
        if !self.meta_layer().supports_fuse_read_cancellation() || fh == 0 {
            return Ok(None);
        }
        self.state
            .fuse_read_cancel
            .begin_client_release(ino, fh, kind)
            .map(Some)
    }

    pub(crate) async fn prepare_fuse_client_unmount(&self) -> Result<(), asyncfuse::Errno> {
        self.state.fuse_read_cancel.prepare_unmount().await
    }

    pub(crate) async fn shutdown_fuse_reads(&self) {
        self.state.fuse_read_cancel.shutdown().await;
    }

    #[cfg(feature = "workspace")]
    pub(crate) fn requires_packed_mutation_drain(&self) -> bool {
        self.state.packed_mutation_gate.enabled()
    }

    #[cfg(test)]
    pub(crate) fn open_file_handle_count(&self) -> usize {
        self.state.handles.handles.len()
    }

    pub(crate) fn meta_layer_arc(&self) -> Arc<M> {
        Arc::clone(&self.core.meta_layer)
    }

    #[cfg(feature = "native-packed-base")]
    pub(crate) fn attach_native_runtime(
        &self,
        runtime: Arc<NativeDataRuntime>,
    ) -> Result<(), VfsError> {
        self.core
            .native_runtime
            .set(runtime)
            .map_err(|_| VfsError::Anyhow(anyhow::anyhow!("native runtime already attached")))
    }

    #[cfg(feature = "native-packed-base")]
    fn native_runtime(&self) -> Option<Arc<NativeDataRuntime>> {
        self.core.native_runtime.get().cloned()
    }

    fn file_handle(&self, fh: u64) -> Option<Arc<FileHandle<S, M>>> {
        self.state.handles.get(fh)
    }

    fn file_handle_required(&self, fh: u64) -> Result<Arc<FileHandle<S, M>>, VfsError> {
        self.file_handle(fh).ok_or(VfsError::StaleNetworkFileHandle)
    }

    pub(crate) async fn pin_file_handle(
        &self,
        fh: u64,
    ) -> Result<PinnedFileHandle<S, M>, VfsError> {
        let handle = self.file_handle_required(fh)?;
        let pin = handle.pin().await;
        self.check_handle_pin(pin)
    }

    fn try_pin_file_handle(&self, fh: u64) -> Result<PinnedFileHandle<S, M>, VfsError> {
        let handle = self.file_handle_required(fh)?;
        let pin = handle.try_pin().ok_or(VfsError::StaleNetworkFileHandle)?;
        self.check_handle_pin(pin)
    }

    fn check_handle_pin(
        &self,
        pin: PinnedFileHandle<S, M>,
    ) -> Result<PinnedFileHandle<S, M>, VfsError> {
        // Close may have won while pin() waited. Never validate a retired
        // handle, even if the numeric slot were subsequently reused.
        if !self
            .file_handle(pin.handle.fh)
            .is_some_and(|current| Arc::ptr_eq(&current, &pin.handle))
        {
            return Err(VfsError::StaleNetworkFileHandle);
        }
        Ok(pin)
    }

    pub(crate) fn pin_clone_source(
        &self,
        ino: i64,
        destination: &PinnedFileHandle<S, M>,
    ) -> Result<PinnedFileHandle<S, M>, VfsError> {
        if destination.handle.ino == ino && destination.handle.flags.read {
            return Ok(destination.clone());
        }
        for handle in self.file_handles_for_inode(ino) {
            if handle.flags.read
                // Never wait for a second pin while retaining the first: two
                // crossing copies plus queued closes must not deadlock.
                && let Ok(pin) = self.try_pin_file_handle(handle.fh)
            {
                return Ok(pin);
            }
        }
        Err(VfsError::StaleNetworkFileHandle)
    }

    pub(crate) fn mark_handle_write_dirty(&self, fh: u64) -> bool {
        self.state.handles.mark_write_dirty(fh)
    }

    pub(crate) fn begin_fuse_write(&self, ino: i64, unique: u64) -> FuseWriteGuard {
        self.state.fuse_write_order.begin(ino, unique)
    }

    pub(crate) async fn wait_for_prior_fuse_writes(&self, ino: i64, unique: u64) {
        self.state
            .fuse_write_order
            .wait_for_prior(ino, unique)
            .await;
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn set_fuse_mount_device(&self, device: Option<(u32, u32)>) {
        *self
            .state
            .fuse_mount_device
            .lock()
            .expect("fuse mount lock poisoned") = device;
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn fuse_mount_device(&self) -> Option<(u32, u32)> {
        *self
            .state
            .fuse_mount_device
            .lock()
            .expect("fuse mount lock poisoned")
    }

    pub(crate) fn set_fuse_notify(&self, notify: FuseNotify) {
        *self
            .state
            .fuse_notify
            .lock()
            .expect("fuse notify lock poisoned") = Some(notify);
    }

    /// Set once before mounting; all VFS clones share the same explicit policy.
    /// This overrides the zero permission TTL only on writable POSIX ACL mounts.
    ///
    /// # Panics
    /// Panics if the TTL has already been configured on this VFS or a clone.
    pub fn set_fuse_cache_ttl(&self, ttl: Duration) {
        self.state
            .fuse_cache_ttl
            .set(ttl)
            .expect("FUSE cache TTL already configured");
    }

    pub(crate) fn configured_fuse_cache_ttl(&self) -> Duration {
        self.state.fuse_cache_ttl.get().copied().unwrap_or_default()
    }

    fn fuse_notify(&self) -> Option<FuseNotify> {
        self.state
            .fuse_notify
            .lock()
            .expect("fuse notify lock poisoned")
            .clone()
    }

    fn notify_kernel_invalidate_inode_all(&self, ino: i64) {
        self.notify_kernel_invalidate_inode(ino, 0, FUSE_KERNEL_INVALIDATE_ALL_LEN);
    }

    async fn notify_kernel_invalidate_inode_all_and_wait(&self, ino: i64) {
        let Some(notify) = self.fuse_notify() else {
            return;
        };
        notify
            .invalid_inode(ino as u64, 0, FUSE_KERNEL_INVALIDATE_ALL_LEN)
            .await;
    }

    fn notify_kernel_invalidate_inode_range(&self, ino: i64, offset: u64, len: u64) {
        if len == 0 {
            return;
        }
        let Ok(offset) = i64::try_from(offset) else {
            return;
        };
        let len = i64::try_from(len).unwrap_or(i64::MAX);
        self.notify_kernel_invalidate_inode(ino, offset, len);
    }

    fn notify_kernel_invalidate_inode(&self, ino: i64, offset: i64, len: i64) {
        let Some(notify) = self.fuse_notify() else {
            return;
        };
        tokio::spawn(async move {
            notify.invalid_inode(ino as u64, offset, len).await;
        });
    }

    fn update_split_write_barrier(&self, ino: i64, offset: u64, written: usize) {
        if written == 0 {
            return;
        }

        let should_clear = self
            .state
            .split_write_barriers
            .get(&ino)
            .is_some_and(|barrier| barrier.boundary == offset);
        if should_clear {
            if let Some((_, barrier)) = self.state.split_write_barriers.remove(&ino) {
                barrier.notify.notify_waiters();
            }
            return;
        }

        let written = written as u64;
        let end = offset.saturating_add(written);
        let prefix_to_alignment = !offset.is_multiple_of(FUSE_SPLIT_WRITE_ALIGNMENT)
            && end.is_multiple_of(FUSE_SPLIT_WRITE_ALIGNMENT)
            && written <= FUSE_SPLIT_WRITE_ALIGNMENT;
        if prefix_to_alignment {
            let ttl = if self.has_posix_locks_for_inode(ino) {
                FUSE_LOCKED_SPLIT_WRITE_BARRIER_TTL
            } else {
                FUSE_SPLIT_WRITE_BARRIER_TTL
            };
            self.state.split_write_barriers.insert(
                ino,
                SplitWriteBarrier {
                    boundary: end,
                    until: Instant::now() + ttl,
                    notify: Arc::new(Notify::new()),
                },
            );
        }
    }

    async fn wait_split_write_barrier(&self, ino: i64, offset: u64, len: usize) {
        if len == 0 {
            return;
        }

        let end = offset.saturating_add(len as u64);
        let Some(barrier) = self
            .state
            .split_write_barriers
            .get(&ino)
            .map(|barrier| barrier.value().clone())
        else {
            return;
        };
        if end <= barrier.boundary {
            return;
        }

        let now = Instant::now();
        if now >= barrier.until {
            self.state.split_write_barriers.remove(&ino);
            return;
        }

        let notified = barrier.notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let still_current = self
            .state
            .split_write_barriers
            .get(&ino)
            .is_some_and(|current| {
                current.boundary == barrier.boundary
                    && Arc::ptr_eq(&current.notify, &barrier.notify)
            });
        if !still_current {
            return;
        }

        tokio::select! {
            _ = notified => {}
            _ = tokio::time::sleep(barrier.until - now) => {
                let _ = self.state.split_write_barriers.remove_if(&ino, |_, current| {
                    current.boundary == barrier.boundary
                        && Arc::ptr_eq(&current.notify, &barrier.notify)
                });
            }
        }
    }

    pub(crate) fn handle_allows_write_for_inode(&self, fh: u64, ino: i64) -> bool {
        self.file_handle(fh)
            .map(|handle| handle.ino == ino && handle.flags.write)
            .unwrap_or(false)
    }

    fn file_handles_for_inode(&self, ino: i64) -> Vec<Arc<FileHandle<S, M>>> {
        self.state
            .handles
            .handles_for(ino)
            .into_iter()
            .filter_map(|fh| self.file_handle(fh))
            .collect()
    }

    fn dir_handle(&self, fh: u64) -> Option<Arc<DirHandle>> {
        self.state.handles.get_dir(fh)
    }

    fn release_dir_handle_required(&self, fh: u64) -> Result<Arc<DirHandle>, VfsError> {
        self.state
            .handles
            .release_dir(fh)
            .ok_or(VfsError::StaleNetworkFileHandle)
    }

    pub(crate) fn inode_size_cached(&self, ino: i64) -> Option<u64> {
        self.state.inodes.get(&ino).map(|inode| inode.file_size())
    }

    fn extend_local_file_size(&self, ino: i64, min_size: u64) {
        if let Some(inode) = self.state.inodes.get(&ino)
            && min_size > inode.file_size()
        {
            inode.extend_size(min_size);
        }

        for handle in self.file_handles_for_inode(ino) {
            handle.extend_size(min_size);
        }
    }

    pub(crate) async fn inode_size(&self, ino: i64) -> Result<u64, VfsError> {
        if let Some(size) = self.inode_size_cached(ino) {
            return Ok(size);
        }

        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        Ok(attr.size)
    }

    async fn try_sparse_zero_extend(
        &self,
        ino: i64,
        offset: u64,
        data: &[u8],
        visible_size: u64,
    ) -> Result<bool, VfsError> {
        // JuiceFS stores holes with slice id 0. BrewFS slice precedence is based
        // on monotonically increasing slice ids, so sparse-zero writes stay a
        // VFS fast path instead of materializing id-0 slice metadata.
        if data.is_empty()
            || data.len() > SPARSE_ZERO_MAX_SCAN_BYTES
            || data.iter().any(|&byte| byte != 0)
        {
            return Ok(false);
        }

        if self.state.writer.has_dirty_state(ino as u64).await {
            return Ok(false);
        }

        let new_end = offset
            .checked_add(data.len() as u64)
            .ok_or(VfsError::InvalidInput)?;

        if offset < visible_size
            && self
                .range_has_committed_slices(ino, offset, data.len())
                .await?
        {
            return Ok(false);
        }

        if new_end > visible_size {
            self.meta_extend_file_size(ino, new_end).await?;
        }

        if let Some(inode) = self.state.inodes.get(&ino) {
            inode.extend_size(new_end);
            inode.extend_committed_size(new_end);
        }
        self.extend_local_file_size(ino, new_end);

        let _ = self
            .state
            .reader
            .invalidate(ino as u64, offset, data.len())
            .await;

        Ok(true)
    }

    async fn range_has_committed_slices(
        &self,
        ino: i64,
        offset: u64,
        len: usize,
    ) -> Result<bool, VfsError> {
        #[cfg(feature = "workspace")]
        if let Some(provider) = self.core.backend.workspace_read_plan() {
            return provider
                .range_has_data(ino, offset, len as u64)
                .await
                .map_err(|err| VfsError::from_meta(PathHint::none(), err));
        }

        let layout = self.core.layout;
        for span in split_chunk_spans(layout, offset, len) {
            let chunk_id = chunk_id_for(ino, span.index).map_err(VfsError::from)?;
            let span_start = span.offset;
            let span_end = span.offset + span.len;
            let slices = self
                .meta_layer()
                .get_slices(chunk_id)
                .await
                .map_err(|err| VfsError::from_meta(PathHint::none(), err))?;

            if slices.iter().any(|slice| {
                let slice_start = slice.offset;
                let slice_end = slice.offset + slice.length;
                slice_start < span_end && span_start < slice_end
            }) {
                return Ok(true);
            }
        }

        Ok(false)
    }

    /// get the node's parent inode.
    pub async fn parent_of(&self, ino: i64) -> Option<i64> {
        self.meta_get_dir_parent(ino).await.ok().flatten()
    }

    /// get the node's fullpath.
    pub async fn path_of(&self, ino: i64) -> Option<String> {
        self.meta_get_paths(ino)
            .await
            .ok()
            .and_then(|paths| paths.into_iter().next())
    }

    /// get all known paths for a node.
    pub async fn paths_of(&self, ino: i64) -> Result<Vec<String>, VfsError> {
        self.meta_get_paths(ino).await
    }

    // Compatibility entry; asynchronous consumers retain the owned form below.
    #[allow(dead_code)]
    pub(crate) async fn paths_of_bytes(&self, ino: i64) -> Result<Vec<Vec<u8>>, VfsError> {
        self.meta_get_paths_bytes(ino).await
    }

    pub(crate) async fn paths_of_bytes_owned(
        &self,
        ino: i64,
    ) -> Result<crate::meta::layer::OwnedPaths, VfsError> {
        self.meta_get_paths_bytes_owned(ino).await
    }

    /// get the node's child inode by name.
    pub(crate) async fn child_of(&self, parent: i64, name: &str) -> Option<i64> {
        self.child_of_checked(parent, name).await.ok().flatten()
    }

    /// Preserve metadata errors when resolving a permission-check ancestor.
    pub(crate) async fn child_of_checked(
        &self,
        parent: i64,
        name: &str,
    ) -> Result<Option<i64>, VfsError> {
        self.meta_lookup(parent, name).await
    }

    /// get the node's child inode and attributes by name.
    pub(crate) async fn child_attr_of(
        &self,
        parent: i64,
        name: &str,
    ) -> Result<Option<(i64, FileAttr)>, VfsError> {
        let Some((ino, mut attr)) = self.meta_lookup_with_attr(parent, name).await? else {
            return Ok(None);
        };

        // close-to-open semantics: if there is a local state, it should be considered as the newest state.
        if self.meta_layer().shared_multi_mount() {
            if self.state.handles.has_write_handle(ino) {
                if let Some(size) = self.inode_size_cached(ino) {
                    attr.size = size;
                }
            } else if let Some(inode) = self.state.inodes.get(&ino)
                && inode.file_size() != attr.size
            {
                inode.set_size(attr.size);
                inode.set_committed_size(attr.size);
                inode.invalidate_allocated_blocks();
            }
        } else if let Some(size) = self.inode_size_cached(ino) {
            attr.size = size;
        }

        tracing::debug!(ino, nlink = attr.nlink, kind = ?attr.kind, "child_attr_of");
        Ok(Some((ino, attr)))
    }

    pub(crate) async fn child_attr_of_bytes(
        &self,
        parent: i64,
        name: &[u8],
    ) -> Result<Option<(i64, FileAttr)>, VfsError> {
        let Some((ino, mut attr)) = self.meta_lookup_with_attr_bytes(parent, name).await? else {
            return Ok(None);
        };
        if self.meta_layer().shared_multi_mount() {
            if self.state.handles.has_write_handle(ino) {
                if let Some(size) = self.inode_size_cached(ino) {
                    attr.size = size;
                }
            } else if let Some(inode) = self.state.inodes.get(&ino)
                && inode.file_size() != attr.size
            {
                inode.set_size(attr.size);
                inode.set_committed_size(attr.size);
                inode.invalidate_allocated_blocks();
            }
        } else if let Some(size) = self.inode_size_cached(ino) {
            attr.size = size;
        }
        tracing::debug!(ino, nlink = attr.nlink, kind = ?attr.kind, "child_attr_of_bytes");
        Ok(Some((ino, attr)))
    }

    #[tracing::instrument(level = "trace", skip(self), fields(ino))]
    pub(crate) async fn stat_ino(&self, ino: i64) -> Option<FileAttr> {
        self.stat_ino_checked(ino).await.ok().flatten()
    }

    /// Distinguish an absent inode from a metadata/backend failure.
    /// Like `stat_ino`, successful reads include the current local size.
    #[tracing::instrument(level = "trace", skip(self), fields(ino))]
    pub(crate) async fn stat_ino_checked(&self, ino: i64) -> Result<Option<FileAttr>, VfsError> {
        let Some(mut attr) = self.meta_stat(ino).await? else {
            return Ok(None);
        };

        // close-to-open semantics: if there is a local state, it should be considered as the newest state.
        if self.meta_layer().shared_multi_mount() {
            if self.state.handles.has_write_handle(ino) {
                if let Some(size) = self.inode_size_cached(ino) {
                    attr.size = size;
                }
            } else if let Some(inode) = self.state.inodes.get(&ino)
                && inode.file_size() != attr.size
            {
                inode.set_size(attr.size);
                inode.set_committed_size(attr.size);
                inode.invalidate_allocated_blocks();
            }
        } else if let Some(size) = self.inode_size_cached(ino) {
            attr.size = size;
        }

        tracing::debug!(ino, nlink = attr.nlink, kind = ?attr.kind, "stat_ino");
        Ok(Some(attr))
    }

    pub(crate) fn blocks_for_attr(&self, attr: &FileAttr) -> u64 {
        if let Some(inode) = self.state.inodes.get(&attr.ino)
            && let Some(blocks) = inode.allocated_blocks_512()
        {
            return blocks;
        }
        // Fall back to the metadata-provided value.  For backends that haven't
        // implemented accurate block tracking yet, this is `size.div_ceil(512)`.
        attr.blocks
    }

    /// Returns the current time as nanoseconds since UNIX_EPOCH.
    fn current_timestamp_nanos() -> Result<i64, VfsError> {
        use std::time::{SystemTime, UNIX_EPOCH};
        Ok(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| VfsError::Other)?
            .as_nanos() as i64)
    }

    /// Update atime (access time) for an inode to current time
    pub(crate) async fn update_atime(&self, ino: i64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_update_atime(ino).await })
                .await?;
        }
        self.packed_owned_update_atime(ino).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_update_atime(&self, ino: i64) -> Result<(), VfsError> {
        let now = Self::current_timestamp_nanos()?;

        let req = SetAttrRequest {
            atime: Some(now),
            ..Default::default()
        };

        self.meta_set_attr(ino, &req, SetAttrFlags::empty()).await?;

        // Update handle cache if exists
        if let Some(mut attr) = self.state.handles.attr_for_inode(ino) {
            attr.atime = now;
            self.state.handles.update_attr_for_inode(ino, &attr);
        }

        Ok(())
    }

    /// Update mtime and ctime for an inode to current time
    /// This is called during flush/fsync to handle mmap writes where the kernel
    /// doesn't call the write() callback
    pub(crate) async fn update_mtime_ctime(&self, ino: i64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_update_mtime_ctime(ino).await })
                .await?;
        }
        self.packed_owned_update_mtime_ctime(ino).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_update_mtime_ctime(&self, ino: i64) -> Result<(), VfsError> {
        let now = Self::current_timestamp_nanos()?;
        let local_size = self.inode_size_cached(ino);

        let req = SetAttrRequest {
            size: local_size,
            mtime: Some(now),
            ctime: Some(now),
            ..Default::default()
        };

        let mut attr = self.meta_set_attr(ino, &req, SetAttrFlags::empty()).await?;
        if let Some(size) = local_size {
            attr.size = attr.size.max(size);
            if let Some(inode) = self.state.inodes.get(&ino) {
                inode.extend_committed_size(size);
            }
        }

        // Update handle cache if exists
        if let Some(mut cached_attr) = self.state.handles.attr_for_inode(ino) {
            if let Some(size) = local_size {
                cached_attr.size = cached_attr.size.max(size);
            }
            cached_attr.size = cached_attr.size.max(attr.size);
            cached_attr.mtime = now;
            cached_attr.ctime = now;
            self.state.handles.update_attr_for_inode(ino, &cached_attr);
        }

        Ok(())
    }

    fn refresh_cached_handle_mtime_ctime(&self, ino: i64) {
        let Ok(now) = Self::current_timestamp_nanos() else {
            return;
        };
        let local_size = self.inode_size_cached(ino);
        if let Some(size) = local_size
            && let Some(inode) = self.state.inodes.get(&ino)
        {
            inode.extend_committed_size(size);
        }
        if let Some(mut cached_attr) = self.state.handles.attr_for_inode(ino) {
            if let Some(size) = local_size {
                cached_attr.size = cached_attr.size.max(size);
            }
            cached_attr.mtime = cached_attr.mtime.max(now);
            cached_attr.ctime = cached_attr.ctime.max(now);
            self.state.handles.update_attr_for_inode(ino, &cached_attr);
        }
    }

    fn flush_needs_mtime_ctime_update(
        dirty_state: WriteDirtyState,
        flushed_pending: bool,
        write_updates_mtime_ctime: bool,
    ) -> bool {
        if write_updates_mtime_ctime && flushed_pending {
            return false;
        }
        if !dirty_state.dirty {
            return flushed_pending;
        }
        dirty_state.needs_timestamp_update
    }

    /// List directory entries by inode
    #[tracing::instrument(level = "trace", skip(self), fields(ino))]
    pub(crate) async fn readdir_ino(&self, ino: i64) -> Option<Vec<DirEntry>> {
        let meta_entries = self.meta_readdir(ino).await.ok()?;

        let entries: Vec<DirEntry> = meta_entries
            .into_iter()
            .map(|e| DirEntry {
                name: e.name,
                ino: e.ino,
                kind: e.kind,
            })
            .collect();
        Some(entries)
    }

    /// Normalize a path by stripping redundant separators and ensuring it starts with `/`.
    /// Does not resolve `.` or `..`.
    fn norm_path(p: &str) -> String {
        if p.is_empty() {
            return "/".into();
        }
        let parts: Vec<&str> = p.split('/').filter(|s| !s.is_empty()).collect();
        let mut out = String::from("/");
        out.push_str(&parts.join("/"));
        if out.is_empty() { "/".into() } else { out }
    }

    /// Split a normalized path into parent directory and basename.
    fn split_dir_file(path: &str) -> (String, String) {
        let n = path.rfind('/').unwrap_or(0);
        if n == 0 {
            ("/".into(), path[1..].into())
        } else {
            (path[..n].into(), path[n + 1..].into())
        }
    }

    /// Recursively create directories (mkdir -p behavior).
    /// - If an intermediate component exists as a file, return "not a directory".
    /// - Idempotent: existing directories simply return their inode.
    /// - Returns the inode of the target directory.
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn mkdir_p(&self, path: &str) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_mkdir_p(&path).await })
                .await?;
        }
        self.packed_owned_mkdir_p(path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_mkdir_p(&self, path: &str) -> Result<i64, VfsError> {
        let path = Self::norm_path(path);
        if &path == "/" {
            return Ok(self.core.root);
        }
        if let Some((ino, _attr)) = self.meta_lookup_path(&path).await? {
            return Ok(ino);
        }
        let mut cur_ino = self.core.root;
        for part in path.trim_start_matches('/').split('/') {
            if part.is_empty() {
                continue;
            }
            let child = self.meta_lookup(cur_ino, part).await?;
            match child {
                Some(ino) => {
                    let attr = self
                        .meta_stat_required(ino, PathHint::some(path.as_str()))
                        .await?;
                    if attr.kind != FileType::Dir {
                        return Err(VfsError::NotADirectory {
                            path: PathHint::some(path.as_str()),
                        });
                    }
                    cur_ino = ino;
                }
                None => {
                    let ino = self.meta_mkdir(cur_ino, part.to_string()).await?;
                    cur_ino = ino;
                }
            }
        }
        Ok(cur_ino)
    }

    /// Create a single directory (non-recursive).
    ///
    /// - Parent directory must exist.
    /// - If the target already exists as a directory, returns its inode.
    /// - If the target exists as a non-directory, returns `AlreadyExists`.
    /// - If parent does not exist, returns `NotFound`.
    pub async fn mkdir_err(&self, path: &str) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_mkdir_err(&path).await })
                .await?;
        }
        self.packed_owned_mkdir_err(path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_mkdir_err(&self, path: &str) -> Result<i64, VfsError> {
        let path = Self::norm_path(path);
        if path == "/" {
            return Ok(self.core.root);
        }

        let (dir, name) = Self::split_dir_file(&path);
        if name.is_empty() {
            return Err(VfsError::InvalidFilename);
        }

        let parent_ino = self.resolve_parent_inode(&dir).await?;

        self.mkdir_at(parent_ino, &name).await
    }

    /// Create a regular file in an existing parent directory (std-like behavior).
    ///
    /// - Does not create parent directories.
    /// - If the target exists and `create_new` is true, returns `AlreadyExists`.
    /// - If the target exists as a directory, returns `IsADirectory`.
    pub async fn create_file_in_existing_dir_err(
        &self,
        path: &str,
        create_new: bool,
    ) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_create_file_in_existing_dir_err(&path, create_new)
                        .await
                })
                .await?;
        }
        self.packed_owned_create_file_in_existing_dir_err(path, create_new)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_file_in_existing_dir_err(
        &self,
        path: &str,
        create_new: bool,
    ) -> Result<i64, VfsError> {
        let path = Self::norm_path(path);
        if path == "/" {
            return Err(VfsError::IsADirectory { path: path.into() });
        }

        let (dir, name) = Self::split_dir_file(&path);
        if name.is_empty() {
            return Err(VfsError::InvalidFilename);
        }

        let parent_ino = self.resolve_parent_inode(&dir).await?;

        self.create_file_at(parent_ino, &name, create_new).await
    }

    /// Create a regular file (running `mkdir_p` on its parent if needed).
    /// - If a directory with the same name exists, returns "is a directory".
    /// - If the file already exists, returns its inode instead of creating a new one.
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn create_file(&self, path: &str) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_create_file(&path).await })
                .await?;
        }
        self.packed_owned_create_file(path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_file(&self, path: &str) -> Result<i64, VfsError> {
        let path = Self::norm_path(path);
        let (dir, name) = Self::split_dir_file(&path);
        let dir_ino = self.mkdir_p(&dir).await?;
        self.create_file_at(dir_ino, &name, false).await
    }

    /// Create a hard link using inode numbers directly, avoiding path reconstruction.
    /// This is the preferred path from FUSE which already has the inodes.
    #[tracing::instrument(level = "debug", skip(self), fields(src_ino, parent_ino, name))]
    pub(crate) async fn link_by_ino(
        &self,
        src_ino: i64,
        parent_ino: i64,
        name: &str,
    ) -> Result<FileAttr, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_link_by_ino(src_ino, parent_ino, &name)
                        .await
                })
                .await?;
        }
        self.packed_owned_link_by_ino(src_ino, parent_ino, name)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_link_by_ino(
        &self,
        src_ino: i64,
        parent_ino: i64,
        name: &str,
    ) -> Result<FileAttr, VfsError> {
        Self::validate_entry_name(name)?;

        let attr = self.meta_link(src_ino, parent_ino, name).await?;

        Ok(attr)
    }

    /// Create a directory using a parent inode and entry name directly.
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name))]
    async fn mkdir_at_inner(
        &self,
        parent_ino: i64,
        name: &str,
        existing_dir_ok: bool,
    ) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_mkdir_at_inner(parent_ino, &name, existing_dir_ok)
                        .await
                })
                .await?;
        }
        self.packed_owned_mkdir_at_inner(parent_ino, name, existing_dir_ok)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_mkdir_at_inner(
        &self,
        parent_ino: i64,
        name: &str,
        existing_dir_ok: bool,
    ) -> Result<i64, VfsError> {
        Self::validate_entry_name(name)?;

        match self.meta_mkdir(parent_ino, name.to_string()).await {
            Ok(ino) => Ok(ino),
            Err(VfsError::AlreadyExists { .. }) => {
                if !existing_dir_ok {
                    return Err(VfsError::AlreadyExists {
                        path: PathHint::none(),
                    });
                }

                let Some(existing) = self.meta_lookup(parent_ino, name).await? else {
                    return Err(VfsError::AlreadyExists {
                        path: PathHint::none(),
                    });
                };
                let attr = self.meta_stat_required(existing, PathHint::none()).await?;
                if attr.kind == FileType::Dir {
                    Ok(existing)
                } else {
                    Err(VfsError::AlreadyExists {
                        path: PathHint::none(),
                    })
                }
            }
            Err(VfsError::NotFound { path }) => {
                if let Some(parent_attr) = self.meta_stat(parent_ino).await?
                    && parent_attr.kind != FileType::Dir
                {
                    return Err(VfsError::NotADirectory {
                        path: PathHint::none(),
                    });
                }
                Err(VfsError::NotFound { path })
            }
            Err(err) => Err(err),
        }
    }

    pub(crate) async fn mkdir_at(&self, parent_ino: i64, name: &str) -> Result<i64, VfsError> {
        self.mkdir_at_inner(parent_ino, name, true).await
    }

    pub(crate) async fn mkdir_at_new(&self, parent_ino: i64, name: &str) -> Result<i64, VfsError> {
        self.mkdir_at_inner(parent_ino, name, false).await
    }

    #[tracing::instrument(
        level = "debug",
        skip(self),
        fields(parent_ino, name, create_new, has_attrs = create_attrs.is_some())
    )]
    async fn create_file_at_inner(
        &self,
        parent_ino: i64,
        name: &str,
        create_new: bool,
        create_attrs: Option<(u32, u32, u32, u32)>,
    ) -> Result<CreateFileAtResult, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_create_file_at_inner(
                        parent_ino,
                        &name,
                        create_new,
                        create_attrs,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_create_file_at_inner(parent_ino, name, create_new, create_attrs)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_file_at_inner(
        &self,
        parent_ino: i64,
        name: &str,
        create_new: bool,
        create_attrs: Option<(u32, u32, u32, u32)>,
    ) -> Result<CreateFileAtResult, VfsError> {
        let _total_timer = self.vfs_timing_timer(
            &self.stats().vfs_create_total_ops,
            &self.stats().vfs_create_total_lat_us,
        );
        Self::validate_entry_name(name)?;

        let create_result = {
            let _meta_timer = self.vfs_timing_timer(
                &self.stats().vfs_create_meta_ops,
                &self.stats().vfs_create_meta_lat_us,
            );
            if let Some((mode, umask, uid, gid)) = create_attrs {
                match self
                    .meta_create_node_with_umask(
                        parent_ino,
                        name.to_string(),
                        FileType::File,
                        mode,
                        umask,
                        uid,
                        gid,
                        0,
                    )
                    .await
                {
                    Ok(created) => Ok((created.ino, created.attr, true)),
                    Err(VfsError::Unsupported) => self
                        .meta_create_file_with_attr(parent_ino, name.to_string())
                        .await
                        .map(|created| (created.ino, created.attr, false)),
                    Err(err) => Err(err),
                }
            } else {
                self.meta_create_file_with_attr(parent_ino, name.to_string())
                    .await
                    .map(|created| (created.ino, created.attr, false))
            }
        };

        match create_result {
            Ok((ino, attr, attrs_applied)) => Ok(CreateFileAtResult {
                ino,
                attr,
                created: true,
                attrs_applied,
            }),
            Err(VfsError::AlreadyExists { .. }) => {
                if create_new {
                    return Err(VfsError::AlreadyExists {
                        path: PathHint::none(),
                    });
                }
                let existing = self.meta_lookup(parent_ino, name).await?.ok_or_else(|| {
                    VfsError::AlreadyExists {
                        path: PathHint::none(),
                    }
                })?;
                let attr = self.meta_stat_required(existing, PathHint::none()).await?;
                if attr.kind == FileType::Dir {
                    Err(VfsError::IsADirectory {
                        path: PathHint::none(),
                    })
                } else {
                    Ok(CreateFileAtResult {
                        ino: existing,
                        attr: Some(attr),
                        created: false,
                        attrs_applied: false,
                    })
                }
            }
            Err(VfsError::NotFound { path }) => {
                if let Some(parent_attr) = self.meta_stat(parent_ino).await?
                    && parent_attr.kind != FileType::Dir
                {
                    return Err(VfsError::NotADirectory {
                        path: PathHint::none(),
                    });
                }
                Err(VfsError::NotFound { path })
            }
            Err(err) => Err(err),
        }
    }

    /// Create or open a regular file using a parent inode and entry name directly.
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name, create_new))]
    pub(crate) async fn create_file_at(
        &self,
        parent_ino: i64,
        name: &str,
        create_new: bool,
    ) -> Result<i64, VfsError> {
        Ok(self
            .create_file_at_inner(parent_ino, name, create_new, None)
            .await?
            .ino)
    }

    /// Create or open a regular file and ask capable metadata backends to apply
    /// mode/uid/gid in the same metadata mutation.
    #[tracing::instrument(
        level = "debug",
        skip(self),
        fields(parent_ino, name, create_new, mode, uid, gid)
    )]
    pub(crate) async fn create_file_at_with_attrs(
        &self,
        parent_ino: i64,
        name: &str,
        create_new: bool,
        mode: u32,
        uid: u32,
        gid: u32,
    ) -> Result<CreateFileAtResult, VfsError> {
        self.create_file_at_inner(
            parent_ino,
            name,
            create_new,
            Some((mode & 0o7777, 0, uid, gid)),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_file_at_with_umask(
        &self,
        parent: i64,
        name: &str,
        create_new: bool,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
    ) -> Result<CreateFileAtResult, VfsError> {
        self.create_file_at_inner(
            parent,
            name,
            create_new,
            Some((mode & 0o7777, umask, uid, gid)),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_node_at_with_umask(
        &self,
        parent: i64,
        name: &str,
        kind: FileType,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<CreateEntryResult, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_create_node_at_with_umask(
                        parent, &name, kind, mode, umask, uid, gid, rdev,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_create_node_at_with_umask(parent, name, kind, mode, umask, uid, gid, rdev)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_node_at_with_umask(
        &self,
        parent: i64,
        name: &str,
        kind: FileType,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<CreateEntryResult, VfsError> {
        Self::validate_entry_name(name)?;
        self.meta_create_node_with_umask(
            parent,
            name.to_string(),
            kind,
            mode,
            umask,
            uid,
            gid,
            rdev,
        )
        .await
    }

    /// Create a non-directory special node using a parent inode and entry name.
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name, kind = ?kind, mode, rdev))]
    pub(crate) async fn create_special_node_at(
        &self,
        parent_ino: i64,
        name: &str,
        kind: FileType,
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_create_special_node_at(
                        parent_ino, &name, kind, mode, uid, gid, rdev,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_create_special_node_at(parent_ino, name, kind, mode, uid, gid, rdev)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_special_node_at(
        &self,
        parent_ino: i64,
        name: &str,
        kind: FileType,
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<i64, VfsError> {
        if name.is_empty() || name.contains('/') || name.contains('\0') {
            return Err(VfsError::InvalidFilename);
        }
        if !kind.is_special_node() {
            return Err(VfsError::InvalidInput);
        }

        self.meta_create_node(parent_ino, name.to_string(), kind, mode, uid, gid, rdev)
            .await
    }

    /// Create a symbolic link using a parent inode and entry name directly.
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name))]
    pub(crate) async fn create_symlink_at(
        &self,
        parent_ino: i64,
        name: &str,
        target: &str,
    ) -> Result<(i64, FileAttr), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len(), target.len()])?;
            let name = name.to_owned();
            let target = target.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_create_symlink_at(parent_ino, &name, &target)
                        .await
                })
                .await?;
        }
        self.packed_owned_create_symlink_at(parent_ino, name, target)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_symlink_at(
        &self,
        parent_ino: i64,
        name: &str,
        target: &str,
    ) -> Result<(i64, FileAttr), VfsError> {
        Self::validate_entry_name(name)?;

        let parent_attr = self
            .meta_stat_required(parent_ino, PathHint::none())
            .await?;
        if parent_attr.kind != FileType::Dir {
            return Err(VfsError::NotADirectory {
                path: PathHint::none(),
            });
        }

        if self.meta_lookup(parent_ino, name).await?.is_some() {
            return Err(VfsError::AlreadyExists {
                path: PathHint::none(),
            });
        }

        let result = self.meta_symlink(parent_ino, name, target).await?;
        Ok(result)
    }

    /// Remove a regular file or symlink using parent inode and name directly.
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name))]
    pub(crate) async fn unlink_at(&self, parent_ino: i64, name: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_unlink_at(parent_ino, &name).await })
                .await?;
        }
        self.packed_owned_unlink_at(parent_ino, name).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_unlink_at(&self, parent_ino: i64, name: &str) -> Result<(), VfsError> {
        let _total_timer = self.vfs_timing_timer(
            &self.stats().vfs_unlink_total_ops,
            &self.stats().vfs_unlink_total_lat_us,
        );
        Self::validate_entry_name(name)?;

        let ino = {
            let _lookup_timer = self.vfs_timing_timer(
                &self.stats().vfs_unlink_lookup_ops,
                &self.stats().vfs_unlink_lookup_lat_us,
            );
            self.meta_lookup_required(parent_ino, name, PathHint::none())
                .await?
        };
        let attr = {
            let _stat_timer = self.vfs_timing_timer(
                &self.stats().vfs_unlink_stat_ops,
                &self.stats().vfs_unlink_stat_lat_us,
            );
            self.meta_stat_required(ino, PathHint::none()).await?
        };
        if attr.kind == FileType::Dir {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }

        self.unlink_at_with_known_attr_inner(parent_ino, name, ino, attr)
            .await
    }

    /// Remove a regular file or symlink after the caller has already resolved
    /// the child inode and attributes. This avoids duplicate lookup/stat work
    /// on the FUSE unlink path while keeping store-level unlink checks.
    #[tracing::instrument(level = "debug", skip(self, attr), fields(parent_ino, name, ino))]
    pub(crate) async fn unlink_at_with_known_attr(
        &self,
        parent_ino: i64,
        name: &str,
        ino: i64,
        attr: FileAttr,
    ) -> Result<(), VfsError> {
        let _total_timer = self.vfs_timing_timer(
            &self.stats().vfs_unlink_total_ops,
            &self.stats().vfs_unlink_total_lat_us,
        );
        Self::validate_entry_name(name)?;

        self.unlink_at_with_known_attr_inner(parent_ino, name, ino, attr)
            .await
    }

    async fn unlink_at_with_known_attr_inner(
        &self,
        parent_ino: i64,
        name: &str,
        ino: i64,
        attr: FileAttr,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_unlink_at_with_known_attr_inner(parent_ino, &name, ino, attr)
                        .await
                })
                .await?;
        }
        self.packed_owned_unlink_at_with_known_attr_inner(parent_ino, name, ino, attr)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_unlink_at_with_known_attr_inner(
        &self,
        parent_ino: i64,
        name: &str,
        ino: i64,
        attr: FileAttr,
    ) -> Result<(), VfsError> {
        if attr.kind == FileType::Dir {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }

        {
            let _meta_timer = self.vfs_timing_timer(
                &self.stats().vfs_unlink_meta_ops,
                &self.stats().vfs_unlink_meta_lat_us,
            );
            self.meta_unlink(parent_ino, name).await?;
        }
        {
            let _recent_timer = self.vfs_timing_timer(
                &self.stats().vfs_unlink_recent_ops,
                &self.stats().vfs_unlink_recent_lat_us,
            );
            self.remember_recently_unlinked_attr(ino, attr);
        }
        self.discard_closed_unlinked_inode_state(ino).await;
        Ok(())
    }

    /// Remove an empty directory using parent inode and name directly.
    #[tracing::instrument(level = "debug", skip(self), fields(parent_ino, name))]
    pub(crate) async fn rmdir_at(&self, parent_ino: i64, name: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rmdir_at(parent_ino, &name).await })
                .await?;
        }
        self.packed_owned_rmdir_at(parent_ino, name).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rmdir_at(&self, parent_ino: i64, name: &str) -> Result<(), VfsError> {
        Self::validate_entry_name(name)?;

        let ino = self
            .meta_lookup_required(parent_ino, name, PathHint::none())
            .await?;
        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        if attr.kind != FileType::Dir {
            return Err(VfsError::NotADirectory {
                path: PathHint::none(),
            });
        }
        if !self.meta_directory_is_empty(ino).await? {
            return Err(VfsError::DirectoryNotEmpty {
                path: PathHint::none(),
            });
        }

        self.meta_rmdir(parent_ino, name).await?;
        Ok(())
    }

    async fn parent_is_descendant_of(
        &self,
        mut parent_ino: i64,
        ancestor_ino: i64,
    ) -> Result<bool, VfsError> {
        let mut visited = HashSet::new();
        while parent_ino != self.core.root {
            if parent_ino == ancestor_ino {
                return Ok(true);
            }
            if !visited.insert(parent_ino) {
                return Err(VfsError::CircularRename {
                    path: PathHint::none(),
                });
            }
            match self.meta_get_dir_parent(parent_ino).await? {
                Some(next) if next != parent_ino => parent_ino = next,
                _ => return Ok(false),
            }
        }
        Ok(ancestor_ino == self.core.root)
    }

    /// Rename an entry using parent inodes and names directly.
    #[tracing::instrument(
        level = "debug",
        skip(self),
        fields(old_parent_ino, old_name, new_parent_ino, new_name)
    )]
    pub(crate) async fn rename_at(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: &str,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old_name.len(), new_name.len()])?;
            let old_name = old_name.to_owned();
            let new_name = new_name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_rename_at(old_parent_ino, &old_name, new_parent_ino, &new_name)
                        .await
                })
                .await?;
        }
        self.packed_owned_rename_at(old_parent_ino, old_name, new_parent_ino, new_name)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_at(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: &str,
    ) -> Result<(), VfsError> {
        Self::validate_entry_name(old_name)?;
        Self::validate_entry_name(new_name)?;

        if old_parent_ino == new_parent_ino && old_name == new_name {
            return Ok(());
        }

        let src_ino = self
            .meta_lookup_required(old_parent_ino, old_name, PathHint::none())
            .await?;
        let src_attr = self.meta_stat_required(src_ino, PathHint::none()).await?;

        let new_parent_attr = self
            .meta_stat_required(new_parent_ino, PathHint::none())
            .await?;

        self.rename_at_with_known_attrs(
            old_parent_ino,
            old_name,
            new_parent_ino,
            new_name.to_string(),
            src_ino,
            &src_attr,
            &new_parent_attr,
            None,
        )
        .await
    }

    /// Rename after the caller has already resolved the source inode and
    /// destination parent attributes. This avoids duplicate lookup/stat work in
    /// the FUSE rename path while keeping VFS-level circular-directory checks.
    #[tracing::instrument(
        level = "debug",
        skip(self, src_attr, new_parent_attr),
        fields(old_parent_ino, old_name, new_parent_ino, new_name, src_ino)
    )]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn rename_at_with_known_attrs(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: String,
        src_ino: i64,
        src_attr: &FileAttr,
        new_parent_attr: &FileAttr,
        known_dest_ino: Option<Option<i64>>,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old_name.len(), new_name.len()])?;
            let old_name = old_name.to_owned();
            let src_attr = src_attr.clone();
            let new_parent_attr = new_parent_attr.clone();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_rename_at_with_known_attrs(
                        old_parent_ino,
                        &old_name,
                        new_parent_ino,
                        new_name,
                        src_ino,
                        &src_attr,
                        &new_parent_attr,
                        known_dest_ino,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_rename_at_with_known_attrs(
            old_parent_ino,
            old_name,
            new_parent_ino,
            new_name,
            src_ino,
            src_attr,
            new_parent_attr,
            known_dest_ino,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_at_with_known_attrs(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: String,
        src_ino: i64,
        src_attr: &FileAttr,
        new_parent_attr: &FileAttr,
        known_dest_ino: Option<Option<i64>>,
    ) -> Result<(), VfsError> {
        Self::validate_entry_name(old_name)?;
        Self::validate_entry_name(&new_name)?;

        if old_parent_ino == new_parent_ino && old_name == new_name {
            return Ok(());
        }

        if new_parent_attr.kind != FileType::Dir {
            return Err(VfsError::NotADirectory {
                path: PathHint::none(),
            });
        }

        if src_attr.kind == FileType::Dir
            && self
                .parent_is_descendant_of(new_parent_ino, src_ino)
                .await?
        {
            return Err(VfsError::CircularRename {
                path: PathHint::none(),
            });
        }

        let (dest_ino, destination_checked) = match known_dest_ino {
            Some(dest_ino) => (dest_ino, true),
            None => (None, false),
        };

        self.meta_rename_with_known_attrs(
            old_parent_ino,
            old_name,
            new_parent_ino,
            new_name,
            src_ino,
            src_attr.clone(),
            new_parent_attr.clone(),
            dest_ino,
            destination_checked,
        )
        .await?;

        Ok(())
    }

    /// Rename an entry without replacement, using the metadata backend's
    /// atomic no-replace primitive for the final namespace mutation.
    pub(crate) async fn rename_at_noreplace(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: &str,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old_name.len(), new_name.len()])?;
            let old_name = old_name.to_owned();
            let new_name = new_name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_rename_at_noreplace(
                        old_parent_ino,
                        &old_name,
                        new_parent_ino,
                        &new_name,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_rename_at_noreplace(old_parent_ino, old_name, new_parent_ino, new_name)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_at_noreplace(
        &self,
        old_parent_ino: i64,
        old_name: &str,
        new_parent_ino: i64,
        new_name: &str,
    ) -> Result<(), VfsError> {
        Self::validate_entry_name(old_name)?;
        Self::validate_entry_name(new_name)?;

        let src_ino = self
            .meta_lookup_required(old_parent_ino, old_name, PathHint::none())
            .await?;
        let src_attr = self.meta_stat_required(src_ino, PathHint::none()).await?;
        let new_parent_attr = self
            .meta_stat_required(new_parent_ino, PathHint::none())
            .await?;
        if new_parent_attr.kind != FileType::Dir {
            return Err(VfsError::NotADirectory {
                path: PathHint::none(),
            });
        }
        if src_attr.kind == FileType::Dir
            && self
                .parent_is_descendant_of(new_parent_ino, src_ino)
                .await?
        {
            return Err(VfsError::CircularRename {
                path: PathHint::none(),
            });
        }

        self.meta_rename_noreplace(
            old_parent_ino,
            old_name,
            new_parent_ino,
            new_name.to_string(),
        )
        .await
    }

    /// Create a hard link at `link_path` that references `existing_path`.
    #[tracing::instrument(level = "debug", skip(self), fields(existing_path, link_path))]
    pub async fn link(&self, existing_path: &str, link_path: &str) -> Result<FileAttr, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[existing_path.len(), link_path.len()])?;
            let existing_path = existing_path.to_owned();
            let link_path = link_path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_link(&existing_path, &link_path).await })
                .await?;
        }
        self.packed_owned_link(existing_path, link_path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_link(
        &self,
        existing_path: &str,
        link_path: &str,
    ) -> Result<FileAttr, VfsError> {
        let existing_path = Self::norm_path(existing_path);
        let link_path = Self::norm_path(link_path);

        if existing_path == "/" {
            return Err(VfsError::IsADirectory {
                path: PathHint::some(existing_path.as_str()),
            });
        }
        if link_path == "/" {
            return Err(VfsError::InvalidFilename);
        }

        let (src_ino, src_kind) = self.meta_lookup_path_required(&existing_path).await?;

        if src_kind == FileType::Dir {
            return Err(VfsError::IsADirectory {
                path: PathHint::some(existing_path.as_str()),
            });
        }

        let (parent_path, name) = Self::split_dir_file(&link_path);
        if name.is_empty() {
            return Err(VfsError::InvalidFilename);
        }

        let parent_ino = self.resolve_parent_inode(&parent_path).await?;

        self.link_by_ino(src_ino, parent_ino, &name).await
    }

    /// Create a symbolic link at `link_path` pointing to `target`.
    #[tracing::instrument(level = "trace", skip(self), fields(link_path, target))]
    pub async fn create_symlink(
        &self,
        link_path: &str,
        target: &str,
    ) -> Result<(i64, FileAttr), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[link_path.len(), target.len()])?;
            let link_path = link_path.to_owned();
            let target = target.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_create_symlink(&link_path, &target).await })
                .await?;
        }
        self.packed_owned_create_symlink(link_path, target).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_create_symlink(
        &self,
        link_path: &str,
        target: &str,
    ) -> Result<(i64, FileAttr), VfsError> {
        let link_path = Self::norm_path(link_path);
        if link_path == "/" {
            return Err(VfsError::InvalidFilename);
        }
        let (dir, name) = Self::split_dir_file(&link_path);
        if name.is_empty() {
            return Err(VfsError::InvalidFilename);
        }

        let parent_ino = self.resolve_parent_inode(&dir).await?;

        self.create_symlink_at(parent_ino, &name, target).await
    }

    /// Fetch a file's attributes (kind/size come from the metadata layer).
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn stat(&self, path: &str) -> Result<FileAttr, VfsError> {
        let path = Self::norm_path(path);

        let (ino, _) = self.meta_lookup_path_required(&path).await?;

        let mut meta_attr = self
            .meta_stat_required(ino, PathHint::some(path.as_str()))
            .await?;

        // close-to-open semantics: if there is a local state, it should be considered as the newest state.
        if let Some(size) = self.inode_size_cached(ino) {
            meta_attr.size = size;
        }

        Ok(meta_attr)
    }

    /// Fetch a file's attributes (kind/size come from the MetaStore), following symlinks.
    pub async fn stat_follow_err(&self, path: &str) -> Result<FileAttr, VfsError> {
        self.stat(path).await
    }

    /// Read a symlink target by inode.
    #[tracing::instrument(level = "trace", skip(self), fields(ino))]
    pub(crate) async fn readlink_ino(&self, ino: i64) -> Result<String, VfsError> {
        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        if attr.kind != FileType::Symlink {
            return Err(VfsError::InvalidInput);
        }

        self.meta_read_symlink(ino).await
    }

    pub(crate) async fn readlink_bytes_ino(&self, ino: i64) -> Result<Vec<u8>, VfsError> {
        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        if attr.kind != FileType::Symlink {
            return Err(VfsError::InvalidInput);
        }
        self.meta_read_symlink_bytes(ino).await
    }

    /// Read a symlink target by path.
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn readlink(&self, path: &str) -> Result<String, VfsError> {
        let path = Self::norm_path(path);

        let (ino, kind) = self.meta_lookup_path_required(&path).await?;
        if kind != FileType::Symlink {
            return Err(VfsError::InvalidInput);
        }

        self.readlink_ino(ino).await
    }

    /// Check whether a path exists.
    pub async fn exists(&self, path: &str) -> bool {
        let path = Self::norm_path(path);
        matches!(self.meta_lookup_path(&path).await, Ok(Some(_)))
    }

    /// Remove a regular file or symlink (directories are not supported here).
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn unlink(&self, path: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_unlink(&path).await })
                .await?;
        }
        self.packed_owned_unlink(path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_unlink(&self, path: &str) -> Result<(), VfsError> {
        let path = Self::norm_path(path);
        let (dir, name) = Self::split_dir_file(&path);

        let parent_ino = self.resolve_parent_inode(&dir).await?;

        self.unlink_at(parent_ino, &name).await
    }

    /// Remove an empty directory (root cannot be removed; non-empty dirs error out).
    #[tracing::instrument(level = "trace", skip(self), fields(path))]
    pub async fn rmdir(&self, path: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rmdir(&path).await })
                .await?;
        }
        self.packed_owned_rmdir(path).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rmdir(&self, path: &str) -> Result<(), VfsError> {
        let path = Self::norm_path(path);
        if path == "/" {
            return Err(VfsError::PermissionDenied {
                path: PathHint::some(path),
            });
        }

        let (dir, name) = Self::split_dir_file(&path);

        let parent_ino = self.resolve_parent_inode(&dir).await?;

        self.rmdir_at(parent_ino, &name).await
    }

    /// Step 1: Resolve parent directory inode from path
    async fn resolve_parent_inode(&self, dir_path: &str) -> Result<i64, VfsError> {
        if dir_path == "/" {
            return Ok(self.core.root);
        }

        let (ino, kind) = self.meta_lookup_path_required(dir_path).await?;

        if kind != FileType::Dir {
            return Err(VfsError::NotADirectory {
                path: PathHint::some(dir_path),
            });
        }

        Ok(ino)
    }

    #[tracing::instrument(level = "debug", skip(self), fields(old, new))]
    pub async fn rename(&self, old: &str, new: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old.len(), new.len()])?;
            let old = old.to_owned();
            let new = new.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rename(&old, &new).await })
                .await?;
        }
        self.packed_owned_rename(old, new).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename(&self, old: &str, new: &str) -> Result<(), VfsError> {
        let old = Self::norm_path(old);
        let new = Self::norm_path(new);
        let (old_dir, old_name) = Self::split_dir_file(&old);
        let (new_dir, new_name) = Self::split_dir_file(&new);

        let old_parent_ino = self.resolve_parent_inode(&old_dir).await?;
        let new_parent_ino = self.resolve_parent_inode(&new_dir).await?;

        self.rename_at(old_parent_ino, &old_name, new_parent_ino, &new_name)
            .await?;

        Ok(())
    }

    /// Rename files or directories with extended flags support.
    /// This is similar to Linux renameat2 syscall with additional flags.
    pub async fn rename_with_flags(
        &self,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old.len(), new.len()])?;
            let old = old.to_owned();
            let new = new.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rename_with_flags(&old, &new, flags).await })
                .await?;
        }
        self.packed_owned_rename_with_flags(old, new, flags).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_with_flags(
        &self,
        old: &str,
        new: &str,
        flags: RenameFlags,
    ) -> Result<(), VfsError> {
        if flags.exchange {
            return self.rename_exchange(old, new).await;
        }

        if flags.noreplace {
            return self.rename_noreplace(old, new).await;
        }

        // Default behavior - allow replacement
        self.rename(old, new).await
    }

    /// Rename without replacing the destination (RENAME_NOREPLACE).
    /// Returns an error if the destination already exists.
    pub async fn rename_noreplace(&self, old: &str, new: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old.len(), new.len()])?;
            let old = old.to_owned();
            let new = new.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rename_noreplace(&old, &new).await })
                .await?;
        }
        self.packed_owned_rename_noreplace(old, new).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_noreplace(&self, old: &str, new: &str) -> Result<(), VfsError> {
        let old = Self::norm_path(old);
        let new = Self::norm_path(new);
        let (old_dir, old_name) = Self::split_dir_file(&old);
        let (new_dir, new_name) = Self::split_dir_file(&new);
        let old_parent_ino = self.resolve_parent_inode(&old_dir).await?;
        let new_parent_ino = self.resolve_parent_inode(&new_dir).await?;
        self.rename_at_noreplace(old_parent_ino, &old_name, new_parent_ino, &new_name)
            .await
    }

    /// Atomically exchange the source and destination (RENAME_EXCHANGE).
    /// Both source and destination must exist.
    pub async fn rename_exchange(&self, old: &str, new: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[old.len(), new.len()])?;
            let old = old.to_owned();
            let new = new.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_rename_exchange(&old, &new).await })
                .await?;
        }
        self.packed_owned_rename_exchange(old, new).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_rename_exchange(&self, old: &str, new: &str) -> Result<(), VfsError> {
        let old = Self::norm_path(old);
        let new = Self::norm_path(new);

        // Both source and destination must exist
        let (old_dir, old_name) = Self::split_dir_file(&old);
        let (new_dir, new_name) = Self::split_dir_file(&new);

        // Resolve parents
        let old_parent_ino = self.resolve_parent_inode(&old_dir).await?;
        let new_parent_ino = self.resolve_parent_inode(&new_dir).await?;

        // Both entries must exist
        let old_ino = self
            .meta_lookup_required(old_parent_ino, &old_name, PathHint::some(old.as_str()))
            .await?;

        let new_ino = self
            .meta_lookup_required(new_parent_ino, &new_name, PathHint::some(new.as_str()))
            .await?;

        let old_attr = self
            .meta_stat_required(old_ino, PathHint::some(old.as_str()))
            .await?;
        let new_attr = self
            .meta_stat_required(new_ino, PathHint::some(new.as_str()))
            .await?;
        if old_attr.kind == FileType::Dir
            && self
                .parent_is_descendant_of(new_parent_ino, old_ino)
                .await?
        {
            return Err(VfsError::CircularRename {
                path: PathHint::some(new.as_str()),
            });
        }
        if new_attr.kind == FileType::Dir
            && self
                .parent_is_descendant_of(old_parent_ino, new_ino)
                .await?
        {
            return Err(VfsError::CircularRename {
                path: PathHint::some(old.as_str()),
            });
        }

        // Perform atomic exchange via store layer
        self.meta_rename_exchange(old_parent_ino, &old_name, new_parent_ino, &new_name)
            .await?;

        Ok(())
    }

    /// Check if a rename operation would be allowed without actually performing it.
    pub async fn can_rename(&self, old: &str, new: &str) -> Result<(), VfsError> {
        let old = Self::norm_path(old);
        let new = Self::norm_path(new);
        let (old_dir, old_name) = Self::split_dir_file(&old);
        let (new_dir, new_name) = Self::split_dir_file(&new);

        // Validate basic parameters
        if old.is_empty() || new.is_empty() {
            return Err(VfsError::InvalidInput);
        }

        if new_name.is_empty() || new_name.contains('/') || new_name.contains('\0') {
            return Err(VfsError::InvalidFilename);
        }

        // Check source exists
        let old_parent_ino = self.resolve_parent_inode(&old_dir).await?;

        let src_ino = self
            .meta_lookup_required(old_parent_ino, &old_name, PathHint::some(old.as_str()))
            .await?;

        let src_attr = self
            .meta_stat_required(src_ino, PathHint::some(old.as_str()))
            .await?;

        // Check destination parent exists
        let _new_parent_ino = self.resolve_parent_inode(&new_dir).await?;

        // Check destination constraints
        if let Some((dest_ino, dest_kind)) = self.meta_lookup_path(&new).await? {
            let _dest_attr = self
                .meta_stat_required(dest_ino, PathHint::some(new.as_str()))
                .await?;

            match (src_attr.kind, dest_kind) {
                // Directory replacing directory
                (FileType::Dir, FileType::Dir) => {
                    if !self.meta_directory_is_empty(dest_ino).await? {
                        return Err(VfsError::DirectoryNotEmpty {
                            path: PathHint::some(new.as_str()),
                        });
                    }
                }
                // Directory replacing file/symlink
                (FileType::Dir, FileType::File) | (FileType::Dir, FileType::Symlink) => {
                    return Err(VfsError::NotADirectory {
                        path: PathHint::some(new.as_str()),
                    });
                }
                // File/symlink replacing directory
                (FileType::File, FileType::Dir) | (FileType::Symlink, FileType::Dir) => {
                    return Err(VfsError::IsADirectory {
                        path: PathHint::some(new.as_str()),
                    });
                }
                // File/symlink replacing file/symlink - allowed
                _ => {}
            }
        }

        Ok(())
    }

    /// Batch rename multiple files efficiently
    /// Returns a vector of results, one for each rename operation
    pub async fn rename_batch(
        &self,
        operations: Vec<(String, String)>,
    ) -> Vec<Result<(), VfsError>> {
        let mut results = Vec::with_capacity(operations.len());

        // Process operations sequentially for simplicity
        // In a more advanced implementation, we could parallelize non-conflicting operations
        for (old_path, new_path) in operations {
            let result = self.rename(&old_path, &new_path).await;
            results.push(result);
        }

        results
    }

    /// Truncate/extend file size (metadata only; holes are read as zeros).
    /// Shrinking does not eagerly reclaim block data.
    #[tracing::instrument(level = "trace", skip(self), fields(path, size))]
    pub async fn truncate(&self, path: &str, size: u64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_truncate(&path, size).await })
                .await?;
        }
        self.packed_owned_truncate(path, size).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_truncate(&self, path: &str, size: u64) -> Result<(), VfsError> {
        let path = Self::norm_path(path);

        let (ino, _) = self.meta_lookup_path_required(&path).await?;

        self.truncate_inode(ino, size).await
    }

    async fn flush_before_truncate(
        &self,
        ino: i64,
        size: u64,
        op: &'static str,
    ) -> Result<(), VfsError> {
        let start = Instant::now();
        tracing::debug!(ino, size, op, "truncate path: flush pending writes");
        self.state
            .writer
            .flush_required_for_truncate(ino as u64)
            .await
            .map_err(|err| {
                let message = err.to_string();
                let is_timeout = message.contains("flush timeout") || message.contains("timed out");
                tracing::error!(
                    ino,
                    size,
                    op,
                    elapsed_ms = start.elapsed().as_millis() as u64,
                    error = %message,
                    "truncate path: flush failed"
                );
                if is_timeout {
                    VfsError::TimedOut
                } else {
                    VfsError::from(err)
                }
            })?;
        tracing::debug!(
            ino,
            size,
            op,
            elapsed_ms = start.elapsed().as_millis() as u64,
            "truncate path: flush complete"
        );
        #[cfg(test)]
        self.state.truncate_flush_test_hook.pause_once().await;
        Ok(())
    }

    /// Truncate/extend file size by inode (metadata only; holes are read as zeros).
    /// Shrinking does not eagerly reclaim block data.
    pub async fn truncate_inode(&self, ino: i64, size: u64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_truncate_inode(ino, size).await })
                .await?;
        }
        self.packed_owned_truncate_inode(ino, size).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_truncate_inode(&self, ino: i64, size: u64) -> Result<(), VfsError> {
        #[cfg(feature = "native-packed-base")]
        if self.native_runtime().is_some() {
            return self
                .packed_owned_set_attr_inner(
                    ino,
                    &SetAttrRequest {
                        size: Some(size),
                        ..Default::default()
                    },
                    SetAttrFlags::empty(),
                    true,
                    None,
                )
                .await
                .map(|_| ());
        }

        // Flush dirty data BEFORE acquiring mutation_lock so that we do not hold the
        // lock across a potentially long upload wait (up to FLUSH_DEADLINE = 300 s).
        // Holding the lock during flush would cause all concurrent FUSE WRITEs for
        // this inode to queue at the mutex, eventually stalling kernel writeback and
        // blocking userspace pwrite(2) for the entire flush duration.
        //
        // After we take the lock, drain again while ordinary inode writers are
        // excluded. This orders writes admitted after the optimistic flush before
        // the truncate instead of dropping acknowledged retained-prefix data.
        self.flush_before_truncate(ino, size, "truncate_inode")
            .await?;

        let mutation_lock = self.state.append_lock(ino);
        tracing::debug!(ino, size, "truncate_inode: waiting for mutation lock");
        let _mutation_guard = mutation_lock.lock_owned().await;
        tracing::debug!(ino, size, "truncate_inode: mutation lock acquired");

        let handles = self.file_handles_for_inode(ino);
        let mut guards = Vec::with_capacity(handles.len());
        for handle in handles {
            guards.push(handle.lock_write().await);
        }

        self.flush_before_truncate(ino, size, "truncate_inode_locked")
            .await?;

        self.meta_truncate(ino, size, self.core.layout.chunk_size)
            .await?;

        // POSIX semantic for `truncate`: `truncate` is immediately visible to old handles.
        self.state.reader.invalidate_all(ino as u64).await;
        // Discard any residual dirty overlay after the ordered drain and metadata
        // truncate have completed.
        self.state.writer.clear(ino as u64).await;

        let guard = self
            .lock_inode(ino)
            .or_insert_with(|| Inode::new(ino, size));

        guard.set_size(size);
        // After truncate the allocated-bytes estimate is stale — we cannot
        // simply set it to `size` because extending truncates create holes
        // and shrinking truncates may or may not free blocks.  Mark it
        // unknown so st_blocks falls back to the metadata-provided value.
        guard.invalidate_allocated_blocks();
        guard.bump_data_epoch();

        if let Some(mut attr) = self.state.handles.attr_for_inode(ino) {
            attr.size = size;
            self.state.handles.update_attr_for_inode(ino, &attr);
        }
        self.notify_kernel_invalidate_inode_all(ino);

        drop(guards);
        Ok(())
    }

    /// Minimal fallocate support for buffered mmap tests.
    ///
    /// BrewFS does not reserve backend space ahead of time, but `mode=0`
    /// must still make the file logically extend to cover `offset + length`.
    /// Unsupported punch/collapse/zero-range modes are rejected by the FUSE
    /// adapter so callers get a clear error instead of falling back to slow
    /// userspace emulation.
    pub async fn fallocate_ino(&self, ino: i64, offset: u64, length: u64) -> Result<(), VfsError> {
        self.fallocate_ino_inner(ino, offset, length, true).await
    }

    pub(crate) async fn fallocate_ino_from_fuse(
        &self,
        ino: i64,
        offset: u64,
        length: u64,
    ) -> Result<(), VfsError> {
        self.fallocate_ino_inner(ino, offset, length, false).await
    }

    async fn fallocate_ino_inner(
        &self,
        ino: i64,
        offset: u64,
        length: u64,
        notify_kernel: bool,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_fallocate_ino_inner(ino, offset, length, notify_kernel)
                        .await
                })
                .await?;
        }
        self.packed_owned_fallocate_ino_inner(ino, offset, length, notify_kernel)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_fallocate_ino_inner(
        &self,
        ino: i64,
        offset: u64,
        length: u64,
        notify_kernel: bool,
    ) -> Result<(), VfsError> {
        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        if matches!(attr.kind, FileType::Dir) {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }
        if attr.kind != FileType::File {
            return Err(VfsError::InvalidInput);
        }
        if length == 0 {
            return Ok(());
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let end = offset.checked_add(length).ok_or(VfsError::FileTooLarge)?;
            let current_size = self.inode_size_cached(ino).unwrap_or(attr.size);
            if end > current_size {
                runtime
                    .truncate(ino as u64, end)
                    .await
                    .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
                self.meta_extend_file_size(ino, end).await?;
                self.extend_local_file_size(ino, end);
            }
            return Ok(());
        }

        let end = offset.checked_add(length).ok_or(VfsError::FileTooLarge)?;
        let current_size = self.inode_size_cached(ino).unwrap_or(attr.size);

        if end > current_size {
            self.ensure_fallocate_space_available(current_size, end)
                .await?;
        }
        self.apply_fallocate_metadata(ino, offset, length, notify_kernel)
            .await?;
        Ok(())
    }

    pub async fn fallocate_handle(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
    ) -> Result<(), VfsError> {
        self.fallocate_handle_inner(fh, ino, offset, length, true)
            .await
    }

    pub(crate) async fn fallocate_handle_from_fuse(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
    ) -> Result<(), VfsError> {
        self.fallocate_handle_inner(fh, ino, offset, length, false)
            .await
    }

    #[cfg(feature = "workspace")]
    pub(crate) async fn workspace_hole_fallocate_from_fuse(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
        keep_size: bool,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_workspace_hole_fallocate_from_fuse(
                        fh, ino, offset, length, keep_size,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_workspace_hole_fallocate_from_fuse(fh, ino, offset, length, keep_size)
            .await
    }

    #[cfg(feature = "workspace")]
    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_workspace_hole_fallocate_from_fuse(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
        keep_size: bool,
    ) -> Result<(), VfsError> {
        let Some(provider) = self.core.backend.workspace_read_plan() else {
            return Err(VfsError::Unsupported);
        };
        if fh != 0 {
            let handle = self.file_handle_required(fh)?;
            if handle.ino != ino {
                return Err(VfsError::StaleNetworkFileHandle);
            }
            if !handle.flags.write {
                return Err(VfsError::PermissionDenied {
                    path: PathHint::none(),
                });
            }
            if handle.attr().kind != FileType::File {
                return Err(VfsError::InvalidInput);
            }
        } else if self.meta_stat_required(ino, PathHint::none()).await?.kind != FileType::File {
            return Err(VfsError::InvalidInput);
        }
        if length == 0 {
            return Ok(());
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            runtime
                .discard(ino as u64, offset, length, keep_size)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            if !keep_size {
                let end = offset.checked_add(length).ok_or(VfsError::FileTooLarge)?;
                self.meta_extend_file_size(ino, end).await?;
                self.extend_local_file_size(ino, end);
            }
            let _ = self
                .state
                .reader
                .invalidate(
                    ino as u64,
                    offset,
                    usize::try_from(length).map_err(|_| VfsError::FileTooLarge)?,
                )
                .await;
            return Ok(());
        }

        self.flush_before_truncate(ino, offset, "workspace_hole_fallocate")
            .await?;
        let mutation_lock = self.state.append_lock(ino);
        let _mutation_guard = mutation_lock.lock_owned().await;
        let handles = self.file_handles_for_inode(ino);
        let mut guards = Vec::with_capacity(handles.len());
        for handle in handles {
            guards.push(handle.lock_write().await);
        }
        // A write may have completed between the optimistic pre-flush and lock
        // acquisition. Drain it while all inode writers are excluded so the hole
        // is ordered after every previously accepted write.
        self.state.writer.flush_if_exists(ino as u64).await;

        let size = provider
            .apply_hole_range(ino, offset, length, keep_size)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        let _ = self
            .state
            .reader
            .invalidate(
                ino as u64,
                offset,
                usize::try_from(length).map_err(|_| VfsError::FileTooLarge)?,
            )
            .await;
        let inode = self.ensure_inode_registered(ino).await?;
        inode.set_size(size);
        inode.set_committed_size(size);
        inode.invalidate_allocated_blocks();
        inode.bump_data_epoch();
        if let Some(mut attr) = self.state.handles.attr_for_inode(ino) {
            attr.size = size;
            self.state.handles.update_attr_for_inode(ino, &attr);
        }
        drop(guards);
        Ok(())
    }

    async fn fallocate_handle_inner(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
        notify_kernel: bool,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_fallocate_handle_inner(fh, ino, offset, length, notify_kernel)
                        .await
                })
                .await?;
        }
        self.packed_owned_fallocate_handle_inner(fh, ino, offset, length, notify_kernel)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_fallocate_handle_inner(
        &self,
        fh: u64,
        ino: i64,
        offset: u64,
        length: u64,
        notify_kernel: bool,
    ) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;
        if handle.ino != ino {
            return Err(VfsError::StaleNetworkFileHandle);
        }
        if !handle.flags.write {
            return Err(VfsError::PermissionDenied {
                path: PathHint::none(),
            });
        }

        let attr = handle.attr();
        if matches!(attr.kind, FileType::Dir) {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }
        if attr.kind != FileType::File {
            return Err(VfsError::InvalidInput);
        }
        if length == 0 {
            return Ok(());
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let end = offset.checked_add(length).ok_or(VfsError::FileTooLarge)?;
            let current_size = self.inode_size_cached(ino).unwrap_or(attr.size);
            if end > current_size {
                self.ensure_fallocate_space_available(current_size, end)
                    .await?;
                runtime
                    .truncate(ino as u64, end)
                    .await
                    .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
                self.meta_extend_file_size(ino, end).await?;
                self.extend_local_file_size(ino, end);
            }
            return Ok(());
        }

        let end = offset.checked_add(length).ok_or(VfsError::FileTooLarge)?;
        let current_size = self.inode_size_cached(ino).unwrap_or(attr.size);

        if end > current_size {
            self.ensure_fallocate_space_available(current_size, end)
                .await?;
        }

        // The handle path is used by FUSE fallocate while the file is open.
        // BrewFS represents the newly allocated range as a sparse hole, so the
        // check above is an early ENOSPC guard rather than a backend reservation.
        let _handle_guard = handle.lock_write().await;
        if end > current_size {
            let inode = self.ensure_inode_registered(ino).await?;
            let writer = self.state.writer.ensure_file(inode);
            writer
                .record_sparse_fallocate(current_size, end - current_size)
                .await
                .map_err(VfsError::from)?;
        }
        self.apply_fallocate_metadata(ino, offset, length, notify_kernel)
            .await?;
        Ok(())
    }

    async fn ensure_fallocate_space_available(
        &self,
        current_size: u64,
        new_size: u64,
    ) -> Result<(), VfsError> {
        let growth = new_size.saturating_sub(current_size);
        if growth == 0 {
            return Ok(());
        }

        let stat = self.stat_fs_for_fallocate().await?;
        if growth > stat.available_space {
            return Err(VfsError::StorageFull);
        }
        Ok(())
    }

    async fn stat_fs_for_fallocate(&self) -> Result<StatFsSnapshot, VfsError> {
        if let Some(snapshot) = {
            let cache = self
                .state
                .fallocate_statfs_cache
                .lock()
                .expect("fallocate statfs cache lock poisoned");
            cache
                .as_ref()
                .filter(|entry| entry.cached_at.elapsed() <= FALLOCATE_STATFS_CACHE_TTL)
                .map(|entry| entry.snapshot.clone())
        } {
            return Ok(snapshot);
        }

        let snapshot = self.meta_stat_fs().await?;
        let mut cache = self
            .state
            .fallocate_statfs_cache
            .lock()
            .expect("fallocate statfs cache lock poisoned");
        *cache = Some(FallocateStatFsCache {
            snapshot: snapshot.clone(),
            cached_at: Instant::now(),
        });
        Ok(snapshot)
    }

    async fn apply_fallocate_metadata(
        &self,
        ino: i64,
        offset: u64,
        length: u64,
        notify_kernel: bool,
    ) -> Result<FileAttr, VfsError> {
        let mut attr = self
            .meta_fallocate_file(ino, offset, length, FALLOCATE_ALLOCATION_UNIT)
            .await?;

        let local_size = self
            .inode_size_cached(ino)
            .into_iter()
            .chain(self.state.handles.attr_for_inode(ino).map(|attr| attr.size))
            .max()
            .unwrap_or(attr.size);
        attr.size = attr.size.max(local_size);

        self.extend_local_file_size(ino, attr.size);
        if let Some(inode) = self.state.inodes.get(&ino) {
            inode.set_exact_allocated_bytes(attr.blocks.saturating_mul(512));
        }
        self.state.handles.update_attr_for_inode(ino, &attr);
        if notify_kernel {
            self.notify_kernel_invalidate_inode_range(ino, offset, length);
        }
        Ok(attr)
    }

    #[tracing::instrument(level = "trace", skip(self, req), fields(ino, flags = ?flags))]
    pub async fn set_attr(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
    ) -> Result<FileAttr, VfsError> {
        self.set_attr_inner(ino, req, flags, true, None).await
    }

    /// Apply an attribute change originating from the mounted FUSE connection.
    ///
    /// The SETATTR reply already makes the kernel update or truncate its page
    /// cache. Sending an invalidation before that reply can race the pending
    /// truncate and leave the caller waiting in `request_wait_answer`.
    pub(crate) async fn set_attr_from_fuse(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
    ) -> Result<FileAttr, VfsError> {
        self.set_attr_inner(ino, req, flags, false, None).await
    }

    pub(crate) async fn set_attr_from_fuse_as(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
        uid: u32,
        groups: &[u32],
    ) -> Result<FileAttr, VfsError> {
        self.set_attr_inner(ino, req, flags, false, Some((uid, groups)))
            .await
    }

    async fn set_attr_inner(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
        notify_kernel: bool,
        actor: Option<(u32, &[u32])>,
    ) -> Result<FileAttr, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[
                actor.map_or(0, |(_, groups)| std::mem::size_of_val(groups))
            ])?;
            let req = *req;
            let actor = actor.map(|(uid, groups)| (uid, groups.to_vec()));
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_set_attr_inner(
                        ino,
                        &req,
                        flags,
                        notify_kernel,
                        actor
                            .as_ref()
                            .map(|(uid, groups)| (*uid, groups.as_slice())),
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_set_attr_inner(ino, req, flags, notify_kernel, actor)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_attr_inner(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
        notify_kernel: bool,
        actor: Option<(u32, &[u32])>,
    ) -> Result<FileAttr, VfsError> {
        if Self::deleted_inode_timestamp_only_setattr(req, &flags) {
            let remove_after = self.state.handles.has_no_handle(ino);
            let removed = if remove_after {
                let _remove_timer = self.vfs_timing_timer(
                    &self.stats().vfs_setattr_recent_remove_ops,
                    &self.stats().vfs_setattr_recent_remove_lat_us,
                );
                self.state.recently_unlinked.remove(&ino)
            } else {
                None
            };
            if let Some((_, (mut attr, inserted_at))) = removed {
                let original = attr.clone();
                if let Err(err) = Self::apply_timestamp_setattr_locally(&mut attr, req, &flags) {
                    self.state
                        .recently_unlinked
                        .insert(ino, (original, inserted_at));
                    return Err(err);
                }
                attr.nlink = 0;
                self.state.handles.update_attr_for_inode(ino, &attr);
                return Ok(attr);
            }

            let recent_entry = {
                let _get_mut_timer = self.vfs_timing_timer(
                    &self.stats().vfs_setattr_recent_get_mut_ops,
                    &self.stats().vfs_setattr_recent_get_mut_lat_us,
                );
                self.state.recently_unlinked.get_mut(&ino)
            };
            if let Some(mut entry) = recent_entry {
                let mut attr = entry.0.clone();
                Self::apply_timestamp_setattr_locally(&mut attr, req, &flags)?;
                attr.nlink = 0;
                *entry = (attr.clone(), Instant::now());
                self.state.handles.update_attr_for_inode(ino, &attr);
                drop(entry);
                if remove_after {
                    let _remove_timer = self.vfs_timing_timer(
                        &self.stats().vfs_setattr_recent_remove_ops,
                        &self.stats().vfs_setattr_recent_remove_lat_us,
                    );
                    self.state.recently_unlinked.remove(&ino);
                }
                return Ok(attr);
            }
        }

        // Hold handle write guards across the ENTIRE truncate + meta_set_attr
        // sequence so that no concurrent write_ino / FUSE_WRITE_CACHE can modify
        // the inode between the truncate and the attribute read-back.  Dropping
        // the guards too early allowed a race where meta_set_attr could read back
        // a size extended by a concurrent commit, causing the FUSE setattr
        // response to carry a wrong file size and confusing the kernel page cache.
        //
        // flush_required is called BEFORE acquiring mutation_lock to avoid holding
        // the lock during a potentially long upload wait (see truncate_inode for the
        // full rationale). A second drain below orders writes admitted in that gap
        // before the truncate while the mutation lock excludes ordinary writers.
        let atomic_permissions = self.meta_layer().posix_acl_capability()
            == crate::meta::layer::PosixAclCapability::ReadWrite;
        let _guards = if let Some(size) = req.size {
            self.flush_before_truncate(ino, size, "set_attr").await?;

            let mutation_lock = self.state.append_lock(ino);
            tracing::debug!(ino, size, "set_attr truncate: waiting for mutation lock");
            let _mutation_guard = mutation_lock.lock_owned().await;
            tracing::debug!(ino, size, "set_attr truncate: mutation lock acquired");

            let handles = self.file_handles_for_inode(ino);
            let mut guards = Vec::with_capacity(handles.len());
            for handle in handles {
                guards.push(handle.lock_write().await);
            }

            self.flush_before_truncate(ino, size, "set_attr_truncate_locked")
                .await?;

            #[cfg(feature = "native-packed-base")]
            if let Some(runtime) = self.native_runtime() {
                let attr = self.meta_stat_required(ino, PathHint::none()).await?;
                if attr.kind != FileType::File {
                    return Err(if attr.kind == FileType::Dir {
                        VfsError::IsADirectory {
                            path: PathHint::none(),
                        }
                    } else {
                        VfsError::InvalidInput
                    });
                }
                // Capture the baseline before changing namespace size. Defer
                // the data mutation until metadata has authorized the request.
                runtime
                    .size(ino as u64)
                    .await
                    .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            }

            if !atomic_permissions {
                self.meta_truncate(ino, size, self.core.layout.chunk_size)
                    .await?;
                self.state.reader.invalidate_all(ino as u64).await;
                self.state.writer.clear(ino as u64).await;

                let guard = self
                    .lock_inode(ino)
                    .or_insert_with(|| Inode::new(ino, size));
                guard.set_size(size);
                guard.invalidate_allocated_blocks();
                guard.bump_data_epoch();

                if let Some(mut attr) = self.state.handles.attr_for_inode(ino) {
                    attr.size = size;
                    self.state.handles.update_attr_for_inode(ino, &attr);
                }
            }

            Some((_mutation_guard, guards))
        } else {
            None
        };

        let mut filtered = *req;
        if !atomic_permissions {
            filtered.size = None;
        }

        let mut attr = if let Some((uid, groups)) = actor {
            self.meta_layer()
                .set_attr_as(ino, &filtered, flags, uid, groups)
                .await
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?
        } else {
            self.meta_set_attr(ino, &filtered, flags).await?
        };

        #[cfg(feature = "native-packed-base")]
        if let Some(size) = req.size
            && let Some(runtime) = self.native_runtime()
        {
            // Keep the same inode mutation lock through namespace permission
            // checks and native admission so writes cannot split the truncate.
            runtime
                .truncate(ino as u64, size)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            // The runtime commits pending control mutations as a final size.
            // Drain this truncate before a later extension can coalesce away
            // the shrink and leave the old extents visible after fsync.
            runtime
                .fsync(ino as u64)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
        }

        // Ensure the returned attr carries exactly the requested truncation size.
        // The kernel trusts this value for truncate_pagecache decisions; a stale
        // or extended size here can cause it to keep or invalidate wrong pages.
        if let Some(size) = req.size {
            if atomic_permissions {
                self.state.reader.invalidate_all(ino as u64).await;
                self.state.writer.clear(ino as u64).await;
                let inode = self
                    .lock_inode(ino)
                    .or_insert_with(|| Inode::new(ino, size));
                inode.set_size(size);
                inode.invalidate_allocated_blocks();
                inode.bump_data_epoch();
            }
            attr.size = size;
            if let Some(inode) = self.state.inodes.get(&ino) {
                inode.set_size(size);
            }
        } else if let Some(size) = self.inode_size_cached(ino) {
            // Non-size setattr requests (for example mtime/ctime updates emitted
            // during writeback-cache mmap traffic) must still report the current
            // local file size. Returning the stale meta-layer size here can make
            // the kernel believe the file shrank back to 0 and expose zero-filled
            // reads in xfstests generic/074 fstest.3.
            attr.size = size;
        }

        self.state.handles.update_attr_for_inode(ino, &attr);
        if atomic_permissions && (req.mode.is_some() || req.uid.is_some() || req.gid.is_some()) {
            self.notify_kernel_invalidate_inode_all_and_wait(ino).await;
        } else if req.size.is_some() && notify_kernel {
            self.notify_kernel_invalidate_inode_all(ino);
        }

        // _guards dropped here — after meta_set_attr has read the correct state
        Ok(attr)
    }

    fn deleted_inode_timestamp_only_setattr(req: &SetAttrRequest, flags: &SetAttrFlags) -> bool {
        let timestamp_flags = (SetAttrFlags::SET_ATIME_NOW
            | SetAttrFlags::SET_MTIME_NOW
            | SetAttrFlags::KERNEL_WRITEBACK_TIMES)
            .bits();
        req.mode.is_none()
            && req.uid.is_none()
            && req.gid.is_none()
            && req.size.is_none()
            && req.flags.is_none()
            && (flags.bits() & !timestamp_flags) == 0
    }

    fn apply_timestamp_setattr_locally(
        attr: &mut FileAttr,
        req: &SetAttrRequest,
        flags: &SetAttrFlags,
    ) -> Result<(), VfsError> {
        let mut changed = false;
        let mut now = None;

        if flags.contains(SetAttrFlags::SET_ATIME_NOW) {
            let ts = *now.get_or_insert(Self::current_timestamp_nanos()?);
            attr.atime = ts;
            changed = true;
        } else if let Some(atime) = req.atime {
            attr.atime = atime;
            changed = true;
        }

        if flags.contains(SetAttrFlags::SET_MTIME_NOW) {
            let ts = *now.get_or_insert(Self::current_timestamp_nanos()?);
            attr.mtime = ts;
            changed = true;
        } else if let Some(mtime) = req.mtime {
            attr.mtime = mtime;
            changed = true;
        }

        if let Some(ctime) = req.ctime {
            attr.ctime = ctime;
        } else if changed {
            attr.ctime = *now.get_or_insert(Self::current_timestamp_nanos()?);
        }

        Ok(())
    }

    /// Change the permission bits of an inode (chmod).
    ///
    /// `new_mode` is masked to `0o7777`; setuid, setgid, and sticky bits are preserved.
    /// Returns `VfsError::NotFound` when the inode does not exist.
    #[tracing::instrument(level = "trace", skip(self), fields(ino, new_mode))]
    pub async fn chmod(&self, ino: i64, new_mode: u32) -> Result<FileAttr, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_chmod(ino, new_mode).await })
                .await?;
        }
        self.packed_owned_chmod(ino, new_mode).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_chmod(&self, ino: i64, new_mode: u32) -> Result<FileAttr, VfsError> {
        let attr = self.meta_chmod(ino, new_mode).await?;

        self.state.handles.update_attr_for_inode(ino, &attr);
        if self.meta_layer().posix_acl_capability()
            == crate::meta::layer::PosixAclCapability::ReadWrite
        {
            self.notify_kernel_invalidate_inode_all_and_wait(ino).await;
        }

        Ok(attr)
    }

    /// Change the owner and/or group of an inode (chown).
    ///
    /// Either `uid` or `gid` may be `None` to leave that field unchanged.
    /// Returns `VfsError::NotFound` when the inode does not exist.
    #[tracing::instrument(level = "trace", skip(self), fields(ino, ?uid, ?gid))]
    pub async fn chown(
        &self,
        ino: i64,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> Result<FileAttr, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_chown(ino, uid, gid).await })
                .await?;
        }
        self.packed_owned_chown(ino, uid, gid).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_chown(
        &self,
        ino: i64,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> Result<FileAttr, VfsError> {
        let attr = self.meta_chown(ino, uid, gid).await?;

        self.state.handles.update_attr_for_inode(ino, &attr);
        if self.meta_layer().posix_acl_capability()
            == crate::meta::layer::PosixAclCapability::ReadWrite
        {
            self.notify_kernel_invalidate_inode_all_and_wait(ino).await;
        }

        Ok(attr)
    }

    /// Read data by file handle and offset.
    #[tracing::instrument(
        name = "VFS.read",
        level = "trace",
        skip(self),
        fields(fh, offset, len)
    )]
    /// FUSE uses an owned reply so a slow kernel consumer keeps the output
    /// reservation. The public Vec API remains caller-owned compatibility.
    pub(crate) async fn read_owned(
        &self,
        fh: u64,
        offset: u64,
        len: usize,
    ) -> Result<bytes::Bytes, VfsError> {
        #[cfg(feature = "workspace")]
        let guard = if let Some(provider) = self.core.backend.workspace_read_plan() {
            provider
                .reserve_read_output(len)
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?
        } else {
            None
        };
        #[cfg(not(feature = "workspace"))]
        let guard: Option<Box<dyn Send + Sync>> = None;
        let data = match self.read_inner(fh, offset, len, true).await {
            Ok(data) => data,
            Err(error) => {
                #[cfg(feature = "workspace")]
                if let VfsError::Anyhow(error) = &error {
                    // Preparation maps metadata admission to an IO error;
                    // execution retains the packed error. Both can be wrapped
                    // by the common reader and must keep the same FUSE errno.
                    if crate::vfs::error::is_read_admission_error(error) {
                        return Err(VfsError::OutOfMemory);
                    }
                }
                return Err(error);
            }
        };
        Ok(match guard {
            Some(guard) => bytes::Bytes::from_owner(crate::vfs::io::reader::OwnedReadReply {
                data,
                _guard: guard,
            }),
            None => data.into_bytes(),
        })
    }

    pub(crate) fn prepared_max_read_bytes(&self) -> Option<usize> {
        #[cfg(feature = "workspace")]
        if let Some(provider) = self.core.backend.workspace_read_plan() {
            return provider.max_read_bytes();
        }
        None
    }

    pub async fn read(&self, fh: u64, offset: u64, len: usize) -> Result<Vec<u8>, VfsError> {
        self.read_inner(fh, offset, len, false)
            .await
            .map(crate::vfs::io::reader::ReadReply::into_vec)
    }

    async fn read_inner(
        &self,
        fh: u64,
        offset: u64,
        len: usize,
        output_reserved: bool,
    ) -> Result<crate::vfs::io::reader::ReadReply, VfsError> {
        if len == 0 {
            #[cfg(feature = "workspace")]
            let fenced = self
                .core
                .backend
                .workspace_read_plan()
                .is_some_and(|provider| provider.requires_unified_read_request_fence());
            #[cfg(not(feature = "workspace"))]
            let fenced = false;
            if !fenced {
                return Ok(Vec::new().into());
            }
        }
        let handle = self.file_handle_required(fh)?;
        self.read_handle_inner(handle, offset, len, output_reserved)
            .await
    }

    async fn read_handle_inner(
        &self,
        handle: Arc<FileHandle<S, M>>,
        offset: u64,
        len: usize,
        output_reserved: bool,
    ) -> Result<crate::vfs::io::reader::ReadReply, VfsError> {
        let fh = handle.fh;
        #[cfg(not(feature = "workspace"))]
        let _ = output_reserved;

        // With writeback cache enabled, the kernel may issue reads on O_WRONLY
        // handles to fill partial pages before writing them back, so we only
        // reject reads when neither read nor write flags are set.
        if !handle.flags.read && !handle.flags.write {
            return Err(VfsError::PermissionDenied {
                path: PathHint::none(),
            });
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let operation = self.core.backend.store().begin_read_operation(len as u64);
            let data = match runtime.read(handle.ino as u64, offset, len).await {
                Ok(data) => data,
                Err(error) => {
                    if let Some(operation) = operation {
                        operation.fail(crate::cadapter::read_observer::FailureClass::Backend);
                    }
                    return Err(VfsError::Anyhow(anyhow::anyhow!(error.to_string())));
                }
            };
            if let Some(operation) = operation {
                operation.deliver(data.len() as u64);
            }
            handle.update_offset(offset + data.len() as u64);
            return Ok(data.into());
        }

        #[cfg(feature = "workspace")]
        if let Some(provider) = self.core.backend.workspace_read_plan()
            && provider.requires_unified_read_request_fence()
        {
            return self
                .read_packed_workspace_request(
                    handle,
                    (offset, len),
                    output_reserved,
                    provider,
                    None,
                )
                .await
                .map(Into::into);
        }

        let file_size = self
            .inode_size_cached(handle.ino)
            .unwrap_or_else(|| handle.attr().size);
        if offset >= file_size {
            return Ok(Vec::new().into());
        }
        let actual_len = len.min((file_size - offset) as usize);
        self.wait_split_write_barrier(handle.ino, offset, actual_len)
            .await;

        // Fast path for ranges fully covered by live dirty or recently committed
        // writeback-overlay data.  This also helps read-only handles opened after
        // a write handle: the slower reader path below would first fetch old
        // committed blocks and only then overlay the same data.
        let dirty_data = {
            let writer = self.state.writer.clone();
            let ino = handle.ino as u64;
            let _dirty_probe_timer = self.vfs_timing_timer(
                &self.state.stats.vfs_read_dirty_probe_ops,
                &self.state.stats.vfs_read_dirty_probe_lat_us,
            );
            handle
                .try_read_overlay(offset, actual_len, move |offset, len| {
                    let writer = writer.clone();
                    async move { writer.read_dirty_if_fully_covered(ino, offset, len).await }
                })
                .await
                .map_err(VfsError::from)?
        };
        if let Some(data) = dirty_data {
            return Ok(data.into());
        }

        // We intentionally do NOT call flush_if_exists here: blocking every
        // read on a full flush+commit cycle turns random-read-heavy workloads
        // into commit-bound traffic.  Still, writeback mode can make metadata
        // visible before the remote object upload completes.  Any reader, even
        // a read-only handle opened after close(), must wait before fetching an
        // overlapping range from the backend; otherwise mmap/read-after-close
        // can observe a zero-length or stale object.
        self.state
            .writer
            .wait_committed_uploads_for_range(handle.ino as u64, offset, actual_len)
            .await
            .map_err(VfsError::from)?;
        let dirty_snapshot = self
            .state
            .writer
            .snapshot_dirty_overlay_if_exists(handle.ino as u64, offset, actual_len)
            .await
            .map_err(VfsError::from)?;
        // Read committed data from the reader cache first, then overlay any
        // uncommitted dirty writes on top.
        // There is a narrow race where commit_chunk pops a just-committed
        // slice between handle.read() and overlay_dirty_if_exists().  In that
        // window the reader may serve a stale cached page.  Keep a small
        // snapshot of overlapping dirty bytes taken before the backend read so
        // the current read can still see the write that won the race.
        let inode = self.ensure_inode_registered(handle.ino).await?;
        handle.ensure_reader_with(|| self.state.reader.open_for_handle(inode, fh));
        let mut data = {
            let _handle_read_timer = self.vfs_timing_timer(
                &self.state.stats.vfs_read_handle_ops,
                &self.state.stats.vfs_read_handle_lat_us,
            );
            handle
                .read(offset, actual_len)
                .await
                .map_err(VfsError::from)?
        };
        for patch in dirty_snapshot {
            if patch.offset >= data.len() {
                continue;
            }
            let end = (patch.offset + patch.data.len()).min(data.len());
            data[patch.offset..end].copy_from_slice(&patch.data[..end - patch.offset]);
        }
        {
            let _overlay_timer = self.vfs_timing_timer(
                &self.state.stats.vfs_read_overlay_ops,
                &self.state.stats.vfs_read_overlay_lat_us,
            );
            self.state
                .writer
                .overlay_dirty_if_exists(handle.ino as u64, offset, &mut data)
                .await
                .map_err(VfsError::from)?;
        }

        self.state
            .reader
            .submit_prefetch(handle.ino, fh, offset, data.len() as u64);

        Ok(data)
    }

    #[cfg(feature = "workspace")]
    async fn read_packed_workspace_request(
        &self,
        handle: Arc<FileHandle<S, M>>,
        range: (u64, usize),
        output_reserved: bool,
        provider: &dyn crate::chunk::read_plan::WorkspaceReadPlanProvider,
        held_inode_guard: Option<&tokio::sync::OwnedMutexGuard<()>>,
    ) -> Result<Vec<u8>, VfsError> {
        let (offset, len) = range;
        let mut operation = provider
            .begin_unified_read_operation(len as u64)
            .or_else(|| self.core.backend.store().begin_read_operation(len as u64));
        let mut output_guard = None;
        let result = async {
            anyhow::ensure!(
                provider.supports_prepared_unified_read(),
                "mutable provider requires prepared reads"
            );
            if provider.max_read_bytes().is_some_and(|max| len > max) {
                return Err(crate::workspace::packed::PackedWireError::LimitExceeded(
                    "read exceeds negotiated max_read".into(),
                )
                .into());
            }
            if !output_reserved {
                output_guard = provider.reserve_read_output(len)?;
            }
            // A split WRITE tail takes the same inode lock. Wait for it before
            // taking that lock, then use the normal append -> handle order.
            let mutation_lock = self.state.append_lock(handle.ino);
            let _mutation_guard = if let Some(guard) = held_inode_guard {
                anyhow::ensure!(
                    Arc::ptr_eq(tokio::sync::OwnedMutexGuard::mutex(guard), &mutation_lock),
                    "read must hold the source inode mutation lock"
                );
                None
            } else {
                self.wait_split_write_barrier(handle.ino, offset, len).await;
                Some(mutation_lock.lock_owned().await)
            };
            let handle_guard = handle.lock_read().await;
            let inode = self.ensure_inode_registered(handle.ino).await?;
            handle.ensure_reader_with(|| self.state.reader.open_for_handle(inode, handle.fh));

            let mut attempt = 0u32;
            // A busy writer may advance the view more than three times in one
            // read. Bound elapsed retry time, not the number of valid conflicts.
            // Share the deadline with local publication waits so alternating
            // conflict kinds cannot keep a request alive indefinitely. Stable
            // hot reads still allocate no timer and perform no clock read here.
            let mut retry_deadline = None;
            loop {
                let result = async {
                    let fence = provider
                        .begin_unified_read_request(handle.ino)
                        .await?
                        .ok_or_else(|| {
                            anyhow::anyhow!("mutable provider returned no request fence")
                        })?;
                    fence.ensure_current().await?;
                    let durable_size = fence.file_size();
                    let snapshot = self
                        .state
                        .writer
                        .canonical_dirty_snapshot_if_exists(handle.ino as u64, offset, len)
                        .await?;
                    // Only actual pending bytes can extend the fresh catalog
                    // EOF. A stale handle/inode size is never authoritative.
                    let visible_size = durable_size.max(snapshot.local_eof.unwrap_or(0));
                    let actual_len = (len as u64).min(visible_size.saturating_sub(offset)) as usize;
                    // Allocate the final output once. The committed reader
                    // fills its prefix directly; the rest is a local hole.
                    let mut data = vec![0; actual_len];
                    let committed_len =
                        (actual_len as u64).min(durable_size.saturating_sub(offset)) as usize;
                    if committed_len > 0 && !snapshot.fully_covered(actual_len) {
                        self.state
                            .writer
                            .wait_committed_uploads_for_range(
                                handle.ino as u64,
                                offset,
                                committed_len,
                            )
                            .await?;
                        let committed =
                            crate::workspace::meta_layer::packed_lower::with_request_view(
                                fence.as_ref(),
                                handle.read_into_unaccounted_locked(
                                    &handle_guard,
                                    offset,
                                    &mut data[..committed_len],
                                    operation.as_ref().and_then(|guard| guard.delivery_token()),
                                ),
                            )
                            .await;
                        match committed {
                            Err(error)
                                if crate::chunk::read_plan::is_read_request_beyond_view(&error) =>
                            {
                                // Only this explicit fresh-EOF mismatch asks
                                // whether the original view changed. A real
                                // backend/corruption error stays a failure.
                                fence.ensure_current().await?;
                                return Err(error);
                            }
                            result => result?,
                        }
                    }
                    // Unwritten bytes between durable EOF and a coherent
                    // local extension are holes, including hole-only reads.
                    snapshot.apply(&mut data);
                    fence.ensure_current().await?;
                    handle.update_offset(offset + data.len() as u64);
                    Ok::<_, anyhow::Error>((data, snapshot))
                }
                .await;
                match result {
                    Err(error)
                        if error.is::<crate::vfs::io::writer::PendingMetadataPublication>() =>
                    {
                        let pending = error
                            .downcast_ref::<crate::vfs::io::writer::PendingMetadataPublication>()
                            .expect("matched pending publication");
                        let deadline = *retry_deadline.get_or_insert_with(|| {
                            tokio::time::Instant::now() + Duration::from_secs(10)
                        });
                        // canonical_dirty_snapshot has released all writer
                        // locks. Let the publisher finish, then acquire a fresh
                        // fence and snapshot; no bytes from this attempt escape.
                        tracing::debug!(
                            ino = handle.ino,
                            "packed read waiting for local metadata publication"
                        );
                        pending.wait_for_progress(deadline).await?;
                        if let Some(operation) = operation.as_mut() {
                            operation.restart_delivery_attempt();
                        }
                    }
                    Err(error) if crate::chunk::read_plan::is_read_view_changed(&error) => {
                        let now = tokio::time::Instant::now();
                        let deadline =
                            *retry_deadline.get_or_insert_with(|| now + Duration::from_secs(10));
                        if now >= deadline {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::TimedOut,
                                "waiting for a stable Workspace read view",
                            )
                            .into());
                        }
                        // Give an active publisher time to finish instead of
                        // immediately burning three attempts on the same churn.
                        // Every retry starts above with a new authoritative
                        // fence, private output and final validation. Fenced,
                        // corrupt and transport errors never enter this arm.
                        if attempt < 2 {
                            tokio::task::yield_now().await;
                        } else {
                            let delay =
                                Duration::from_millis((1u64 << (attempt - 2).min(5)).min(20));
                            tokio::time::sleep_until(deadline.min(now + delay)).await;
                        }
                        attempt = attempt.saturating_add(1);
                        if let Some(operation) = operation.as_mut() {
                            operation.restart_delivery_attempt();
                        }
                    }
                    result => return result,
                }
            }
        }
        .await;

        let result = match result {
            Ok((data, _snapshot)) => {
                provider.record_unified_read_success(data.len() as u64);
                if let Some(operation) = operation.take() {
                    operation.deliver(data.len() as u64);
                }
                Ok(data)
            }
            Err(error) => {
                tracing::debug!(ino = handle.ino, offset, len, error = %format!("{error:#}"), "packed read request failed");
                #[cfg(test)]
                eprintln!(
                    "[packed-native-kernel-read-diag] stage=packed-request inode={} fh={} offset={offset} len={len} error={error:#}",
                    handle.ino, handle.fh
                );
                if let Some(operation) = operation.take() {
                    let reason = if crate::vfs::error::is_read_admission_error(&error) {
                        crate::cadapter::read_observer::FailureClass::Admission
                    } else {
                        crate::cadapter::read_observer::FailureClass::Backend
                    };
                    operation.fail(reason);
                }
                Err(VfsError::from(error))
            }
        };
        drop(output_guard);
        result
    }

    /// Write data by file handle and offset.
    #[tracing::instrument(level = "trace", skip(self, data), fields(fh, offset, len = data.len()))]
    pub async fn write(&self, fh: u64, offset: u64, data: &[u8]) -> Result<usize, VfsError> {
        self.write_with_unique(fh, offset, data, 0).await
    }

    /// Write data by file handle while preserving the originating FUSE request
    /// unique for request-level segment attribution.  The legacy `write`
    /// entry point intentionally keeps unique=0 for non-FUSE callers.
    #[tracing::instrument(level = "trace", skip(self, data), fields(fh, offset, len = data.len(), request_unique))]
    pub async fn write_with_unique(
        &self,
        fh: u64,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic("vfs-entry", 0, fh, offset, data.len());
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[std::mem::size_of_val(data)])?;
            let data = data.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_write(fh, offset, &data, request_unique)
                        .await
                })
                .await?;
        }
        self.packed_owned_write(fh, offset, data, request_unique)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_write(
        &self,
        fh: u64,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic("vfs-owned-entry", 0, fh, offset, data.len());
        if data.is_empty() {
            return Ok(0);
        }
        let handle = self.file_handle_required(fh)?;

        if !handle.flags.write {
            return Err(VfsError::PermissionDenied {
                path: PathHint::none(),
            });
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let _mutation_guard = self.state.append_lock(handle.ino).lock_owned().await;
            self.ensure_inode_registered(handle.ino).await?;
            let write_offset = if handle.flags.append {
                runtime
                    .size(handle.ino as u64)
                    .await
                    .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?
            } else {
                offset
            };
            let write_end = write_offset
                .checked_add(data.len() as u64)
                .ok_or(VfsError::FileTooLarge)?;
            if write_end >= i64::MAX as u64 {
                return Err(VfsError::FileTooLarge);
            }
            let receipt = runtime
                .write(handle.ino as u64, write_offset, data)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            let written = receipt.accepted_len;
            let prior_size = handle.attr().size;
            handle.update_offset(write_end);
            handle.extend_size(write_end);
            if write_end > prior_size {
                self.meta_extend_file_size(handle.ino, write_end).await?;
                self.extend_local_file_size(handle.ino, write_end);
            }
            handle.mark_write_dirty_extending_size();
            let _ = self
                .state
                .reader
                .invalidate(handle.ino as u64, write_offset, written)
                .await;
            return Ok(written);
        }

        tracing::trace!(fh, ino = handle.ino, offset, len = data.len(), "vfs.write");

        let inode = self.ensure_inode_registered(handle.ino).await?;
        handle.ensure_writer_with(|| self.state.writer.ensure_file(inode));

        let mutation_lock = self.state.append_lock(handle.ino);
        #[cfg(test)]
        write_diagnostic("vfs-append-lock-before", handle.ino, fh, offset, data.len());
        let lock_wait = self.stats().request_segment_timer(
            request_unique,
            crate::vfs::stats::RequestSegment::FileLockWait,
        );
        let _mutation_guard = mutation_lock.lock_owned().await;
        drop(lock_wait);
        #[cfg(test)]
        write_diagnostic("vfs-append-lock-after", handle.ino, fh, offset, data.len());

        self.write_with_inode_lock_held(handle, offset, data, true, request_unique)
            .await
    }

    async fn write_with_inode_lock_held(
        &self,
        handle: Arc<FileHandle<S, M>>,
        offset: u64,
        data: &[u8],
        honor_append: bool,
        request_unique: u64,
    ) -> Result<usize, VfsError> {
        let data_len = data.len() as u64;
        #[cfg(test)]
        write_diagnostic(
            "vfs-handle-gate-before",
            handle.ino,
            handle.fh,
            offset,
            data.len(),
        );
        let (write_offset, written) = if honor_append && handle.flags.append {
            let lock_wait = self.stats().request_segment_timer(
                request_unique,
                crate::vfs::stats::RequestSegment::FileLockWait,
            );
            let _handle_guard = handle.lock_write().await;
            drop(lock_wait);
            #[cfg(test)]
            write_diagnostic(
                "vfs-handle-gate-after",
                handle.ino,
                handle.fh,
                offset,
                data.len(),
            );

            let append_offset = self.inode_size(handle.ino).await?;
            let append_end = append_offset
                .checked_add(data_len)
                .ok_or(VfsError::FileTooLarge)?;
            if append_end >= i64::MAX as u64 {
                return Err(VfsError::FileTooLarge);
            }
            let written = if self
                .try_sparse_zero_extend(handle.ino, append_offset, data, append_offset)
                .await?
            {
                handle.update_offset(append_end);
                handle.extend_size(append_end);
                handle.mark_write_dirty_extending_size();
                data.len()
            } else {
                #[cfg(test)]
                write_diagnostic(
                    "vfs-handle-writer-before",
                    handle.ino,
                    handle.fh,
                    append_offset,
                    data.len(),
                );
                let written = handle
                    .write_unlocked_with_unique(append_offset, data, request_unique)
                    .await?;
                #[cfg(test)]
                write_diagnostic(
                    "vfs-handle-writer-after",
                    handle.ino,
                    handle.fh,
                    append_offset,
                    data.len(),
                );
                if written > 0 {
                    handle.mark_write_dirty_extending_size();
                }
                written
            };
            tracing::debug!(
                fh = handle.fh,
                ino = handle.ino,
                append_offset,
                len = data.len(),
                written,
                "vfs.append_write"
            );
            (append_offset, written)
        } else {
            let lock_wait = self.stats().request_segment_timer(
                request_unique,
                crate::vfs::stats::RequestSegment::FileLockWait,
            );
            let _handle_guard = handle.lock_write().await;
            drop(lock_wait);
            #[cfg(test)]
            write_diagnostic(
                "vfs-handle-gate-after",
                handle.ino,
                handle.fh,
                offset,
                data.len(),
            );
            let write_end = offset.checked_add(data_len).ok_or(VfsError::FileTooLarge)?;
            if write_end >= i64::MAX as u64 {
                return Err(VfsError::FileTooLarge);
            }
            let visible_size = handle.attr().size;
            let written = if self
                .try_sparse_zero_extend(handle.ino, offset, data, visible_size)
                .await?
            {
                handle.update_offset(write_end);
                handle.extend_size(write_end);
                if write_end > visible_size {
                    handle.mark_write_dirty_extending_size();
                } else {
                    handle.mark_write_dirty();
                }
                data.len()
            } else {
                #[cfg(test)]
                write_diagnostic(
                    "vfs-handle-writer-before",
                    handle.ino,
                    handle.fh,
                    offset,
                    data.len(),
                );
                let written = handle
                    .write_unlocked_with_unique(offset, data, request_unique)
                    .await?;
                #[cfg(test)]
                write_diagnostic(
                    "vfs-handle-writer-after",
                    handle.ino,
                    handle.fh,
                    offset,
                    data.len(),
                );
                if written > 0 {
                    let new_end = offset + written as u64;
                    if new_end > visible_size || self.meta_layer().write_updates_mtime_ctime() {
                        handle.mark_write_dirty_extending_size();
                    } else {
                        handle.mark_write_dirty();
                    }
                }
                written
            };
            (offset, written)
        };

        // Invalidate reader cache for the written range so subsequent reads
        // (including FUSE reads on kernel page-cache miss) see committed data
        // instead of a stale cached snapshot from before this write.
        #[cfg(test)]
        write_diagnostic(
            "vfs-invalidate-before",
            handle.ino,
            handle.fh,
            write_offset,
            data.len(),
        );
        let _ = self
            .state
            .reader
            .invalidate(handle.ino as u64, write_offset, written)
            .await;
        #[cfg(test)]
        write_diagnostic(
            "vfs-invalidate-after",
            handle.ino,
            handle.fh,
            write_offset,
            data.len(),
        );
        // Keep local inode and handle sizes in sync immediately.  Metadata size
        // is persisted by the writer commit/flush path; doing it here forces
        // every write through metadata and makes buffered writes serialize on
        // the store.
        let new_end = write_offset + written as u64;
        if new_end > handle.attr().size {
            self.extend_local_file_size(handle.ino, new_end);
        }
        self.update_split_write_barrier(handle.ino, write_offset, written);

        tracing::trace!(
            fh = handle.fh,
            ino = handle.ino,
            offset = write_offset,
            written,
            new_end,
            "vfs.write_done"
        );
        Ok(written)
    }

    /// Write data by inode directly (used by FUSE to avoid path resolution).
    pub async fn write_ino(&self, ino: i64, offset: u64, data: &[u8]) -> Result<usize, VfsError> {
        self.write_ino_with_unique(ino, offset, data, 0).await
    }

    /// Inode write preserving the originating FUSE request unique.  Existing
    /// callers without a request identity continue through `write_ino`.
    pub async fn write_ino_with_unique(
        &self,
        ino: i64,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic("vfs-inode-entry", ino, 0, offset, data.len());
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[std::mem::size_of_val(data)])?;
            let data = data.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_write_ino(ino, offset, &data, request_unique)
                        .await
                })
                .await?;
        }
        self.packed_owned_write_ino(ino, offset, data, request_unique)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_write_ino(
        &self,
        ino: i64,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic("vfs-inode-owned-entry", ino, 0, offset, data.len());
        if data.is_empty() {
            return Ok(0);
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let _mutation_guard = self.state.append_lock(ino).lock_owned().await;
            let attr = self.meta_stat_required(ino, PathHint::none()).await?;
            if attr.kind == FileType::Dir {
                return Err(VfsError::IsADirectory {
                    path: PathHint::none(),
                });
            }
            if attr.kind != FileType::File {
                return Err(VfsError::InvalidInput);
            }
            let receipt = runtime
                .write(ino as u64, offset, data)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            let written = receipt.accepted_len;
            let new_end = offset
                .checked_add(written as u64)
                .ok_or(VfsError::FileTooLarge)?;
            if new_end > attr.size {
                self.meta_extend_file_size(ino, new_end).await?;
                self.extend_local_file_size(ino, new_end);
            }
            let _ = self
                .state
                .reader
                .invalidate(ino as u64, offset, written)
                .await;
            return Ok(written);
        }

        let mutation_lock = self.state.append_lock(ino);
        #[cfg(test)]
        write_diagnostic("vfs-inode-append-lock-before", ino, 0, offset, data.len());
        let lock_wait = self.stats().request_segment_timer(
            request_unique,
            crate::vfs::stats::RequestSegment::FileLockWait,
        );
        let _mutation_guard = mutation_lock.lock_owned().await;
        drop(lock_wait);
        #[cfg(test)]
        write_diagnostic("vfs-inode-append-lock-after", ino, 0, offset, data.len());

        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        if attr.kind == FileType::Dir {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }
        if attr.kind != FileType::File {
            return Err(VfsError::InvalidInput);
        }

        let inode = self.ensure_inode_registered(ino).await?;
        if self
            .try_sparse_zero_extend(ino, offset, data, inode.file_size())
            .await?
        {
            return Ok(data.len());
        }

        let writer = self.state.writer.ensure_file(inode);
        #[cfg(test)]
        write_diagnostic("vfs-inode-writer-before", ino, 0, offset, data.len());
        let written = writer
            .write_at_with_unique(offset, data, request_unique)
            .await
            .map_err(VfsError::from)?;
        #[cfg(test)]
        write_diagnostic("vfs-inode-writer-after", ino, 0, offset, data.len());

        // Invalidate reader cache for the written range so any subsequent
        // read path flushes pending writer data instead of serving a stale
        // cached zero-fill from a prior truncate.
        let _ = self
            .state
            .reader
            .invalidate(ino as u64, offset, data.len())
            .await;
        // Keep local size visible immediately; metadata is extended when the
        // writer commits dirty slices.
        let new_end = offset + written as u64;
        if new_end > attr.size {
            self.extend_local_file_size(ino, new_end);
        }
        self.update_split_write_barrier(ino, offset, written);

        Ok(written)
    }

    /// Write back a kernel-cached page by inode. This is the hot path for
    /// FUSE_WRITE_CACHE (mmap writeback, kernel page cache flush).
    ///
    /// The kernel only sends WRITE_CACHE for inodes that are already open files,
    /// so this path skips meta_stat_required.  It still invalidates BrewFS'
    /// userspace reader cache immediately: commit-time invalidation is too late
    /// for read-after-write workloads that keep dirty pages in memory before
    /// fsync/flush.
    pub async fn write_cached_ino(
        &self,
        ino: i64,
        offset: u64,
        data: &[u8],
        creation_unique: u64,
    ) -> Result<usize, VfsError> {
        self.write_cached_ino_for_handle(ino, 0, offset, data, creation_unique)
            .await
    }

    pub(crate) async fn write_cached_ino_for_handle(
        &self,
        ino: i64,
        fh: u64,
        offset: u64,
        data: &[u8],
        creation_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic("vfs-cache-entry", ino, fh, offset, data.len());
        let handle_fh = (fh != 0).then_some(fh);
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[std::mem::size_of_val(data)])?;
            let data = data.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_write_cached_ino(
                        ino,
                        handle_fh,
                        offset,
                        &data,
                        creation_unique,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_write_cached_ino(ino, handle_fh, offset, data, creation_unique)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_write_cached_ino(
        &self,
        ino: i64,
        fh: Option<u64>,
        offset: u64,
        data: &[u8],
        creation_unique: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(test)]
        write_diagnostic(
            "vfs-cache-owned-entry",
            ino,
            fh.unwrap_or(0),
            offset,
            data.len(),
        );
        if data.is_empty() {
            return Ok(0);
        }

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let _mutation_guard = self.state.append_lock(ino).lock_owned().await;
            let receipt = runtime
                .write(ino as u64, offset, data)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            let written = receipt.accepted_len;
            let new_end = offset
                .checked_add(written as u64)
                .ok_or(VfsError::FileTooLarge)?;
            let attr = self.meta_stat_required(ino, PathHint::none()).await?;
            if new_end > attr.size {
                self.meta_extend_file_size(ino, new_end).await?;
                self.extend_local_file_size(ino, new_end);
            }
            let _ = self
                .state
                .reader
                .invalidate(ino as u64, offset, written)
                .await;
            if let Some(fh) = fh
                && written > 0
            {
                self.state.handles.mark_write_dirty(fh);
            }
            return Ok(written);
        }

        #[cfg(feature = "workspace")]
        if self
            .core
            .backend
            .workspace_read_plan()
            .is_some_and(|provider| provider.requires_unified_read_request_fence())
        {
            let mutation_lock = self.state.append_lock(ino);
            #[cfg(test)]
            write_diagnostic("vfs-cache-append-lock-before", ino, 0, offset, data.len());
            let _mutation_guard = mutation_lock.lock_owned().await;
            #[cfg(test)]
            write_diagnostic("vfs-cache-append-lock-after", ino, 0, offset, data.len());
            let inode = self.ensure_inode_registered(ino).await?;
            let prev_size = inode.file_size();
            if self
                .try_sparse_zero_extend(ino, offset, data, prev_size)
                .await?
            {
                if let Some(fh) = fh {
                    let new_end = offset.saturating_add(data.len() as u64);
                    if new_end > prev_size {
                        self.state.handles.mark_write_dirty_extending_size(fh);
                    } else {
                        self.state.handles.mark_write_dirty(fh);
                    }
                }
                return Ok(data.len());
            }
            let writer = self.state.writer.ensure_file(inode.clone());
            #[cfg(test)]
            write_diagnostic("vfs-cache-writer-before", ino, 0, offset, data.len());
            let written = writer
                .write_at_cached(offset, data, creation_unique)
                .await
                .map_err(VfsError::from)?;
            #[cfg(test)]
            write_diagnostic("vfs-cache-writer-after", ino, 0, offset, data.len());
            #[cfg(test)]
            write_diagnostic("vfs-cache-invalidate-before", ino, 0, offset, data.len());
            let _ = self
                .state
                .reader
                .invalidate(ino as u64, offset, written)
                .await;
            #[cfg(test)]
            write_diagnostic("vfs-cache-invalidate-after", ino, 0, offset, data.len());
            let new_end = offset
                .checked_add(written as u64)
                .ok_or(VfsError::FileTooLarge)?;
            if new_end > prev_size {
                self.extend_local_file_size(ino, new_end);
            }
            if let Some(fh) = fh
                && written > 0
            {
                if self.meta_layer().write_updates_mtime_ctime() {
                    self.state.handles.mark_write_dirty_extending_size(fh);
                } else {
                    self.state.handles.mark_write_dirty(fh);
                }
            }
            return Ok(written);
        }

        let inode = self.ensure_inode_registered(ino).await?;
        let prev_size = inode.file_size();
        if data.len() <= SPARSE_ZERO_MAX_SCAN_BYTES {
            let mutation_lock = self.state.append_lock(ino);
            let _mutation_guard = mutation_lock.lock_owned().await;
            let locked_prev_size = inode.file_size();
            if self
                .try_sparse_zero_extend(ino, offset, data, locked_prev_size)
                .await?
            {
                if let Some(fh) = fh {
                    let new_end = offset.saturating_add(data.len() as u64);
                    if new_end > locked_prev_size {
                        self.state.handles.mark_write_dirty_extending_size(fh);
                    } else {
                        self.state.handles.mark_write_dirty(fh);
                    }
                }
                return Ok(data.len());
            }
        }

        let writer = self.state.writer.ensure_file(inode.clone());
        let written = writer
            .write_at_cached(offset, data, creation_unique)
            .await
            .map_err(VfsError::from)?;

        let _ = self
            .state
            .reader
            .invalidate(ino as u64, offset, written)
            .await;
        let new_end = offset + written as u64;
        if new_end > prev_size {
            self.extend_local_file_size(ino, new_end);
        }
        if let Some(fh) = fh
            && written > 0
        {
            if self.meta_layer().write_updates_mtime_ctime() {
                self.state.handles.mark_write_dirty_extending_size(fh);
            } else {
                self.state.handles.mark_write_dirty(fh);
            }
        }

        Ok(written)
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn clone_file_handles(
        &self,
        source: crate::fuse::clone_ioctl::SourceFile,
        src: PinnedFileHandle<S, M>,
        dst: PinnedFileHandle<S, M>,
        range: Option<(u64, u64, u64)>,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            // Detached mutations must own the pins too, not borrow them from
            // a FUSE request that can be cancelled while the mutation runs.
            return driver
                .run(async move {
                    vfs.packed_owned_clone_file_handles(source, src, dst, range)
                        .await
                })
                .await?;
        }
        self.packed_owned_clone_file_handles(source, src, dst, range)
            .await
    }

    #[cfg(target_os = "linux")]
    async fn packed_owned_clone_file_handles(
        &self,
        source: crate::fuse::clone_ioctl::SourceFile,
        src: PinnedFileHandle<S, M>,
        dst: PinnedFileHandle<S, M>,
        range: Option<(u64, u64, u64)>,
    ) -> Result<(), VfsError> {
        if source.ino != src.handle.ino
            || !src.handle.flags.read
            || !dst.handle.flags.write
            || dst.handle.flags.append
        {
            return Err(VfsError::InvalidInput);
        }
        let result = async {
            let (off_in, off_out, length) = match range {
                Some(range) => range,
                None => {
                    if src.handle.ino == dst.handle.ino {
                        return Err(VfsError::InvalidInput);
                    }
                    let attr = self
                        .meta_stat_required(src.handle.ino, PathHint::none())
                        .await?;
                    // The target inode comes from the pinned, writable handle.
                    // Close cannot retire its inode/writer during either truncate.
                    self.truncate_inode(dst.handle.ino, 0).await?;
                    (0, 0, attr.size)
                }
            };
            self.copy_file_range_handles(
                src.handle.clone(),
                off_in,
                dst.handle.clone(),
                off_out,
                length,
            )
            .await?;
            if range.is_none() {
                self.truncate_inode(dst.handle.ino, length).await?;
            }
            Ok(())
        }
        .await;
        // Retain the kernel reference and both close barriers through the final
        // mutation/flush on success and every error path.
        drop((source, src, dst));
        result
    }

    /// Copy a byte range between two opened file handles.
    ///
    /// This keeps the copy inside BrewFS so we can serialize it with the
    /// inode write path instead of falling back to kernel/user-space emulation.
    pub async fn copy_file_range(
        &self,
        fh_in: u64,
        off_in: u64,
        fh_out: u64,
        off_out: u64,
        length: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_copy_file_range(fh_in, off_in, fh_out, off_out, length)
                        .await
                })
                .await?;
        }
        self.packed_owned_copy_file_range(fh_in, off_in, fh_out, off_out, length)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_copy_file_range(
        &self,
        fh_in: u64,
        off_in: u64,
        fh_out: u64,
        off_out: u64,
        length: u64,
    ) -> Result<usize, VfsError> {
        if length == 0 {
            return Ok(0);
        }

        let src = self.pin_file_handle(fh_in).await?;
        let dst = if fh_in == fh_out {
            src.clone()
        } else {
            self.try_pin_file_handle(fh_out)?
        };

        self.copy_file_range_handles(
            src.handle.clone(),
            off_in,
            dst.handle.clone(),
            off_out,
            length,
        )
        .await
    }

    async fn copy_file_range_handles(
        &self,
        src: Arc<FileHandle<S, M>>,
        off_in: u64,
        dst: Arc<FileHandle<S, M>>,
        off_out: u64,
        length: u64,
    ) -> Result<usize, VfsError> {
        if length == 0 {
            return Ok(0);
        }

        #[cfg(feature = "workspace")]
        let packed_provider = self
            .core
            .backend
            .workspace_read_plan()
            .filter(|provider| provider.requires_unified_read_request_fence());
        #[cfg(feature = "workspace")]
        if packed_provider.is_some() {
            // The tail WRITE must be able to take the source lock before the
            // copy takes both inode locks for its source snapshot and write.
            self.wait_split_write_barrier(src.ino, off_in, length.min(usize::MAX as u64) as usize)
                .await;
        }

        let mut mutation_guards = Vec::new();
        let mut mutation_locks = BTreeMap::new();
        let source_mutation_lock = self.state.append_lock(src.ino);
        mutation_locks.insert(src.ino, source_mutation_lock.clone());
        mutation_locks.insert(dst.ino, self.state.append_lock(dst.ino));
        for lock in mutation_locks.into_values() {
            mutation_guards.push(lock.lock_owned().await);
        }

        if !src.flags.read {
            return Err(VfsError::PermissionDenied {
                path: PathHint::none(),
            });
        }
        if !dst.flags.write {
            return Err(VfsError::PermissionDenied {
                path: PathHint::none(),
            });
        }

        self.state
            .writer
            .flush_required(src.ino as u64)
            .await
            .map_err(VfsError::from)?;
        if dst.ino != src.ino {
            self.state
                .writer
                .flush_required(dst.ino as u64)
                .await
                .map_err(VfsError::from)?;
        }

        let src_attr = self.meta_stat_required(src.ino, PathHint::none()).await?;
        self.meta_stat_required(dst.ino, PathHint::none()).await?;
        src.update_attr(&src_attr);
        let available = src_attr.size.saturating_sub(off_in);
        let copy_len = length.min(available);
        if copy_len == 0 {
            return Ok(0);
        }
        let dst_end = off_out
            .checked_add(copy_len)
            .ok_or(VfsError::FileTooLarge)?;
        if dst_end >= i64::MAX as u64 {
            return Err(VfsError::FileTooLarge);
        }
        let len = usize::try_from(copy_len).map_err(|_| VfsError::InvalidInput)?;

        self.state
            .writer
            .wait_committed_uploads_for_range(src.ino as u64, off_in, len)
            .await
            .map_err(VfsError::from)?;
        let _ = self
            .state
            .reader
            .invalidate(src.ino as u64, off_in, len)
            .await;

        // Read the full source snapshot before writing so same-file overlap keeps
        // copy_file_range semantics close to a memmove-style copy.
        #[cfg(feature = "workspace")]
        let data = if let Some(provider) = packed_provider {
            let held_guard = mutation_guards
                .iter()
                .find(|guard| {
                    Arc::ptr_eq(
                        tokio::sync::OwnedMutexGuard::mutex(*guard),
                        &source_mutation_lock,
                    )
                })
                .ok_or_else(|| {
                    VfsError::Anyhow(anyhow::anyhow!("copy source inode lock is missing"))
                })?;
            let output_guard = provider
                .reserve_read_output(len)
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
            let data = self
                .read_packed_workspace_request(
                    src.clone(),
                    (off_in, len),
                    true,
                    provider,
                    Some(held_guard),
                )
                .await?;
            match output_guard {
                Some(guard) => bytes::Bytes::from_owner(crate::vfs::io::reader::OwnedReadReply {
                    data,
                    _guard: guard,
                }),
                None => bytes::Bytes::from(data),
            }
        } else {
            self.read_handle_inner(src.clone(), off_in, len, false)
                .await?
                .into_bytes()
        };
        #[cfg(not(feature = "workspace"))]
        let data = self
            .read_handle_inner(src.clone(), off_in, len, false)
            .await?
            .into_bytes();
        let dst_inode = self.ensure_inode_registered(dst.ino).await?;
        dst.ensure_writer_with(|| self.state.writer.ensure_file(dst_inode));
        let written = self
            .write_with_inode_lock_held(dst.clone(), off_out, &data, false, 0)
            .await?;

        // Flush the validated destination itself; never open a replacement
        // file object by inode or close the caller's handle.
        self.flush_and_sync_file_handle(dst.clone()).await?;
        self.state.reader.invalidate_all(dst.ino as u64).await;
        self.notify_kernel_invalidate_inode_range(dst.ino, off_out, written as u64);
        drop(mutation_guards);

        Ok(written)
    }

    /// Copy a byte range between two inodes by opening temporary handles.
    pub async fn copy_file_range_inodes(
        &self,
        src_ino: i64,
        off_in: u64,
        dst_ino: i64,
        off_out: u64,
        length: u64,
    ) -> Result<usize, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_copy_file_range_inodes(
                        src_ino, off_in, dst_ino, off_out, length,
                    )
                    .await
                })
                .await?;
        }
        self.packed_owned_copy_file_range_inodes(src_ino, off_in, dst_ino, off_out, length)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_copy_file_range_inodes(
        &self,
        src_ino: i64,
        off_in: u64,
        dst_ino: i64,
        off_out: u64,
        length: u64,
    ) -> Result<usize, VfsError> {
        let src_attr = self.meta_stat_required(src_ino, PathHint::none()).await?;
        let dst_attr = self.meta_stat_required(dst_ino, PathHint::none()).await?;
        let src_guard = self.open_guard(src_ino, src_attr, true, false).await?;
        let dst_guard = self.open_guard(dst_ino, dst_attr, false, true).await?;
        let fh_in = src_guard.fh();
        let fh_out = dst_guard.fh();

        let result = self
            .copy_file_range(fh_in, off_in, fh_out, off_out, length)
            .await;

        // Close guards to ensure handles are released cleanly.
        dst_guard.close().await?;
        src_guard.close().await?;

        result
    }

    /// Allocate a per-file handle, returning the opaque fh id.
    #[tracing::instrument(level = "trace", skip(self), fields(ino, read, write))]
    pub async fn open(
        &self,
        ino: i64,
        attr: FileAttr,
        read: bool,
        write: bool,
        append: bool,
    ) -> Result<u64, VfsError> {
        self.open_with_attr_refresh(ino, Some(attr), read, write, append, true)
            .await
    }

    pub(crate) async fn open_with_cached_attr(
        &self,
        ino: i64,
        attr: FileAttr,
        read: bool,
        write: bool,
        append: bool,
    ) -> Result<u64, VfsError> {
        self.open_with_attr_refresh(ino, Some(attr), read, write, append, false)
            .await
    }

    pub(crate) async fn open_fresh_ino(
        &self,
        ino: i64,
        read: bool,
        write: bool,
        append: bool,
    ) -> Result<u64, VfsError> {
        self.open_with_attr_refresh(ino, None, read, write, append, false)
            .await
    }

    pub(crate) async fn open_fresh_ino_with_cache_hint(
        &self,
        ino: i64,
        read: bool,
        write: bool,
        append: bool,
    ) -> Result<(u64, bool), VfsError> {
        self.open_with_attr_refresh_and_cache_hint(ino, None, read, write, append, false)
            .await
    }

    async fn open_with_attr_refresh(
        &self,
        ino: i64,
        attr: Option<FileAttr>,
        read: bool,
        write: bool,
        append: bool,
        refresh_attr: bool,
    ) -> Result<u64, VfsError> {
        self.open_with_attr_refresh_and_cache_hint(ino, attr, read, write, append, refresh_attr)
            .await
            .map(|(fh, _)| fh)
    }

    async fn open_with_attr_refresh_and_cache_hint(
        &self,
        ino: i64,
        attr: Option<FileAttr>,
        read: bool,
        write: bool,
        append: bool,
        refresh_attr: bool,
    ) -> Result<(u64, bool), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            let operation = async move {
                vfs.packed_owned_open_with_attr_refresh(
                    ino,
                    attr,
                    read,
                    write,
                    append,
                    refresh_attr,
                )
                .await
            };
            return if write || append {
                driver.run(operation).await?
            } else {
                driver.run_ready(operation).await?
            };
        }
        self.packed_owned_open_with_attr_refresh(ino, attr, read, write, append, refresh_attr)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_open_with_attr_refresh(
        &self,
        ino: i64,
        attr: Option<FileAttr>,
        read: bool,
        write: bool,
        append: bool,
        refresh_attr: bool,
    ) -> Result<(u64, bool), VfsError> {
        // Exhaustion must fail before admission, fresh stat, record_open, or
        // inode mutation. A later failed admission/stat/open consumes a gap.
        let fh = self.state.handles.next_handle()?;
        let memory_guard = crate::observe_hot_path!(
            OpenAdmission,
            self.meta_layer()
                .reserve_memory(crate::meta::layer::MetadataMemoryKind::Handle, 16384)
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?
        );
        let fresh_ino = attr.is_none();
        let shared_multi_mount = self.meta_layer().shared_multi_mount();
        let mut shared_keep_cache = true;

        // Cached callers retain their attr path; only a requested refresh or
        // an attr-less fresh-ino open performs the original fresh stat.
        // Shared multi-mount always checks Close-to-Open open_stamp().
        let mut latest_attr = if shared_multi_mount {
            match crate::observe_hot_path!(OpenStat, self.meta_layer().open_stamp(ino).await) {
                Ok(Some((fresh, data_version))) => {
                    let new_stamp = (fresh.size, fresh.mtime, fresh.ctime, data_version);
                    let unchanged = self
                        .state
                        .shared_open_stamps
                        .get(&ino)
                        .is_some_and(|entry| *entry.value() == new_stamp);
                    if !unchanged {
                        self.state.shared_open_stamps.insert(ino, new_stamp);
                        self.state.reader.invalidate_all(ino as u64).await;
                        if let Some(inode) = self.state.inodes.get(&ino)
                            && !self.state.handles.has_write_handle(ino)
                        {
                            inode.set_size(fresh.size);
                            inode.set_committed_size(fresh.size);
                            inode.invalidate_allocated_blocks();
                            inode.bump_data_epoch();
                        }
                    }
                    shared_keep_cache = unchanged;
                    fresh
                }
                Ok(None) => {
                    return Err(VfsError::NotFound {
                        path: PathHint::none(),
                    });
                }
                Err(err) => {
                    tracing::warn!("open: open_stamp failed for ino {}: {}", ino, err);
                    return Err(VfsError::StaleNetworkFileHandle);
                }
            }
        } else {
            match attr {
                Some(attr) if !refresh_attr => attr,
                _ => match crate::observe_hot_path!(
                    OpenStat,
                    self.meta_stat_for_open(ino, read, write, append).await
                ) {
                    Ok(Some(fresh)) => fresh,
                    Ok(None) => {
                        return Err(VfsError::NotFound {
                            path: PathHint::none(),
                        });
                    }
                    Err(err) => {
                        tracing::warn!("open: stat_fresh failed for ino {}: {}", ino, err);
                        return Err(VfsError::StaleNetworkFileHandle);
                    }
                },
            }
        };
        if fresh_ino && latest_attr.kind == FileType::Dir {
            return Err(VfsError::IsADirectory {
                path: PathHint::none(),
            });
        }

        // Preserve the original refresh-only dirty-size adjustment before
        // record_open. Cached/fresh-ino attrs keep their original ordering.
        if refresh_attr
            && (!shared_multi_mount || self.state.handles.has_write_handle(ino))
            && let Some(inode) = self.state.inodes.get(&ino)
            && inode.file_size() > latest_attr.size
        {
            latest_attr.size = inode.file_size();
        }
        // Admission has already succeeded, and the later allocation is now
        // infallible with this pre-reserved fh. No failed admission leaks an
        // unmatched metadata open, and metadata rejection leaves no inode.
        crate::observe_hot_path!(
            OpenRecord,
            self.meta_record_open(ino, latest_attr.clone(), read, write, append)
                .await
        )?;

        crate::observe_hot_path!(OpenHandle, {
            let guard = self
                .lock_inode(ino)
                .or_insert_with(|| Inode::new(ino, latest_attr.size));
            if shared_multi_mount && !self.state.handles.has_write_handle(ino) {
                if guard.file_size() != latest_attr.size {
                    guard.set_size(latest_attr.size);
                    guard.set_committed_size(latest_attr.size);
                    guard.invalidate_allocated_blocks();
                }
            } else if latest_attr.size > guard.file_size() {
                guard.extend_size(latest_attr.size);
            } else if guard.file_size() > latest_attr.size {
                latest_attr.size = guard.file_size();
            }

            let handle = self.state.handles.allocate(
                fh,
                ino,
                latest_attr,
                HandleFlags::new(read, write, append),
                memory_guard,
            );
            Ok((handle.fh, shared_keep_cache))
        })
    }

    /// Allocate a file handle and return a guard that auto-closes on drop.
    pub async fn open_guard(
        &self,
        ino: i64,
        attr: FileAttr,
        read: bool,
        write: bool,
    ) -> Result<FileGuard<S, M>, VfsError> {
        let fh = self.open(ino, attr, read, write, false).await?;
        Ok(FileGuard::new(self.clone(), fh))
    }

    /// Release a previously allocated file handle.
    pub async fn close(&self, fh: u64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            // This only selects scheduling. packed_owned_close still locks
            // and revalidates the handle and performs every metadata close.
            let read_only = self
                .file_handle(fh)
                .is_some_and(|handle| !handle.flags.write && !handle.flags.append);
            let vfs = self.clone();
            let operation = async move { vfs.packed_owned_close(fh).await };
            return if read_only {
                driver.run_ready(operation).await?
            } else {
                driver.run(operation).await?
            };
        }
        self.packed_owned_close(fh).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_close(&self, fh: u64) -> Result<(), VfsError> {
        // Retain the close barrier across IO, but only acquire the inode
        // registry lock below when retiring the handle.
        let handle = self.file_handle_required(fh)?;
        let _close_guard = handle.lock_close().await;
        if !self
            .file_handle(fh)
            .is_some_and(|current| Arc::ptr_eq(&current, &handle))
        {
            return Err(VfsError::StaleNetworkFileHandle);
        }

        tracing::trace!(
            fh,
            ino = handle.ino,
            write = handle.flags.write,
            "vfs.close"
        );
        // Keep a write handle's flush and retirement serialized so another
        // close cannot retire it after this caller takes the dirty state.
        let handle_guard = if handle.flags.write {
            Some(handle.lock_write().await)
        } else {
            None
        };
        // A consuming FileGuard cannot retry a failed close. Save the I/O
        // result and retire the handle even when flush or timestamps fail.
        // Do not embed the large writeback future in every read-only close.
        // The writer branch keeps the same barrier, dirty state and errors.
        let flush_result: Result<(), VfsError> = if handle.flags.write {
            Box::pin(async {
                let dirty_state = self.state.handles.take_write_dirty(fh);
                let shared_multi_mount = self.meta_layer().shared_multi_mount();
                let flushed_pending = if dirty_state.dirty || shared_multi_mount {
                    #[cfg(feature = "native-packed-base")]
                    {
                        if let Some(runtime) = self.native_runtime() {
                            runtime.fsync(handle.ino as u64).await.map_err(|error| {
                                VfsError::Anyhow(anyhow::anyhow!(error.to_string()))
                            })?;
                            false
                        } else {
                            self.state
                                .writer
                                .flush_for_close(handle.ino as u64)
                                .await
                                .map_err(VfsError::from)?
                        }
                    }
                    #[cfg(not(feature = "native-packed-base"))]
                    {
                        self.state
                            .writer
                            .flush_for_close(handle.ino as u64)
                            .await
                            .map_err(VfsError::from)?
                    }
                } else {
                    false
                };
                let write_updates_mtime_ctime = self.meta_layer().write_updates_mtime_ctime();
                if Self::flush_needs_mtime_ctime_update(
                    dirty_state,
                    flushed_pending,
                    write_updates_mtime_ctime,
                ) {
                    self.update_mtime_ctime(handle.ino).await?;
                } else if flushed_pending && write_updates_mtime_ctime {
                    self.refresh_cached_handle_mtime_ctime(handle.ino);
                }
                if shared_multi_mount {
                    self.meta_layer()
                        .flush_metadata()
                        .await
                        .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
                }
                Ok(())
            })
            .await
        } else {
            Ok(())
        };

        // Prevent us from TOC-TOU (time of check to time of use) error.
        // If we release the handle and remove the inode directly, there is
        // a time windows between checking and releasing. It causes the inode and writer
        // to be deleted mistakenly.
        let (release_writer, discard_unlinked) = match self.lock_inode(handle.ino) {
            Entry::Occupied(entry) => {
                // Only the closer that removes the registry entry owns teardown
                // and the matching metadata close, even if both held its Arc.
                self.state
                    .handles
                    .release(fh)
                    .ok_or(VfsError::StaleNetworkFileHandle)?;
                let release_writer =
                    handle.flags.write && !self.state.handles.has_write_handle(handle.ino);
                let no_handles = self.state.handles.has_no_handle(handle.ino);
                let discard_unlinked =
                    no_handles && self.state.recently_unlinked.contains_key(&handle.ino);

                if no_handles && !discard_unlinked {
                    entry.remove();
                }
                (release_writer, discard_unlinked)
            }
            Entry::Vacant(_) => {
                // Another close can retire the last handle after this caller
                // acquired its Arc, removing the inode along with it.
                return Err(VfsError::StaleNetworkFileHandle);
            }
        };
        drop(handle_guard);

        if handle.has_reader() {
            self.state
                .reader
                .close_for_handle(handle.ino as u64, fh)
                .await;
        }

        if discard_unlinked {
            self.discard_closed_unlinked_inode_state(handle.ino).await;
        } else if release_writer {
            // The writer pool retains pending data and owns background drain;
            // release marks it inactive without discarding failed dirty data.
            self.state.writer.release(handle.ino as u64).await;
        }

        let close_result = if discard_unlinked || flush_result.is_err() {
            // Failed publication must not warm the open cache with final attrs.
            self.meta_record_close(handle.ino).await
        } else {
            self.meta_record_close_with_attr(
                handle.ino,
                handle.attr(),
                handle.flags.read,
                handle.flags.write,
                handle.flags.append,
            )
            .await
        };

        tracing::trace!(fh, ino = handle.ino, "vfs.close_done");
        flush_result.and(close_result)
    }

    pub(crate) async fn flush_dirty_handle_snapshot(&self, fh: u64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let read_only = self
                .file_handle(fh)
                .is_some_and(|handle| !handle.flags.write && !handle.flags.append);
            let vfs = self.clone();
            let operation = async move { vfs.packed_owned_flush_dirty_handle_snapshot(fh).await };
            // Scheduling only: still check the real dirty state, including
            // a read-only handle dirtied by inode-level/writeback writes.
            return if read_only {
                driver.run_ready(operation).await?
            } else {
                driver.run(operation).await?
            };
        }
        self.packed_owned_flush_dirty_handle_snapshot(fh).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_flush_dirty_handle_snapshot(&self, fh: u64) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            Box::pin(runtime.fsync(handle.ino as u64))
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            return Ok(());
        }

        tracing::trace!(
            fh,
            ino = handle.ino,
            write = handle.flags.write,
            "vfs.flush_dirty_handle_snapshot"
        );

        let dirty_state = self.state.handles.take_write_dirty(fh);
        if !dirty_state.dirty {
            return Ok(());
        }

        // Clean FLUSH must not carry the large, unused writer state machine.
        let flushed_pending =
            match Box::pin(self.state.writer.flush_required_snapshot(handle.ino as u64)).await {
                Ok(flushed_pending) => flushed_pending,
                Err(error) => {
                    tracing::warn!(
                        fh,
                        ino = handle.ino,
                        error = %error,
                        error_debug = ?error,
                        "vfs.flush_dirty_snapshot_failed"
                    );
                    return Err(VfsError::from(error));
                }
            };

        let write_updates_mtime_ctime = self.meta_layer().write_updates_mtime_ctime();
        if Self::flush_needs_mtime_ctime_update(
            dirty_state,
            flushed_pending,
            write_updates_mtime_ctime,
        ) {
            if let Err(err) = Box::pin(self.update_mtime_ctime(handle.ino)).await {
                tracing::warn!(
                    fh,
                    ino = handle.ino,
                    error = %err,
                    "vfs.flush_dirty_snapshot_timestamp_failed"
                );
                handle.mark_write_dirty();
                return Err(err);
            }
        } else if flushed_pending && write_updates_mtime_ctime {
            self.refresh_cached_handle_mtime_ctime(handle.ino);
        }
        Ok(())
    }

    /// Shared implementation for flush and fsync: flushes pending writes for the
    /// inode and updates timestamps. Returns the inode number for logging.
    ///
    /// Always flushes the shared writer regardless of the handle's open flags:
    /// mmap writes via FUSE writeback (write_ino) deposit data in the shared
    /// writer and a subsequent fsync on a read-only handle must commit them.
    async fn flush_and_sync_handle(&self, fh: u64) -> Result<i64, VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_flush_and_sync_handle(fh).await })
                .await?;
        }
        self.packed_owned_flush_and_sync_handle(fh).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_flush_and_sync_handle(&self, fh: u64) -> Result<i64, VfsError> {
        let handle = self.file_handle_required(fh)?;
        self.flush_and_sync_file_handle(handle).await
    }

    async fn flush_and_sync_file_handle(
        &self,
        handle: Arc<FileHandle<S, M>>,
    ) -> Result<i64, VfsError> {
        let fh = handle.fh;

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            runtime.fsync(handle.ino as u64).await.map_err(|error| {
                tracing::warn!(fh, ino = handle.ino, error = %error, "native fsync failed");
                VfsError::Anyhow(anyhow::anyhow!(error.to_string()))
            })?;
            self.update_mtime_ctime(handle.ino).await?;
            self.meta_layer()
                .flush_metadata()
                .await
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
            return Ok(handle.ino);
        }

        tracing::info!(fh, ino = handle.ino, "vfs.flush_handle_start");
        let dirty_state = self.state.handles.take_write_dirty_for_inode(handle.ino);
        let flushed_pending = match self.state.writer.flush_required(handle.ino as u64).await {
            Ok(flushed_pending) => flushed_pending,
            Err(error) => {
                tracing::warn!(
                    fh,
                    ino = handle.ino,
                    error = %error,
                    error_debug = ?error,
                    "vfs.flush_handle_failed"
                );
                return Err(VfsError::from(error));
            }
        };
        tracing::trace!(fh, ino = handle.ino, "vfs.flush_handle_done");

        let write_updates_mtime_ctime = self.meta_layer().write_updates_mtime_ctime();
        if Self::flush_needs_mtime_ctime_update(
            dirty_state,
            flushed_pending,
            write_updates_mtime_ctime,
        ) {
            if let Err(err) = self.update_mtime_ctime(handle.ino).await {
                if dirty_state.dirty {
                    handle.mark_write_dirty();
                }
                return Err(err);
            }
        } else if flushed_pending && write_updates_mtime_ctime {
            self.refresh_cached_handle_mtime_ctime(handle.ino);
        }
        self.meta_layer()
            .flush_metadata()
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        Ok(handle.ino)
    }

    /// Flush pending writes for a file handle.
    pub async fn flush(&self, fh: u64) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;

        tracing::trace!(
            fh,
            ino = handle.ino,
            write = handle.flags.write,
            "vfs.flush"
        );
        let ino = self.flush_and_sync_handle(fh).await?;
        tracing::trace!(fh, ino, "vfs.flush_done");
        Ok(())
    }

    /// Flush pending writes for an inode (best-effort, without a file handle).
    /// Used by rename and other metadata operations that need write-back
    /// convergence before modifying directory entries.
    pub async fn flush_inode(&self, ino: u64) {
        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let _ = runtime.fsync(ino).await;
            return;
        }
        let _ = self.state.writer.flush_if_exists(ino).await;
    }

    /// Flush pending inode writeback for a stateless FUSE request and retain
    /// the error.  `flush_inode` is intentionally best-effort for metadata
    /// operations such as rename; FUSE flush/release must report a failed
    /// upload instead of silently acknowledging it.
    pub(crate) async fn flush_inode_required(&self, ino: u64) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_flush_inode_required(ino).await })
                .await?;
        }
        self.packed_owned_flush_inode_required(ino).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_flush_inode_required(&self, ino: u64) -> Result<(), VfsError> {
        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            let report = runtime
                .fsync(ino)
                .await
                .map_err(|error| VfsError::Anyhow(anyhow::anyhow!(error.to_string())))?;
            if !report.committed.is_empty() {
                self.update_mtime_ctime(ino as i64).await?;
            }
            self.meta_layer()
                .flush_metadata()
                .await
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
            return Ok(());
        }

        let dirty_state = self.state.handles.take_write_dirty_for_inode(ino as i64);
        let flushed_pending = match self.state.writer.flush_required_snapshot(ino).await {
            Ok(flushed_pending) => flushed_pending,
            Err(error) => {
                if dirty_state.dirty {
                    self.state.handles.mark_write_dirty_for_inode(ino as i64);
                }
                return Err(VfsError::from(error));
            }
        };
        let write_updates_mtime_ctime = self.meta_layer().write_updates_mtime_ctime();
        if Self::flush_needs_mtime_ctime_update(
            dirty_state,
            flushed_pending,
            write_updates_mtime_ctime,
        ) {
            if let Err(error) = self.update_mtime_ctime(ino as i64).await {
                if dirty_state.dirty {
                    self.state.handles.mark_write_dirty_for_inode(ino as i64);
                }
                return Err(error);
            }
        } else if flushed_pending && write_updates_mtime_ctime {
            self.refresh_cached_handle_mtime_ctime(ino as i64);
        }
        self.meta_layer()
            .flush_metadata()
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        Ok(())
    }

    /// Sync file content (fsync): flush pending writes.
    pub async fn fsync(&self, fh: u64, _datasync: bool) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;

        tracing::trace!(
            fh,
            ino = handle.ino,
            write = handle.flags.write,
            "vfs.fsync"
        );

        let ino = self.flush_and_sync_handle(fh).await?;
        tracing::trace!(fh, ino, "vfs.fsync_done");
        Ok(())
    }

    /// Sync file content for a FUSE fsync request after the adapter has waited
    /// for earlier cached-write requests.  This flushes the current dirty
    /// snapshot without chasing writes that arrive after this fsync started.
    pub(crate) async fn fsync_snapshot(&self, fh: u64, _datasync: bool) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_fsync_snapshot(fh, _datasync).await })
                .await?;
        }
        self.packed_owned_fsync_snapshot(fh, _datasync).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_fsync_snapshot(&self, fh: u64, _datasync: bool) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;

        #[cfg(feature = "native-packed-base")]
        if let Some(runtime) = self.native_runtime() {
            runtime
                .fsync(handle.ino as u64)
                .await
                .map_err(|error| {
                    tracing::warn!(fh, ino = handle.ino, error = %error, "native fsync snapshot failed");
                    VfsError::Anyhow(anyhow::anyhow!(error.to_string()))
                })?;
            self.update_mtime_ctime(handle.ino).await?;
            self.meta_layer()
                .flush_metadata()
                .await
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
            return Ok(());
        }

        tracing::trace!(
            fh,
            ino = handle.ino,
            write = handle.flags.write,
            "vfs.fsync_snapshot"
        );

        tracing::info!(fh, ino = handle.ino, "vfs.flush_handle_start");
        let dirty_state = self.state.handles.take_write_dirty_for_inode(handle.ino);
        let flushed_pending = match self
            .state
            .writer
            .flush_required_snapshot(handle.ino as u64)
            .await
        {
            Ok(flushed_pending) => flushed_pending,
            Err(error) => {
                tracing::warn!(
                    fh,
                    ino = handle.ino,
                    error = %error,
                    error_debug = ?error,
                    "vfs.fsync_snapshot_failed"
                );
                return Err(VfsError::from(error));
            }
        };
        tracing::trace!(fh, ino = handle.ino, "vfs.flush_handle_done");

        let write_updates_mtime_ctime = self.meta_layer().write_updates_mtime_ctime();
        if Self::flush_needs_mtime_ctime_update(
            dirty_state,
            flushed_pending,
            write_updates_mtime_ctime,
        ) {
            if let Err(err) = self.update_mtime_ctime(handle.ino).await {
                tracing::warn!(
                    fh,
                    ino = handle.ino,
                    error = %err,
                    "vfs.fsync_snapshot_timestamp_failed"
                );
                if dirty_state.dirty {
                    handle.mark_write_dirty();
                }
                return Err(err);
            }
        } else if flushed_pending && write_updates_mtime_ctime {
            self.refresh_cached_handle_mtime_ctime(handle.ino);
        }

        self.meta_layer()
            .flush_metadata()
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        tracing::trace!(fh, ino = handle.ino, "vfs.fsync_snapshot_done");
        Ok(())
    }

    /// Open a directory handle for reading. Returns the file handle ID.
    /// This pre-loads all directory entries and starts background batch prefetch for attributes.
    #[tracing::instrument(level = "trace", skip(self), fields(ino))]
    pub async fn opendir(&self, ino: i64) -> Result<u64, VfsError> {
        let fh = self.state.handles.next_handle()?;
        let memory_guard = self
            .meta_layer()
            .reserve_memory(crate::meta::layer::MetadataMemoryKind::Handle, 8192)
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        let attr = self.meta_stat_required(ino, PathHint::none()).await?;
        let handle = self
            .meta_opendir(ino)
            .await?
            .with_attr(attr)
            .with_memory_guard(memory_guard);
        Ok(self.state.handles.allocate_dir(fh, handle))
    }

    /// Refresh a directory handle by re-reading entries from the meta layer.
    /// Keeps the same fh — the old handle is replaced in-place.
    /// Used for rewinddir(3): files created after opendir(3) must become
    /// visible after rewinddir(3) + readdir(3).
    pub async fn refresh_dir_handle(&self, fh: u64) -> Result<(), VfsError> {
        let handle = self
            .dir_handle(fh)
            .ok_or(VfsError::StaleNetworkFileHandle)?;
        let already_read = handle.has_been_read.swap(true, Ordering::AcqRel);
        if let Some(source) = &handle.page_source {
            if !already_read && source.is_locally_fresh_for_first_read() {
                return Ok(());
            }
            if source
                .revalidate_for_rewind()
                .await
                .map_err(|error| VfsError::from_meta(PathHint::none(), error))?
            {
                return Ok(());
            }
        }
        let memory_guard = self
            .meta_layer()
            .reserve_memory(crate::meta::layer::MetadataMemoryKind::Handle, 8192)
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        let ino = handle.ino;
        let fresh = self
            .meta_opendir(ino)
            .await?
            .with_memory_guard(memory_guard);
        self.state.handles.replace_dir(fh, fresh);
        Ok(())
    }

    /// Close a directory handle
    pub fn closedir(&self, fh: u64) -> Result<(), VfsError> {
        let handle = self.release_dir_handle_required(fh)?;

        tracing::info!(
            "release dir handle: fh={}, ino={}, entries={}",
            fh,
            handle.ino,
            handle.entries.len()
        );

        // Check if prefetch task is still running
        let is_done = handle.prefetch_done.load(Ordering::Acquire);
        if !is_done {
            tracing::debug!(
                "Dir handle fh={}, ino={} released while prefetch still running - task will be aborted on drop",
                fh,
                handle.ino
            );
        }
        // When handle is dropped (Arc refcount reaches 0), DirHandle::drop() will abort the task

        Ok(())
    }

    /// Read directory entries by handle with pagination
    pub fn readdir(&self, fh: u64, offset: u64) -> Option<Vec<DirEntry>> {
        let handle = self.dir_handle(fh)?;

        Some(handle.get_entries(offset))
    }

    /// Read one bounded directory page. Snapshot-paged handles use their
    /// asynchronous source here; legacy handles keep the existing in-memory
    /// slice behavior. Keeping the async method separate avoids forcing every
    /// mutable metadata backend to implement the packed snapshot protocol.
    pub async fn readdir_page(
        &self,
        fh: u64,
        offset: u64,
    ) -> Result<Option<Vec<DirEntry>>, VfsError> {
        let Some(handle) = self.dir_handle(fh) else {
            return Ok(None);
        };
        handle
            .get_entries_page(offset, 256)
            .await
            .map(Some)
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    /// Read one bounded directory page without converting packed names to
    /// UTF-8. The raw method is used by the FUSE adapter for immutable
    /// snapshots; legacy callers can keep using `readdir_page` above.
    pub async fn readdir_page_raw(
        &self,
        fh: u64,
        offset: u64,
    ) -> Result<Option<Vec<RawDirEntry>>, VfsError> {
        let Some(handle) = self.dir_handle(fh) else {
            return Ok(None);
        };
        handle
            .get_entries_page_raw(offset, 256)
            .await
            .map(Some)
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    pub(crate) async fn readdir_page_raw_owned(
        &self,
        fh: u64,
        offset: u64,
    ) -> Result<Option<crate::vfs::handles::OwnedDirectoryPage>, VfsError> {
        let Some(handle) = self.dir_handle(fh) else {
            return Ok(None);
        };
        handle
            .get_entries_page_raw_owned(offset, 256)
            .await
            .map(Some)
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    /// Update cached information about a handle (e.g. last observed offset).
    pub(crate) fn touch_handle_offset(&self, fh: u64, offset: u64) -> Result<(), VfsError> {
        let handle = self.file_handle_required(fh)?;
        handle.update_offset(offset);

        Ok(())
    }

    /// List all open handles for an inode.
    pub(crate) fn handles_for(&self, ino: i64) -> Vec<u64> {
        self.state.handles.handles_for(ino)
    }

    pub(crate) fn handle_attr(&self, fh: u64) -> Option<FileAttr> {
        self.state.handles.attr_for(fh)
    }

    pub(crate) fn handle_attr_by_ino(&self, ino: i64) -> Option<FileAttr> {
        self.state.handles.attr_for_inode(ino)
    }

    pub(crate) fn forget_recently_unlinked_attr(&self, ino: i64) {
        self.state.recently_unlinked.remove(&ino);
    }

    async fn discard_closed_unlinked_inode_state(&self, ino: i64) {
        if !self.state.handles.has_no_handle(ino) {
            return;
        }
        if let Some((_, inode)) = self.state.inodes.remove(&ino) {
            inode.bump_data_epoch();
        }
        self.state.reader.invalidate_all(ino as u64).await;
        self.state.writer.discard(ino as u64).await;
    }

    fn remember_recently_unlinked_attr(&self, ino: i64, mut attr: FileAttr) {
        if self.state.recently_unlinked.len() >= RECENTLY_UNLINKED_ATTR_CLEANUP_THRESHOLD
            && self
                .state
                .recently_unlinked_cleanup_tick
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(RECENTLY_UNLINKED_ATTR_CLEANUP_INTERVAL)
        {
            self.cleanup_recently_unlinked_attrs();
        }
        attr.nlink = 0;
        self.state
            .recently_unlinked
            .insert(ino, (attr, Instant::now()));
    }

    fn cleanup_recently_unlinked_attrs(&self) {
        let now = Instant::now();
        self.state.recently_unlinked.retain(|_, (_, inserted_at)| {
            now.duration_since(*inserted_at) <= RECENTLY_UNLINKED_ATTR_TTL
        });
    }

    /// Get file lock information for a given inode and query.
    pub(crate) async fn get_plock_ino(
        &self,
        inode: i64,
        query: &FileLockQuery,
    ) -> Result<FileLockInfo, VfsError> {
        self.meta_get_plock(inode, query).await
    }

    /// Set file lock for a given inode.
    pub(crate) async fn set_plock_ino(
        &self,
        inode: i64,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
        range: FileLockRange,
        pid: u32,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_set_plock_ino(inode, owner, block, lock_type, range, pid)
                        .await
                })
                .await?;
        }
        self.packed_owned_set_plock_ino(inode, owner, block, lock_type, range, pid)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_plock_ino(
        &self,
        inode: i64,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
        range: FileLockRange,
        pid: u32,
    ) -> Result<(), VfsError> {
        self.meta_set_plock(inode, owner, block, lock_type, range, pid)
            .await
    }

    pub(crate) fn remember_posix_lock_owner(
        &self,
        inode: i64,
        owner: i64,
        lock_type: FileLockType,
    ) {
        if lock_type != FileLockType::UnLock {
            self.state.posix_lock_owners.insert((inode, owner), ());
        }
    }

    pub(crate) fn remember_fuse_lock_owner(
        &self,
        inode: i64,
        fh: u64,
        owner: i64,
        lock_type: FileLockType,
    ) {
        if fh != 0 && lock_type != FileLockType::UnLock {
            self.state
                .fuse_lock_owners_by_handle
                .insert((inode, fh, owner), ());
        }
    }

    pub(crate) fn forget_fuse_lock_owner(&self, inode: i64, owner: i64) {
        let keys: Vec<_> = self
            .state
            .fuse_lock_owners_by_handle
            .iter()
            .filter_map(|entry| {
                let key = *entry.key();
                (key.0 == inode && key.2 == owner).then_some(key)
            })
            .collect();

        for key in keys {
            self.state.fuse_lock_owners_by_handle.remove(&key);
        }
    }

    pub(crate) fn take_fuse_lock_owners_for_handle(&self, inode: i64, fh: u64) -> Vec<i64> {
        let keys: Vec<_> = self
            .state
            .fuse_lock_owners_by_handle
            .iter()
            .filter_map(|entry| {
                let key = *entry.key();
                (key.0 == inode && key.1 == fh).then_some(key)
            })
            .collect();

        let mut owners = Vec::with_capacity(keys.len());
        for key in keys {
            if self.state.fuse_lock_owners_by_handle.remove(&key).is_some() {
                self.state.posix_lock_owners.remove(&(inode, key.2));
                owners.push(key.2);
            }
        }
        owners
    }

    pub(crate) fn has_fuse_lock_owners(&self) -> bool {
        !self.state.fuse_lock_owners_by_handle.is_empty()
    }

    pub(crate) fn take_posix_lock_owner(&self, inode: i64, owner: i64) -> bool {
        self.state
            .posix_lock_owners
            .remove(&(inode, owner))
            .is_some()
    }

    pub(crate) fn has_posix_locks_for_inode(&self, inode: i64) -> bool {
        self.state
            .posix_lock_owners
            .iter()
            .any(|entry| entry.key().0 == inode)
    }

    /// Set xattr for a given inode.
    pub async fn set_xattr_ino(
        &self,
        inode: i64,
        name: &str,
        value: &[u8],
        flags: u32,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len(), std::mem::size_of_val(value)])?;
            let name = name.to_owned();
            let value = value.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_set_xattr_ino(inode, &name, &value, flags)
                        .await
                })
                .await?;
        }
        self.packed_owned_set_xattr_ino(inode, name, value, flags)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_xattr_ino(
        &self,
        inode: i64,
        name: &str,
        value: &[u8],
        flags: u32,
    ) -> Result<(), VfsError> {
        self.meta_set_xattr(inode, name, value, flags).await?;
        self.notify_kernel_invalidate_inode_all_and_wait(inode)
            .await;
        Ok(())
    }

    /// Get xattr for a given inode.
    pub async fn get_xattr_ino(&self, inode: i64, name: &str) -> Result<Option<Vec<u8>>, VfsError> {
        self.meta_get_xattr(inode, name).await
    }

    /// List xattr names for a given inode.
    pub async fn list_xattr_ino(&self, inode: i64) -> Result<Vec<String>, VfsError> {
        self.meta_list_xattr(inode).await
    }

    /// Remove xattr for a given inode.
    pub async fn remove_xattr_ino(&self, inode: i64, name: &str) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[name.len()])?;
            let name = name.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_remove_xattr_ino(inode, &name).await })
                .await?;
        }
        self.packed_owned_remove_xattr_ino(inode, name).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_remove_xattr_ino(&self, inode: i64, name: &str) -> Result<(), VfsError> {
        self.meta_remove_xattr(inode, name).await?;
        self.notify_kernel_invalidate_inode_all_and_wait(inode)
            .await;
        Ok(())
    }

    pub(crate) async fn update_posix_acl_ino(
        &self,
        ino: i64,
        name: &str,
        value: Option<&[u8]>,
        flags: u32,
        uid: u32,
        groups: &[u32],
    ) -> Result<(), crate::meta::store::MetaError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self
                .packed_mutation_admit(&[
                    name.len(),
                    value.map_or(0, <[u8]>::len),
                    std::mem::size_of_val(groups),
                ])
                .map_err(|error| crate::meta::store::MetaError::Anyhow(anyhow::anyhow!(error)))?;
            let name = name.to_owned();
            let value = value.map(<[u8]>::to_vec);
            let groups = groups.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_update_posix_acl_ino(
                        ino,
                        &name,
                        value.as_deref(),
                        flags,
                        uid,
                        &groups,
                    )
                    .await
                })
                .await
                .map_err(|error| crate::meta::store::MetaError::Anyhow(anyhow::anyhow!(error)))?;
        }
        self.packed_owned_update_posix_acl_ino(ino, name, value, flags, uid, groups)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_update_posix_acl_ino(
        &self,
        ino: i64,
        name: &str,
        value: Option<&[u8]>,
        flags: u32,
        uid: u32,
        groups: &[u32],
    ) -> Result<(), crate::meta::store::MetaError> {
        self.meta_layer()
            .update_posix_acl_with_flags(ino, name, value, flags, uid, groups)
            .await?;
        if let Some(attr) = self.meta_layer().stat_fresh(ino).await? {
            self.state.handles.update_attr_for_inode(ino, &attr);
        }
        self.notify_kernel_invalidate_inode_all_and_wait(ino).await;
        Ok(())
    }

    /// FUSE byte-name operations keep immutable source xattrs lossless.
    pub async fn get_xattr_bytes_ino(
        &self,
        inode: i64,
        name: &[u8],
    ) -> Result<Option<Vec<u8>>, VfsError> {
        self.meta_layer()
            .get_xattr_bytes(inode, name)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    pub async fn list_xattr_bytes_ino(&self, inode: i64) -> Result<Vec<Vec<u8>>, VfsError> {
        self.meta_layer()
            .list_xattr_bytes(inode)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    pub async fn list_xattr_bytes_owned_ino(
        &self,
        inode: i64,
    ) -> Result<crate::meta::layer::OwnedXattrNames, VfsError> {
        self.meta_layer()
            .list_xattr_bytes_owned(inode)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))
    }

    pub async fn set_xattr_bytes_ino(
        &self,
        inode: i64,
        name: &[u8],
        value: &[u8],
        flags: u32,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[
                std::mem::size_of_val(name),
                std::mem::size_of_val(value),
            ])?;
            let name = name.to_vec();
            let value = value.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_set_xattr_bytes_ino(inode, &name, &value, flags)
                        .await
                })
                .await?;
        }
        self.packed_owned_set_xattr_bytes_ino(inode, name, value, flags)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_xattr_bytes_ino(
        &self,
        inode: i64,
        name: &[u8],
        value: &[u8],
        flags: u32,
    ) -> Result<(), VfsError> {
        self.meta_layer()
            .set_xattr_bytes(inode, name, value, flags)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        self.notify_kernel_invalidate_inode_all_and_wait(inode)
            .await;
        Ok(())
    }

    pub async fn remove_xattr_bytes_ino(&self, inode: i64, name: &[u8]) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[std::mem::size_of_val(name)])?;
            let name = name.to_vec();
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_remove_xattr_bytes_ino(inode, &name).await })
                .await?;
        }
        self.packed_owned_remove_xattr_bytes_ino(inode, name).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_remove_xattr_bytes_ino(
        &self,
        inode: i64,
        name: &[u8],
    ) -> Result<(), VfsError> {
        self.meta_layer()
            .remove_xattr_bytes(inode, name)
            .await
            .map_err(|error| VfsError::from_meta(PathHint::none(), error))?;
        self.notify_kernel_invalidate_inode_all_and_wait(inode)
            .await;
        Ok(())
    }

    /// Set ACL rule for a given inode.
    pub async fn set_acl_ino(&self, inode: i64, rule: AclRule) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[])?;
            let vfs = self.clone();
            return driver
                .run(async move { vfs.packed_owned_set_acl_ino(inode, rule).await })
                .await?;
        }
        self.packed_owned_set_acl_ino(inode, rule).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_acl_ino(&self, inode: i64, rule: AclRule) -> Result<(), VfsError> {
        self.meta_set_acl(inode, rule).await
    }

    /// Get ACL rule for a given inode.
    pub async fn get_acl_ino(
        &self,
        inode: i64,
        acl_type: u8,
        acl_id: u32,
    ) -> Result<Option<AclRule>, VfsError> {
        self.meta_get_acl(inode, acl_type, acl_id).await
    }

    /// Resolves a normalized path to its inode number, returning NotFound if absent.
    pub(crate) async fn lookup_path_to_ino(&self, path: &str) -> Result<i64, VfsError> {
        let (inode, _) = self.meta_lookup_path_required(path).await?;
        Ok(inode)
    }

    /// Get file lock information by path.
    pub async fn get_plock(
        &self,
        path: &str,
        query: &FileLockQuery,
    ) -> Result<FileLockInfo, VfsError> {
        let path = Self::norm_path(path);
        let inode = self.lookup_path_to_ino(&path).await?;
        self.meta_get_plock(inode, query).await
    }

    /// Set file lock by path.
    pub async fn set_plock(
        &self,
        path: &str,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
        range: FileLockRange,
        pid: u32,
    ) -> Result<(), VfsError> {
        #[cfg(feature = "workspace")]
        if self.packed_mutation_needs_driver() {
            let driver = self.packed_mutation_admit(&[path.len()])?;
            let path = path.to_owned();
            let vfs = self.clone();
            return driver
                .run(async move {
                    vfs.packed_owned_set_plock(&path, owner, block, lock_type, range, pid)
                        .await
                })
                .await?;
        }
        self.packed_owned_set_plock(path, owner, block, lock_type, range, pid)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn packed_owned_set_plock(
        &self,
        path: &str,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
        range: FileLockRange,
        pid: u32,
    ) -> Result<(), VfsError> {
        let path = Self::norm_path(path);
        let inode = self.lookup_path_to_ino(&path).await?;
        self.meta_set_plock(inode, owner, block, lock_type, range, pid)
            .await
    }

    /// Get file system statistics (total/available space and inodes).
    pub async fn stat_fs(&self) -> Result<StatFsSnapshot, VfsError> {
        self.meta_stat_fs().await
    }

    pub(crate) async fn stat_fs_cached_for_fuse(&self) -> Result<StatFsSnapshot, VfsError> {
        if let Some(snapshot) = {
            let cache = self
                .state
                .statfs_cache
                .lock()
                .expect("statfs cache lock poisoned");
            cache
                .as_ref()
                .filter(|entry| entry.cached_at.elapsed() <= FUSE_STATFS_CACHE_TTL)
                .map(|entry| entry.snapshot.clone())
        } {
            return Ok(snapshot);
        }

        let snapshot = self.meta_stat_fs().await?;
        let mut cache = self
            .state
            .statfs_cache
            .lock()
            .expect("statfs cache lock poisoned");
        *cache = Some(StatFsCache {
            snapshot: snapshot.clone(),
            cached_at: Instant::now(),
        });
        Ok(snapshot)
    }

    async fn ensure_inode_registered(&self, ino: i64) -> Result<Arc<Inode>, VfsError> {
        // Fast path to check whether there is an existing inode.
        if let Some(inode) = self.state.inodes.get(&ino) {
            return Ok(Arc::clone(inode.value()));
        }

        match self.lock_inode(ino) {
            Entry::Occupied(entry) => Ok(Arc::clone(entry.get())),
            Entry::Vacant(entry) => {
                let attr = self.meta_stat_required(ino, PathHint::none()).await?;
                if attr.kind != FileType::File {
                    let err = match attr.kind {
                        FileType::Dir => VfsError::IsADirectory {
                            path: PathHint::none(),
                        },
                        _ => VfsError::InvalidInput,
                    };
                    return Err(err);
                }

                let inode = Inode::new(ino, attr.size);
                entry.insert(inode.clone());
                Ok(inode)
            }
        }
    }

    fn lock_inode(&self, ino: i64) -> Entry<'_, i64, Arc<Inode>> {
        self.state.inodes.entry(ino)
    }
}

/// RAII guard for file handles that ensures close on drop.
pub struct FileGuard<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    vfs: VFS<S, M>,
    fh: u64,
    closed: bool,
}

impl<S, M> FileGuard<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn new(vfs: VFS<S, M>, fh: u64) -> Self {
        Self {
            vfs,
            fh,
            closed: false,
        }
    }

    pub fn fh(&self) -> u64 {
        self.fh
    }

    pub async fn read(&self, offset: u64, len: usize) -> Result<Vec<u8>, VfsError> {
        self.vfs.read(self.fh, offset, len).await
    }

    pub async fn write(&self, offset: u64, data: &[u8]) -> Result<usize, VfsError> {
        self.vfs.write(self.fh, offset, data).await
    }

    pub async fn close(mut self) -> Result<(), VfsError> {
        let result = self.vfs.close(self.fh).await;
        // If this future itself is dropped, Drop still owns cleanup.
        self.closed = true;
        result
    }
}

impl<S, M> Drop for FileGuard<S, M>
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        close_handle_best_effort(self.vfs.clone(), self.fh);
    }
}

fn close_handle_best_effort<S, M>(vfs: VFS<S, M>, fh: u64)
where
    S: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(async move {
            let _ = vfs.close(fh).await;
        });
        return;
    }

    let _ = std::thread::Builder::new()
        .name("brewfs-vfs-close".to_string())
        .spawn(move || {
            if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            {
                let _ = rt.block_on(vfs.close(fh));
            }
        });
}

#[cfg(test)]
mod tests;
