//! `MetaLayer` implementation backed exclusively by workspace deltas.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use dashmap::{DashMap, DashSet};
use futures::StreamExt;
use tokio::sync::{Mutex, RwLock};

use crate::chunk::SliceDesc;
use crate::chunk::layout::DEFAULT_CHUNK_SIZE;
use crate::chunk::read_plan::{
    PreparedUnifiedRead, ReadPlanSegment, ResolvedReadPlan, UnifiedReadRequestFence,
    WorkspaceReadPlanProvider,
};
use crate::meta::client::session::SessionInfo;
use crate::meta::file_lock::{
    FileLockInfo, FileLockQuery, FileLockRange, FileLockType, PlockRecord,
};
use crate::meta::layer::{InodePermissions, MetaLayer, PosixAclCapability};
use crate::meta::posix_acl::{ACCESS_XATTR, DEFAULT_XATTR, PosixAcl};
use crate::meta::store::{
    AclRule, CreateEntryResult, DirEntry, FileAttr, FileType, MetaError, OpenFlags, SetAttrFlags,
    SetAttrRequest, StatFsSnapshot,
};
use crate::vfs::handles::DirHandle;
use crate::vfs::stats::FsStatsExtension;

use super::cache::{ReadPlanCacheKey, WorkspaceResolverCache, clip_read_plan};
use super::catalog::{
    AclQuery, DentryQuery, ExtentQuery, HeadGuard, InodeQuery, PermissionSnapshot,
    PermissionSnapshotQuery, RecordOrphanSlice, VersionedMutation, WorkspaceStore, XattrQuery,
};
use super::error::WorkspaceError;
use super::ids::LayerId;
use super::metrics::{WorkspaceMetrics, global_workspace_metrics};
use super::model::{
    AclDelta, DataExtentDelta, DentryDelta, InodeDelta, InodeState, LayerRecord, LayerState,
    ValueOp, ViewContext, XattrDelta,
};
use super::resolver::{
    Resolution, ResolvedDentry, resolve_acl_state, resolve_dentry_state, resolve_directory,
    resolve_extents, resolve_inode, resolve_inode_state, resolve_xattr, resolve_xattr_state,
};

mod kernel_cache;
mod namespace_epoch;
mod native_mutation_retry;
mod packed_enumeration;
pub mod packed_lower;
mod packed_paths;
mod packed_permissions;
mod row_cache;
pub use packed_lower::{
    CatalogPackedBindingAuthority, PinnedCatalogPackedBindingAuthority,
    WorkspacePackedBindingAuthority,
};
use packed_lower::{WorkspaceLower, WorkspacePackedLower};
use packed_permissions::MutationVersion;
use row_cache::{RowCacheCounters, RowCacheStatsExtension};

/// Shared workspace mounts have one stats slot for both upper and lower data.
/// Row counters have no observer; the Packed observer spans the complete render.
#[derive(Debug)]
struct WorkspaceStatsExtension {
    rows: RowCacheStatsExtension,
    parent: Option<Arc<super::parent_read_cache::ParentReadCache>>,
    packed: Option<Arc<dyn crate::vfs::stats::FsStatsExtension>>,
}

impl FsStatsExtension for WorkspaceStatsExtension {
    fn begin_stats_observation(&self) -> Option<crate::cadapter::read_observer::TerminalGuard> {
        self.packed
            .as_ref()
            .and_then(|packed| packed.begin_stats_observation())
    }

    fn render_max_bytes(&self) -> usize {
        (self.rows.render_max_bytes() + if self.parent.is_some() { 256 } else { 0 }).saturating_add(
            self.packed
                .as_ref()
                .map_or(0, |packed| packed.render_max_bytes()),
        )
    }

    fn render_into(&self, output: &mut dyn std::fmt::Write) {
        self.rows.render_into(output);
        if let Some(parent) = &self.parent {
            parent.render_into(output);
        }
        if let Some(packed) = &self.packed {
            packed.render_into(output);
        }
    }
}

type PermissionInode = (
    InodeDelta,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Option<Vec<u8>>,
);

/// At most one speculative ancestor, decoded from the current mutation version.
/// Defer its error until the authoritative parent walk actually visits it.
struct PermissionReadAhead {
    ino: i64,
    permission: Result<PermissionInode, MetaError>,
}

fn split_layer_id(id: LayerId) -> (u64, u64) {
    let bytes = id.as_bytes();
    (
        u64::from_le_bytes(bytes[..8].try_into().expect("layer id high bytes")),
        u64::from_le_bytes(bytes[8..].try_into().expect("layer id low bytes")),
    )
}

/// Per-entity upper-layer mutation tracker for a lease-bound packed workspace
/// whose initial head layer was proven empty at mount time (`binding_version == 1`,
/// sealed root-only base, `head.next_sequence <= 2 && owned_slice_count == 0 && owned_bytes == 0`).
///
/// Every local mutation records its touched directories, inodes, xattrs, and
/// extents BEFORE calling the backend store. Untouched packed directories and
/// files can therefore bypass upper Redis queries even while other directories
/// in the same workspace undergo heavy mutation churn.
///
/// Any uncertain/ACL/failed commit, pre-mutated initial head, view replacement,
/// or lease lapse poisons the tracker and restores conservative backend reads.
pub(super) struct UpperTouchedTracker {
    arm_lock: std::sync::Mutex<()>,
    armed: AtomicBool,
    armed_head_hi: AtomicU64,
    armed_head_lo: AtomicU64,
    /// When true, the sealed base layer (`hybrid_base_*`) was proven at mount
    /// time to contain zero deltas for packed inodes `2..=highest_inode`, while
    /// native subtrees (and root `ino == 1`) may exist in `base`.
    hybrid_base_proven: AtomicBool,
    hybrid_base_hi: AtomicU64,
    hybrid_base_lo: AtomicU64,
    poisoned: AtomicBool,
    /// When true, only inodes inside `scoped_roots` (resolved from configured
    /// `--workspace-packed-untouched-paths`) may use per-entity untouched bypass.
    scoped: AtomicBool,
    scoped_roots: DashSet<i64>,
    scoped_cache: DashMap<i64, bool>,
    touched_dirs: DashSet<i64>,
    touched_inodes: DashSet<i64>,
    touched_xattrs: DashSet<i64>,
    touched_extents: DashSet<i64>,
}

impl Default for UpperTouchedTracker {
    fn default() -> Self {
        Self {
            arm_lock: std::sync::Mutex::new(()),
            armed: AtomicBool::new(false),
            armed_head_hi: AtomicU64::new(0),
            armed_head_lo: AtomicU64::new(0),
            hybrid_base_proven: AtomicBool::new(false),
            hybrid_base_hi: AtomicU64::new(0),
            hybrid_base_lo: AtomicU64::new(0),
            poisoned: AtomicBool::new(false),
            scoped: AtomicBool::new(false),
            scoped_roots: DashSet::new(),
            scoped_cache: DashMap::new(),
            touched_dirs: DashSet::new(),
            touched_inodes: DashSet::new(),
            touched_xattrs: DashSet::new(),
            touched_extents: DashSet::new(),
        }
    }
}

impl UpperTouchedTracker {
    pub(super) fn configure_scoped_roots(&self, roots: impl IntoIterator<Item = i64>) {
        let _guard = self.arm_lock.lock().unwrap();
        self.scoped_roots.clear();
        self.scoped_cache.clear();
        for ino in roots {
            self.scoped_roots.insert(ino);
            self.scoped_cache.insert(ino, true);
        }
        self.scoped.store(true, Ordering::Release);
    }

    #[inline]
    pub(super) fn is_scoped(&self) -> bool {
        self.scoped.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_in_scope_sync(&self, ino: i64) -> bool {
        if !self.scoped.load(Ordering::Acquire) {
            return true;
        }
        if self.scoped_roots.contains(&ino) {
            return true;
        }
        self.scoped_cache.get(&ino).is_some_and(|entry| *entry)
    }
    pub(super) fn observe_initial_chain(
        &self,
        layers: &[LayerRecord],
        packed_v1: bool,
        already_touched: bool,
    ) {
        let _guard = self.arm_lock.lock().unwrap();
        if self.poisoned.load(Ordering::Acquire) {
            return;
        }
        let [head, base] = layers else {
            self.poison_locked();
            return;
        };
        if !packed_v1 {
            return;
        }
        if self.armed.load(Ordering::Acquire) {
            let (hi, lo) = split_layer_id(head.layer_id);
            if self.armed_head_hi.load(Ordering::Acquire) == hi
                && self.armed_head_lo.load(Ordering::Acquire) == lo
            {
                return;
            }
            self.poison_locked();
            return;
        }
        let base_root_only = base.state == LayerState::Sealed
            && base.parent_layer_id.is_none()
            && base.sealed_version == Some(1)
            && base.next_sequence == 2
            && base.owned_slice_count == 0
            && base.owned_bytes == 0;
        let head_empty = !already_touched
            && head.state == LayerState::Writable
            && head.next_sequence <= 2
            && head.owned_slice_count == 0
            && head.owned_bytes == 0;
        if base_root_only && head_empty {
            let (hi, lo) = split_layer_id(head.layer_id);
            self.armed_head_hi.store(hi, Ordering::Release);
            self.armed_head_lo.store(lo, Ordering::Release);
            self.armed.store(true, Ordering::Release);
        } else if !head_empty {
            self.poison_locked();
        }
    }

    pub(super) fn arm_hybrid_base(
        &self,
        head: &LayerRecord,
        base: &LayerRecord,
        already_touched: bool,
    ) {
        let _guard = self.arm_lock.lock().unwrap();
        if self.poisoned.load(Ordering::Acquire) || self.armed.load(Ordering::Acquire) {
            return;
        }
        let head_empty = !already_touched
            && head.state == LayerState::Writable
            && head.next_sequence <= 2
            && head.owned_slice_count == 0
            && head.owned_bytes == 0;
        let base_sealed = base.state == LayerState::Sealed && base.parent_layer_id.is_none();
        if head_empty && base_sealed {
            let (h_hi, h_lo) = split_layer_id(head.layer_id);
            let (b_hi, b_lo) = split_layer_id(base.layer_id);
            self.armed_head_hi.store(h_hi, Ordering::Release);
            self.armed_head_lo.store(h_lo, Ordering::Release);
            self.hybrid_base_hi.store(b_hi, Ordering::Release);
            self.hybrid_base_lo.store(b_lo, Ordering::Release);
            self.hybrid_base_proven.store(true, Ordering::Release);
            self.armed.store(true, Ordering::Release);
        } else {
            self.poison_locked();
        }
    }

    #[inline]
    pub(super) fn is_hybrid_base_proven(&self, base_layer: LayerId) -> bool {
        if !self.hybrid_base_proven.load(Ordering::Acquire) {
            return false;
        }
        let (hi, lo) = split_layer_id(base_layer);
        self.hybrid_base_hi.load(Ordering::Acquire) == hi
            && self.hybrid_base_lo.load(Ordering::Acquire) == lo
    }

    fn poison_locked(&self) {
        self.poisoned.store(true, Ordering::SeqCst);
        self.armed.store(false, Ordering::SeqCst);
        self.hybrid_base_proven.store(false, Ordering::SeqCst);
    }

    pub(super) fn poison(&self) {
        self.poisoned.store(true, Ordering::SeqCst);
        self.armed.store(false, Ordering::SeqCst);
        self.hybrid_base_proven.store(false, Ordering::SeqCst);
    }

    pub(super) fn begin_view_replace(&self) {
        self.poison();
    }

    pub(super) fn finish_view_replace(&self) {
        let _guard = self.arm_lock.lock().unwrap();
        self.armed.store(false, Ordering::SeqCst);
        self.armed_head_hi.store(0, Ordering::SeqCst);
        self.armed_head_lo.store(0, Ordering::SeqCst);
        self.hybrid_base_proven.store(false, Ordering::SeqCst);
        self.hybrid_base_hi.store(0, Ordering::SeqCst);
        self.hybrid_base_lo.store(0, Ordering::SeqCst);
        self.touched_dirs.clear();
        self.touched_inodes.clear();
        self.touched_xattrs.clear();
        self.touched_extents.clear();
        self.poisoned.store(false, Ordering::SeqCst);
    }

    pub(super) fn record_mutation(&self, request: &VersionedMutation) {
        if !request.acls.is_empty() {
            self.poison();
            return;
        }
        for d in &request.dentries {
            self.touched_dirs.insert(d.parent_ino);
        }
        for i in &request.inodes {
            self.touched_inodes.insert(i.ino);
        }
        for x in &request.xattrs {
            self.touched_xattrs.insert(x.ino);
        }
        for e in &request.extents {
            self.touched_extents.insert(e.ino);
        }
    }

    #[inline]
    pub(super) fn is_armed_for(&self, head_layer_id: LayerId) -> bool {
        if self.poisoned.load(Ordering::Acquire) || !self.armed.load(Ordering::Acquire) {
            return false;
        }
        let (hi, lo) = split_layer_id(head_layer_id);
        self.armed_head_hi.load(Ordering::Acquire) == hi
            && self.armed_head_lo.load(Ordering::Acquire) == lo
            && !self.poisoned.load(Ordering::Acquire)
    }

    #[inline]
    pub(super) fn is_dir_untouched(&self, head_layer_id: LayerId, dir_ino: i64) -> bool {
        self.is_armed_for(head_layer_id) && !self.touched_dirs.contains(&dir_ino)
    }

    #[inline]
    pub(super) fn is_inode_untouched(&self, head_layer_id: LayerId, ino: i64) -> bool {
        ino != 1 && self.is_armed_for(head_layer_id) && !self.touched_inodes.contains(&ino)
    }

    #[inline]
    pub(super) fn is_xattr_untouched(&self, head_layer_id: LayerId, ino: i64) -> bool {
        self.is_armed_for(head_layer_id) && !self.touched_xattrs.contains(&ino)
    }

    #[inline]
    pub(super) fn is_extent_untouched(&self, head_layer_id: LayerId, ino: i64) -> bool {
        self.is_armed_for(head_layer_id) && !self.touched_extents.contains(&ino)
    }

    #[inline]
    pub(super) fn is_inode_and_extent_untouched(&self, head_layer_id: LayerId, ino: i64) -> bool {
        ino != 1
            && self.is_armed_for(head_layer_id)
            && self.is_in_scope_sync(ino)
            && !self.touched_inodes.contains(&ino)
            && !self.touched_extents.contains(&ino)
    }
}

pub struct WorkspaceMetaLayer<W> {
    store: Arc<W>,
    view: Arc<RwLock<ViewContext>>,
    layer_pair: RwLock<Option<(LayerId, u64, Vec<LayerRecord>)>>,
    kernel_cache: Mutex<kernel_cache::KernelCache>,
    local_head_progress: std::sync::Mutex<kernel_cache::LocalHeadProgress>,
    root_ino: AtomicI64,
    chunk_size: u64,
    open_counts: DashMap<i64, u64>,
    open_unlinked_inodes: DashSet<i64>,
    resolver_cache: WorkspaceResolverCache,
    parent_cache: Option<(LayerId, u64, Arc<super::parent_read_cache::ParentReadCache>)>,
    upper_rows: Option<Arc<row_cache::UpperRowCache>>,
    /// Path/alias results; invalidated only by namespace-changing commits.
    namespace_rows: Option<row_cache::UpperRowCache>,
    /// Directory cookies depend on namespace changes, not file-data commits.
    namespace_epoch: Arc<namespace_epoch::NamespaceEpoch>,
    /// Advisory read selection only. Fresh snapshots, never these hints,
    /// determine the ancestry and permissions checked by a mutation.
    directory_hints: moka::sync::Cache<i64, i64>,
    /// When set, both caches serve rows only while the mount provably holds
    /// its exclusive lease; once that lapses they are cleared and bypassed.
    lease_validity: Option<Arc<super::lifecycle::LeaseValidity>>,
    lease_row_retention: bool,
    /// Preserve retired-cache uncertainty even across zero-capacity settings.
    retired_cache_disabled: bool,
    locks: Mutex<WorkspaceLocks>,
    mutation_gate: Mutex<()>,
    #[cfg(test)]
    native_retry_events: std::sync::Mutex<
        Option<tokio::sync::mpsc::UnboundedSender<native_mutation_retry::NativeRetryEvent>>,
    >,
    /// Data writes waiting for the next group commit (see `write`).
    write_queue: std::sync::Mutex<WriteQueue>,
    #[cfg(test)]
    flush_receipt: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    metrics: Arc<WorkspaceMetrics>,
    row_cache_counters: Arc<RowCacheCounters>,
    empty_query_cache_enabled: bool,
    untouched_upper_fast_path: bool,
    packed_untouched_tracker_enabled: bool,
    packed_untouched_paths: Vec<String>,
    head_layer_touched: std::sync::atomic::AtomicBool,
    upper_touched: Arc<UpperTouchedTracker>,
    lower: WorkspaceLower,
    mount_mode: super::model::MountMode,
    /// Per-attempt upper-row preconditions captured during `MountMode::Shared`
    /// mutations (under `mutation_gate`) and verified atomically in the per-row CAS.
    shared_row_checks: std::sync::Mutex<Vec<super::catalog::SharedRowCheck>>,
}

fn validate_fixed_layer_pair(chain: &[LayerRecord]) -> Result<(), WorkspaceError> {
    let [head, base] = chain else {
        return Err(WorkspaceError::CorruptMetadata(format!(
            "workspace view must contain exactly one writable layer and one sealed base; found {} layers",
            chain.len()
        )));
    };
    if head.state != LayerState::Writable
        || head.parent_layer_id != Some(base.layer_id)
        || head.depth != 2
        || base.state != LayerState::Sealed
        || base.parent_layer_id.is_some()
        || base.depth != 1
    {
        return Err(WorkspaceError::CorruptMetadata(
            "workspace view is not a fixed sealed base plus writable overlay".into(),
        ));
    }
    Ok(())
}

/// Cache keys whose source rows one versioned commit writes. A cached value
/// depends only on the rows of its own key: `Inode` on that inode's rows,
/// `Permission` on its inode and ACL-xattr rows, `Dentry`/`Xattr` on that
/// exact (parent|ino, name). Each dentry also affects its parent's directory listing.
/// Extent rows touch only their inode's entries.
/// ACL rows have no per-key mapping, so they clear the whole row cache.
pub(super) struct RowsWritten {
    row_keys: Option<Vec<row_cache::RowKey>>,
    /// Only dentry changes alter directory ordinals. Reclaiming an already
    /// unlinked inode still invalidates row/path caches, but not cookies.
    directory_entries: bool,
    /// Any dentry row or inode deletion: paths/aliases may change.
    namespace: bool,
    /// Complete affected set for a fresh create or file-only namespace
    /// mutation. Directory moves can change descendant paths and use None.
    namespace_inodes: Option<Vec<i64>>,
}

impl RowsWritten {
    pub(super) fn of(request: &VersionedMutation) -> Self {
        let directory_entries = !request.dentries.is_empty();
        let namespace = directory_entries
            || request
                .inodes
                .iter()
                .any(|inode| inode.state == InodeState::Deleted);
        let row_keys = request.acls.is_empty().then(|| {
            let inodes = request
                .inodes
                .iter()
                .map(|row| row.ino)
                .chain(request.extents.iter().map(|row| row.ino))
                .chain(request.xattrs.iter().map(|row| row.ino))
                .collect::<BTreeSet<_>>();
            let mut keys = Vec::with_capacity(
                inodes.len() * 2 + request.dentries.len() * 2 + request.xattrs.len(),
            );
            for ino in inodes {
                keys.push(row_cache::RowKey::Inode(ino));
                keys.push(row_cache::RowKey::Permission(ino));
            }
            let layers = request
                .expected_layers
                .each_ref()
                .map(|layer| layer.layer_id);
            for row in &request.dentries {
                keys.push(row_cache::RowKey::Dentry(row.parent_ino, row.name.clone()));
                keys.push(row_cache::RowKey::Directory(layers, row.parent_ino));
            }
            for row in &request.xattrs {
                keys.push(row_cache::RowKey::Xattr(row.ino, row.name.clone()));
            }
            keys
        });
        Self {
            row_keys,
            directory_entries,
            namespace,
            namespace_inodes: None,
        }
    }

    /// `of(request)` for a create commit whose dentry introduces `ino`.
    /// Falls back to the full namespace invalidation unless the request has
    /// exactly that shape, so a misuse can only cost performance.
    pub(super) fn of_create(request: &VersionedMutation, ino: i64) -> Self {
        let mut written = Self::of(request);
        let [dentry] = request.dentries.as_slice() else {
            return written;
        };
        let fresh = dentry.op == crate::workspace::model::DentryOp::Put
            && dentry.ino == Some(ino)
            && request.inodes.iter().any(|row| {
                row.ino == ino
                    && row.state == InodeState::Present
                    && row.parent_hint == Some(dentry.parent_ino)
            })
            && request
                .inodes
                .iter()
                .all(|row| row.state != InodeState::Deleted);
        if fresh {
            written.namespace_inodes = Some(vec![ino]);
        }
        written
    }
}

/// One `MetaLayer::write` waiting for a group commit.
struct PendingWrite {
    ino: i64,
    chunk_id: u64,
    slice: SliceDesc,
    object_offset: u64,
    new_size: u64,
    reply: tokio::sync::oneshot::Sender<Result<(), MetaError>>,
}

/// Concurrent data writes share one versioned commit. The mutation gate holder
/// commits one batch, then hands leadership to another waiting writer. A batch
/// is one CAS on the same head version a single write uses, so conflict detection
/// and row ordering are unchanged.
#[derive(Default)]
struct WriteQueue {
    pending: Vec<PendingWrite>,
}

/// Each member of a failed batch gets the same failure. I/O errors keep their
/// errno (the FUSE reply); every other kind keeps its variant where it carries
/// only plain data, else its message.
fn duplicate_write_error(error: &MetaError) -> MetaError {
    match error {
        MetaError::Io(io) => match io.raw_os_error() {
            Some(errno) => MetaError::Io(std::io::Error::from_raw_os_error(errno)),
            None => MetaError::Io(std::io::Error::new(io.kind(), io.to_string())),
        },
        MetaError::NotFound(ino) => MetaError::NotFound(*ino),
        MetaError::NotSupported(message) => MetaError::NotSupported(message.clone()),
        MetaError::InvalidPath(message) => MetaError::InvalidPath(message.clone()),
        MetaError::Internal(message) => MetaError::Internal(message.clone()),
        other => MetaError::Internal(other.to_string()),
    }
}

/// Bound on writes folded into one commit, far inside the packet limits.
const MAX_GROUP_WRITES: usize = 64;

/// Bound simultaneous cold snapshots (each packed snapshot admits 2 MiB).
const MAX_GROUP_INODE_READS: usize = 8;

#[derive(Default)]
struct WorkspaceLocks {
    plocks: BTreeMap<(i64, i64), Vec<PlockRecord>>,
    flocks: BTreeMap<(i64, i64), FileLockType>,
}

impl<W: WorkspaceStore + 'static> WorkspaceMetaLayer<W> {
    pub fn new(store: Arc<W>, view: ViewContext) -> Self {
        Self {
            store,
            view: Arc::new(RwLock::new(view)),
            layer_pair: RwLock::new(None),
            kernel_cache: Mutex::new(kernel_cache::KernelCache::default()),
            local_head_progress: std::sync::Mutex::new(kernel_cache::LocalHeadProgress::default()),
            root_ino: AtomicI64::new(1),
            chunk_size: DEFAULT_CHUNK_SIZE,
            open_counts: DashMap::new(),
            open_unlinked_inodes: DashSet::new(),
            resolver_cache: WorkspaceResolverCache::default(),
            parent_cache: None,
            upper_rows: None,
            namespace_rows: None,
            namespace_epoch: Arc::new(namespace_epoch::NamespaceEpoch::default()),
            directory_hints: moka::sync::Cache::new(4096),
            lease_validity: None,
            lease_row_retention: true,
            retired_cache_disabled: false,
            locks: Mutex::new(WorkspaceLocks::default()),
            mutation_gate: Mutex::new(()),
            #[cfg(test)]
            native_retry_events: std::sync::Mutex::new(None),
            write_queue: std::sync::Mutex::new(WriteQueue::default()),
            #[cfg(test)]
            flush_receipt: std::sync::Mutex::new(None),
            metrics: global_workspace_metrics(),
            row_cache_counters: Arc::new(RowCacheCounters::default()),
            empty_query_cache_enabled: true,
            untouched_upper_fast_path: false,
            packed_untouched_tracker_enabled: true,
            packed_untouched_paths: Vec::new(),
            head_layer_touched: std::sync::atomic::AtomicBool::new(false),
            upper_touched: Arc::new(UpperTouchedTracker::default()),
            lower: WorkspaceLower::Native,
            mount_mode: super::model::MountMode::Exclusive,
            shared_row_checks: std::sync::Mutex::new(Vec::new()),
        }
    }

    /// Configure mount concurrency mode (`Exclusive` default vs `Shared`
    /// multi-mount). `Shared` permanently disables exclusive-lease local caches
    /// and untouched-subtree shortcuts so reads observe cross-mount mutations.
    pub fn with_mount_mode(mut self, mode: super::model::MountMode) -> Self {
        self.mount_mode = mode;
        if mode.is_shared() {
            self.lease_validity = Some(Arc::new(
                super::lifecycle::LeaseValidity::non_authoritative(),
            ));
            self.untouched_upper_fast_path = false;
            self.packed_untouched_tracker_enabled = false;
            self.empty_query_cache_enabled = false;
            self.upper_rows = None;
            self.namespace_rows = None;
            self.upper_touched.poison();
        }
        self
    }

    pub fn mount_mode(&self) -> super::model::MountMode {
        self.mount_mode
    }

    pub(super) fn reset_shared_row_checks(&self) {
        if self.mount_mode.is_shared() {
            self.shared_row_checks.lock().unwrap().clear();
        }
    }

    pub(super) fn record_shared_row_check(&self, check: super::catalog::SharedRowCheck) {
        if !self.mount_mode.is_shared() {
            return;
        }
        use super::catalog::SharedRowCheck;
        let mut checks = self.shared_row_checks.lock().unwrap();
        let exists = checks.iter().any(|existing| match (existing, &check) {
            (SharedRowCheck::Inode { ino: a, .. }, SharedRowCheck::Inode { ino: b, .. }) => a == b,
            (
                SharedRowCheck::Dentry {
                    parent_ino: pa,
                    name: na,
                    ..
                },
                SharedRowCheck::Dentry {
                    parent_ino: pb,
                    name: nb,
                    ..
                },
            ) => pa == pb && na == nb,
            (
                SharedRowCheck::Xattr {
                    ino: ia, name: na, ..
                },
                SharedRowCheck::Xattr {
                    ino: ib, name: nb, ..
                },
            ) => ia == ib && na == nb,
            (
                SharedRowCheck::Acl {
                    ino: ia,
                    acl_type: ta,
                    acl_id: ida,
                    ..
                },
                SharedRowCheck::Acl {
                    ino: ib,
                    acl_type: tb,
                    acl_id: idb,
                    ..
                },
            ) => ia == ib && ta == tb && ida == idb,
            _ => false,
        });
        if !exists {
            checks.push(check);
        }
    }

    pub(super) fn take_shared_row_checks(&self) -> Vec<super::catalog::SharedRowCheck> {
        if !self.mount_mode.is_shared() {
            return Vec::new();
        }
        std::mem::take(&mut *self.shared_row_checks.lock().unwrap())
    }

    fn layers_match_for_mutation(
        &self,
        observed: &[LayerRecord; 2],
        expected: &[LayerRecord; 2],
    ) -> bool {
        if self.mount_mode.is_shared() {
            observed[0].layer_id == expected[0].layer_id
                && observed[0].state == LayerState::Writable
                && observed[1] == expected[1]
        } else {
            observed == expected
        }
    }

    pub fn with_chunk_size(store: Arc<W>, view: ViewContext, chunk_size: u64) -> Self {
        let mut layer = Self::new(store, view);
        layer.chunk_size = chunk_size;
        layer
    }

    pub(crate) fn with_parent_read_cache(
        mut self,
        id: LayerId,
        version: u64,
        cache: super::parent_read_cache::ParentReadCache,
    ) -> Self {
        self.parent_cache = Some((id, version, Arc::new(cache)));
        self
    }

    /// Serve read-only upper-row lookups from a bounded cache. Only valid
    /// while this mount holds the exclusive workspace lease and is the sole
    /// writer; every local commit invalidates it. Native overlays additionally
    /// require an explicit local lease proof before serving cached rows.
    pub fn with_upper_row_cache(self, ttl: std::time::Duration) -> Self {
        self.with_upper_row_cache_bytes(ttl, row_cache::DEFAULT_ROW_CACHE_BYTES)
    }

    /// A shared byte limit for upper and namespace rows, including pinned
    /// values retained by in-flight readers. Zero disables both caches.
    pub fn with_upper_row_cache_bytes(mut self, ttl: std::time::Duration, bytes: u64) -> Self {
        // Prepared reads can outlive a consuming builder. Fence their old
        // cache before replacing it; a policy change cannot erase uncertainty.
        let upper_disabled = self.upper_rows.as_ref().is_some_and(|cache| cache.retire());
        let namespace_disabled = self
            .namespace_rows
            .as_ref()
            .is_some_and(|cache| cache.retire());
        self.retired_cache_disabled |= upper_disabled || namespace_disabled;
        self.upper_rows = None;
        self.namespace_rows = None;
        self.row_cache_counters.capacity_bytes.store(
            if ttl.is_zero() { 0 } else { bytes },
            std::sync::atomic::Ordering::Relaxed,
        );
        if !ttl.is_zero() && bytes != 0 {
            let budget = row_cache::RowBudget::new(bytes, &self.row_cache_counters);
            let lease = self
                .lease_row_retention
                .then(|| self.lease_validity.clone())
                .flatten();
            self.upper_rows = Some(Arc::new(row_cache::UpperRowCache::with_lease_budget(
                ttl,
                self.row_cache_counters.clone(),
                budget.clone(),
                lease.clone(),
            )));
            self.namespace_rows = Some(row_cache::UpperRowCache::with_lease_budget(
                ttl,
                self.row_cache_counters.clone(),
                budget,
                lease,
            ));
            self.upper_rows
                .as_ref()
                .unwrap()
                .inherit_disabled(self.retired_cache_disabled);
            self.namespace_rows
                .as_ref()
                .unwrap()
                .inherit_disabled(self.retired_cache_disabled);
        }
        self
    }

    /// Install mount-local row-cache counters into the FUSE `.stats` file so
    /// metadata experiments can separate cache hits from backend fills.
    pub fn install_row_cache_stats(&self, stats: &crate::vfs::stats::FsStats) -> bool {
        stats.set_extension(Arc::new(RowCacheStatsExtension {
            counters: self.row_cache_counters.clone(),
        }))
    }

    /// Diagnostic switch: disabling this optimization restores backend queries,
    /// while retaining ordinary row caches and every consistency check.
    pub fn with_empty_query_cache(mut self, enabled: bool) -> Self {
        self.empty_query_cache_enabled = enabled;
        self
    }

    pub fn with_untouched_upper_fast_path(mut self, enabled: bool) -> Self {
        self.untouched_upper_fast_path = enabled;
        self
    }

    pub fn with_packed_untouched_tracker(mut self, enabled: bool) -> Self {
        self.packed_untouched_tracker_enabled = enabled;
        self
    }

    pub fn with_packed_untouched_paths(mut self, paths: Vec<String>) -> Self {
        self.packed_untouched_paths = paths;
        self
    }

    pub(super) fn head_layer_proven_empty(&self, head: &LayerRecord) -> bool {
        let max_untouched_next_sequence = if self
            .packed_lower()
            .is_some_and(|lower| lower.binding.binding_version == 1)
        {
            // Initial packed binding installation (`binding_version == 1`) requires
            // `head.next_sequence == 1` (zero rows) and advances it to `2` as a
            // topology fence without writing any delta rows.
            2
        } else {
            1
        };
        self.untouched_upper_fast_path
            && self.empty_query_cache_enabled
            && self.lease_validity.is_some()
            && !self
                .head_layer_touched
                .load(std::sync::atomic::Ordering::Acquire)
            && self.row_caches_authoritative()
            && self
                .upper_rows
                .as_ref()
                .is_some_and(|cache| cache.is_authoritative())
            && head.state == LayerState::Writable
            && head.next_sequence <= max_untouched_next_sequence
            && head.owned_slice_count == 0
            && head.owned_bytes == 0
    }

    pub(super) fn packed_base_proven_root_only(&self, base: &LayerRecord) -> bool {
        self.untouched_upper_fast_path
            && self
                .packed_lower()
                .is_some_and(|lower| lower.binding.binding_version == 1)
            && base.state == LayerState::Sealed
            && base.parent_layer_id.is_none()
            && base.sealed_version == Some(1)
            && base.next_sequence == 2
            && base.owned_slice_count == 0
            && base.owned_bytes == 0
    }

    pub(super) fn packed_upper_proven_root_only(&self, layers: &[LayerRecord]) -> bool {
        let [head, base] = layers else {
            return false;
        };
        self.packed_base_proven_root_only(base) && self.head_layer_proven_empty(head)
    }

    pub(super) fn packed_upper_tracker_active(&self, layers: &[LayerRecord]) -> bool {
        let [head, base] = layers else {
            return false;
        };
        let base_ok = self.packed_base_proven_root_only(base)
            || (base.state == LayerState::Sealed
                && base.parent_layer_id.is_none()
                && self.upper_touched.is_hybrid_base_proven(base.layer_id));
        self.untouched_upper_fast_path
            && self.packed_untouched_tracker_enabled
            && self.empty_query_cache_enabled
            && self.lease_validity.is_some()
            && self.row_caches_authoritative()
            && self
                .upper_rows
                .as_ref()
                .is_some_and(|cache| cache.is_authoritative())
            && self
                .packed_lower()
                .is_some_and(|lower| lower.binding.binding_version == 1)
            && head.state == LayerState::Writable
            && base_ok
            && self.upper_touched.is_armed_for(head.layer_id)
    }

    #[inline]
    fn packed_entity_eligible_for_tracker(&self, layers: &[LayerRecord], ino: i64) -> bool {
        let [_, base] = layers else {
            return false;
        };
        if self.packed_base_proven_root_only(base) {
            return true;
        }
        // On a hybrid sealed base, `ino == 1` (root) and native inodes
        // (`ino > highest_inode`) may have deltas in `base`; only packed
        // non-root inodes (`2..=highest_inode`) are proven absent in `base`.
        ino != self.root_ino()
            && self
                .packed_lower()
                .is_some_and(|lower| lower.ino_can_exist(ino))
    }

    pub(super) async fn packed_in_untouched_scope(&self, ino: i64) -> bool {
        if !self.upper_touched.is_scoped() {
            return true;
        }
        if self.upper_touched.scoped_roots.contains(&ino) {
            return true;
        }
        if let Some(cached) = self.upper_touched.scoped_cache.get(&ino) {
            return *cached;
        }
        let Some(lower) = self.packed_lower() else {
            return false;
        };
        if lower.budget.state().closed {
            return false;
        }
        let mut chain = Vec::new();
        let mut cur = ino;
        let mut allowed = false;
        for _ in 0..64 {
            if self.upper_touched.scoped_roots.contains(&cur) {
                allowed = true;
                break;
            }
            if let Some(cached) = self.upper_touched.scoped_cache.get(&cur) {
                allowed = *cached;
                break;
            }
            chain.push(cur);
            if cur <= 1 {
                break;
            }
            let Ok(Some(hot)) = lower.inode_hot(cur).await else {
                break;
            };
            let Some(parent) = hot.parent_hint else {
                break;
            };
            if parent == cur {
                break;
            }
            cur = parent;
        }
        for node in chain {
            self.upper_touched.scoped_cache.insert(node, allowed);
        }
        allowed
    }

    pub(super) async fn packed_dir_upper_empty(
        &self,
        layers: &[LayerRecord],
        dir_ino: i64,
    ) -> bool {
        if !self.packed_in_untouched_scope(dir_ino).await {
            return false;
        }
        self.packed_upper_proven_root_only(layers)
            || (self.packed_upper_tracker_active(layers)
                && self.packed_entity_eligible_for_tracker(layers, dir_ino)
                && self
                    .upper_touched
                    .is_dir_untouched(layers[0].layer_id, dir_ino))
    }

    pub(super) async fn packed_inode_upper_empty(&self, layers: &[LayerRecord], ino: i64) -> bool {
        if ino == 1 || !self.packed_in_untouched_scope(ino).await {
            return false;
        }
        self.packed_upper_proven_root_only(layers)
            || (self.packed_upper_tracker_active(layers)
                && self.packed_entity_eligible_for_tracker(layers, ino)
                && self
                    .upper_touched
                    .is_inode_untouched(layers[0].layer_id, ino))
    }

    pub(super) async fn packed_xattr_upper_empty(&self, layers: &[LayerRecord], ino: i64) -> bool {
        if !self.packed_in_untouched_scope(ino).await {
            return false;
        }
        self.packed_upper_proven_root_only(layers)
            || (self.packed_upper_tracker_active(layers)
                && self.packed_entity_eligible_for_tracker(layers, ino)
                && self
                    .upper_touched
                    .is_xattr_untouched(layers[0].layer_id, ino))
    }

    pub(super) async fn packed_extent_upper_empty(&self, layers: &[LayerRecord], ino: i64) -> bool {
        if !self.packed_in_untouched_scope(ino).await {
            return false;
        }
        self.packed_upper_proven_root_only(layers)
            || (self.packed_upper_tracker_active(layers)
                && self.packed_entity_eligible_for_tracker(layers, ino)
                && self
                    .upper_touched
                    .is_extent_untouched(layers[0].layer_id, ino))
    }

    fn empty_query_cache(&self) -> Option<&row_cache::UpperRowCache> {
        if !self.empty_query_cache_enabled || self.lease_validity.is_none() {
            return None;
        }
        self.upper_row_cache()
    }

    /// Install upper rows and the optional Packed lower together: FsStats accepts
    /// only one extension, so separate registrations would silently lose one.
    pub fn install_workspace_stats(&self, stats: &crate::vfs::stats::FsStats) -> bool {
        stats.set_extension(Arc::new(WorkspaceStatsExtension {
            parent: self
                .parent_cache
                .as_ref()
                .map(|(_, _, cache)| cache.clone()),
            rows: RowCacheStatsExtension {
                counters: self.row_cache_counters.clone(),
            },
            packed: self
                .packed_lower()
                .map(|lower| lower.metadata.stats_extension()),
        }))
    }

    /// Discard upper-row and namespace caches without changing directory
    /// cookies. Namespace mutations and view replacement have their own
    /// guards; a freshness refresh can clear rows after a data-only commit.
    pub(crate) fn invalidate_upper_rows(&self) {
        if let Some(cache) = &self.upper_rows {
            cache.invalidate_all();
        }
        if let Some(cache) = &self.namespace_rows {
            cache.invalidate_all();
        }
    }

    /// One commit: the row cache drops only the entries whose source rows
    /// the commit writes (see `RowsWritten`), so unrelated directories,
    /// ancestors and ACL xattrs stay cached. Namespace changes invalidate
    /// only a known complete set of file paths/aliases; directory changes
    /// and unknown shapes clear the namespace cache, including descendants.
    pub(super) fn invalidate_rows_written(&self, written: &RowsWritten) {
        if let Some(cache) = &self.upper_rows {
            match &written.row_keys {
                Some(keys) => cache.invalidate_keys(keys),
                None => cache.invalidate_all(),
            }
        }
        if written.namespace
            && let Some(cache) = &self.namespace_rows
        {
            match &written.namespace_inodes {
                Some(inodes) => cache.invalidate_keys(
                    &inodes
                        .iter()
                        .flat_map(|ino| {
                            [
                                row_cache::RowKey::Paths(*ino),
                                row_cache::RowKey::Aliases(*ino),
                            ]
                        })
                        .collect::<Vec<_>>(),
                ),
                None => cache.invalidate_all(),
            }
        }
    }

    /// Tie the row caches to this mount's lease: they serve rows only while
    /// `validity` proves the exclusive lease is held. By default a live lease
    /// replaces insertion-age expiration; key/view invalidations, uncertain
    /// commit disabling and the byte limit still apply. TTL policy is optional.
    pub fn with_lease_bound_row_cache(
        mut self,
        validity: Arc<super::lifecycle::LeaseValidity>,
    ) -> Self {
        self.lease_validity = Some(validity);
        self.namespace_epoch.invalidate();
        self.rebuild_row_cache_policy()
    }

    /// False keeps the previous insertion-age TTL as an additional eviction
    /// rule. Both policies require the same lease proof and invalidations.
    pub fn with_lease_row_retention(mut self, enabled: bool) -> Self {
        self.lease_row_retention = enabled;
        self.rebuild_row_cache_policy()
    }

    fn rebuild_row_cache_policy(self) -> Self {
        if let Some(cache) = &self.upper_rows {
            let (ttl, bytes) = cache.configuration();
            return self.with_upper_row_cache_bytes(ttl, bytes);
        }
        self
    }

    /// False once the lease can no longer be proven: every cached row is
    /// dropped (and stays bypassed), so no stale upper row is served.
    fn row_caches_authoritative(&self) -> bool {
        let Some(validity) = &self.lease_validity else {
            return true;
        };
        if validity.authoritative() {
            return true;
        }
        if let Some(cache) = &self.upper_rows {
            cache.invalidate_all();
        }
        if let Some(cache) = &self.namespace_rows {
            cache.invalidate_all();
        }
        self.upper_touched.poison();
        false
    }

    /// Frozen read fence without a round trip: while the exclusive lease is
    /// proven held, no other writer can change upper rows and every local
    /// commit invalidates the keys it writes (before and after), so the
    /// cached rows of `ino` are exactly the store's rows. Returns the cached
    /// head/base pair and those rows, or None to use the remote fence.
    async fn lease_proven_inode_rows(
        &self,
        ino: i64,
    ) -> Result<Option<([LayerRecord; 2], row_cache::Retained<Vec<InodeDelta>>)>, MetaError> {
        if self.lease_validity.is_none() {
            return Ok(None);
        }
        let Some(cache) = self.upper_row_cache() else {
            return Ok(None);
        };
        let chain: [LayerRecord; 2] = match self.chain().await?.try_into() {
            Ok(chain) => chain,
            Err(_) => return Ok(None),
        };
        if self.packed_inode_upper_empty(&chain, ino).await {
            return Ok(Some((chain, row_cache::Retained::new(Vec::new()))));
        }
        let rows = match cache.get(&row_cache::RowKey::Inode(ino)) {
            Some(row_cache::RowValue::Inode(rows)) => rows,
            _ => {
                let ticket = cache.ticket();
                let head_empty =
                    self.packed_lower().is_none() && self.head_layer_proven_empty(&chain[0]);
                let base_root_only =
                    ino != self.root_ino() && self.packed_base_proven_root_only(&chain[1]);
                let mut loaded = self
                    .store
                    .get_inode_deltas(InodeQuery {
                        layer_ids: if head_empty {
                            vec![chain[1].layer_id]
                        } else if base_root_only {
                            vec![chain[0].layer_id]
                        } else {
                            chain.iter().map(|layer| layer.layer_id).collect()
                        },
                        ino,
                    })
                    .await
                    .map_err(workspace_to_meta)?;
                if head_empty && !self.head_layer_proven_empty(&chain[0]) {
                    loaded = self
                        .store
                        .get_inode_deltas(InodeQuery {
                            layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                            ino,
                        })
                        .await
                        .map_err(workspace_to_meta)?;
                }
                let rows = row_cache::Retained::new(loaded);
                cache.insert(
                    ticket,
                    row_cache::RowKey::Inode(ino),
                    row_cache::RowValue::Inode(rows.clone()),
                );
                rows
            }
        };
        // Re-check after the (possibly awaited) load: the proof must still
        // hold when the rows are used as the fence.
        if !self.row_caches_authoritative() {
            return Ok(None);
        }
        Ok(Some((chain, rows)))
    }

    /// A handle that re-checks the lease-proven local fence later (at the end
    /// of a read request) without the meta layer.
    pub(super) fn lease_local_fence_for_layers(
        &self,
        layers: &[LayerRecord; 2],
    ) -> Option<row_cache::LeaseLocalFence> {
        let validity = self.lease_validity.clone()?;
        let cache = self.upper_rows.clone()?;
        self.packed_lower().is_some().then(|| {
            let ticket = cache.ticket();
            let untouched_ticket = self.packed_upper_proven_root_only(layers).then_some(ticket);
            let upper_touched = self
                .packed_upper_tracker_active(layers)
                .then(|| (self.upper_touched.clone(), layers[0].layer_id));
            row_cache::LeaseLocalFence {
                cache,
                validity,
                untouched_ticket,
                upper_touched,
            }
        })
    }

    fn namespace_row_cache(&self) -> Option<&row_cache::UpperRowCache> {
        self.namespace_rows
            .as_ref()
            .filter(|_| self.packed_lower().is_some() && self.row_caches_authoritative())
    }

    fn upper_row_cache(&self) -> Option<&row_cache::UpperRowCache> {
        self.upper_rows
            .as_ref()
            .filter(|_| {
                (self.packed_lower().is_some() || self.lease_validity.is_some())
                    && self.row_caches_authoritative()
            })
            .map(|cache| cache.as_ref())
    }

    pub fn with_read_plan_cache_max_weight(mut self, max_weight: u64) -> Self {
        self.resolver_cache = WorkspaceResolverCache::with_capacity(max_weight);
        self
    }

    /// Attach an authenticated current PM11 lower and its independent binding
    /// authority. Actual catalog binding persistence/publication must be wired
    /// separately; this constructor cannot infer it from BaseRevision.
    pub fn with_packed_lower<B, S>(
        mut self,
        binding: super::catalog::PackedLowerBinding,
        lower: Arc<super::packed::PackedReadonlyMeta<B>>,
        authority: Arc<dyn WorkspacePackedBindingAuthority>,
        upper: Arc<S>,
        layout: crate::chunk::ChunkLayout,
    ) -> Result<Self, MetaError>
    where
        B: crate::cadapter::client::ObjectBackend + Clone + Send + Sync + 'static,
        S: crate::chunk::BlockStore + Send + Sync + 'static,
    {
        if self.chunk_size != layout.chunk_size {
            return Err(MetaError::Internal(
                "workspace/lower chunk size mismatch".into(),
            ));
        }
        self.lower = WorkspaceLower::Packed(WorkspacePackedLower::new(
            binding, lower, authority, upper, layout,
        )?);
        Ok(self)
    }

    /// Attach a packed lower only after loading its current persisted binding.
    /// This is the production entry point: callers cannot supply a detached
    /// manifest identity or a test-only authority in place of catalog state.
    pub async fn with_packed_lower_from_store<B, S>(
        self,
        lower: Arc<super::packed::PackedReadonlyMeta<B>>,
        upper: Arc<S>,
        layout: crate::chunk::ChunkLayout,
    ) -> Result<Self, MetaError>
    where
        B: crate::cadapter::client::ObjectBackend + Clone + Send + Sync + 'static,
        S: crate::chunk::BlockStore + Send + Sync + 'static,
    {
        self.with_packed_lower_from_store_owned(lower, upper, layout, |_| {})
            .await
    }

    pub(crate) async fn with_packed_lower_from_store_owned<B, S, F>(
        self,
        lower: Arc<super::packed::PackedReadonlyMeta<B>>,
        upper: Arc<S>,
        layout: crate::chunk::ChunkLayout,
        retain_reader: F,
    ) -> Result<Self, MetaError>
    where
        B: crate::cadapter::client::ObjectBackend + Clone + Send + Sync + 'static,
        S: crate::chunk::BlockStore + Send + Sync + 'static,
        F: FnOnce(Arc<dyn super::packed_reader_lifecycle::PackedReaderSession>),
    {
        let guard = self.guard().await;
        let reader = self
            .store
            .clone()
            .open_packed_reader_session(
                guard.clone(),
                lower.mount_budget(),
                super::packed_reader_lifecycle::PackedReaderLeaseOptions::default(),
            )
            .await
            .map_err(workspace_to_meta)?;
        retain_reader(reader.clone());
        if !Arc::ptr_eq(&lower.mount_budget(), &reader.mount_budget()) {
            reader.shutdown().await.map_err(workspace_to_meta)?;
            return Err(workspace_to_meta(WorkspaceError::Busy));
        }
        let binding = reader.binding().clone();
        let authority = Arc::new(PinnedCatalogPackedBindingAuthority {
            store: self.store.clone(),
            reader: reader.clone(),
        });
        let result = async {
            let _startup_owner = reader.retain_request().map_err(workspace_to_meta)?;
            authority
                .validate(&guard, &binding)
                .await
                .map_err(workspace_to_meta)?;
            self.with_packed_lower(binding, lower, authority, upper, layout)
        }
        .await;
        if result.is_err() {
            reader.shutdown().await.map_err(workspace_to_meta)?;
        }
        result
    }

    pub fn packed_reader_session(
        &self,
    ) -> Option<Arc<dyn super::packed_reader_lifecycle::PackedReaderSession>> {
        self.packed_lower()
            .and_then(|lower| lower.authority.reader_session())
    }

    /// Diagnostics only: render the packed lower's index cache, budget and
    /// read-observer counters in the mount's `.stats` file.
    pub fn install_packed_lower_stats(&self, stats: &crate::vfs::stats::FsStats) -> bool {
        self.packed_lower()
            .is_some_and(|lower| lower.metadata.install_stats(stats))
    }

    pub(crate) fn packed_lower(&self) -> Option<&Arc<WorkspacePackedLower>> {
        match &self.lower {
            WorkspaceLower::Native => None,
            WorkspaceLower::Packed(lower) => Some(lower),
        }
    }

    pub(crate) fn packed_shutdown_budget(
        &self,
    ) -> Option<Arc<super::packed::snapshot::SnapshotMountBudget>> {
        self.packed_lower().map(|lower| lower.budget.clone())
    }

    // This is the real original lower transport/reader drain. Only the clean proof
    // owner defers budget closure until the clean release CAS becomes terminal.
    pub(crate) async fn shutdown_packed_runtime_for_clean_release(&self) -> Result<(), MetaError> {
        self.store
            .flush_metadata()
            .await
            .map_err(workspace_to_meta)?;
        let lower = self.packed_lower().ok_or_else(|| {
            MetaError::NotSupported("packed original shutdown requires its attached lower".into())
        })?;
        let reader = lower.authority.reader_session();
        if let Some(reader) = &reader {
            reader.stop_admission();
        }
        lower.metadata.drain_packed_transport().await?;
        if let Some(reader) = reader {
            reader.shutdown().await.map_err(workspace_to_meta)?;
        }
        Ok(())
    }

    async fn packed_metadata_fence(
        &self,
    ) -> Result<
        Option<(
            HeadGuard,
            [LayerRecord; 2],
            Option<super::packed_reader_lifecycle::PackedReaderRequestOwner>,
        )>,
        MetaError,
    > {
        let Some(lower) = self.packed_lower() else {
            return Ok(None);
        };
        let _ = lower;
        // Immutable lower: the cached head/base pair is the read view. No
        // reader pin, binding authentication or remote fence per op.
        let guard = self.guard().await;
        let chain = self.chain().await?;
        let layers: [LayerRecord; 2] = chain
            .try_into()
            .map_err(|_| workspace_to_meta(WorkspaceError::Fenced))?;
        Ok(Some((guard, layers, None)))
    }

    /// Fence for multi-step reads (directory pages, xattr lists, paths). They
    /// hold a fresh head record and reader generation across awaits and
    /// re-check the head/lease between steps. The immutable lower's binding
    /// is authenticated once at attach, never per step.
    pub(super) async fn packed_enumeration_fence(
        &self,
    ) -> Result<
        Option<(
            HeadGuard,
            [LayerRecord; 2],
            Option<super::packed_reader_lifecycle::PackedReaderRequestOwner>,
        )>,
        MetaError,
    > {
        let Some(lower) = self.packed_lower() else {
            return Ok(None);
        };
        let reader_owner = lower
            .authority
            .retain_reader_request()
            .map_err(workspace_to_meta)?;
        let guard = self.guard().await;
        let chain = self.chain().await?;
        let layers = if self.mount_mode.is_shared() {
            self.store
                .read_shared_fenced_layers(guard.clone(), chain[1].clone())
                .await
                .map_err(workspace_to_meta)?
        } else {
            self.store
                .read_fenced_layers(guard.clone(), chain[1].clone())
                .await
                .map_err(workspace_to_meta)?
        };
        if layers[1].layer_id != lower.binding.base_layer_id {
            return Err(workspace_to_meta(WorkspaceError::Fenced));
        }
        validate_fixed_layer_pair(&layers).map_err(workspace_to_meta)?;
        Ok(Some((guard, layers, reader_owner)))
    }

    async fn validate_packed_metadata_fence(
        &self,
        fence: Option<(
            HeadGuard,
            [LayerRecord; 2],
            Option<super::packed_reader_lifecycle::PackedReaderRequestOwner>,
        )>,
    ) -> Result<(), MetaError> {
        if let Some((guard, layers, reader_owner)) = fence {
            let lower = self
                .packed_lower()
                .ok_or_else(|| workspace_to_meta(WorkspaceError::Fenced))?;
            let _ = lower;
            // Single-step reads carry no owner and need no recheck.
            // Multi-step enumeration fences re-check the head/lease.
            if reader_owner.is_some() {
                if self.mount_mode.is_shared() {
                    self.store
                        .validate_shared_read_fence(guard, layers)
                        .await
                        .map_err(workspace_to_meta)?;
                } else {
                    self.store
                        .validate_read_fence(guard, layers)
                        .await
                        .map_err(workspace_to_meta)?;
                }
            }
        }
        Ok(())
    }

    pub fn store(&self) -> &Arc<W> {
        &self.store
    }

    pub async fn view_context(&self) -> ViewContext {
        self.view.read().await.clone()
    }

    pub async fn replace_view_context(&self, view: ViewContext) {
        if let Some(lower) = self.packed_lower() {
            lower.budget.invalidate_read_caches();
        }
        // Fence snapshots before the first await, including those captured
        // during replacement. A canceled replacement cannot certify a view.
        self.head_layer_touched
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.upper_touched.begin_view_replace();
        let namespace_write = self.namespace_epoch.begin_write();
        let cache_commit = row_cache::CacheCommitGuard::new(
            self.upper_rows.as_deref(),
            self.namespace_rows.as_ref(),
        );
        let old_workspace = self.view.read().await.workspace_id;
        self.resolver_cache.invalidate_workspace(old_workspace);
        self.local_head_progress.lock().unwrap().clear();
        self.invalidate_upper_rows();
        self.directory_hints.invalidate_all();
        *self.view.write().await = view;
        *self.layer_pair.write().await = None;
        // Discard any row read/refilled across the awaited replacement.
        self.local_head_progress.lock().unwrap().clear();
        self.invalidate_upper_rows();
        self.open_unlinked_inodes.clear();
        self.head_layer_touched
            .store(false, std::sync::atomic::Ordering::SeqCst);
        self.upper_touched.finish_view_replace();
        cache_commit.resolved();
        namespace_write.committed();
    }

    async fn chain(&self) -> Result<Vec<LayerRecord>, MetaError> {
        let view = self.view.read().await.clone();
        if let Some((head, epoch, layers)) = self.layer_pair.read().await.as_ref()
            && *head == view.head_layer_id
            && *epoch == view.head_epoch
        {
            return Ok(layers.clone());
        }
        let chain = self
            .store
            .load_layer_chain(view.head_layer_id)
            .await
            .map_err(workspace_to_meta)?;
        validate_fixed_layer_pair(&chain).map_err(workspace_to_meta)?;
        self.metrics.add_resolver_steps(chain.len() as u64);
        if let Some(head) = chain.first() {
            self.metrics.set_layer_depth(u64::from(head.depth));
        }
        self.upper_touched.observe_initial_chain(
            &chain,
            self.packed_lower()
                .is_some_and(|lower| lower.binding.binding_version == 1),
            self.head_layer_touched
                .load(std::sync::atomic::Ordering::SeqCst),
        );
        *self.layer_pair.write().await = Some((view.head_layer_id, view.head_epoch, chain.clone()));
        Ok(chain)
    }

    async fn guard(&self) -> HeadGuard {
        let view = self.view.read().await;
        HeadGuard {
            workspace_id: view.workspace_id,
            expected_head_layer_id: view.head_layer_id,
            expected_head_epoch: view.head_epoch,
            lease_id: view.lease_id,
            holder_generation: view.holder_generation,
        }
    }

    async fn resolve_inode_delta_state(
        &self,
        ino: i64,
    ) -> Result<Resolution<InodeDelta>, MetaError> {
        self.resolve_inode_rows(ino, false).await
    }

    async fn resolve_inode_rows(
        &self,
        ino: i64,
        prefetch_permissions: bool,
    ) -> Result<Resolution<InodeDelta>, MetaError> {
        let chain = self.chain().await?;
        if self.packed_inode_upper_empty(&chain, ino).await {
            return Ok(Resolution::Absent);
        }
        let cache = self.upper_row_cache();
        let rows = match cache.and_then(|cache| cache.get(&row_cache::RowKey::Inode(ino))) {
            Some(row_cache::RowValue::Inode(rows)) => rows,
            _ => {
                let ticket = cache.map(row_cache::UpperRowCache::ticket);
                if prefetch_permissions
                    && let (Some(cache), Some(ticket)) = (cache, ticket)
                    && let Ok(snapshot) = self.cached_permission_snapshot(ino).await
                {
                    let result = resolve_inode_state(&snapshot.layers, &snapshot.inodes, ino)
                        .map_err(workspace_to_meta)?
                        .map(|resolved| resolved.inode);
                    cache.insert(
                        ticket,
                        row_cache::RowKey::Inode(ino),
                        row_cache::RowValue::Inode(row_cache::Retained::new(
                            snapshot.inodes.clone(),
                        )),
                    );
                    return Ok(result);
                }
                let head_empty = self.packed_lower().is_none()
                    && chain.len() == 2
                    && self.head_layer_proven_empty(&chain[0]);
                let base_root_only = ino != self.root_ino()
                    && chain.len() == 2
                    && self.packed_base_proven_root_only(&chain[1]);
                let mut loaded = self
                    .store
                    .get_inode_deltas(InodeQuery {
                        layer_ids: if head_empty {
                            vec![chain[1].layer_id]
                        } else if base_root_only {
                            vec![chain[0].layer_id]
                        } else {
                            chain.iter().map(|layer| layer.layer_id).collect()
                        },
                        ino,
                    })
                    .await
                    .map_err(workspace_to_meta)?;
                if head_empty && !self.head_layer_proven_empty(&chain[0]) {
                    loaded = self
                        .store
                        .get_inode_deltas(InodeQuery {
                            layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                            ino,
                        })
                        .await
                        .map_err(workspace_to_meta)?;
                }
                let rows = row_cache::Retained::new(loaded);
                if self.mount_mode.is_shared() && !chain.is_empty() {
                    let head_id = chain[0].layer_id;
                    let upper = rows.iter().find(|r| r.layer_id == head_id).cloned();
                    self.record_shared_row_check(super::catalog::SharedRowCheck::Inode {
                        ino,
                        expected: upper,
                    });
                }
                if let (Some(cache), Some(ticket)) = (cache, ticket) {
                    cache.insert(
                        ticket,
                        row_cache::RowKey::Inode(ino),
                        row_cache::RowValue::Inode(rows.clone()),
                    );
                }
                rows
            }
        };
        Ok(resolve_inode_state(&chain, &rows, ino)
            .map_err(workspace_to_meta)?
            .map(|resolved| resolved.inode))
    }

    async fn resolve_inode_delta(&self, ino: i64) -> Result<Option<InodeDelta>, MetaError> {
        if self.packed_lower().is_some() {
            let snapshot = self.cached_permission_snapshot(ino).await?;
            return Ok(resolve_inode(&snapshot.layers, &snapshot.inodes, ino)
                .map_err(workspace_to_meta)?
                .map(|value| value.inode));
        }
        Ok(self.resolve_inode_delta_state(ino).await?.into_option())
    }

    fn validate_write(
        ino: i64,
        chunk_id: u64,
        slice: &SliceDesc,
        new_size: u64,
        chunk_size: u64,
    ) -> Result<(), MetaError> {
        let (chunk_ino, chunk_index) = crate::vfs::extract_ino_and_chunk_index(chunk_id);
        if chunk_ino != ino || slice.chunk_id != chunk_id || slice.length == 0 {
            return Err(MetaError::InvalidPath(
                "slice does not match the workspace inode/chunk".into(),
            ));
        }
        let end = slice
            .offset
            .checked_add(slice.length)
            .ok_or_else(|| MetaError::InvalidPath("slice range overflows".into()))?;
        if end > chunk_size {
            return Err(MetaError::InvalidPath(
                "slice range exceeds workspace chunk size".into(),
            ));
        }
        let slice_start = chunk_index
            .checked_mul(chunk_size)
            .and_then(|start| start.checked_add(slice.offset))
            .ok_or_else(|| MetaError::InvalidPath("slice start overflows".into()))?;
        if new_size <= slice_start {
            return Err(MetaError::InvalidPath(format!(
                "new size {new_size} does not cover slice start {slice_start}"
            )));
        }
        Ok(())
    }

    /// Commit one batch while owning the mutation gate. Send every reply before
    /// releasing the gate so completed writers observe their receipts before
    /// taking leadership again. The next gate waiter owns the next batch.
    async fn commit_next_write_batch(&self, _mutation_guard: tokio::sync::MutexGuard<'_, ()>) {
        let mut batch = {
            let mut queue = self.write_queue.lock().unwrap();
            if queue.pending.is_empty() {
                return;
            }
            let take = queue.pending.len().min(MAX_GROUP_WRITES);
            queue.pending.drain(..take).collect::<Vec<_>>()
        };
        let result = self.commit_write_batch(&mut batch).await;
        for member in batch {
            let _ = member.reply.send(match &result {
                Ok(()) => Ok(()),
                Err(error) => Err(duplicate_write_error(error)),
            });
        }
    }

    #[cfg(test)]
    pub(crate) async fn hold_mutations(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.mutation_gate.lock().await
    }

    #[cfg(test)]
    pub(crate) fn hold_next_flush_receipt(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (notify, reached) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        assert!(
            self.flush_receipt
                .lock()
                .unwrap()
                .replace((notify, wait))
                .is_none()
        );
        (reached, release)
    }

    async fn write_target_inode(&self, ino: i64) -> Result<InodeDelta, MetaError> {
        let inode = self
            .resolve_inode_delta(ino)
            .await?
            .ok_or(MetaError::NotFound(ino))?;
        if file_type_from_code(inode.kind)? != FileType::File {
            return Err(MetaError::NotSupported(
                "workspace data writes require a regular file".into(),
            ));
        }
        Ok(inode)
    }

    /// Resolve each distinct inode once per attempt, with bounded backend
    /// concurrency. Keep the results locally: cache eviction/expiry must not
    /// turn mutation construction into another round of serial snapshots.
    async fn prefetch_write_inodes(
        &self,
        batch: &[PendingWrite],
    ) -> BTreeMap<i64, Result<InodeDelta, MetaError>> {
        let inodes = batch.iter().map(|write| write.ino).collect::<BTreeSet<_>>();
        futures::stream::iter(inodes)
            .map(|ino| async move { (ino, self.write_target_inode(ino).await) })
            .buffer_unordered(MAX_GROUP_INODE_READS)
            .collect()
            .await
    }

    /// Commit every write of `batch` in one versioned mutation: one inode row
    /// per distinct inode (folded in arrival order) and every visible extent
    /// in arrival order, so a later write still wins on overlap.
    async fn commit_write_batch(&self, batch: &mut Vec<PendingWrite>) -> Result<(), MetaError> {
        for _ in 0..64 {
            // Capture the CAS version before fetching rows, and discard all
            // prefetched values on conflict before reading the next version.
            let expected_layers = self.mutation_version().await?;
            let prefetched = self.prefetch_write_inodes(batch).await;
            let mut inodes = BTreeMap::new();
            // A missing/non-file inode fails only its own members, including
            // on retry. Keep the remaining writes in their arrival order.
            for member in std::mem::take(batch) {
                match &prefetched[&member.ino] {
                    Ok(inode) => {
                        inodes.entry(member.ino).or_insert_with(|| inode.clone());
                        batch.push(member);
                    }
                    Err(error) => {
                        let _ = member.reply.send(Err(duplicate_write_error(error)));
                    }
                }
            }
            if batch.is_empty() {
                return Ok(());
            }
            let result = async {
                let mut extents = Vec::with_capacity(batch.len());
                let now = now_ns()?;
                for write in batch.iter() {
                    let inode = inodes.get_mut(&write.ino).expect("validated write inode");
                    let (_, chunk_index) = crate::vfs::extract_ino_and_chunk_index(write.chunk_id);
                    let slice_start = chunk_index * self.chunk_size + write.slice.offset;
                    // Publish only the visible prefix; see the single-write
                    // rationale (aligned tails past EOF stay out of the graph).
                    let visible_length = write.slice.length.min(write.new_size - slice_start);
                    inode.size = inode.size.max(write.new_size);
                    inode.mtime_ns = now;
                    inode.ctime_ns = now;
                    inode.data_version = inode.data_version.saturating_add(1);
                    extents.push(DataExtentDelta::data(
                        inode.layer_id,
                        write.ino,
                        chunk_index,
                        write.slice.offset,
                        visible_length,
                        write.slice.slice_id,
                        write.object_offset,
                        0,
                    ));
                }
                self.mutate_data_batch(&expected_layers, inodes.into_values().collect(), extents)
                    .await
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    /// A create just committed the only dentry naming the fresh inode `ino`
    /// (it was allocated by this create, so no other alias exists), so its
    /// complete path set is exactly `parent`'s cached paths joined with
    /// `name`. Seed it so the first permission walk of the new file needs no
    /// reverse-index scan. Only when `parent`'s complete paths are cached
    /// under the lease-bound namespace cache; otherwise nothing is seeded.
    fn seed_created_paths(&self, parent: i64, name: &str, ino: i64) {
        let Some(cache) = self.namespace_row_cache() else {
            return;
        };
        let ticket = cache.ticket();
        let parent_paths = if parent == self.root_ino() {
            row_cache::Retained::new(vec![b"/".to_vec()])
        } else {
            match cache.get(&row_cache::RowKey::Paths(parent)) {
                Some(row_cache::RowValue::Paths(paths)) => paths,
                _ => return,
            }
        };
        if parent_paths.is_empty() {
            return;
        }
        cache.insert_child_paths(
            ticket,
            row_cache::RowKey::Paths(ino),
            &parent_paths,
            name.as_bytes(),
        );
    }

    /// One inode's permission snapshot. While the exclusive lease is proven
    /// held the lease-bound row cache answers it: this mount is the only
    /// upper writer and every commit drops the `Permission` key of each inode
    /// it writes (before and after). A mutation built on it still CASes the
    /// head version it read, so a stale entry can only fail that CAS.
    async fn cached_permission_snapshot(
        &self,
        ino: i64,
    ) -> Result<row_cache::Retained<PermissionSnapshot>, MetaError> {
        if let Some(lower) = self.packed_lower()
            && let Ok(chain) = self.chain().await
            && self.packed_inode_upper_empty(&chain, ino).await
            && self.packed_xattr_upper_empty(&chain, ino).await
            && let Ok(layers) = <[LayerRecord; 2]>::try_from(chain)
        {
            return Ok(row_cache::Retained::new(crate::observe_hot_path!(
                PermissionMiss,
                self.merged_packed_permission_snapshot_with_mode(
                    lower,
                    vec![ino],
                    None,
                    Some(layers),
                )
                .await
            )?));
        }
        let lease_bound = self.lease_validity.is_some() && self.row_caches_authoritative();
        let cache = self.upper_row_cache().filter(|_| lease_bound);
        let key = row_cache::RowKey::Permission(ino);
        if let Some(row_cache::RowValue::Permission(snapshot)) =
            cache.and_then(|cache| cache.get(&key))
        {
            return Ok(snapshot);
        }
        let ticket = cache.map(row_cache::UpperRowCache::ticket);
        let snapshot = row_cache::Retained::new(crate::observe_hot_path!(
            PermissionMiss,
            self.permission_snapshot(vec![ino], None).await
        )?);
        if let (Some(cache), Some(ticket)) = (cache, ticket) {
            cache.insert(
                ticket,
                key,
                row_cache::RowValue::Permission(snapshot.clone()),
            );
        }
        Ok(snapshot)
    }

    async fn resolve_dentry_entry(
        &self,
        parent: i64,
        name: &[u8],
    ) -> Result<Option<ResolvedDentry>, MetaError> {
        self.resolve_dentry_for_lookup(parent, name, false).await
    }

    async fn resolve_dentry_for_lookup(
        &self,
        parent: i64,
        name: &[u8],
        with_attr: bool,
    ) -> Result<Option<ResolvedDentry>, MetaError> {
        let fence = self.packed_metadata_fence().await?;
        let chain = self.chain().await?;
        if self.packed_dir_upper_empty(&chain, parent).await
            && let Some(lower) = self.packed_lower()
        {
            let entry = lower.metadata.lookup_with_attr_bytes(parent, name).await?;
            if self.packed_dir_upper_empty(&chain, parent).await {
                let result = Ok(entry.map(|(ino, attr)| ResolvedDentry {
                    layer_id: lower.binding.base_layer_id,
                    parent_ino: parent,
                    name: name.to_vec(),
                    ino,
                    entry_type: file_type_code(attr.kind),
                    sequence: 0,
                }));
                self.validate_packed_metadata_fence(fence).await?;
                return result;
            }
        }
        let cache = self.upper_row_cache();
        let key = row_cache::RowKey::Dentry(parent, name.to_vec());
        let rows = match cache.and_then(|cache| cache.get(&key)) {
            Some(row_cache::RowValue::Dentry(rows)) => rows,
            _ => {
                let ticket = cache.map(row_cache::UpperRowCache::ticket);
                let lookup = if with_attr
                    && self.store.single_request_permission_snapshot()
                    && cache.is_some()
                    && self.lease_validity.is_some()
                    && self.row_caches_authoritative()
                    && chain.len() == 2
                {
                    self.store
                        .native_lookup_rows([chain[0].layer_id, chain[1].layer_id], parent, name)
                        .await
                        .map_err(workspace_to_meta)?
                } else {
                    None
                };
                let rows = row_cache::Retained::new(match lookup {
                    Some(lookup) => {
                        if let (Some(cache), Some(ticket), Some((ino, snapshot))) =
                            (cache, ticket, lookup.target)
                        {
                            let inode_rows = row_cache::Retained::new(snapshot.inodes.clone());
                            // For packed mounts, raw native permission snapshots are
                            // complete only for upper-only inodes (`!ino_can_exist`);
                            // packed lower inodes may still carry lower cold ACL xattrs.
                            if self
                                .packed_lower()
                                .is_none_or(|lower| !lower.ino_can_exist(ino))
                            {
                                cache.insert(
                                    ticket,
                                    row_cache::RowKey::Permission(ino),
                                    row_cache::RowValue::Permission(row_cache::Retained::new(
                                        snapshot,
                                    )),
                                );
                            }
                            cache.insert(
                                ticket,
                                row_cache::RowKey::Inode(ino),
                                row_cache::RowValue::Inode(inode_rows),
                            );
                        }
                        lookup.dentries
                    }
                    None => {
                        let head_empty = self.packed_lower().is_none()
                            && chain.len() == 2
                            && self.head_layer_proven_empty(&chain[0]);
                        let base_root_only =
                            chain.len() == 2 && self.packed_base_proven_root_only(&chain[1]);
                        let mut loaded = self
                            .store
                            .get_dentry_deltas(DentryQuery {
                                layer_ids: if head_empty {
                                    vec![chain[1].layer_id]
                                } else if base_root_only {
                                    vec![chain[0].layer_id]
                                } else {
                                    chain.iter().map(|layer| layer.layer_id).collect()
                                },
                                parent_ino: parent,
                                name: Some(name.to_vec()),
                            })
                            .await
                            .map_err(workspace_to_meta)?;
                        if head_empty && !self.head_layer_proven_empty(&chain[0]) {
                            loaded = self
                                .store
                                .get_dentry_deltas(DentryQuery {
                                    layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                                    parent_ino: parent,
                                    name: Some(name.to_vec()),
                                })
                                .await
                                .map_err(workspace_to_meta)?;
                        }
                        loaded
                    }
                });
                if self.mount_mode.is_shared() && !chain.is_empty() {
                    let head_id = chain[0].layer_id;
                    let upper = rows.iter().find(|r| r.layer_id == head_id).cloned();
                    self.record_shared_row_check(super::catalog::SharedRowCheck::Dentry {
                        parent_ino: parent,
                        name: name.to_vec(),
                        expected: upper,
                    });
                }
                if let (Some(cache), Some(ticket)) = (cache, ticket) {
                    cache.insert(ticket, key, row_cache::RowValue::Dentry(rows.clone()));
                }
                rows
            }
        };
        let result =
            match resolve_dentry_state(&chain, &rows, parent, name).map_err(workspace_to_meta)? {
                Resolution::Present(entry) => Ok(Some(entry)),
                Resolution::Masked => Ok(None),
                Resolution::Absent => {
                    let Some(lower) = self.packed_lower() else {
                        return Ok(None);
                    };
                    if !lower.ino_can_exist(parent) {
                        return Ok(None);
                    }
                    let entry = lower.metadata.lookup_with_attr_bytes(parent, name).await?;
                    Ok(entry.map(|(ino, attr)| ResolvedDentry {
                        layer_id: lower.binding.base_layer_id,
                        parent_ino: parent,
                        name: name.to_vec(),
                        ino,
                        entry_type: file_type_code(attr.kind),
                        sequence: 0,
                    }))
                }
            };
        if result.is_ok() {
            self.validate_packed_metadata_fence(fence).await?;
        }
        result
    }

    async fn directory_is_descendant_of(
        &self,
        mut directory: i64,
        ancestor: i64,
    ) -> Result<bool, MetaError> {
        let root = self.root_ino.load(Ordering::Acquire);
        let mut visited = BTreeSet::new();
        loop {
            if directory == ancestor {
                return Ok(true);
            }
            if directory == root {
                return Ok(false);
            }
            if !visited.insert(directory) {
                return Err(MetaError::InvalidPath(format!(
                    "directory ancestry contains a cycle at inode {directory}"
                )));
            }
            let inode = self
                .resolve_inode_delta(directory)
                .await?
                .ok_or(MetaError::NotFound(directory))?;
            if file_type_from_code(inode.kind)? != FileType::Dir {
                return Err(MetaError::NotDirectory(directory));
            }
            match inode.parent_hint {
                Some(parent) if parent != directory => directory = parent,
                _ => return Ok(false),
            }
        }
    }

    async fn permission_snapshot(
        &self,
        inodes: Vec<i64>,
        dentry: Option<(i64, Vec<u8>)>,
    ) -> Result<PermissionSnapshot, MetaError> {
        kernel_cache::retry_busy_metadata_read(|| {
            self.permission_snapshot_once(inodes.clone(), dentry.clone())
        })
        .await
    }

    async fn permission_snapshot_once(
        &self,
        inodes: Vec<i64>,
        dentry: Option<(i64, Vec<u8>)>,
    ) -> Result<PermissionSnapshot, MetaError> {
        let snapshot = if let Some(lower) = self.packed_lower() {
            self.merged_packed_permission_snapshot(lower, inodes.clone(), dentry.clone())
                .await?
        } else {
            let chain = self.chain().await?;
            self.store
                .read_permission_snapshot(PermissionSnapshotQuery {
                    layer_ids: [chain[0].layer_id, chain[1].layer_id],
                    inodes: inodes.clone(),
                    dentry: dentry.clone(),
                })
                .await
                .map_err(workspace_to_meta)?
        };
        if self.mount_mode.is_shared() {
            let head_id = snapshot.layers[0].layer_id;
            for &ino in &inodes {
                let upper_inode = snapshot
                    .inodes
                    .iter()
                    .find(|r| r.layer_id == head_id && r.ino == ino)
                    .cloned();
                self.record_shared_row_check(super::catalog::SharedRowCheck::Inode {
                    ino,
                    expected: upper_inode,
                });
                for xname in [ACCESS_XATTR, DEFAULT_XATTR, b"system.brewfs.acl".as_slice()] {
                    let upper_xattr = snapshot
                        .xattrs
                        .iter()
                        .find(|r| r.layer_id == head_id && r.ino == ino && r.name == xname)
                        .cloned();
                    self.record_shared_row_check(super::catalog::SharedRowCheck::Xattr {
                        ino,
                        name: xname.to_vec(),
                        expected: upper_xattr,
                    });
                }
            }
            if let Some((parent, name)) = &dentry {
                let upper_dentry = snapshot
                    .dentries
                    .iter()
                    .find(|r| r.layer_id == head_id && r.parent_ino == *parent && r.name == *name)
                    .cloned();
                self.record_shared_row_check(super::catalog::SharedRowCheck::Dentry {
                    parent_ino: *parent,
                    name: name.clone(),
                    expected: upper_dentry,
                });
            }
        }
        // Retain only bounded topology hints across permission-cache eviction.
        // A stale hint may fetch an unnecessary row but cannot authorize a walk.
        for ino in inodes {
            // File data/permission reads need no topology-cache bookkeeping.
            if !snapshot
                .inodes
                .iter()
                .any(|row| row.ino == ino && row.kind == file_type_code(FileType::Dir))
            {
                continue;
            }
            if let Ok(Some(resolved)) = resolve_inode(&snapshot.layers, &snapshot.inodes, ino)
                && resolved.inode.kind == file_type_code(FileType::Dir)
                && let Some(parent) = resolved.inode.parent_hint
                && parent > 0
            {
                self.directory_hints.insert(ino, parent);
            } else {
                self.directory_hints.invalidate(&ino);
            }
        }
        Ok(snapshot)
    }

    async fn mutation_version(&self) -> Result<MutationVersion, MetaError> {
        self.retain_mutation_version().await
    }

    async fn check_namespace_actor(
        &self,
        expected: &[LayerRecord; 2],
        parent: i64,
        child: Option<i64>,
    ) -> Result<(), MetaError> {
        self.check_namespace_actor_with_parent(expected, parent, child, None)
            .await
    }

    async fn check_namespace_actor_with_parent(
        &self,
        expected: &[LayerRecord; 2],
        parent: i64,
        child: Option<i64>,
        parent_permission: Option<&PermissionInode>,
    ) -> Result<(), MetaError> {
        let Some(actor) = crate::meta::layer::namespace_actor() else {
            return Ok(());
        };
        if actor.uid == 0 {
            return Ok(());
        }
        let mut read_ahead = None;
        let loaded;
        let (directory, access, _, control) = match parent_permission {
            Some(permission) => permission,
            None => {
                loaded = self
                    .permission_inode_for_check(expected, parent, Some(&mut read_ahead))
                    .await?;
                &loaded
            }
        };
        if directory.kind != file_type_code(FileType::Dir) {
            return Err(MetaError::NotDirectory(parent));
        }
        let allowed = Self::inode_allows_actor(
            directory,
            access.as_deref(),
            control.as_deref(),
            actor.uid,
            &actor.groups,
            3,
        )?;
        if !allowed {
            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                libc::EACCES,
            )));
        }
        // Parent search permission is part of this same conditional version,
        // including an ancestor whose ACL changed after the FUSE precheck.
        let root = self.root_ino();
        if parent != root {
            let mut ancestor = directory.parent_hint;
            let mut visited = BTreeSet::from([parent]);
            loop {
                let ino = ancestor
                    .ok_or_else(|| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
                if !visited.insert(ino) {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)));
                }
                let (inode, access, _, control) = self
                    .permission_inode_for_check(expected, ino, Some(&mut read_ahead))
                    .await?;
                if inode.kind != file_type_code(FileType::Dir) {
                    return Err(MetaError::NotDirectory(ino));
                }
                if !Self::inode_allows_actor(
                    &inode,
                    access.as_deref(),
                    control.as_deref(),
                    actor.uid,
                    &actor.groups,
                    1,
                )? {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EACCES,
                    )));
                }
                if ino == root {
                    break;
                }
                ancestor = inode.parent_hint;
            }
        }
        if directory.mode & 0o1000 != 0
            && actor.uid != directory.uid
            && let Some(child) = child
        {
            let (inode, _, _, _) = self
                .permission_inode_for_check(expected, child, None)
                .await?;
            if actor.uid != inode.uid {
                return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                    libc::EPERM,
                )));
            }
        }
        Ok(())
    }

    fn inode_allows_actor(
        inode: &InodeDelta,
        access: Option<&[u8]>,
        control: Option<&[u8]>,
        uid: u32,
        groups: &[u32],
        requested: u32,
    ) -> Result<bool, MetaError> {
        if uid == 0 {
            return Ok(requested & 1 == 0
                || inode.kind == file_type_code(FileType::Dir)
                || inode.mode & 0o111 != 0);
        }
        if let Some(bytes) = access {
            let acl = PosixAcl::decode(bytes)
                .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
            if acl.mode_bits() != inode.mode & 0o777 {
                return Err(MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)));
            }
            return Ok(acl.allows_access(inode.uid, inode.gid, uid, groups, requested));
        }
        if let Some(bytes) = control {
            let entries: Vec<crate::control::protocol::ControlAclEntry> =
                serde_json::from_slice(bytes)
                    .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
            crate::control::protocol::validate_acl_entries(&entries)
                .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
            if let Some(allowed) = crate::meta::posix_acl::control_acl_allows_access(
                &entries, inode.uid, inode.gid, uid, groups, requested,
            ) {
                return Ok(allowed);
            }
        }
        let shift = if uid == inode.uid {
            6
        } else if groups.contains(&inode.gid) {
            3
        } else {
            0
        };
        Ok((inode.mode >> shift) & requested == requested)
    }

    fn cached_permission_for_check(
        &self,
        expected: &[LayerRecord; 2],
        ino: i64,
    ) -> Option<row_cache::Retained<PermissionSnapshot>> {
        if self.lease_validity.is_some()
            && let Some(cache) = self.upper_row_cache()
            && let Some(row_cache::RowValue::Permission(snapshot)) =
                cache.get(&row_cache::RowKey::Permission(ino))
            && snapshot.layers[0].layer_id == expected[0].layer_id
            && snapshot.layers[1].layer_id == expected[1].layer_id
            && self.row_caches_authoritative()
        {
            Some(snapshot)
        } else {
            None
        }
    }

    /// For a read-only permission decision inside a conditional mutation.
    /// While the exclusive lease is proven held, the cached permission rows
    /// of `ino` are exactly the store's (every local commit invalidates the
    /// rows it writes), so they answer the decision without a round trip;
    /// the mutation's own CAS still checks its layer version. Otherwise this
    /// is `permission_inode`. Never use it for rows the commit writes back.
    async fn permission_inode_for_check(
        &self,
        expected: &[LayerRecord; 2],
        ino: i64,
        mut read_ahead: Option<&mut Option<PermissionReadAhead>>,
    ) -> Result<PermissionInode, MetaError> {
        let root = self.root_ino();
        if let Some(slot) = read_ahead.as_deref_mut() {
            if let Some(next) = slot.take_if(|next| next.ino == ino) {
                return next.permission;
            }
            // A rename may invalidate the predicted next parent. Root is the
            // one known endpoint and can be retained until the walk reaches it.
            if slot.as_ref().is_some_and(|next| next.ino != root) {
                *slot = None;
            }
        }
        if let Some(snapshot) = self.cached_permission_for_check(expected, ino) {
            return Self::decode_permission_inode(&snapshot, ino);
        }
        let mut companion = (ino != root && read_ahead.as_ref().is_some_and(|slot| slot.is_none()))
            .then(|| {
                self.directory_hints
                    .get(&ino)
                    .filter(|parent| *parent > 0 && *parent != ino)
                    .unwrap_or(root)
            })
            .filter(|parent| {
                self.cached_permission_for_check(expected, *parent)
                    .is_none()
            });
        let mut inodes = vec![ino];
        inodes.extend(companion);
        let ticket = self.upper_row_cache().map(row_cache::UpperRowCache::ticket);
        let snapshot = match self.permission_snapshot(inodes, None).await {
            // Corrupt/unavailable speculative rows must not fail an otherwise
            // valid operation. Read the required inode alone on this path.
            Err(_) if companion.is_some() => {
                companion = None;
                self.permission_snapshot(vec![ino], None).await?
            }
            result => result?,
        };
        if !self.layers_match_for_mutation(&snapshot.layers, expected) {
            return Err(workspace_to_meta(WorkspaceError::Busy));
        }
        let permission = Self::decode_permission_inode(&snapshot, ino);
        let next = companion.map(|ino| PermissionReadAhead {
            ino,
            permission: Self::decode_permission_inode(&snapshot, ino),
        });
        if self.lease_validity.is_some()
            && let (Some(cache), Some(ticket)) = (self.upper_row_cache(), ticket)
        {
            let snapshot = row_cache::Retained::new(snapshot);
            cache.insert(
                ticket,
                row_cache::RowKey::Permission(ino),
                row_cache::RowValue::Permission(snapshot.clone()),
            );
            if let Some(companion) = companion {
                cache.insert(
                    ticket,
                    row_cache::RowKey::Permission(companion),
                    row_cache::RowValue::Permission(snapshot),
                );
            }
        }
        if let Some(slot) = read_ahead
            && next.is_some()
        {
            *slot = next;
        }
        permission
    }

    async fn permission_inode(
        &self,
        expected: &[LayerRecord; 2],
        ino: i64,
    ) -> Result<
        (
            InodeDelta,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
        ),
        MetaError,
    > {
        if let Some(lower) = self.packed_lower()
            && self.packed_inode_upper_empty(expected, ino).await
            && self.packed_xattr_upper_empty(expected, ino).await
        {
            let snapshot = self
                .merged_packed_permission_snapshot_with_mode(
                    lower,
                    vec![ino],
                    None,
                    Some(expected.clone()),
                )
                .await?;
            if !self.layers_match_for_mutation(&snapshot.layers, expected) {
                return Err(workspace_to_meta(WorkspaceError::Busy));
            }
            return Self::decode_permission_inode(&snapshot, ino);
        }
        let snapshot = self.permission_snapshot(vec![ino], None).await?;
        if !self.layers_match_for_mutation(&snapshot.layers, expected) {
            return Err(workspace_to_meta(WorkspaceError::Busy));
        }
        Self::decode_permission_inode(&snapshot, ino)
    }

    fn decode_permission_inode(
        snapshot: &PermissionSnapshot,
        ino: i64,
    ) -> Result<PermissionInode, MetaError> {
        let inode = resolve_inode(&snapshot.layers, &snapshot.inodes, ino)
            .map_err(workspace_to_meta)?
            .ok_or(MetaError::NotFound(ino))?
            .inode;
        let value = |name: &[u8]| -> Result<Option<Vec<u8>>, MetaError> {
            Ok(resolve_xattr(&snapshot.layers, &snapshot.xattrs, ino, name)
                .map_err(workspace_to_meta)?
                .map(|resolved| resolved.value))
        };
        let access = value(ACCESS_XATTR)?;
        if let Some(bytes) = &access {
            let acl = PosixAcl::decode(bytes)
                .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
            if acl.mode_bits() != inode.mode & 0o777 {
                return Err(MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)));
            }
        }
        Ok((
            inode,
            access,
            value(DEFAULT_XATTR)?,
            value(b"system.brewfs.acl")?,
        ))
    }

    async fn mutate_inode(
        &self,
        expected: &[LayerRecord; 2],
        mut inode: InodeDelta,
        xattrs: Vec<XattrDelta>,
    ) -> Result<InodeDelta, MetaError> {
        let guard = self.guard().await;
        inode.layer_id = guard.expected_head_layer_id;
        inode.sequence = 0;
        self.commit_versioned_mutation(VersionedMutation {
            inodes: vec![inode.clone()],
            xattrs,
            ..VersionedMutation::empty(guard, expected.clone(), self.chunk_size)
        })
        .await
        .map_err(|error| self.mutation_error(error))?;
        self.resolver_cache
            .invalidate_inode(self.view.read().await.workspace_id, inode.ino);
        Ok(inode)
    }

    async fn mutate_data(
        &self,
        expected: &[LayerRecord; 2],
        mut inode: InodeDelta,
        mut extents: Vec<DataExtentDelta>,
        xattrs: Vec<XattrDelta>,
    ) -> Result<InodeDelta, MetaError> {
        let guard = self.guard().await;
        inode.layer_id = guard.expected_head_layer_id;
        inode.sequence = 0;
        for extent in &mut extents {
            extent.layer_id = guard.expected_head_layer_id;
            extent.ino = inode.ino;
            extent.sequence = 0;
        }
        let private_bytes = extents
            .iter()
            .filter_map(|extent| {
                matches!(extent.kind, super::model::ExtentKind::Data { .. })
                    .then_some(extent.length)
            })
            .fold(0u64, u64::saturating_add);
        self.commit_versioned_mutation(VersionedMutation {
            inodes: vec![inode.clone()],
            extents,
            xattrs,
            ..VersionedMutation::empty(guard.clone(), expected.clone(), self.chunk_size)
        })
        .await
        .map_err(|error| self.mutation_error(error))?;
        self.metrics.add_private_bytes_written(private_bytes);
        self.resolver_cache
            .invalidate_inode(guard.workspace_id, inode.ino);
        Ok(inode)
    }

    async fn mutate_data_batch(
        &self,
        expected: &[LayerRecord; 2],
        mut inodes: Vec<InodeDelta>,
        mut extents: Vec<DataExtentDelta>,
    ) -> Result<(), MetaError> {
        let guard = self.guard().await;
        for inode in &mut inodes {
            inode.layer_id = guard.expected_head_layer_id;
            inode.sequence = 0;
        }
        for extent in &mut extents {
            extent.layer_id = guard.expected_head_layer_id;
            extent.sequence = 0;
        }
        let private_bytes = extents
            .iter()
            .filter_map(|extent| {
                matches!(extent.kind, super::model::ExtentKind::Data { .. })
                    .then_some(extent.length)
            })
            .fold(0u64, u64::saturating_add);
        let touched = inodes.iter().map(|inode| inode.ino).collect::<Vec<_>>();
        self.commit_versioned_mutation(VersionedMutation {
            inodes,
            extents,
            ..VersionedMutation::empty(guard.clone(), expected.clone(), self.chunk_size)
        })
        .await
        .map_err(|error| self.mutation_error(error))?;
        self.metrics.add_private_bytes_written(private_bytes);
        for ino in touched {
            self.resolver_cache
                .invalidate_inode(guard.workspace_id, ino);
        }
        Ok(())
    }

    fn mutation_error(&self, error: WorkspaceError) -> MetaError {
        if matches!(error, WorkspaceError::Fenced) {
            self.metrics.record_fenced_write();
        }
        workspace_to_meta(error)
    }

    fn hole_extents(
        &self,
        layer_id: super::ids::LayerId,
        ino: i64,
        start: u64,
        end: u64,
    ) -> Result<Vec<DataExtentDelta>, MetaError> {
        let mut extents = Vec::new();
        let mut cursor = start;
        while cursor < end {
            let chunk_index = cursor / self.chunk_size;
            let logical_offset = cursor % self.chunk_size;
            let length = (end - cursor).min(self.chunk_size - logical_offset);
            extents.push(DataExtentDelta::hole(
                layer_id,
                ino,
                chunk_index,
                logical_offset,
                length,
                0,
            ));
            cursor = cursor
                .checked_add(length)
                .ok_or_else(|| MetaError::Internal("truncate range overflows".into()))?;
        }
        Ok(extents)
    }

    async fn reverse_entries(&self, target: i64) -> Result<Vec<(i64, String, String)>, MetaError> {
        if target == self.root_ino() {
            return Ok(vec![(self.root_ino(), String::new(), "/".into())]);
        }
        let mut found = Vec::new();
        let mut pending = vec![(self.root_ino(), String::new())];
        let mut visited_dirs = BTreeSet::new();
        while let Some((dir, prefix)) = pending.pop() {
            if !visited_dirs.insert(dir) {
                continue;
            }
            if visited_dirs.len() > 1_000_000 {
                return Err(MetaError::Internal(
                    "workspace reverse path scan exceeded safety limit".into(),
                ));
            }
            for entry in self.readdir(dir).await? {
                let path = if prefix.is_empty() {
                    format!("/{}", entry.name)
                } else {
                    format!("{prefix}/{}", entry.name)
                };
                if entry.ino == target {
                    found.push((dir, entry.name.clone(), path.clone()));
                }
                if entry.kind == FileType::Dir {
                    pending.push((entry.ino, path));
                }
            }
        }
        found.sort_by(|left, right| left.2.cmp(&right.2));
        Ok(found)
    }

    fn mode_only_clears_suid_sgid(current_mode: u32, requested_mode: u32) -> bool {
        let current = current_mode & 0o7777;
        let requested = requested_mode & 0o7777;
        let changed = current ^ requested;
        let cleared_suid_sgid = (current & 0o6000) & !(requested & 0o6000);
        let added_suid_sgid = (requested & 0o6000) & !(current & 0o6000);

        (changed & !0o6000) == 0 && added_suid_sgid == 0 && cleared_suid_sgid != 0
    }

    #[allow(clippy::too_many_arguments)]
    async fn set_attr_checked(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
        actor: Option<(u32, &[u32])>,
    ) -> Result<FileAttr, MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for attempt in 0..64 {
            let packed_version = if self.packed_lower().is_some() {
                Some(self.mutation_version().await?)
            } else {
                None
            };
            let result = async {
                let (expected_layers, (mut inode, access, _, control)) =
                    self.retain_inode_mutation(ino, packed_version).await?;
                let mut xattrs = Vec::new();
                let write_handle = crate::meta::layer::setattr_write_handle_authorizes(ino)
                    && req.size.is_some()
                    && req.mode.is_none()
                    && req.uid.is_none()
                    && req.gid.is_none()
                    && req.flags.is_none();
                let mut non_owner_suid_sgid_clear = false;
                if let Some((uid, groups)) = actor
                    && uid != 0
                {
                    let allowed_write = || {
                        Self::inode_allows_actor(
                            &inode,
                            access.as_deref(),
                            control.as_deref(),
                            uid,
                            groups,
                            crate::meta::layer::open_access_mask().unwrap_or(2),
                        )
                    };
                    let user_timestamps = req.atime.is_some()
                        || req.mtime.is_some()
                        || flags
                            .intersects(SetAttrFlags::SET_ATIME_NOW | SetAttrFlags::SET_MTIME_NOW);
                    non_owner_suid_sgid_clear = uid != inode.uid
                        && inode.kind == file_type_code(FileType::File)
                        && req.uid.is_none()
                        && req.gid.is_none()
                        && req.flags.is_none()
                        && !user_timestamps
                        && req
                            .mode
                            .is_some_and(|mode| Self::mode_only_clears_suid_sgid(inode.mode, mode));
                    if non_owner_suid_sgid_clear {
                        if !allowed_write()? {
                            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                                libc::EPERM,
                            )));
                        }
                    } else if (req.mode.is_some() || req.uid.is_some() || req.gid.is_some())
                        && uid != inode.uid
                        || req.uid.is_some_and(|new_uid| new_uid != inode.uid)
                        || req.gid.is_some_and(|new_gid| {
                            new_gid != inode.gid && !groups.contains(&new_gid)
                        })
                    {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::EPERM,
                        )));
                    }
                    if req.size.is_some() && !write_handle && !allowed_write()? {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::EACCES,
                        )));
                    }
                    if user_timestamps
                        && req.size.is_none()
                        && req.mode.is_none()
                        && req.uid.is_none()
                        && req.gid.is_none()
                        && uid != inode.uid
                    {
                        if !req.timestamps_use_write_permission(&flags) {
                            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                                libc::EPERM,
                            )));
                        }
                        if !Self::inode_allows_actor(
                            &inode,
                            access.as_deref(),
                            control.as_deref(),
                            uid,
                            groups,
                            2,
                        )? {
                            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                                libc::EACCES,
                            )));
                        }
                    }
                    // ctime is kernel-derived, never a utimens user value.
                    // Linux chown(-1,-1) may update ctime for a nonowner even
                    // on a read-only inode. atime/mtime authorization is above.
                }
                let old_size = inode.size;
                if let Some(mode) = req.mode {
                    inode.mode = mode & 0o7777;
                    if let Some((uid, groups)) = actor
                        && uid != 0
                        && !non_owner_suid_sgid_clear
                        && !groups.contains(&req.gid.unwrap_or(inode.gid))
                    {
                        inode.mode &= !0o2000;
                    }
                    if let Some(access) = access
                        && !non_owner_suid_sgid_clear
                    {
                        let acl = PosixAcl::decode(&access)
                            .map_err(|_| {
                                MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO))
                            })?
                            .chmod(mode);
                        xattrs.push(XattrDelta {
                            layer_id: expected_layers[0].layer_id,
                            ino,
                            name: ACCESS_XATTR.to_vec(),
                            op: if acl.is_extended() {
                                ValueOp::Put
                            } else {
                                ValueOp::Whiteout
                            },
                            value: acl.is_extended().then(|| acl.encode()),
                            sequence: 0,
                        });
                    }
                }
                if let Some(uid) = req.uid {
                    inode.uid = uid;
                }
                if let Some(gid) = req.gid {
                    inode.gid = gid;
                }
                if let Some(size) = req.size {
                    inode.size = size;
                    if size != old_size {
                        inode.data_version = inode.data_version.saturating_add(1);
                    }
                }
                let timestamp_now = now_ns()?;
                if flags.contains(SetAttrFlags::SET_ATIME_NOW) {
                    inode.atime_ns = timestamp_now;
                } else if let Some(atime) = req.atime {
                    inode.atime_ns = atime;
                }
                if flags.contains(SetAttrFlags::SET_MTIME_NOW) {
                    inode.mtime_ns = timestamp_now;
                } else if let Some(mtime) = req.mtime {
                    inode.mtime_ns = mtime;
                } else if req.size.is_some() {
                    // FUSE truncate/ftruncate can send only the new size.
                    // Keep explicit timestamps authoritative for combined SETATTRs.
                    inode.mtime_ns = timestamp_now;
                }
                if let Some(ctime) = req.ctime {
                    inode.ctime_ns = ctime;
                } else {
                    inode.ctime_ns = now_ns()?;
                }
                // chown clears privilege bits even for unchanged explicit IDs
                // and root. Mandatory-locking SGID (no group execute) survives.
                if (req.uid.is_some() || req.gid.is_some())
                    && inode.kind != file_type_code(FileType::Dir)
                {
                    inode.mode &= !0o4000;
                    if inode.mode & 0o010 != 0 {
                        inode.mode &= !0o2000;
                    }
                }
                if flags.contains(SetAttrFlags::CLEAR_SUID) {
                    inode.mode &= !0o4000;
                }
                if flags.contains(SetAttrFlags::CLEAR_SGID) {
                    inode.mode &= !0o2000;
                }
                let inode = if inode.size != old_size {
                    let extents = if inode.size < old_size {
                        self.hole_extents(inode.layer_id, ino, inode.size, old_size)?
                    } else {
                        Vec::new()
                    };
                    self.mutate_data(&expected_layers, inode, extents, xattrs)
                        .await?
                } else {
                    self.mutate_inode(&expected_layers, inode, xattrs).await?
                };
                file_attr(&inode)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    if self.packed_lower().is_none() {
                        self.wait_native_mutation_retry(attempt).await;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    #[allow(clippy::too_many_arguments)]
    async fn create_entry(
        &self,
        parent: i64,
        name: String,
        kind: FileType,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
        symlink_target: Option<Vec<u8>>,
    ) -> Result<(i64, FileAttr), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_name(&name)?;
                // A writeback template must come from this exact mutation
                // version, never the lease-cached permission decision. Reuse
                // that fresh snapshot for authorization too.
                let parent_permission = self.permission_inode(&expected_layers, parent).await?;
                self.check_namespace_actor_with_parent(
                    &expected_layers,
                    parent,
                    None,
                    Some(&parent_permission),
                )
                .await?;
                let (mut parent_inode, _, parent_default, _) = parent_permission;
                let mut creation_mode = mode & 0o7777;
                let request_actor = crate::meta::layer::namespace_actor();
                let creation_uid = request_actor.as_ref().map_or(uid, |actor| actor.uid);
                let mut creation_gid = request_actor.as_ref().map_or(gid, |actor| actor.gid);
                let mut inherited = None;
                if kind != FileType::Symlink {
                    if let Some(bytes) = &parent_default {
                        let default = PosixAcl::decode(bytes).map_err(|_| {
                            MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO))
                        })?;
                        let access = default.inherited_access(mode);
                        creation_mode = (creation_mode & !0o777) | access.mode_bits();
                        if access.is_extended() {
                            inherited = Some(access.encode());
                        }
                    } else {
                        creation_mode &= !(umask & 0o777);
                    }
                }
                if parent_inode.mode & 0o2000 != 0 {
                    creation_gid = parent_inode.gid;
                    if kind == FileType::Dir {
                        creation_mode |= 0o2000;
                    }
                }
                if let Some(actor) = &request_actor
                    && actor.uid != 0
                    && kind != FileType::Dir
                    && !actor.groups.contains(&creation_gid)
                {
                    creation_mode &= !0o2000;
                }
                if file_type_from_code(parent_inode.kind)? != FileType::Dir {
                    return Err(MetaError::NotDirectory(parent));
                }
                if self
                    .resolve_dentry_entry(parent, name.as_bytes())
                    .await?
                    .is_some()
                {
                    return Err(MetaError::AlreadyExists {
                        parent,
                        name: name.clone(),
                    });
                }

                let ino = self
                    .store
                    .allocate_id("inode")
                    .await
                    .map_err(|error| self.mutation_error(error))?;
                let guard = self.guard().await;
                let now = now_ns()?;
                let inode = InodeDelta {
                    layer_id: guard.expected_head_layer_id,
                    ino,
                    state: InodeState::Present,
                    kind: file_type_code(kind),
                    size: symlink_target
                        .as_ref()
                        .map_or(0, |target| target.len() as u64),
                    mode: creation_mode,
                    uid: creation_uid,
                    gid: creation_gid,
                    rdev,
                    nlink: if kind == FileType::Dir { 2 } else { 1 },
                    atime_ns: now,
                    mtime_ns: now,
                    ctime_ns: now,
                    symlink_target: symlink_target.clone(),
                    parent_hint: Some(parent),
                    data_version: 1,
                    sequence: 0,
                };
                parent_inode.layer_id = guard.expected_head_layer_id;
                parent_inode.mtime_ns = now;
                parent_inode.ctime_ns = now;
                parent_inode.sequence = 0;
                if kind == FileType::Dir {
                    parent_inode.nlink = parent_inode.nlink.checked_add(1).ok_or_else(|| {
                        MetaError::Internal("parent directory link count overflow".into())
                    })?;
                }
                let mut xattrs = Vec::new();
                for (name, value) in [
                    (ACCESS_XATTR, inherited),
                    (
                        DEFAULT_XATTR,
                        if kind == FileType::Dir {
                            parent_default
                        } else {
                            None
                        },
                    ),
                ] {
                    if let Some(value) = value {
                        xattrs.push(XattrDelta {
                            layer_id: inode.layer_id,
                            ino,
                            name: name.to_vec(),
                            op: ValueOp::Put,
                            value: Some(value),
                            sequence: 0,
                        });
                    }
                }
                self.commit_created_mutation(
                    VersionedMutation {
                        expected_layers: expected_layers.clone(),
                        xattrs,
                        acls: Vec::new(),
                        extents: Vec::new(),
                        chunk_size: self.chunk_size,
                        guard,
                        dentries: vec![DentryDelta::put(
                            inode.layer_id,
                            parent,
                            name.as_bytes().to_vec(),
                            ino,
                            inode.kind,
                            0,
                        )],
                        inodes: vec![inode.clone(), parent_inode],
                    },
                    ino,
                )
                .await
                .map_err(workspace_to_meta)?;
                self.seed_created_paths(parent, &name, ino);
                Ok((ino, file_attr(&inode)?))
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn remove_entry(
        &self,
        parent: i64,
        name: &str,
        directory: bool,
    ) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_name(name)?;
                let entry = self
                    .resolve_dentry_entry(parent, name.as_bytes())
                    .await?
                    .ok_or(MetaError::NotFound(parent))?;
                self.check_namespace_actor(&expected_layers, parent, Some(entry.ino))
                    .await?;
                let mut inode = self
                    .resolve_inode_delta(entry.ino)
                    .await?
                    .ok_or(MetaError::NotFound(entry.ino))?;
                let kind = file_type_from_code(inode.kind)?;
                if directory && kind != FileType::Dir {
                    return Err(MetaError::NotDirectory(entry.ino));
                }
                if !directory && kind == FileType::Dir {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EISDIR,
                    )));
                }
                if directory && !self.directory_is_empty(entry.ino).await? {
                    return Err(MetaError::DirectoryNotEmpty(entry.ino));
                }
                let mut parent_inode = self
                    .resolve_inode_delta(parent)
                    .await?
                    .ok_or(MetaError::ParentNotFound(parent))?;
                let guard = self.guard().await;
                let now = now_ns()?;
                parent_inode.layer_id = guard.expected_head_layer_id;
                parent_inode.mtime_ns = now;
                parent_inode.ctime_ns = now;
                parent_inode.sequence = 0;
                if directory {
                    parent_inode.nlink = parent_inode.nlink.checked_sub(1).ok_or_else(|| {
                        MetaError::Internal("parent directory link count underflow".into())
                    })?;
                }
                inode.layer_id = guard.expected_head_layer_id;
                inode.ctime_ns = now;
                inode.sequence = 0;
                if directory {
                    inode.state = InodeState::Deleted;
                    inode.nlink = 0;
                } else {
                    inode.nlink = inode
                        .nlink
                        .checked_sub(1)
                        .ok_or_else(|| MetaError::Internal("inode link count underflow".into()))?;
                    if inode.nlink == 0 && !self.open_counts.contains_key(&entry.ino) {
                        inode.state = InodeState::Deleted;
                    }
                }
                self.commit_namespace_mutation(
                    VersionedMutation {
                        expected_layers: expected_layers.clone(),
                        xattrs: Vec::new(),
                        acls: Vec::new(),
                        extents: Vec::new(),
                        chunk_size: self.chunk_size,
                        guard,
                        dentries: vec![DentryDelta::whiteout(
                            parent_inode.layer_id,
                            parent,
                            name.as_bytes().to_vec(),
                            0,
                        )],
                        inodes: vec![inode, parent_inode],
                    },
                    (!directory).then(|| vec![entry.ino]),
                )
                .await
                .map_err(workspace_to_meta)?;
                Ok(())
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }
}

#[async_trait]
impl<W: WorkspaceStore + 'static> MetaLayer for WorkspaceMetaLayer<W> {
    async fn kernel_metadata_cache_deadline(
        &self,
        ttl: std::time::Duration,
    ) -> Result<Option<std::time::Instant>, MetaError> {
        self.kernel_cache_deadline(ttl).await
    }
    fn reserve_memory(
        &self,
        kind: crate::meta::layer::MetadataMemoryKind,
        bytes: u64,
    ) -> Result<Option<crate::meta::layer::MetadataMemoryGuard>, MetaError> {
        match self.packed_lower() {
            Some(lower) => lower.metadata.reserve_memory(kind, bytes),
            None => Ok(None),
        }
    }

    async fn update_posix_acl(
        &self,
        ino: i64,
        name: &str,
        value: Option<&[u8]>,
        uid: u32,
        groups: &[u32],
    ) -> Result<(), MetaError> {
        self.update_posix_acl_with_flags(ino, name, value, 0, uid, groups)
            .await
    }

    async fn update_posix_acl_with_flags(
        &self,
        ino: i64,
        name: &str,
        value: Option<&[u8]>,
        flags: u32,
        uid: u32,
        groups: &[u32],
    ) -> Result<(), MetaError> {
        if name.as_bytes() != ACCESS_XATTR && name.as_bytes() != DEFAULT_XATTR {
            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                libc::EINVAL,
            )));
        }
        if flags & !(libc::XATTR_CREATE as u32 | libc::XATTR_REPLACE as u32) != 0
            || flags & libc::XATTR_CREATE as u32 != 0 && flags & libc::XATTR_REPLACE as u32 != 0
        {
            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                libc::EINVAL,
            )));
        }
        let acl = match value {
            None | Some([]) => None,
            Some(bytes) if bytes == 2u32.to_le_bytes() => None,
            Some(bytes) => Some(
                PosixAcl::decode(bytes)
                    .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EINVAL)))?,
            ),
        };
        let _local_gate = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected = self.mutation_version().await?;
            let result = async {
                let (mut inode, access, default, _) = self.permission_inode(&expected, ino).await?;
                if inode.kind == file_type_code(FileType::Symlink) {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EOPNOTSUPP,
                    )));
                }
                if uid != 0 && uid != inode.uid {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EPERM,
                    )));
                }
                let existing = if name.as_bytes() == ACCESS_XATTR {
                    access.is_some()
                } else {
                    default.is_some()
                };
                if flags & libc::XATTR_CREATE as u32 != 0 && existing {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EEXIST,
                    )));
                }
                if flags & libc::XATTR_REPLACE as u32 != 0 && !existing {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::ENODATA,
                    )));
                }
                if name.as_bytes() == DEFAULT_XATTR
                    && acl.is_some()
                    && inode.kind != file_type_code(FileType::Dir)
                {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EACCES,
                    )));
                }
                let mut stored = acl.as_ref().map(PosixAcl::encode);
                if name.as_bytes() == ACCESS_XATTR
                    && let Some(acl) = &acl
                {
                    inode.mode = (inode.mode & !0o777) | acl.mode_bits();
                    if uid != 0 && !groups.contains(&inode.gid) {
                        inode.mode &= !0o2000;
                    }
                    if !acl.is_extended() {
                        stored = None;
                    }
                }
                inode.ctime_ns = now_ns()?;
                let xattr = XattrDelta {
                    layer_id: expected[0].layer_id,
                    ino,
                    name: name.as_bytes().to_vec(),
                    op: if stored.is_some() {
                        ValueOp::Put
                    } else {
                        ValueOp::Whiteout
                    },
                    value: stored,
                    sequence: 0,
                };
                self.mutate_inode(&expected, inode, vec![xattr])
                    .await
                    .map(|_| ())
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    fn permission_snapshot_answers_access(&self) -> bool {
        self.packed_lower().is_some()
            && self.posix_acl_capability() == PosixAclCapability::ReadWrite
    }

    fn kernel_timestamp_permissions_authoritative(&self) -> bool {
        self.lease_validity
            .as_ref()
            .is_some_and(|validity| validity.authoritative())
    }

    fn posix_acl_capability(&self) -> PosixAclCapability {
        if self.store.supports_versioned_permissions()
            && (self.packed_lower().is_none() || self.store.supports_packed_permissions())
        {
            PosixAclCapability::ReadWrite
        } else {
            PosixAclCapability::Unsupported
        }
    }

    async fn inode_permissions(&self, ino: i64) -> Result<Option<InodePermissions>, MetaError> {
        // Read-only access decision: may use the cached snapshot. Mutations
        // take their own fresh permission snapshot and CAS on its layers.
        let cache = self.upper_row_cache();
        let key = row_cache::RowKey::Permission(ino);
        let snapshot = match cache.and_then(|cache| cache.get(&key)) {
            Some(row_cache::RowValue::Permission(snapshot)) => snapshot,
            _ => {
                let ticket = cache.map(row_cache::UpperRowCache::ticket);
                let snapshot =
                    row_cache::Retained::new(self.permission_snapshot(vec![ino], None).await?);
                if let (Some(cache), Some(ticket)) = (cache, ticket) {
                    cache.insert(
                        ticket,
                        key,
                        row_cache::RowValue::Permission(snapshot.clone()),
                    );
                }
                snapshot
            }
        };
        let Some(inode) =
            resolve_inode(&snapshot.layers, &snapshot.inodes, ino).map_err(workspace_to_meta)?
        else {
            return Ok(None);
        };
        let value = |name: &[u8]| -> Result<Option<Vec<u8>>, MetaError> {
            Ok(resolve_xattr(&snapshot.layers, &snapshot.xattrs, ino, name)
                .map_err(workspace_to_meta)?
                .map(|resolved| resolved.value))
        };
        let attr = file_attr(&inode.inode)?;
        let access_acl = value(ACCESS_XATTR)?;
        if let Some(bytes) = &access_acl {
            let acl = PosixAcl::decode(bytes)
                .map_err(|_| MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)))?;
            if acl.mode_bits() != attr.mode & 0o777 {
                return Err(MetaError::Io(std::io::Error::from_raw_os_error(libc::EIO)));
            }
        }
        Ok(Some(InodePermissions {
            attr,
            access_acl,
            control_acl: value(b"system.brewfs.acl")?,
        }))
    }

    async fn create_node_with_umask(
        &self,
        parent: i64,
        name: String,
        kind: FileType,
        mode: u32,
        umask: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<CreateEntryResult, MetaError> {
        let (ino, attr) = self
            .create_entry(parent, name, kind, mode, umask, uid, gid, rdev, None)
            .await?;
        Ok(CreateEntryResult {
            ino,
            attr: Some(attr),
        })
    }

    fn name(&self) -> &'static str {
        "workspace"
    }

    fn root_ino(&self) -> i64 {
        self.root_ino.load(Ordering::Acquire)
    }

    fn chroot(&self, inode: i64) {
        self.root_ino.store(inode, Ordering::Release);
    }

    async fn initialize(&self) -> Result<(), MetaError> {
        self.store
            .capabilities()
            .validate_for_v1_mount()
            .map_err(workspace_to_meta)?;
        let header = self
            .store
            .load_volume_header()
            .await
            .map_err(workspace_to_meta)?
            .ok_or_else(|| MetaError::Internal("workspace volume marker is missing".into()))?;
        if header.volume_format != "workspace" {
            return Err(MetaError::NotSupported(header.volume_format));
        }
        self.chain().await?;
        if let Some(lower) = self.packed_lower() {
            let chain = self.chain().await?;
            if lower.binding.base_layer_id != chain[1].layer_id
                || lower.metadata.root_ino() != self.root_ino()
            {
                return Err(MetaError::Internal(
                    "packed binding base/root mismatch".into(),
                ));
            }
            if lower.binding.binding_version == 1
                && !self.packed_base_proven_root_only(&chain[1])
                && let Some(highest_inode) = lower.highest_inode
                && self
                    .store
                    .sealed_layer_packed_range_untouched(chain[1].layer_id, highest_inode)
                    .await
                    .map_err(workspace_to_meta)?
            {
                self.upper_touched.arm_hybrid_base(
                    &chain[0],
                    &chain[1],
                    self.head_layer_touched
                        .load(std::sync::atomic::Ordering::SeqCst),
                );
            }
            if !self.packed_untouched_paths.is_empty() {
                let mut cover_all = false;
                let mut roots = Vec::new();
                for raw in &self.packed_untouched_paths {
                    let trimmed = raw.trim().trim_end_matches('/');
                    if trimmed.is_empty() || trimmed == "/" {
                        cover_all = true;
                        break;
                    }
                    let mut cur = self.root_ino();
                    let mut found = true;
                    for comp in trimmed
                        .trim_start_matches('/')
                        .split('/')
                        .filter(|s| !s.is_empty())
                    {
                        match lower
                            .metadata
                            .lookup_with_attr_bytes(cur, comp.as_bytes())
                            .await?
                        {
                            Some((child, _)) => cur = child,
                            None => {
                                found = false;
                                break;
                            }
                        }
                    }
                    if found {
                        roots.push(cur);
                    }
                }
                if !cover_all {
                    self.upper_touched.configure_scoped_roots(roots);
                }
            }
        }
        Ok(())
    }

    async fn stat_fs(&self) -> Result<StatFsSnapshot, MetaError> {
        // A correct effective-view count would require enumerating both layers
        // while blocking mutations. That O(N) scan is forbidden on the hot
        // `statfs` path and becomes unbounded for large workspaces. Report the
        // limitation explicitly until usage counters are persisted and updated
        // atomically with workspace mutations.
        Err(MetaError::NotSupported(
            "workspace statfs requires persistent usage counters".into(),
        ))
    }

    async fn stat(&self, ino: i64) -> Result<Option<FileAttr>, MetaError> {
        let fence = self.packed_metadata_fence().await?;
        let result = match self.resolve_inode_delta_state(ino).await? {
            Resolution::Present(inode) => file_attr(&inode).map(Some),
            Resolution::Masked => Ok(None),
            Resolution::Absent => {
                let Some(lower) = self.packed_lower() else {
                    return Ok(None);
                };
                if lower.budget.state().closed {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::ENOMEM,
                    )));
                }
                let attr = if ino == self.root_ino() {
                    lower.metadata.stat_fresh(ino).await?
                } else {
                    lower.inode_hot(ino).await?.map(|hot| hot.attr.clone())
                };
                Ok(attr)
            }
        };
        if result.is_ok() {
            self.validate_packed_metadata_fence(fence).await?;
        }
        result
    }

    async fn stat_fresh(&self, ino: i64) -> Result<Option<FileAttr>, MetaError> {
        self.stat(ino).await
    }

    fn shared_multi_mount(&self) -> bool {
        self.mount_mode.is_shared()
    }

    async fn open_stamp(&self, ino: i64) -> Result<Option<(FileAttr, Option<u64>)>, MetaError> {
        let fence = self.packed_metadata_fence().await?;
        let result = match self.resolve_inode_delta_state(ino).await? {
            Resolution::Present(inode) => {
                let data_version = inode.data_version;
                Ok(Some((file_attr(&inode)?, Some(data_version))))
            }
            Resolution::Masked => Ok(None),
            Resolution::Absent => {
                let Some(lower) = self.packed_lower() else {
                    return Ok(None);
                };
                if lower.budget.state().closed {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::ENOMEM,
                    )));
                }
                let attr = if ino == self.root_ino() {
                    lower.metadata.stat_fresh(ino).await?
                } else {
                    lower.inode_hot(ino).await?.map(|hot| hot.attr.clone())
                };
                Ok(attr.map(|attr| (attr, Some(0))))
            }
        };
        if result.is_ok() {
            self.validate_packed_metadata_fence(fence).await?;
        }
        result
    }

    async fn record_open(
        &self,
        ino: i64,
        _attr: FileAttr,
        _read: bool,
        _write: bool,
        _append: bool,
    ) -> Result<(), MetaError> {
        let _mutation_guard =
            crate::observe_hot_path!(PermissionGate, self.mutation_gate.lock().await);
        let actor = crate::meta::layer::namespace_actor();
        let created = actor.is_some() && crate::meta::layer::take_created_inode_open_authority(ino);
        // A frozen-base read-only open changes no state, so it does not pay
        // an empty authenticated CAS; later write opens still do.
        // The creator's own first open of an inode its create just committed
        // (frozen mode) needs no second authenticated CAS: the create commit
        // already authenticated binding, head, lease and writer authority at
        // the same head version, and this mount is the only upper writer.
        // Any later writable open still commits one.
        let open_commits = self
            .packed_lower()
            .is_some_and(|_| (_write || _append) && !created);
        for _ in 0..64 {
            let prepared = async {
                let version = if self.packed_lower().is_some() && open_commits {
                    Some(self.mutation_version().await?)
                } else {
                    None
                };
                let snapshot = match &version {
                    // A commit follows: it CASes this exact head version.
                    Some(version) => {
                        let snapshot = if let Some(lower) = self.packed_lower()
                            && self.packed_inode_upper_empty(&**version, ino).await
                            && self.packed_xattr_upper_empty(&**version, ino).await
                        {
                            self.merged_packed_permission_snapshot_with_mode(
                                lower,
                                vec![ino],
                                None,
                                Some((**version).clone()),
                            )
                            .await?
                        } else {
                            self.permission_snapshot(vec![ino], None).await?
                        };
                        row_cache::Retained::new(snapshot)
                    }
                    // Decision only (no commit): the lease-bound cache.
                    None => crate::observe_hot_path!(
                        PermissionSnapshot,
                        self.cached_permission_snapshot(ino).await
                    )?,
                };
                Ok::<_, MetaError>((version, snapshot))
            }
            .await;
            let (version, snapshot) = match prepared {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                result => result?,
            };
            if let Some(version) = &version
                && !self.layers_match_for_mutation(&snapshot.layers, version)
            {
                tokio::task::yield_now().await;
                continue;
            }
            let (inode, access, _, control) = crate::observe_hot_path!(
                PermissionDecode,
                Self::decode_permission_inode(&snapshot, ino)
            )?;
            if let Some(actor) = &actor
                && !created
            {
                let requested = crate::meta::layer::open_access_mask()
                    .unwrap_or(if _read { 4 } else { 0 } | if _write || _append { 2 } else { 0 });
                if !Self::inode_allows_actor(
                    &inode,
                    access.as_deref(),
                    control.as_deref(),
                    actor.uid,
                    &actor.groups,
                    requested,
                )? {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EACCES,
                    )));
                }
            }
            if open_commits {
                match self
                    .commit_versioned_mutation(VersionedMutation::empty(
                        self.guard().await,
                        snapshot.layers.clone(),
                        self.chunk_size,
                    ))
                    .await
                {
                    Err(WorkspaceError::Busy) => {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    result => {
                        result.map_err(workspace_to_meta)?;
                    }
                }
            }
            if inode.nlink == 0 {
                self.open_unlinked_inodes.insert(ino);
            }
            self.open_counts
                .entry(ino)
                .and_modify(|count| *count = count.saturating_add(1))
                .or_insert(1);
            return Ok(());
        }
        Err(workspace_to_meta(WorkspaceError::Busy))
    }

    async fn record_close(&self, ino: i64) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        let remove = if let Some(mut count) = self.open_counts.get_mut(&ino) {
            *count = count.saturating_sub(1);
            *count == 0
        } else {
            false
        };
        if remove {
            self.open_counts.remove(&ino);
        }
        if !remove {
            return Ok(());
        }
        if self.lease_validity.is_some()
            && self.row_caches_authoritative()
            && !self.open_unlinked_inodes.contains(&ino)
        {
            return Ok(());
        }
        // Only an unlinked inode needs the orphan-removal commit. The common
        // close of a linked file skips the mutation version entirely; the
        // loop below re-reads the inode under a fresh version before writing.
        let chain = self.chain().await?;
        let head_empty = chain
            .first()
            .is_some_and(|head| self.head_layer_proven_empty(head))
            || self.packed_inode_upper_empty(&chain, ino).await;
        let remove = !head_empty
            && self
                .resolve_inode_delta(ino)
                .await?
                .is_some_and(|inode| inode.nlink == 0);
        if remove {
            for attempt in 0..64 {
                let expected_layers = self.mutation_version().await?;
                let Some(mut inode) = self.resolve_inode_delta(ino).await? else {
                    break;
                };
                if inode.nlink != 0 {
                    break;
                }
                inode.state = InodeState::Deleted;
                inode.ctime_ns = now_ns()?;
                match self.mutate_inode(&expected_layers, inode, Vec::new()).await {
                    Err(MetaError::Io(ref error))
                        if error.raw_os_error() == Some(libc::EBUSY) && attempt < 63 =>
                    {
                        tokio::task::yield_now().await;
                    }
                    result => {
                        result?;
                        break;
                    }
                }
            }
        }
        self.open_unlinked_inodes.remove(&ino);
        Ok(())
    }

    async fn lookup(&self, parent: i64, name: &str) -> Result<Option<i64>, MetaError> {
        validate_name(name)?;
        Ok(self
            .resolve_dentry_entry(parent, name.as_bytes())
            .await?
            .map(|entry| entry.ino))
    }

    async fn lookup_with_attr(
        &self,
        parent: i64,
        name: &str,
    ) -> Result<Option<(i64, FileAttr)>, MetaError> {
        self.lookup_with_attr_bytes(parent, name.as_bytes()).await
    }

    async fn lookup_with_attr_bytes(
        &self,
        parent: i64,
        name: &[u8],
    ) -> Result<Option<(i64, FileAttr)>, MetaError> {
        validate_name_bytes(name)?;
        let fence = self.packed_metadata_fence().await?;
        if let Some(lower) = self.packed_lower() {
            let chain = self.chain().await?;
            if self.packed_dir_upper_empty(&chain, parent).await {
                let entry = lower.metadata.lookup_with_attr_bytes(parent, name).await?;
                if self.packed_dir_upper_empty(&chain, parent).await {
                    let result = match entry {
                        Some((ino, attr)) => {
                            if self.packed_inode_upper_empty(&chain, ino).await {
                                Some((ino, attr))
                            } else {
                                self.stat(ino).await?.map(|attr| (ino, attr))
                            }
                        }
                        None => None,
                    };
                    self.validate_packed_metadata_fence(fence).await?;
                    return Ok(result);
                }
            }
        }
        let result = match self.resolve_dentry_for_lookup(parent, name, true).await? {
            Some(entry) => {
                let attr = if self
                    .packed_lower()
                    .is_none_or(|lower| !lower.ino_can_exist(entry.ino))
                    && entry.entry_type == file_type_code(FileType::File)
                    && self.store.single_request_permission_snapshot()
                {
                    self.resolve_inode_rows(entry.ino, true)
                        .await?
                        .into_option()
                        .as_ref()
                        .map(file_attr)
                        .transpose()?
                } else {
                    self.stat(entry.ino).await?
                }
                .ok_or(MetaError::NotFound(entry.ino))?;
                Some((entry.ino, attr))
            }
            None => None,
        };
        self.validate_packed_metadata_fence(fence).await?;
        Ok(result)
    }

    async fn lookup_path(&self, path: &str) -> Result<Option<(i64, FileType)>, MetaError> {
        if !path.starts_with('/') {
            return Err(MetaError::InvalidPath(path.into()));
        }
        let mut ino = self.root_ino();
        if path == "/" {
            let attr = self.stat(ino).await?.ok_or(MetaError::NotFound(ino))?;
            return Ok(Some((ino, attr.kind)));
        }
        for component in path.split('/').filter(|part| !part.is_empty()) {
            ino = match self.lookup(ino, component).await? {
                Some(ino) => ino,
                None => return Ok(None),
            };
        }
        let attr = self.stat(ino).await?.ok_or(MetaError::NotFound(ino))?;
        Ok(Some((ino, attr.kind)))
    }

    async fn readdir(&self, ino: i64) -> Result<Vec<DirEntry>, MetaError> {
        if self.packed_lower().is_some() {
            return Err(MetaError::NotSupported(
                "packed workspace requires bounded raw-name directory mask merge".into(),
            ));
        }
        let attr = self.stat(ino).await?.ok_or(MetaError::NotFound(ino))?;
        if attr.kind != FileType::Dir {
            return Err(MetaError::NotDirectory(ino));
        }
        let chain = self.chain().await?;
        let directory_key = match chain.as_slice() {
            [head, base] => Some((
                [head.layer_id, base.layer_id],
                row_cache::RowKey::Directory([head.layer_id, base.layer_id], ino),
            )),
            _ => None,
        };
        let cache = self.upper_row_cache();
        let (rows, admission) = match (cache, directory_key) {
            (Some(cache), Some((_, ref key))) => match cache.get(key) {
                Some(row_cache::RowValue::Dentry(rows)) => (rows, None),
                _ => {
                    let ticket = cache.ticket();
                    let head_empty = chain.len() == 2 && self.head_layer_proven_empty(&chain[0]);
                    let mut rows = self
                        .store
                        .get_dentry_deltas(DentryQuery {
                            layer_ids: if head_empty {
                                vec![chain[1].layer_id]
                            } else {
                                chain.iter().map(|layer| layer.layer_id).collect()
                            },
                            parent_ino: ino,
                            name: None,
                        })
                        .await
                        .map_err(workspace_to_meta)?;
                    if head_empty && !self.head_layer_proven_empty(&chain[0]) {
                        rows = self
                            .store
                            .get_dentry_deltas(DentryQuery {
                                layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                                parent_ino: ino,
                                name: None,
                            })
                            .await
                            .map_err(workspace_to_meta)?;
                    }
                    (
                        row_cache::Retained::new(rows),
                        Some((cache, ticket, key.clone())),
                    )
                }
            },
            _ => {
                let rows = self
                    .store
                    .get_dentry_deltas(DentryQuery {
                        layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                        parent_ino: ino,
                        name: None,
                    })
                    .await
                    .map_err(workspace_to_meta)?;
                (row_cache::Retained::new(rows), None)
            }
        };
        let entries = resolve_directory(&chain, &rows, ino)
            .map_err(workspace_to_meta)?
            .into_iter()
            .map(|entry| {
                Ok(DirEntry {
                    name: String::from_utf8(entry.name).map_err(|_| MetaError::InvalidFilename)?,
                    ino: entry.ino,
                    kind: file_type_from_code(entry.entry_type)?,
                })
            })
            .collect::<Result<Vec<_>, MetaError>>()?;
        if let Some((cache, ticket, key)) = admission {
            cache.insert(ticket, key, row_cache::RowValue::Dentry(rows));
        }
        Ok(entries)
    }

    async fn opendir(&self, ino: i64) -> Result<DirHandle, MetaError> {
        if self.packed_lower().is_some() {
            return self.packed_opendir(ino).await;
        }
        let attr = self.stat(ino).await?.ok_or(MetaError::NotFound(ino))?;
        if attr.kind != FileType::Dir {
            return Err(MetaError::NotDirectory(ino));
        }
        Ok(DirHandle::new(ino, self.readdir(ino).await?).with_attr(attr))
    }

    async fn mkdir(&self, parent: i64, name: String) -> Result<i64, MetaError> {
        self.create_entry(parent, name, FileType::Dir, 0o755, 0, 0, 0, 0, None)
            .await
            .map(|result| result.0)
    }

    async fn rmdir(&self, parent: i64, name: &str) -> Result<(), MetaError> {
        self.remove_entry(parent, name, true).await
    }

    async fn create_file(&self, parent: i64, name: String) -> Result<i64, MetaError> {
        self.create_entry(parent, name, FileType::File, 0o644, 0, 0, 0, 0, None)
            .await
            .map(|result| result.0)
    }

    async fn create_file_with_attr(
        &self,
        parent: i64,
        name: String,
    ) -> Result<CreateEntryResult, MetaError> {
        let (ino, attr) = self
            .create_entry(parent, name, FileType::File, 0o644, 0, 0, 0, 0, None)
            .await?;
        Ok(CreateEntryResult {
            ino,
            attr: Some(attr),
        })
    }

    async fn create_node(
        &self,
        parent: i64,
        name: String,
        kind: FileType,
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<i64, MetaError> {
        self.create_entry(parent, name, kind, mode, 0, uid, gid, rdev, None)
            .await
            .map(|result| result.0)
    }

    async fn create_node_with_attr(
        &self,
        parent: i64,
        name: String,
        kind: FileType,
        mode: u32,
        uid: u32,
        gid: u32,
        rdev: u32,
    ) -> Result<CreateEntryResult, MetaError> {
        let (ino, attr) = self
            .create_entry(parent, name, kind, mode, 0, uid, gid, rdev, None)
            .await?;
        Ok(CreateEntryResult {
            ino,
            attr: Some(attr),
        })
    }

    async fn link(&self, ino: i64, parent: i64, name: &str) -> Result<FileAttr, MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_name(name)?;
                self.check_namespace_actor(&expected_layers, parent, None)
                    .await?;
                if self.lookup(parent, name).await?.is_some() {
                    return Err(MetaError::AlreadyExists {
                        parent,
                        name: name.into(),
                    });
                }
                let mut inode = self
                    .resolve_inode_delta(ino)
                    .await?
                    .ok_or(MetaError::NotFound(ino))?;
                if file_type_from_code(inode.kind)? == FileType::Dir {
                    return Err(MetaError::NotSupported("hard links to directories".into()));
                }
                let mut parent_inode = self
                    .resolve_inode_delta(parent)
                    .await?
                    .ok_or(MetaError::ParentNotFound(parent))?;
                if file_type_from_code(parent_inode.kind)? != FileType::Dir {
                    return Err(MetaError::NotDirectory(parent));
                }
                let guard = self.guard().await;
                let now = now_ns()?;
                inode.layer_id = guard.expected_head_layer_id;
                inode.nlink = inode
                    .nlink
                    .checked_add(1)
                    .ok_or_else(|| MetaError::Internal("inode link count overflow".into()))?;
                inode.ctime_ns = now;
                inode.sequence = 0;
                parent_inode.layer_id = guard.expected_head_layer_id;
                parent_inode.mtime_ns = now;
                parent_inode.ctime_ns = now;
                parent_inode.sequence = 0;
                self.commit_namespace_mutation(
                    VersionedMutation {
                        expected_layers: expected_layers.clone(),
                        xattrs: Vec::new(),
                        acls: Vec::new(),
                        extents: Vec::new(),
                        chunk_size: self.chunk_size,
                        guard,
                        dentries: vec![DentryDelta::put(
                            inode.layer_id,
                            parent,
                            name.as_bytes().to_vec(),
                            ino,
                            inode.kind,
                            0,
                        )],
                        inodes: vec![inode.clone(), parent_inode],
                    },
                    Some(vec![ino]),
                )
                .await
                .map_err(workspace_to_meta)?;
                file_attr(&inode)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn symlink(
        &self,
        parent: i64,
        name: &str,
        target: &str,
    ) -> Result<(i64, FileAttr), MetaError> {
        self.create_entry(
            parent,
            name.into(),
            FileType::Symlink,
            0o777,
            0,
            0,
            0,
            0,
            Some(target.as_bytes().to_vec()),
        )
        .await
    }

    async fn unlink(&self, parent: i64, name: &str) -> Result<(), MetaError> {
        self.remove_entry(parent, name, false).await
    }

    async fn rename(
        &self,
        old_parent: i64,
        old_name: &str,
        new_parent: i64,
        new_name: String,
    ) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_name(old_name)?;
                validate_name(&new_name)?;
                if old_parent == new_parent && old_name == new_name {
                    return Ok(());
                }
                let source = self
                    .resolve_dentry_entry(old_parent, old_name.as_bytes())
                    .await?
                    .ok_or(MetaError::NotFound(old_parent))?;
                let mut source_inode = self
                    .resolve_inode_delta(source.ino)
                    .await?
                    .ok_or(MetaError::NotFound(source.ino))?;
                let source_kind = file_type_from_code(source_inode.kind)?;
                let destination = self
                    .resolve_dentry_entry(new_parent, new_name.as_bytes())
                    .await?;

                if let Some(destination) = destination.as_ref()
                    && destination.ino == source.ino
                {
                    // POSIX rename onto another hard link to the same inode is a no-op.
                    return Ok(());
                }

                self.check_namespace_actor(&expected_layers, old_parent, Some(source.ino))
                    .await?;
                self.check_namespace_actor(
                    &expected_layers,
                    new_parent,
                    destination.as_ref().map(|entry| entry.ino),
                )
                .await?;
                if source_kind == FileType::Dir
                    && self
                        .directory_is_descendant_of(new_parent, source.ino)
                        .await?
                {
                    return Err(MetaError::InvalidPath(
                        "cannot rename directory below itself".into(),
                    ));
                }
                let mut destination_inode = match destination.as_ref() {
                    Some(entry) => Some(
                        self.resolve_inode_delta(entry.ino)
                            .await?
                            .ok_or(MetaError::NotFound(entry.ino))?,
                    ),
                    None => None,
                };
                if let Some(inode) = destination_inode.as_ref() {
                    let destination_kind = file_type_from_code(inode.kind)?;
                    match (
                        source_kind == FileType::Dir,
                        destination_kind == FileType::Dir,
                    ) {
                        (true, false) => return Err(MetaError::NotDirectory(inode.ino)),
                        (false, true) => {
                            return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                                libc::EISDIR,
                            )));
                        }
                        (true, true) if !self.directory_is_empty(inode.ino).await? => {
                            return Err(MetaError::DirectoryNotEmpty(inode.ino));
                        }
                        _ => {}
                    }
                }

                let mut old_parent_inode = self
                    .resolve_inode_delta(old_parent)
                    .await?
                    .ok_or(MetaError::ParentNotFound(old_parent))?;
                let mut new_parent_inode = if old_parent == new_parent {
                    old_parent_inode.clone()
                } else {
                    self.resolve_inode_delta(new_parent)
                        .await?
                        .ok_or(MetaError::ParentNotFound(new_parent))?
                };
                if file_type_from_code(new_parent_inode.kind)? != FileType::Dir {
                    return Err(MetaError::NotDirectory(new_parent));
                }
                let guard = self.guard().await;
                let now = now_ns()?;
                let head = guard.expected_head_layer_id;
                old_parent_inode.layer_id = head;
                old_parent_inode.mtime_ns = now;
                old_parent_inode.ctime_ns = now;
                old_parent_inode.sequence = 0;
                new_parent_inode.layer_id = head;
                new_parent_inode.mtime_ns = now;
                new_parent_inode.ctime_ns = now;
                new_parent_inode.sequence = 0;

                if source_kind == FileType::Dir && old_parent != new_parent {
                    old_parent_inode.nlink = old_parent_inode
                        .nlink
                        .checked_sub(1)
                        .ok_or_else(|| MetaError::Internal("directory nlink underflow".into()))?;
                    new_parent_inode.nlink = new_parent_inode
                        .nlink
                        .checked_add(1)
                        .ok_or_else(|| MetaError::Internal("directory nlink overflow".into()))?;
                    source_inode.parent_hint = Some(new_parent);
                }
                if let Some(inode) = destination_inode.as_mut() {
                    if file_type_from_code(inode.kind)? == FileType::Dir {
                        new_parent_inode.nlink =
                            new_parent_inode.nlink.checked_sub(1).ok_or_else(|| {
                                MetaError::Internal("directory nlink underflow".into())
                            })?;
                        inode.nlink = 0;
                        inode.state = InodeState::Deleted;
                    } else {
                        inode.nlink = inode
                            .nlink
                            .checked_sub(1)
                            .ok_or_else(|| MetaError::Internal("inode nlink underflow".into()))?;
                        if inode.nlink == 0 && !self.open_counts.contains_key(&inode.ino) {
                            inode.state = InodeState::Deleted;
                        }
                    }
                    inode.layer_id = head;
                    inode.ctime_ns = now;
                    inode.sequence = 0;
                }
                source_inode.layer_id = head;
                source_inode.ctime_ns = now;
                source_inode.sequence = 0;

                let files = (source_kind != FileType::Dir).then(|| {
                    std::iter::once(source.ino)
                        .chain(destination.iter().map(|entry| entry.ino))
                        .collect()
                });
                let mut inodes = vec![source_inode];
                if old_parent == new_parent {
                    inodes.push(new_parent_inode);
                } else {
                    inodes.push(old_parent_inode);
                    inodes.push(new_parent_inode);
                }
                if let Some(inode) = destination_inode {
                    inodes.push(inode);
                }
                self.commit_namespace_mutation(
                    VersionedMutation {
                        expected_layers: expected_layers.clone(),
                        xattrs: Vec::new(),
                        acls: Vec::new(),
                        extents: Vec::new(),
                        chunk_size: self.chunk_size,
                        guard,
                        dentries: vec![
                            DentryDelta::whiteout(
                                head,
                                old_parent,
                                old_name.as_bytes().to_vec(),
                                0,
                            ),
                            DentryDelta::put(
                                head,
                                new_parent,
                                new_name.as_bytes().to_vec(),
                                source.ino,
                                source.entry_type,
                                0,
                            ),
                        ],
                        inodes,
                    },
                    files,
                )
                .await
                .map_err(workspace_to_meta)?;
                Ok(())
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn rename_noreplace(
        &self,
        _old_parent: i64,
        _old_name: &str,
        _new_parent: i64,
        _new_name: String,
    ) -> Result<(), MetaError> {
        // The workspace namespace uses an optimistic head guard. Its current
        // replacement rename path cannot use an already-resolved destination
        // as a no-replace precondition without reintroducing a TOCTOU window.
        // Refuse the operation until it has a dedicated guarded mutation,
        // rather than silently degrading RENAME_NOREPLACE to replacement.
        Err(MetaError::NotSupported(
            "atomic RENAME_NOREPLACE is not yet available for workspace overlays".into(),
        ))
    }

    async fn rename_exchange(
        &self,
        old_parent: i64,
        old_name: &str,
        new_parent: i64,
        new_name: &str,
    ) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_name(old_name)?;
                validate_name(new_name)?;
                let left = self
                    .resolve_dentry_entry(old_parent, old_name.as_bytes())
                    .await?
                    .ok_or_else(|| MetaError::EntryNotFound {
                        parent: old_parent,
                        name: old_name.to_owned(),
                    })?;
                let right = self
                    .resolve_dentry_entry(new_parent, new_name.as_bytes())
                    .await?
                    .ok_or_else(|| MetaError::EntryNotFound {
                        parent: new_parent,
                        name: new_name.to_owned(),
                    })?;
                self.check_namespace_actor(&expected_layers, old_parent, Some(left.ino))
                    .await?;
                self.check_namespace_actor(&expected_layers, new_parent, Some(right.ino))
                    .await?;
                if left.ino == right.ino {
                    return Ok(());
                }
                if file_type_from_code(left.entry_type)? == FileType::Dir
                    && self
                        .directory_is_descendant_of(new_parent, left.ino)
                        .await?
                {
                    return Err(MetaError::InvalidPath(format!(
                        "cannot exchange directory inode {} with an entry below it",
                        left.ino
                    )));
                }
                if file_type_from_code(right.entry_type)? == FileType::Dir
                    && self
                        .directory_is_descendant_of(old_parent, right.ino)
                        .await?
                {
                    return Err(MetaError::InvalidPath(format!(
                        "cannot exchange directory inode {} with an entry below it",
                        right.ino
                    )));
                }
                let mut left_inode = self
                    .resolve_inode_delta(left.ino)
                    .await?
                    .ok_or(MetaError::NotFound(left.ino))?;
                let mut right_inode = self
                    .resolve_inode_delta(right.ino)
                    .await?
                    .ok_or(MetaError::NotFound(right.ino))?;
                let mut old_parent_inode = self
                    .resolve_inode_delta(old_parent)
                    .await?
                    .ok_or(MetaError::ParentNotFound(old_parent))?;
                let mut new_parent_inode = if old_parent == new_parent {
                    old_parent_inode.clone()
                } else {
                    self.resolve_inode_delta(new_parent)
                        .await?
                        .ok_or(MetaError::ParentNotFound(new_parent))?
                };
                for parent in [&old_parent_inode, &new_parent_inode] {
                    if file_type_from_code(parent.kind)? != FileType::Dir {
                        return Err(MetaError::NotDirectory(parent.ino));
                    }
                }
                let left_is_dir = file_type_from_code(left_inode.kind)? == FileType::Dir;
                let right_is_dir = file_type_from_code(right_inode.kind)? == FileType::Dir;
                if old_parent != new_parent {
                    if left_is_dir != right_is_dir {
                        let (losing, gaining) = if left_is_dir {
                            (&mut old_parent_inode, &mut new_parent_inode)
                        } else {
                            (&mut new_parent_inode, &mut old_parent_inode)
                        };
                        losing.nlink = losing.nlink.checked_sub(1).ok_or_else(|| {
                            MetaError::Internal("directory nlink underflow".into())
                        })?;
                        gaining.nlink = gaining.nlink.checked_add(1).ok_or_else(|| {
                            MetaError::Internal("directory nlink overflow".into())
                        })?;
                    }
                    if left_is_dir {
                        left_inode.parent_hint = Some(new_parent);
                    }
                    if right_is_dir {
                        right_inode.parent_hint = Some(old_parent);
                    }
                }
                let guard = self.guard().await;
                let head = guard.expected_head_layer_id;
                let now = now_ns()?;
                old_parent_inode.mtime_ns = now;
                new_parent_inode.mtime_ns = now;
                let mut inodes = vec![left_inode, right_inode, old_parent_inode];
                if old_parent != new_parent {
                    inodes.push(new_parent_inode);
                }
                for inode in &mut inodes {
                    inode.layer_id = head;
                    inode.ctime_ns = now;
                    inode.sequence = 0;
                }
                let files = (left.entry_type != file_type_code(FileType::Dir)
                    && right.entry_type != file_type_code(FileType::Dir))
                .then(|| vec![left.ino, right.ino]);
                self.commit_namespace_mutation(
                    VersionedMutation {
                        expected_layers: expected_layers.clone(),
                        xattrs: Vec::new(),
                        acls: Vec::new(),
                        extents: Vec::new(),
                        chunk_size: self.chunk_size,
                        guard,
                        dentries: vec![
                            DentryDelta::put(
                                head,
                                old_parent,
                                old_name.as_bytes().to_vec(),
                                right.ino,
                                right.entry_type,
                                0,
                            ),
                            DentryDelta::put(
                                head,
                                new_parent,
                                new_name.as_bytes().to_vec(),
                                left.ino,
                                left.entry_type,
                                0,
                            ),
                        ],
                        inodes,
                    },
                    files,
                )
                .await
                .map_err(workspace_to_meta)?;
                Ok(())
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn set_file_size(&self, ino: i64, size: u64) -> Result<(), MetaError> {
        self.truncate(ino, size, self.chunk_size).await
    }

    async fn extend_file_size(&self, ino: i64, size: u64) -> Result<(), MetaError> {
        let inode = self
            .resolve_inode_delta(ino)
            .await?
            .ok_or(MetaError::NotFound(ino))?;
        if size > inode.size {
            self.set_file_size(ino, size).await?;
        }
        Ok(())
    }

    async fn truncate(&self, ino: i64, size: u64, chunk_size: u64) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                if chunk_size != self.chunk_size {
                    return Err(MetaError::Internal(format!(
                        "workspace chunk-size mismatch: mounted {}, requested {chunk_size}",
                        self.chunk_size
                    )));
                }
                let mut inode = self
                    .resolve_inode_delta(ino)
                    .await?
                    .ok_or(MetaError::NotFound(ino))?;
                if file_type_from_code(inode.kind)? != FileType::File {
                    return Err(MetaError::NotSupported(
                        "truncate requires a regular file".into(),
                    ));
                }
                if inode.size == size {
                    return Ok(());
                }
                let extents = if size < inode.size {
                    self.hole_extents(inode.layer_id, ino, size, inode.size)?
                } else {
                    Vec::new()
                };
                inode.size = size;
                inode.mtime_ns = now_ns()?;
                inode.ctime_ns = inode.mtime_ns;
                inode.data_version = inode.data_version.saturating_add(1);
                self.mutate_data(&expected_layers, inode, extents, Vec::new())
                    .await?;
                Ok(())
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn get_names(&self, ino: i64) -> Result<Vec<(Option<i64>, String)>, MetaError> {
        Ok(self
            .reverse_entries(ino)
            .await?
            .into_iter()
            .map(|(parent, name, _)| (Some(parent), name))
            .collect())
    }

    async fn get_dentries(&self, ino: i64) -> Result<Vec<(i64, String)>, MetaError> {
        Ok(self
            .reverse_entries(ino)
            .await?
            .into_iter()
            .map(|(parent, name, _)| (parent, name))
            .collect())
    }

    async fn get_dir_parent(&self, dir_ino: i64) -> Result<Option<i64>, MetaError> {
        Ok(self
            .resolve_inode_delta(dir_ino)
            .await?
            .and_then(|inode| inode.parent_hint))
    }

    async fn get_paths(&self, ino: i64) -> Result<Vec<String>, MetaError> {
        if self.packed_lower().is_some() {
            return self
                .packed_paths_bytes(ino)
                .await?
                .into_iter()
                .map(|path| String::from_utf8(path).map_err(|_| MetaError::InvalidFilename))
                .collect();
        }
        Ok(self
            .reverse_entries(ino)
            .await?
            .into_iter()
            .map(|(_, _, path)| path)
            .collect())
    }

    async fn get_paths_bytes(&self, ino: i64) -> Result<Vec<Vec<u8>>, MetaError> {
        if self.packed_lower().is_some() {
            return self.packed_paths_bytes(ino).await;
        }
        self.get_paths(ino)
            .await
            .map(|paths| paths.into_iter().map(String::into_bytes).collect())
    }

    async fn get_paths_bytes_owned(
        &self,
        ino: i64,
    ) -> Result<crate::meta::layer::OwnedPaths, MetaError> {
        if self.packed_lower().is_some() {
            return self.packed_paths_bytes_owned(ino).await;
        }
        Ok(crate::meta::layer::OwnedPaths {
            paths: self.get_paths_bytes(ino).await?,
            guard: None,
        })
    }

    async fn read_symlink(&self, ino: i64) -> Result<String, MetaError> {
        String::from_utf8(self.read_symlink_bytes(ino).await?)
            .map_err(|_| MetaError::InvalidPath("symlink target is not UTF-8".into()))
    }

    async fn read_symlink_bytes(&self, ino: i64) -> Result<Vec<u8>, MetaError> {
        let fence = self.packed_metadata_fence().await?;
        let inode = self
            .resolve_inode_delta(ino)
            .await?
            .ok_or(MetaError::NotFound(ino))?;
        if file_type_from_code(inode.kind)? != FileType::Symlink {
            return Err(MetaError::NotSupported("inode is not a symlink".into()));
        }
        let target = inode
            .symlink_target
            .ok_or_else(|| MetaError::Internal("symlink inode is missing its target".into()))?;
        self.validate_packed_metadata_fence(fence).await?;
        Ok(target)
    }

    async fn set_attr(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
    ) -> Result<FileAttr, MetaError> {
        self.set_attr_checked(ino, req, flags, None).await
    }

    async fn set_attr_as(
        &self,
        ino: i64,
        req: &SetAttrRequest,
        flags: SetAttrFlags,
        uid: u32,
        groups: &[u32],
    ) -> Result<FileAttr, MetaError> {
        self.set_attr_checked(ino, req, flags, Some((uid, groups)))
            .await
    }

    async fn open(&self, ino: i64, flags: OpenFlags) -> Result<FileAttr, MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for attempt in 0..64 {
            let packed_version = if self.packed_lower().is_some() {
                Some(self.mutation_version().await?)
            } else {
                None
            };
            let result = async {
                let (version, (mut inode, access, _, control)) =
                    self.retain_inode_mutation(ino, packed_version).await?;
                let expected_layers = &version;
                if let Some(actor) = crate::meta::layer::namespace_actor() {
                    let bits = flags.bits() & OpenFlags::RDWR.bits();
                    let requested = crate::meta::layer::open_access_mask().unwrap_or(
                        (if bits & OpenFlags::RDONLY.bits() != 0 {
                            4
                        } else {
                            0
                        }) | (if bits & OpenFlags::WRONLY.bits() != 0
                            || flags.contains(OpenFlags::TRUNC)
                        {
                            2
                        } else {
                            0
                        }),
                    );
                    if !Self::inode_allows_actor(
                        &inode,
                        access.as_deref(),
                        control.as_deref(),
                        actor.uid,
                        &actor.groups,
                        requested,
                    )? {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::EACCES,
                        )));
                    }
                }
                let kind = file_type_from_code(inode.kind)?;
                if kind == FileType::Symlink {
                    return Err(MetaError::NotSupported(
                        "opening a workspace symlink is not supported".into(),
                    ));
                }
                if flags.contains(OpenFlags::TRUNC) {
                    if kind != FileType::File {
                        return Err(MetaError::NotSupported(
                            "truncate-on-open requires a regular file".into(),
                        ));
                    }
                    let old_size = inode.size;
                    inode.size = 0;
                    inode.data_version = inode.data_version.saturating_add(1);
                    inode.mtime_ns = now_ns()?;
                    inode.atime_ns = now_ns()?;
                    let extents = self.hole_extents(inode.layer_id, ino, 0, old_size)?;
                    let inode = self
                        .mutate_data(expected_layers, inode, extents, Vec::new())
                        .await?;
                    return file_attr(&inode);
                }
                inode.atime_ns = now_ns()?;
                let inode = self
                    .mutate_inode(expected_layers, inode, Vec::new())
                    .await?;
                file_attr(&inode)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    if self.packed_lower().is_none() {
                        self.wait_native_mutation_retry(attempt).await;
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn close(&self, ino: i64) -> Result<(), MetaError> {
        if self.resolve_inode_delta(ino).await?.is_some() {
            Ok(())
        } else {
            Err(MetaError::NotFound(ino))
        }
    }

    async fn write(
        &self,
        ino: i64,
        chunk_id: u64,
        slice: SliceDesc,
        new_size: u64,
    ) -> Result<(), MetaError> {
        Self::validate_write(ino, chunk_id, &slice, new_size, self.chunk_size)?;
        let (sender, mut receiver) = tokio::sync::oneshot::channel();
        {
            let mut queue = self.write_queue.lock().unwrap();
            queue.pending.push(PendingWrite {
                ino,
                chunk_id,
                slice,
                object_offset: 0,
                new_size,
                reply: sender,
            });
        }
        loop {
            let guard = tokio::select! {
                biased;
                result = &mut receiver => return result.unwrap_or_else(|_| {
                    Err(MetaError::Internal("workspace group commit was dropped".into()))
                }),
                guard = self.mutation_gate.lock() => guard,
            };
            // Only gate acquisition races the receipt: once a batch is taken,
            // finish it before checking our result and handing off leadership.
            self.commit_next_write_batch(guard).await;
        }
    }

    fn write_updates_mtime_ctime(&self) -> bool {
        true
    }

    fn supports_native_write_groups(&self) -> bool {
        self.packed_lower().is_none()
    }

    async fn write_native_group(
        &self,
        ino: i64,
        chunk_id: u64,
        slice_id: u64,
        offsets: &[u64],
    ) -> Result<(), MetaError> {
        if !self.supports_native_write_groups() || !(1..=32).contains(&offsets.len()) {
            return Err(MetaError::InvalidPath("invalid native write group".into()));
        }
        let (_, index) = crate::vfs::extract_ino_and_chunk_index(chunk_id);
        let base = index
            .checked_mul(self.chunk_size)
            .ok_or_else(|| MetaError::InvalidPath("chunk start overflows".into()))?;
        let mut batch = Vec::with_capacity(offsets.len());
        let mut receivers = Vec::with_capacity(offsets.len());
        for (position, &offset) in offsets.iter().enumerate() {
            if !offset.is_multiple_of(4096) || offsets[..position].contains(&offset) {
                return Err(MetaError::InvalidPath(
                    "duplicate or unaligned native page".into(),
                ));
            }
            let new_size = base
                .checked_add(offset)
                .and_then(|n| n.checked_add(4096))
                .ok_or_else(|| MetaError::InvalidPath("native page end overflows".into()))?;
            let slice = SliceDesc {
                chunk_id,
                slice_id,
                offset,
                length: 4096,
            };
            Self::validate_write(ino, chunk_id, &slice, new_size, self.chunk_size)?;
            let (reply, receiver) = tokio::sync::oneshot::channel();
            batch.push(PendingWrite {
                ino,
                chunk_id,
                slice,
                object_offset: position as u64 * 4096,
                new_size,
                reply,
            });
            receivers.push(receiver);
        }
        let _guard = self.mutation_gate.lock().await;
        self.commit_write_batch(&mut batch).await?;
        // Every member targets the same inode. A lookup failure is returned
        // to each waiting writer by commit_write_batch before any mutation.
        if batch.is_empty() {
            return receivers.remove(0).await.map_err(|_| {
                MetaError::Internal("native group lost its metadata result".into())
            })?;
        }
        Ok(())
    }

    async fn get_deleted_files(&self) -> Result<Vec<i64>, MetaError> {
        Ok(Vec::new())
    }

    async fn remove_file_metadata(&self, _ino: i64) -> Result<(), MetaError> {
        Err(MetaError::NotSupported(
            "workspace inode garbage collection is lifecycle-managed".into(),
        ))
    }

    async fn get_slices(&self, _chunk_id: u64) -> Result<Vec<SliceDesc>, MetaError> {
        Err(MetaError::NotSupported(
            "workspace extents must be consumed through a neutral read plan".into(),
        ))
    }

    async fn append_slice(&self, chunk_id: u64, slice: SliceDesc) -> Result<(), MetaError> {
        let (ino, chunk_index) = crate::vfs::extract_ino_and_chunk_index(chunk_id);
        let new_size = chunk_index
            .checked_mul(self.chunk_size)
            .and_then(|start| start.checked_add(slice.offset))
            .and_then(|start| start.checked_add(slice.length))
            .ok_or_else(|| MetaError::InvalidPath("slice file size overflows".into()))?;
        self.write(ino, chunk_id, slice, new_size).await
    }

    async fn next_id(&self, key: &str) -> Result<i64, MetaError> {
        let allocator = match key {
            crate::meta::INODE_ID_KEY => "inode",
            crate::meta::SLICE_ID_KEY => "slice",
            _ => {
                return Err(MetaError::NotSupported(format!(
                    "workspace allocator does not support key {key}"
                )));
            }
        };
        self.store
            .allocate_id_for_workspace(self.view_context().await.workspace_id, allocator)
            .await
            .map_err(workspace_to_meta)
    }

    async fn start_session(&self, _session_info: SessionInfo) -> Result<(), MetaError> {
        Ok(())
    }

    async fn shutdown_session(&self) -> Result<(), MetaError> {
        self.store
            .flush_metadata()
            .await
            .map_err(workspace_to_meta)?;
        if let Some(lower) = self.packed_lower() {
            self.shutdown_packed_runtime_for_clean_release().await?;
            lower.budget.close();
        }
        Ok(())
    }

    async fn flush_metadata(&self) -> Result<(), MetaError> {
        self.store
            .flush_metadata()
            .await
            .map_err(workspace_to_meta)?;
        #[cfg(test)]
        {
            let receipt = self.flush_receipt.lock().unwrap().take();
            if let Some((notify, wait)) = receipt {
                let _ = notify.send(());
                wait.await
                    .map_err(|_| MetaError::Internal("metadata receipt was dropped".into()))?;
            }
        }
        Ok(())
    }

    async fn get_plock(
        &self,
        inode: i64,
        query: &FileLockQuery,
    ) -> Result<FileLockInfo, MetaError> {
        let locks = self.locks.lock().await;
        for ((candidate_inode, owner), records) in &locks.plocks {
            if *candidate_inode == inode && *owner != query.owner {
                for record in records {
                    if record.lock_range.overlaps(&query.range)
                        && (record.lock_type == FileLockType::Write
                            || query.lock_type == FileLockType::Write)
                    {
                        return Ok(FileLockInfo {
                            lock_type: record.lock_type,
                            range: record.lock_range,
                            pid: record.pid,
                        });
                    }
                }
            }
        }
        Ok(FileLockInfo {
            lock_type: FileLockType::UnLock,
            range: FileLockRange { start: 0, end: 0 },
            pid: 0,
        })
    }

    async fn set_plock(
        &self,
        inode: i64,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
        range: FileLockRange,
        pid: u32,
    ) -> Result<(), MetaError> {
        if range.start >= range.end {
            return Err(MetaError::InvalidPath("invalid POSIX lock range".into()));
        }
        loop {
            let mut locks = self.locks.lock().await;
            let conflict = lock_type != FileLockType::UnLock
                && locks
                    .plocks
                    .iter()
                    .any(|((candidate_inode, candidate_owner), records)| {
                        *candidate_inode == inode
                            && *candidate_owner != owner
                            && PlockRecord::check_conflict(&lock_type, &range, records)
                    });
            if !conflict {
                let key = (inode, owner);
                let current = locks.plocks.remove(&key).unwrap_or_default();
                let updated = PlockRecord::update_locks(
                    current,
                    PlockRecord::new(lock_type, pid, range.start, range.end),
                );
                if !updated.is_empty() {
                    locks.plocks.insert(key, updated);
                }
                return Ok(());
            }
            drop(locks);
            if !block {
                return Err(MetaError::LockConflict {
                    inode,
                    owner,
                    range,
                });
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    async fn get_flock(&self, inode: i64, owner: i64) -> Result<FileLockType, MetaError> {
        Ok(self
            .locks
            .lock()
            .await
            .flocks
            .get(&(inode, owner))
            .copied()
            .unwrap_or(FileLockType::UnLock))
    }

    async fn set_flock(
        &self,
        inode: i64,
        owner: i64,
        block: bool,
        lock_type: FileLockType,
    ) -> Result<(), MetaError> {
        loop {
            let mut locks = self.locks.lock().await;
            let conflict = lock_type != FileLockType::UnLock
                && locks.flocks.iter().any(
                    |((candidate_inode, candidate_owner), candidate_type)| {
                        *candidate_inode == inode
                            && *candidate_owner != owner
                            && (*candidate_type == FileLockType::Write
                                || lock_type == FileLockType::Write)
                    },
                );
            if !conflict {
                if lock_type == FileLockType::UnLock {
                    locks.flocks.remove(&(inode, owner));
                } else {
                    locks.flocks.insert((inode, owner), lock_type);
                }
                return Ok(());
            }
            drop(locks);
            if !block {
                return Err(MetaError::LockConflict {
                    inode,
                    owner,
                    range: FileLockRange {
                        start: 0,
                        end: u64::MAX,
                    },
                });
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    async fn set_xattr(
        &self,
        inode: i64,
        name: &str,
        value: &[u8],
        flags: u32,
    ) -> Result<(), MetaError> {
        self.set_xattr_bytes(inode, name.as_bytes(), value, flags)
            .await
    }

    async fn set_xattr_bytes(
        &self,
        inode: i64,
        name: &[u8],
        value: &[u8],
        flags: u32,
    ) -> Result<(), MetaError> {
        if let Some(name) = posix_acl_xattr_name(name) {
            if flags & !(libc::XATTR_CREATE as u32 | libc::XATTR_REPLACE as u32) != 0 {
                return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                    libc::EINVAL,
                )));
            }
            return self
                .update_posix_acl_with_flags(inode, name, Some(value), flags, 0, &[])
                .await;
        }
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_xattr_name_bytes(name)?;
                let mut inode_delta = self
                    .resolve_inode_delta(inode)
                    .await?
                    .ok_or(MetaError::NotFound(inode))?;
                let existing = self.get_xattr_bytes(inode, name).await?;
                if flags & !(libc::XATTR_CREATE as u32 | libc::XATTR_REPLACE as u32) != 0 {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EINVAL,
                    )));
                }
                let is_access = name == ACCESS_XATTR;
                let is_default = name == DEFAULT_XATTR;
                let mut acl_value = Some(value.to_vec());
                if is_access || is_default {
                    if inode_delta.kind == file_type_code(FileType::Symlink) {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::EOPNOTSUPP,
                        )));
                    }
                    if is_default && inode_delta.kind != file_type_code(FileType::Dir) {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::EACCES,
                        )));
                    }
                    let acl = PosixAcl::decode(value).map_err(|_| {
                        MetaError::Io(std::io::Error::from_raw_os_error(libc::EINVAL))
                    })?;
                    if is_access {
                        inode_delta.mode = (inode_delta.mode & !0o777) | acl.mode_bits();
                        if !acl.is_extended() {
                            acl_value = None;
                        }
                    }
                }
                let create_only = flags & libc::XATTR_CREATE as u32 != 0;
                let replace_only = flags & libc::XATTR_REPLACE as u32 != 0;
                if create_only && replace_only {
                    return Err(MetaError::InvalidPath(
                        "XATTR_CREATE and XATTR_REPLACE are mutually exclusive".into(),
                    ));
                }
                if create_only && existing.is_some() {
                    return Err(MetaError::AlreadyExists {
                        parent: inode,
                        name: String::from_utf8_lossy(name).into_owned(),
                    });
                }
                if replace_only && existing.is_none() {
                    return Err(MetaError::NotFound(inode));
                }
                let guard = self.guard().await;
                inode_delta.layer_id = guard.expected_head_layer_id;
                inode_delta.sequence = 0;
                inode_delta.ctime_ns = now_ns()?;
                self.commit_versioned_mutation(VersionedMutation {
                    xattrs: vec![XattrDelta {
                        layer_id: guard.expected_head_layer_id,
                        ino: inode,
                        name: name.to_vec(),
                        op: if acl_value.is_some() {
                            ValueOp::Put
                        } else {
                            ValueOp::Whiteout
                        },
                        value: acl_value,
                        sequence: 0,
                    }],
                    inodes: vec![inode_delta],
                    ..VersionedMutation::empty(guard, expected_layers.clone(), self.chunk_size)
                })
                .await
                .map(|_| ())
                .map_err(workspace_to_meta)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn get_xattr(&self, inode: i64, name: &str) -> Result<Option<Vec<u8>>, MetaError> {
        self.get_xattr_bytes(inode, name.as_bytes()).await
    }

    async fn get_xattr_bytes(&self, inode: i64, name: &[u8]) -> Result<Option<Vec<u8>>, MetaError> {
        validate_xattr_name_bytes(name)?;
        if self.packed_lower().is_none()
            && (name == ACCESS_XATTR || name == DEFAULT_XATTR)
            && self.lease_validity.is_some()
            && self.row_caches_authoritative()
            && let Some(cache) = self.upper_row_cache()
            && let Some(row_cache::RowValue::Permission(snapshot)) =
                cache.get(&row_cache::RowKey::Permission(inode))
        {
            if resolve_inode(&snapshot.layers, &snapshot.inodes, inode)
                .map_err(workspace_to_meta)?
                .is_none()
            {
                return Err(MetaError::NotFound(inode));
            }
            return Ok(
                resolve_xattr(&snapshot.layers, &snapshot.xattrs, inode, name)
                    .map_err(workspace_to_meta)?
                    .map(|resolved| resolved.value),
            );
        }
        let fence = self.packed_metadata_fence().await?;
        if self.stat(inode).await?.is_none() {
            return Err(MetaError::NotFound(inode));
        }
        let chain = self.chain().await?;
        if self.packed_xattr_upper_empty(&chain, inode).await
            && let Some(lower) = self.packed_lower()
        {
            let value =
                if name == ACCESS_XATTR || name == DEFAULT_XATTR || name == b"system.brewfs.acl" {
                    if lower.budget.state().closed {
                        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                            libc::ENOMEM,
                        )));
                    }
                    lower.inode_cold(inode).await?.and_then(|cold| {
                        cold.xattrs
                            .iter()
                            .find(|(stored, _)| stored.as_slice() == name)
                            .map(|(_, value)| value.clone())
                    })
                } else {
                    lower.metadata.get_xattr_bytes(inode, name).await?
                };
            if self.packed_xattr_upper_empty(&chain, inode).await {
                self.validate_packed_metadata_fence(fence).await?;
                return Ok(value);
            }
        }
        let cache = self.upper_row_cache();
        let key = row_cache::RowKey::Xattr(inode, name.to_vec());
        let rows = match cache.and_then(|cache| cache.get(&key)) {
            Some(row_cache::RowValue::Xattr(rows)) => rows,
            _ => {
                let ticket = cache.map(row_cache::UpperRowCache::ticket);
                let rows = row_cache::Retained::new(
                    self.store
                        .get_xattr_deltas(XattrQuery {
                            layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                            ino: inode,
                            name: Some(name.to_vec()),
                        })
                        .await
                        .map_err(workspace_to_meta)?,
                );
                if self.mount_mode.is_shared() {
                    let head_layer_id = chain[0].layer_id;
                    let expected = rows
                        .iter()
                        .find(|row| {
                            row.layer_id == head_layer_id
                                && row.ino == inode
                                && row.name.as_slice() == name
                        })
                        .cloned();
                    self.record_shared_row_check(super::catalog::SharedRowCheck::Xattr {
                        ino: inode,
                        name: name.to_vec(),
                        expected,
                    });
                }
                if let (Some(cache), Some(ticket)) = (cache, ticket) {
                    cache.insert(ticket, key, row_cache::RowValue::Xattr(rows.clone()));
                }
                rows
            }
        };
        let result =
            match resolve_xattr_state(&chain, &rows, inode, name).map_err(workspace_to_meta)? {
                Resolution::Present(value) => Ok(Some(value.value)),
                Resolution::Masked => Ok(None),
                Resolution::Absent => {
                    let Some(lower) = self.packed_lower() else {
                        return Ok(None);
                    };
                    let value = lower.metadata.get_xattr_bytes(inode, name).await?;
                    Ok(value)
                }
            };
        if result.is_ok() {
            self.validate_packed_metadata_fence(fence).await?;
        }
        result
    }

    async fn list_xattr(&self, inode: i64) -> Result<Vec<String>, MetaError> {
        if self.packed_lower().is_some() {
            return self
                .packed_list_xattr_bytes_owned(inode)
                .await?
                .names
                .into_iter()
                .map(|name| String::from_utf8(name).map_err(|_| MetaError::InvalidFilename))
                .collect();
        }
        if self.resolve_inode_delta(inode).await?.is_none() {
            return Err(MetaError::NotFound(inode));
        }
        let chain = self.chain().await?;
        let rows = self
            .store
            .get_xattr_deltas(XattrQuery {
                layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                ino: inode,
                name: None,
            })
            .await
            .map_err(workspace_to_meta)?;
        let mut candidates = BTreeSet::new();
        for row in &rows {
            candidates.insert(row.name.clone());
        }
        let mut names = Vec::new();
        for name in candidates {
            if resolve_xattr(&chain, &rows, inode, &name)
                .map_err(workspace_to_meta)?
                .is_some()
            {
                names.push(
                    String::from_utf8(name)
                        .map_err(|_| MetaError::Internal("non-UTF-8 xattr name".into()))?,
                );
            }
        }
        Ok(names)
    }

    async fn list_xattr_bytes(&self, inode: i64) -> Result<Vec<Vec<u8>>, MetaError> {
        Ok(self.list_xattr_bytes_owned(inode).await?.names)
    }

    async fn list_xattr_bytes_owned(
        &self,
        inode: i64,
    ) -> Result<crate::meta::layer::OwnedXattrNames, MetaError> {
        if self.packed_lower().is_some() {
            return self.packed_list_xattr_bytes_owned(inode).await;
        }
        Ok(crate::meta::layer::OwnedXattrNames {
            names: self
                .list_xattr(inode)
                .await?
                .into_iter()
                .map(String::into_bytes)
                .collect(),
            guard: None,
        })
    }

    async fn remove_xattr(&self, inode: i64, name: &str) -> Result<(), MetaError> {
        self.remove_xattr_bytes(inode, name.as_bytes()).await
    }

    async fn remove_xattr_bytes(&self, inode: i64, name: &[u8]) -> Result<(), MetaError> {
        if let Some(name) = posix_acl_xattr_name(name) {
            return self
                .update_posix_acl_with_flags(inode, name, None, libc::XATTR_REPLACE as u32, 0, &[])
                .await;
        }
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                validate_xattr_name_bytes(name)?;
                if self.get_xattr_bytes(inode, name).await?.is_none() {
                    return Err(MetaError::NotFound(inode));
                }
                let mut inode_delta = self
                    .resolve_inode_delta(inode)
                    .await?
                    .ok_or(MetaError::NotFound(inode))?;
                let guard = self.guard().await;
                inode_delta.layer_id = guard.expected_head_layer_id;
                inode_delta.sequence = 0;
                inode_delta.ctime_ns = now_ns()?;
                if inode_delta.kind == file_type_code(FileType::Symlink)
                    && (name == ACCESS_XATTR || name == DEFAULT_XATTR)
                {
                    return Err(MetaError::Io(std::io::Error::from_raw_os_error(
                        libc::EOPNOTSUPP,
                    )));
                }
                self.commit_versioned_mutation(VersionedMutation {
                    xattrs: vec![XattrDelta {
                        layer_id: guard.expected_head_layer_id,
                        ino: inode,
                        name: name.to_vec(),
                        op: ValueOp::Whiteout,
                        value: None,
                        sequence: 0,
                    }],
                    inodes: vec![inode_delta],
                    ..VersionedMutation::empty(guard, expected_layers.clone(), self.chunk_size)
                })
                .await
                .map(|_| ())
                .map_err(workspace_to_meta)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn set_acl(&self, inode: i64, rule: AclRule) -> Result<(), MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                if self.resolve_inode_delta(inode).await?.is_none() {
                    return Err(MetaError::NotFound(inode));
                }
                let guard = self.guard().await;
                self.commit_versioned_mutation(VersionedMutation {
                    acls: vec![AclDelta {
                        layer_id: guard.expected_head_layer_id,
                        ino: inode,
                        acl_type: rule.acl_type,
                        acl_id: i64::from(rule.qualifier),
                        op: ValueOp::Put,
                        value: Some(rule.permissions.to_be_bytes().to_vec()),
                        sequence: 0,
                    }],
                    ..VersionedMutation::empty(guard, expected_layers.clone(), self.chunk_size)
                })
                .await
                .map(|_| ())
                .map_err(workspace_to_meta)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }

    async fn get_acl(
        &self,
        inode: i64,
        acl_type: u8,
        acl_id: u32,
    ) -> Result<Option<AclRule>, MetaError> {
        let fence = self.packed_metadata_fence().await?;
        if self.stat(inode).await?.is_none() {
            return Err(MetaError::NotFound(inode));
        }
        let chain = self.chain().await?;
        let rows = self
            .store
            .get_acl_deltas(AclQuery {
                layer_ids: chain.iter().map(|layer| layer.layer_id).collect(),
                ino: inode,
                acl_type: Some(acl_type),
                acl_id: Some(i64::from(acl_id)),
            })
            .await
            .map_err(workspace_to_meta)?;
        let resolved = match resolve_acl_state(&chain, &rows, inode, acl_type, i64::from(acl_id))
            .map_err(workspace_to_meta)?
        {
            Resolution::Present(value) => value,
            Resolution::Masked => {
                self.validate_packed_metadata_fence(fence).await?;
                return Ok(None);
            }
            Resolution::Absent => {
                let Some(lower) = self.packed_lower() else {
                    return Ok(None);
                };
                let value = lower.metadata.get_acl(inode, acl_type, acl_id).await?;
                self.validate_packed_metadata_fence(fence).await?;
                return Ok(value);
            }
        };
        let bytes: [u8; 4] = resolved.value.try_into().map_err(|_| {
            MetaError::Internal("workspace ACL permissions have an invalid encoding".into())
        })?;
        self.validate_packed_metadata_fence(fence).await?;
        Ok(Some(AclRule {
            acl_type,
            qualifier: acl_id,
            permissions: u32::from_be_bytes(bytes),
        }))
    }
}

#[async_trait]
impl<W: WorkspaceStore + 'static> WorkspaceReadPlanProvider for WorkspaceMetaLayer<W> {
    fn requires_unified_read_request_fence(&self) -> bool {
        self.packed_lower().is_some()
    }

    async fn begin_unified_read_request(
        &self,
        ino: i64,
    ) -> anyhow::Result<Option<Arc<dyn UnifiedReadRequestFence>>> {
        let Some(lower) = self.packed_lower() else {
            return Ok(None);
        };
        packed_lower::begin_request(self, lower.clone(), ino)
            .await
            .map(Some)
    }

    fn supports_prepared_unified_read(&self) -> bool {
        self.packed_lower().is_some()
    }

    fn max_read_bytes(&self) -> Option<usize> {
        self.packed_lower()
            .map(|lower| lower.budget.max_read_bytes())
    }

    fn reserve_read_output(
        &self,
        length: usize,
    ) -> Result<Option<Box<dyn Send + Sync>>, MetaError> {
        self.packed_lower()
            .map(|lower| {
                lower
                    .budget
                    .output(length)
                    .map(|permit| Box::new(permit) as Box<dyn Send + Sync>)
                    .map_err(packed_lower::budget_to_meta)
            })
            .transpose()
    }

    fn begin_unified_read_operation(
        &self,
        requested: u64,
    ) -> Option<crate::cadapter::read_observer::TerminalGuard> {
        self.packed_lower()
            .and_then(|lower| lower.begin_operation(requested))
    }

    fn record_unified_read_success(&self, bytes: u64) {
        if let Some(lower) = self.packed_lower() {
            lower.metadata.record_unified_read_success(bytes);
        }
    }

    async fn prepare_unified_read(
        &self,
        ino: i64,
        chunk_index: u64,
        offset: u64,
        len: u64,
    ) -> Result<Option<PreparedUnifiedRead>, MetaError> {
        self.prepare_unified_read_observed(ino, chunk_index, offset, len, None)
            .await
    }

    async fn prepare_unified_read_observed(
        &self,
        ino: i64,
        chunk_index: u64,
        offset: u64,
        len: u64,
        delivery: Option<Arc<crate::cadapter::read_observer::OperationDelivery>>,
    ) -> Result<Option<PreparedUnifiedRead>, MetaError> {
        let Some(lower) = self.packed_lower() else {
            return Ok(None);
        };
        packed_lower::prepare(self, lower.clone(), ino, chunk_index, offset, len, delivery)
            .await
            .map(Some)
    }

    async fn read_plan(
        &self,
        ino: i64,
        chunk_index: u64,
        offset: u64,
        len: u64,
    ) -> Result<ResolvedReadPlan, MetaError> {
        if self.packed_lower().is_some() {
            return Err(MetaError::NotSupported(
                "packed workspace requires prepared unified read".into(),
            ));
        }
        let inode = self
            .resolve_inode_delta(ino)
            .await?
            .ok_or(MetaError::NotFound(ino))?;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| MetaError::Internal("workspace read range overflows".into()))?;
        if end > self.chunk_size {
            return Err(MetaError::Internal(format!(
                "workspace read range ends at {end}, beyond chunk size {}",
                self.chunk_size
            )));
        }
        if len == 0 {
            return Ok(ResolvedReadPlan::default());
        }
        // Reuse the already scanned chunk for single-chunk files and small
        // random reads. Multi-chunk files still retain range plans on large
        // reads to bound cold-miss materialization.
        let reuse_chunk_plan = len <= 4096 || inode.size <= self.chunk_size;
        let plan_range = if reuse_chunk_plan {
            0..self.chunk_size
        } else {
            offset..end
        };
        let (workspace_id, head_epoch, head_layer_id) = {
            let view = self.view.read().await;
            (view.workspace_id, view.head_epoch, view.head_layer_id)
        };
        let cache_key = ReadPlanCacheKey {
            workspace_id,
            head_epoch,
            ino,
            chunk_index,
            inode_data_version: inode.data_version,
            range_start: plan_range.start,
            range_end: plan_range.end,
        };
        if !self.mount_mode.is_shared()
            && let Some(plan) = self.resolver_cache.get_read_plan(&cache_key)
        {
            return if reuse_chunk_plan {
                clip_read_plan(&plan, offset..end)
            } else {
                Ok((*plan).clone())
            };
        }
        let chain = self.chain().await?;
        let head_empty = chain.len() == 2 && self.head_layer_proven_empty(&chain[0]);
        let layer_ids: Vec<_> = if head_empty {
            vec![chain[1].layer_id]
        } else {
            chain.iter().map(|layer| layer.layer_id).collect()
        };
        let range_start = plan_range.start;
        let range_end = plan_range.end;
        let try_small_snapshot = chunk_index == 0 && inode.size <= self.chunk_size;
        let mut rows = kernel_cache::retry_busy_metadata_read(|| {
            let query = ExtentQuery {
                layer_ids: layer_ids.clone(),
                ino,
                chunk_index,
                range_start,
                range_end,
            };
            async move {
                if try_small_snapshot {
                    self.store.get_small_file_extents(query).await
                } else {
                    self.store.get_extent_deltas(query).await
                }
                .map_err(workspace_to_meta)
            }
        })
        .await?;
        if head_empty && !self.head_layer_proven_empty(&chain[0]) {
            let full_ids: Vec<_> = chain.iter().map(|layer| layer.layer_id).collect();
            rows = kernel_cache::retry_busy_metadata_read(|| {
                let query = ExtentQuery {
                    layer_ids: full_ids.clone(),
                    ino,
                    chunk_index,
                    range_start,
                    range_end,
                };
                async move {
                    if try_small_snapshot {
                        self.store.get_small_file_extents(query).await
                    } else {
                        self.store.get_extent_deltas(query).await
                    }
                    .map_err(workspace_to_meta)
                }
            })
            .await?;
        }
        let extents = resolve_extents(&chain, &rows, ino, chunk_index, plan_range)
            .map_err(workspace_to_meta)?;
        let segments = extents
            .into_iter()
            .map(|extent| match extent.kind {
                super::model::ExtentKind::Data {
                    slice_id,
                    slice_offset,
                } => ReadPlanSegment::Data {
                    logical_offset: extent.logical_offset,
                    length: extent.length,
                    slice_id,
                    slice_offset,
                },
                super::model::ExtentKind::Hole => ReadPlanSegment::Zero {
                    logical_offset: extent.logical_offset,
                    length: extent.length,
                },
            })
            .collect();
        let parent_cache = self.parent_cache.as_ref().and_then(|(id, version, cache)| {
            let [head, base] = chain.as_slice() else {
                return None;
            };
            (head.layer_id == head_layer_id
                && base.layer_id == *id
                && base.sealed_version == Some(*version)
                && rows.iter().all(|row| row.layer_id == *id))
            .then(|| cache.clone())
        });
        let plan = ResolvedReadPlan {
            segments,
            parent_cache,
        };
        self.metrics
            .add_extent_plan_segments(plan.segments.len() as u64);
        let requested = if reuse_chunk_plan {
            clip_read_plan(&plan, offset..end)?
        } else {
            plan.clone()
        };
        if !self.mount_mode.is_shared() {
            self.resolver_cache.insert_read_plan(cache_key, plan);
        }
        Ok(requested)
    }

    async fn range_has_data(&self, ino: i64, offset: u64, len: u64) -> Result<bool, MetaError> {
        let end = offset
            .checked_add(len)
            .ok_or_else(|| MetaError::Internal("workspace file range overflows".into()))?;
        let mut cursor = offset;
        while cursor < end {
            let chunk_index = cursor / self.chunk_size;
            let chunk_offset = cursor % self.chunk_size;
            let take = (end - cursor).min(self.chunk_size - chunk_offset);
            let has_data = if self.supports_prepared_unified_read() {
                let prepared = self
                    .prepare_unified_read(ino, chunk_index, chunk_offset, take)
                    .await?
                    .ok_or_else(|| MetaError::Internal("workspace has no prepared range".into()))?;
                prepared.plan.segments.iter().any(|segment| {
                    !matches!(segment.source, crate::chunk::read_plan::ReadSource::Hole)
                })
            } else {
                self.read_plan(ino, chunk_index, chunk_offset, take)
                    .await?
                    .segments
                    .iter()
                    .any(|segment| matches!(segment, ReadPlanSegment::Data { .. }))
            };
            if has_data {
                return Ok(true);
            }
            cursor = cursor
                .checked_add(take)
                .ok_or_else(|| MetaError::Internal("workspace range cursor overflows".into()))?;
        }
        Ok(false)
    }

    async fn record_orphan_slice(&self, slice_id: u64, slice_end: u64) -> Result<(), MetaError> {
        self.store
            .record_orphan_slice(RecordOrphanSlice {
                orphan_layer_id: super::ids::LayerId::new(),
                slice_id,
                slice_end,
            })
            .await
            .map_err(workspace_to_meta)
    }

    async fn apply_hole_range(
        &self,
        ino: i64,
        offset: u64,
        len: u64,
        keep_size: bool,
    ) -> Result<u64, MetaError> {
        let _mutation_guard = self.mutation_gate.lock().await;
        for _ in 0..64 {
            let expected_layers = self.mutation_version().await?;
            let result = async {
                let requested_end = offset
                    .checked_add(len)
                    .ok_or_else(|| MetaError::InvalidPath("hole range overflows".into()))?;
                let mut inode = self
                    .resolve_inode_delta(ino)
                    .await?
                    .ok_or(MetaError::NotFound(ino))?;
                if file_type_from_code(inode.kind)? != FileType::File {
                    return Err(MetaError::NotSupported(
                        "hole mutation requires a regular file".into(),
                    ));
                }
                let range_end = if keep_size {
                    requested_end.min(inode.size)
                } else {
                    requested_end
                };
                if len == 0 || offset >= range_end {
                    return Ok(inode.size);
                }
                let extents = self.hole_extents(inode.layer_id, ino, offset, range_end)?;
                if !keep_size {
                    inode.size = inode.size.max(requested_end);
                }
                let now = now_ns()?;
                inode.mtime_ns = now;
                inode.ctime_ns = now;
                inode.data_version = inode.data_version.saturating_add(1);
                let inode = self
                    .mutate_data(&expected_layers, inode, extents, Vec::new())
                    .await?;
                Ok(inode.size)
            }
            .await;
            match result {
                Err(MetaError::Io(ref error)) if error.raw_os_error() == Some(libc::EBUSY) => {
                    tokio::task::yield_now().await;
                }
                other => return other,
            }
        }
        Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::EBUSY,
        )))
    }
}

fn workspace_to_meta(error: WorkspaceError) -> MetaError {
    match error {
        WorkspaceError::Io(error) => MetaError::Io(error),
        WorkspaceError::Fenced => MetaError::Io(std::io::Error::from_raw_os_error(libc::ESTALE)),
        WorkspaceError::Busy => MetaError::Io(std::io::Error::from_raw_os_error(libc::EBUSY)),
        WorkspaceError::UnsupportedCapability(capability) => {
            MetaError::NotSupported(format!("workspace capability {capability}"))
        }
        WorkspaceError::FeatureNotCompiled(feature) => {
            MetaError::NotSupported(format!("feature {feature} is not compiled"))
        }
        WorkspaceError::WorkspaceNotFound(_)
        | WorkspaceError::LayerNotFound(_)
        | WorkspaceError::SnapshotNotFound(_) => MetaError::NotFound(1),
        WorkspaceError::LeaseNotFound(_) => {
            MetaError::Io(std::io::Error::from_raw_os_error(libc::ESTALE))
        }
        WorkspaceError::CorruptMetadata(message)
        | WorkspaceError::InvalidReadPlan(message)
        | WorkspaceError::Backend(message)
        | WorkspaceError::UnsupportedVolumeFormat(message) => MetaError::Internal(message),
        WorkspaceError::UnsupportedSchemaVersion(version) => {
            MetaError::Internal(format!("unsupported workspace schema version {version}"))
        }
        WorkspaceError::Conflict(detail) => MetaError::Internal(format!(
            "workspace conflict at {:?}: {}",
            detail.path, detail.reason
        )),
        WorkspaceError::LayerDepthLimit { depth, hard_limit } => MetaError::Internal(format!(
            "workspace layer depth {depth} exceeds {hard_limit}"
        )),
        WorkspaceError::InvalidStateTransition { from, to } => {
            MetaError::Internal(format!("invalid workspace transition {from} -> {to}"))
        }
    }
}

fn now_ns() -> Result<i64, MetaError> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| MetaError::Internal(format!("system clock is before epoch: {error}")))?
        .as_nanos();
    i64::try_from(nanos).map_err(|_| MetaError::Internal("timestamp exceeds i64".into()))
}

fn file_type_code(kind: FileType) -> u8 {
    match kind {
        FileType::File => 0,
        FileType::Dir => 1,
        FileType::Symlink => 2,
        FileType::Fifo => 3,
        FileType::Socket => 4,
        FileType::CharDevice => 5,
        FileType::BlockDevice => 6,
    }
}

fn file_type_from_code(code: u8) -> Result<FileType, MetaError> {
    match code {
        0 => Ok(FileType::File),
        1 => Ok(FileType::Dir),
        2 => Ok(FileType::Symlink),
        3 => Ok(FileType::Fifo),
        4 => Ok(FileType::Socket),
        5 => Ok(FileType::CharDevice),
        6 => Ok(FileType::BlockDevice),
        _ => Err(MetaError::Internal(format!(
            "invalid workspace inode kind {code}"
        ))),
    }
}

pub(crate) fn file_attr(inode: &InodeDelta) -> Result<FileAttr, MetaError> {
    if inode.state != InodeState::Present {
        return Err(MetaError::NotFound(inode.ino));
    }
    Ok(FileAttr {
        ino: inode.ino,
        size: inode.size,
        blocks: inode.size.div_ceil(512),
        kind: file_type_from_code(inode.kind)?,
        mode: inode.mode,
        rdev: inode.rdev,
        uid: inode.uid,
        gid: inode.gid,
        atime: inode.atime_ns,
        mtime: inode.mtime_ns,
        ctime: inode.ctime_ns,
        nlink: inode.nlink,
    })
}

fn validate_name(name: &str) -> Result<(), MetaError> {
    validate_name_bytes(name.as_bytes())
}

fn validate_name_bytes(name: &[u8]) -> Result<(), MetaError> {
    if name.is_empty() || matches!(name, b"." | b"..") || name.contains(&0) {
        return Err(MetaError::InvalidFilename);
    }
    if name.contains(&b'/') {
        return Err(MetaError::InvalidFilename);
    }
    if name.len() > 255 {
        return Err(MetaError::FilenameTooLong);
    }
    Ok(())
}

fn validate_xattr_name_bytes(name: &[u8]) -> Result<(), MetaError> {
    // Linux's xattr name copy reports ERANGE above XATTR_NAME_MAX bytes.
    if name.len() > 255 {
        return Err(MetaError::Io(std::io::Error::from_raw_os_error(
            libc::ERANGE,
        )));
    }
    if name.is_empty() || name.contains(&0) {
        return Err(MetaError::InvalidPath("invalid xattr name".into()));
    }
    Ok(())
}

fn posix_acl_xattr_name(name: &[u8]) -> Option<&'static str> {
    if name == ACCESS_XATTR {
        Some("system.posix_acl_access")
    } else if name == DEFAULT_XATTR {
        Some("system.posix_acl_default")
    } else {
        None
    }
}

#[cfg(test)]
mod tests;
