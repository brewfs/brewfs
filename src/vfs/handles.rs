//! File and directory handle management

use crate::chunk::BlockStore;
use crate::meta::MetaLayer;
use crate::meta::store::{FileAttr, MetaError};
use crate::vfs::fs::DirEntry;
use crate::vfs::io::{FileReader, FileWriter};
use anyhow::anyhow;
use async_trait::async_trait;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::SystemTime;

fn current_time_secs() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
use std::time::Instant;
use tokio::pin;
use tokio::sync::{Notify, OwnedRwLockReadGuard, OwnedRwLockWriteGuard, RwLock};
use tokio::task::JoinHandle;

/// Maximum entries to return per readdir/readdirplus call.
/// Keep this comfortably below the kernel FUSE reply buffer while avoiding
/// excessive userspace pagination for large directory scans.
const MAX_READDIR_ENTRIES: usize = 256;
const WRITE_DIRTY_DATA: u8 = 0b0000_0001;
const WRITE_DIRTY_NEEDS_TIMESTAMP: u8 = 0b0000_0010;

/// Async source for a snapshot-paged directory handle.
///
/// The source owns the immutable snapshot identity and fetches only the page
/// requested by the caller.  It is deliberately kept behind a small trait so
/// the generic VFS can retain its legacy materialized handles for mutable
/// metadata backends while packed metadata uses the bounded path.
#[async_trait]
pub trait DirectoryPageSource: Send + Sync {
    /// Reuse a directory view only after authoritative revalidation. The
    /// default rebuilds; callers must propagate errors rather than fall back
    /// to an old handle after a failed lease or backend check.
    async fn revalidate_for_rewind(&self) -> Result<bool, MetaError> {
        Ok(false)
    }

    /// Fast-path check for the very first read at offset 0 right after opendir.
    /// Returns true only when an exclusive lease and local namespace epoch prove
    /// no upper mutation has occurred since opendir captured this handle.
    fn is_locally_fresh_for_first_read(&self) -> bool {
        false
    }

    async fn read_page_owned(
        &self,
        ino: i64,
        offset: u64,
        max_entries: usize,
    ) -> Result<OwnedDirectoryPage, MetaError> {
        self.read_page(ino, offset, max_entries)
            .await
            .map(OwnedDirectoryPage::from)
    }
    async fn read_page(
        &self,
        ino: i64,
        child_offset: u64,
        max_entries: usize,
    ) -> Result<Vec<RawDirEntry>, MetaError>;
}

/// A directory entry whose name remains in the POSIX byte domain.
///
/// Mutable metadata backends still expose the historical UTF-8 `DirEntry`
/// type. Packed snapshots use this representation on the page path so a
/// non-UTF-8 component is not normalized or lossy-converted before FUSE sees
/// it.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RawDirEntry {
    pub name: Vec<u8>,
    pub ino: i64,
    pub kind: crate::meta::store::FileType,
}

pub struct OwnedDirectoryPage {
    pub entries: Vec<RawDirEntry>,
    pub guard: Option<crate::meta::layer::MetadataMemoryGuard>,
}
impl From<Vec<RawDirEntry>> for OwnedDirectoryPage {
    fn from(entries: Vec<RawDirEntry>) -> Self {
        Self {
            entries,
            guard: None,
        }
    }
}
impl std::ops::Deref for OwnedDirectoryPage {
    type Target = [RawDirEntry];
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct WriteDirtyState {
    pub(crate) dirty: bool,
    pub(crate) needs_timestamp_update: bool,
}

impl WriteDirtyState {
    pub(crate) fn clean() -> Self {
        Self::default()
    }

    fn from_bits(bits: u8) -> Self {
        Self {
            dirty: bits & WRITE_DIRTY_DATA != 0,
            needs_timestamp_update: bits & WRITE_DIRTY_NEEDS_TIMESTAMP != 0,
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.dirty |= other.dirty;
        self.needs_timestamp_update |= other.needs_timestamp_update;
    }
}

struct GateState {
    readers: u32,
    writers_waiting: u32,
    writing: bool,
}

struct HandleGate {
    state: StdMutex<GateState>,
    notify: Notify,
}

impl HandleGate {
    fn new() -> Self {
        Self {
            state: StdMutex::new(GateState {
                readers: 0,
                writers_waiting: 0,
                writing: false,
            }),
            notify: Notify::new(),
        }
    }

    async fn read_lock(self: &Arc<Self>) -> HandleReadGuard {
        loop {
            // `notified()` does not push us into the waiting queue.
            let notified = self.notify.notified();
            pin!(notified);

            // Critical: mutually register us into the waiting queue.
            // There is a time window between we drop the guard and await the `notified`.
            // After dropping the guard, a writer can `notify_waiters`, but if we aren't waiting for,
            // we will cause a lost wake-up!
            notified.as_mut().enable();
            {
                let mut guard = self.state.lock().unwrap();

                if !guard.writing && guard.writers_waiting == 0 {
                    guard.readers = guard.readers.saturating_add(1);
                    return HandleReadGuard {
                        gate: Arc::clone(self),
                    };
                }
            }

            // If we haven't been registered, we will register here once, but it may be too late!
            notified.await;
        }
    }

    async fn write_lock(self: &Arc<Self>) -> HandleWriteGuard {
        let mut waiter = HandleWriteWaiter::new(self);
        loop {
            let notified = self.notify.notified();
            pin!(notified);

            // Critical: refer to `read_lock`.
            notified.as_mut().enable();

            {
                let mut guard = self.state.lock().unwrap();

                if guard.readers == 0 && !guard.writing {
                    guard.writing = true;
                    guard.writers_waiting = guard.writers_waiting.wrapping_sub(1);
                    waiter.disarm();
                    return HandleWriteGuard {
                        gate: Arc::clone(self),
                    };
                }
            }

            notified.await;
        }
    }

    fn read_unlock(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.readers = guard.readers.saturating_sub(1);

        if guard.readers == 0 {
            self.notify.notify_waiters();
        }
    }

    fn write_unlock(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.writing = false;
        self.notify.notify_waiters();
    }

    fn waiting_dec(&self) {
        let mut guard = self.state.lock().unwrap();
        guard.writers_waiting = guard.writers_waiting.saturating_sub(1);
        self.notify.notify_waiters();
    }
}

struct HandleReadGuard {
    gate: Arc<HandleGate>,
}

impl Drop for HandleReadGuard {
    fn drop(&mut self) {
        self.gate.read_unlock();
    }
}

struct HandleWriteGuard {
    gate: Arc<HandleGate>,
}

impl Drop for HandleWriteGuard {
    fn drop(&mut self) {
        self.gate.write_unlock();
    }
}

struct HandleWriteWaiter<'a> {
    gate: &'a HandleGate,
    active: bool,
}

impl<'a> HandleWriteWaiter<'a> {
    fn new(gate: &'a HandleGate) -> Self {
        {
            let mut guard = gate.state.lock().unwrap();
            guard.writers_waiting = guard.writers_waiting.saturating_add(1);
        }
        Self { gate, active: true }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for HandleWriteWaiter<'_> {
    fn drop(&mut self) {
        if self.active {
            self.gate.waiting_dec();
        }
    }
}

struct FileHandleState<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    attr: FileAttr,
    last_offset: u64,
    last_check: i64,
    reader: Option<Arc<FileReader<B, M>>>,
    writer: Option<Arc<FileWriter<B, M>>>,
}

#[allow(dead_code)]
pub(crate) struct FileHandle<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    pub(crate) fh: u64,
    pub(crate) ino: i64,
    pub(crate) opened_at: Instant,
    pub(crate) flags: HandleFlags,
    write_dirty: AtomicU8,
    gate: Arc<HandleGate>,
    // Clone ioctls hold a shared lifetime pin independently of the IO gate.
    // Close takes the exclusive side before flushing/removing this handle.
    lifetime: Arc<RwLock<()>>,
    state: StdMutex<FileHandleState<B, M>>,
    _memory_guard: Option<crate::meta::layer::MetadataMemoryGuard>,
}

/// Default attribute cache TTL for open files (seconds).
const ATTR_CACHE_TTL: i64 = 1;

impl<B, M> FileHandle<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    pub(crate) fn new(fh: u64, ino: i64, attr: FileAttr, flags: HandleFlags) -> Self {
        Self::new_owned(fh, ino, attr, flags, None)
    }
    pub(crate) fn new_owned(
        fh: u64,
        ino: i64,
        attr: FileAttr,
        flags: HandleFlags,
        memory_guard: Option<crate::meta::layer::MetadataMemoryGuard>,
    ) -> Self {
        Self {
            fh,
            ino,
            opened_at: Instant::now(),
            flags,
            write_dirty: AtomicU8::new(0),
            gate: Arc::new(HandleGate::new()),
            lifetime: Arc::new(RwLock::new(())),
            state: StdMutex::new(FileHandleState {
                attr,
                last_offset: 0,
                last_check: current_time_secs(),
                reader: None,
                writer: None,
            }),
            _memory_guard: memory_guard,
        }
    }

    pub(crate) fn reader(&self, reader: Arc<FileReader<B, M>>) {
        let mut guard = self.state.lock().unwrap();
        guard.reader = Some(reader);
    }

    pub(crate) async fn pin(self: &Arc<Self>) -> PinnedFileHandle<B, M> {
        PinnedFileHandle {
            handle: self.clone(),
            _guard: Arc::new(self.lifetime.clone().read_owned().await),
        }
    }

    pub(crate) async fn lock_close(&self) -> OwnedRwLockWriteGuard<()> {
        self.lifetime.clone().write_owned().await
    }

    pub(crate) fn try_pin(self: &Arc<Self>) -> Option<PinnedFileHandle<B, M>> {
        Some(PinnedFileHandle {
            handle: self.clone(),
            _guard: Arc::new(self.lifetime.clone().try_read_owned().ok()?),
        })
    }

    pub(crate) fn ensure_reader_with<F>(&self, make_reader: F)
    where
        F: FnOnce() -> Arc<FileReader<B, M>>,
    {
        let mut guard = self.state.lock().unwrap();
        if guard.reader.is_none() {
            guard.reader = Some(make_reader());
        }
    }

    pub(crate) fn ensure_writer_with<F>(&self, make_writer: F)
    where
        F: FnOnce() -> Arc<FileWriter<B, M>>,
    {
        let mut guard = self.state.lock().unwrap();
        if guard.writer.is_none() {
            guard.writer = Some(make_writer());
        }
    }

    pub(crate) fn has_reader(&self) -> bool {
        self.state.lock().unwrap().reader.is_some()
    }

    /// Return the cached attr regardless of TTL (used for handle-level access).
    pub(crate) fn attr(&self) -> FileAttr {
        self.state.lock().unwrap().attr.clone()
    }

    pub(crate) fn update_attr(&self, attr: &FileAttr) {
        let mut guard = self.state.lock().unwrap();
        guard.attr = attr.clone();
        guard.last_check = current_time_secs();
    }

    /// JuiceFS-style Check: returns the cached attr if within TTL.
    /// Used to avoid a metadata-store round-trip for getattr.
    pub(crate) fn check_attr(&self) -> Option<FileAttr> {
        let guard = self.state.lock().unwrap();
        let now = current_time_secs();
        if now - guard.last_check < ATTR_CACHE_TTL {
            Some(guard.attr.clone())
        } else {
            None
        }
    }

    /// Update the cached attr, invalidating if mtime changed.
    /// Returns true if the attr was updated in-place.
    pub(crate) fn update_attr_if_changed(&self, new_attr: &FileAttr) -> bool {
        let mut guard = self.state.lock().unwrap();
        let changed = new_attr.mtime != guard.attr.mtime;
        if changed {
            guard.attr = new_attr.clone();
            guard.last_check = current_time_secs();
            true
        } else if new_attr.size > guard.attr.size {
            guard.attr.size = new_attr.size;
            guard.last_check = current_time_secs();
            true
        } else {
            false
        }
    }

    /// Force the cached size to at least `min_size`.  This is called after
    /// every extending write so that O_APPEND from other handles sees the
    /// most recent file size via check_attr/attr.
    pub(crate) fn extend_size(&self, min_size: u64) {
        let mut guard = self.state.lock().unwrap();
        if min_size > guard.attr.size {
            guard.attr.size = min_size;
        }
        guard.last_check = current_time_secs();
    }

    pub(crate) fn update_offset(&self, offset: u64) {
        self.state.lock().unwrap().last_offset = offset;
    }

    pub(crate) fn mark_write_dirty(&self) {
        self.write_dirty.fetch_or(
            WRITE_DIRTY_DATA | WRITE_DIRTY_NEEDS_TIMESTAMP,
            Ordering::AcqRel,
        );
    }

    pub(crate) fn mark_write_dirty_extending_size(&self) {
        self.write_dirty
            .fetch_or(WRITE_DIRTY_DATA, Ordering::AcqRel);
    }

    pub(crate) fn has_write_dirty(&self) -> bool {
        self.write_dirty.load(Ordering::Acquire) & WRITE_DIRTY_DATA != 0
    }

    pub(crate) fn take_write_dirty(&self) -> WriteDirtyState {
        WriteDirtyState::from_bits(self.write_dirty.swap(0, Ordering::AcqRel))
    }

    #[allow(dead_code)]
    pub(crate) fn last_offset(&self) -> u64 {
        self.state.lock().unwrap().last_offset
    }

    #[tracing::instrument(name = "Handle.read", level = "trace", skip(self))]
    pub(crate) async fn read(
        &self,
        offset: u64,
        len: usize,
    ) -> anyhow::Result<crate::vfs::io::reader::ReadReply> {
        let _guard = self.gate.read_lock().await;
        let reader = {
            let guard = self.state.lock().unwrap();
            guard
                .reader
                .clone()
                .ok_or_else(|| anyhow!("file handle reader not initialized"))?
        };
        let data = reader.read_reply(offset, len).await?;
        self.update_offset(offset + data.len() as u64);
        Ok(data)
    }

    pub(crate) async fn try_read_overlay<F, Fut>(
        &self,
        offset: u64,
        len: usize,
        f: F,
    ) -> anyhow::Result<Option<Vec<u8>>>
    where
        F: FnOnce(u64, usize) -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<Vec<u8>>>>,
    {
        let _guard = self.gate.read_lock().await;
        let data = f(offset, len).await?;
        if let Some(data) = &data {
            self.update_offset(offset + data.len() as u64);
        }
        Ok(data)
    }

    pub(crate) async fn write(&self, offset: u64, data: &[u8]) -> anyhow::Result<usize> {
        self.write_with_unique(offset, data, 0).await
    }

    pub(crate) async fn write_with_unique(
        &self,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> anyhow::Result<usize> {
        let _guard = self.gate.write_lock().await;
        let written = self
            .write_unlocked_with_unique(offset, data, request_unique)
            .await?;
        if written > 0 {
            self.mark_write_dirty();
        }
        Ok(written)
    }

    /// Write while the caller already holds the required handle write locks.
    pub(crate) async fn write_unlocked(&self, offset: u64, data: &[u8]) -> anyhow::Result<usize> {
        self.write_unlocked_with_unique(offset, data, 0).await
    }

    pub(crate) async fn write_unlocked_with_unique(
        &self,
        offset: u64,
        data: &[u8],
        request_unique: u64,
    ) -> anyhow::Result<usize> {
        let writer = {
            let guard = self.state.lock().unwrap();
            guard
                .writer
                .clone()
                .ok_or_else(|| anyhow!("file handle writer not initialized"))?
        };
        let written = writer
            .write_at_with_unique(offset, data, request_unique)
            .await?;
        self.update_offset(offset + written as u64);
        Ok(written)
    }

    pub(crate) async fn flush(&self) -> anyhow::Result<()> {
        let writer = {
            let guard = self.state.lock().unwrap();
            guard
                .writer
                .clone()
                .ok_or_else(|| anyhow!("file handle writer not initialized"))?
        };
        writer.flush().await?;
        Ok(())
    }

    pub(crate) async fn lock_write(&self) -> FileHandleWriteGuard {
        let guard = self.gate.write_lock().await;
        FileHandleWriteGuard { _guard: guard }
    }

    #[cfg(feature = "workspace")]
    pub(crate) async fn lock_read(&self) -> FileHandleReadGuard {
        FileHandleReadGuard {
            guard: self.gate.read_lock().await,
        }
    }

    /// The caller holds the inode mutation lock before this handle gate, and
    /// owns the complete request fence and logical delivery accounting.
    #[cfg(feature = "workspace")]
    pub(crate) async fn read_into_unaccounted_locked(
        &self,
        guard: &FileHandleReadGuard,
        offset: u64,
        output: &mut [u8],
        delivery: Option<Arc<crate::cadapter::read_observer::OperationDelivery>>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            Arc::ptr_eq(&guard.guard.gate, &self.gate),
            "wrong handle read gate"
        );
        let reader = self
            .state
            .lock()
            .unwrap()
            .reader
            .clone()
            .ok_or_else(|| anyhow!("file handle reader not initialized"))?;
        reader
            .read_at_into_unaccounted(offset, output, delivery)
            .await
    }
}

#[cfg(feature = "workspace")]
pub(crate) struct FileHandleReadGuard {
    guard: HandleReadGuard,
}

/// The same file object survives validation, mutation and flush. Sharing the
/// pin avoids taking a second read lock behind an already-queued close.
pub(crate) struct PinnedFileHandle<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    pub(crate) handle: Arc<FileHandle<B, M>>,
    _guard: Arc<OwnedRwLockReadGuard<()>>,
}

impl<B, M> Clone for PinnedFileHandle<B, M>
where
    B: BlockStore + Send + Sync + 'static,
    M: MetaLayer + Send + Sync + 'static,
{
    fn clone(&self) -> Self {
        Self {
            handle: self.handle.clone(),
            _guard: self._guard.clone(),
        }
    }
}

pub(crate) struct FileHandleWriteGuard {
    _guard: HandleWriteGuard,
}

#[allow(dead_code)]
#[derive(Clone, Copy)]
pub(crate) struct HandleFlags {
    pub(crate) read: bool,
    pub(crate) write: bool,
    pub(crate) append: bool,
}

impl HandleFlags {
    pub(crate) const fn new(read: bool, write: bool, append: bool) -> Self {
        Self {
            read,
            write,
            append,
        }
    }
}

/// Directory handle for caching directory listing during opendir-releasedir lifecycle
pub struct DirHandle {
    pub(crate) ino: i64,
    pub(crate) attr: Option<FileAttr>,
    pub(crate) entries: Vec<DirEntry>,
    pub(crate) page_source: Option<Arc<dyn DirectoryPageSource>>,
    pub(crate) has_been_read: AtomicBool,
    #[allow(dead_code)]
    pub(crate) opened_at: Instant,
    /// Background task handle for batch attribute prefetching
    pub(crate) prefetch_task: Option<JoinHandle<()>>,
    /// Flag indicating whether prefetch task has completed
    pub(crate) prefetch_done: Arc<AtomicBool>,
    _memory_guard: Option<crate::meta::layer::MetadataMemoryGuard>,
}

impl DirHandle {
    #[allow(unused)]
    pub(crate) fn new(ino: i64, entries: Vec<DirEntry>) -> Self {
        Self {
            ino,
            attr: None,
            entries,
            page_source: None,
            has_been_read: AtomicBool::new(false),
            opened_at: Instant::now(),
            prefetch_task: None,
            prefetch_done: Arc::new(AtomicBool::new(false)),
            _memory_guard: None,
        }
    }

    pub(crate) fn with_prefetch_task(
        ino: i64,
        entries: Vec<DirEntry>,
        task: JoinHandle<()>,
        done_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            ino,
            attr: None,
            entries,
            page_source: None,
            has_been_read: AtomicBool::new(false),
            opened_at: Instant::now(),
            prefetch_task: Some(task),
            prefetch_done: done_flag,
            _memory_guard: None,
        }
    }

    pub(crate) fn new_paged(ino: i64, page_source: Arc<dyn DirectoryPageSource>) -> Self {
        Self {
            ino,
            attr: None,
            entries: Vec::new(),
            page_source: Some(page_source),
            has_been_read: AtomicBool::new(false),
            opened_at: Instant::now(),
            prefetch_task: None,
            prefetch_done: Arc::new(AtomicBool::new(true)),
            _memory_guard: None,
        }
    }

    pub(crate) fn with_attr(mut self, attr: FileAttr) -> Self {
        self.attr = Some(attr);
        self
    }
    pub(crate) fn with_memory_guard(
        mut self,
        guard: Option<crate::meta::layer::MetadataMemoryGuard>,
    ) -> Self {
        self._memory_guard = guard;
        self
    }

    /// Get entries starting from offset, limited to MAX_READDIR_ENTRIES
    pub(crate) fn get_entries(&self, offset: u64) -> Vec<DirEntry> {
        self.has_been_read.store(true, Ordering::Release);
        if self.page_source.is_some() {
            return Vec::new();
        }
        let start = offset as usize;
        if start >= self.entries.len() {
            return Vec::new();
        }
        let end = std::cmp::min(start + MAX_READDIR_ENTRIES, self.entries.len());
        self.entries[start..end].to_vec()
    }

    pub(crate) async fn get_entries_page(
        &self,
        offset: u64,
        max_entries: usize,
    ) -> Result<Vec<DirEntry>, MetaError> {
        self.get_entries_page_raw(offset, max_entries)
            .await?
            .into_iter()
            .map(|entry| {
                let name = String::from_utf8(entry.name).map_err(|_| MetaError::InvalidFilename)?;
                Ok(DirEntry {
                    name,
                    ino: entry.ino,
                    kind: entry.kind,
                })
            })
            .collect()
    }

    pub(crate) async fn get_entries_page_raw(
        &self,
        offset: u64,
        max_entries: usize,
    ) -> Result<Vec<RawDirEntry>, MetaError> {
        self.has_been_read.store(true, Ordering::Release);
        if let Some(source) = &self.page_source {
            return source.read_page(self.ino, offset, max_entries).await;
        }
        let start = usize::try_from(offset).unwrap_or(usize::MAX);
        if start >= self.entries.len() || max_entries == 0 {
            return Ok(Vec::new());
        }
        let end = start
            .saturating_add(max_entries.min(MAX_READDIR_ENTRIES))
            .min(self.entries.len());
        Ok(self.entries[start..end]
            .iter()
            .map(|entry| RawDirEntry {
                name: entry.name.as_bytes().to_vec(),
                ino: entry.ino,
                kind: entry.kind,
            })
            .collect())
    }

    pub(crate) async fn get_entries_page_raw_owned(
        &self,
        offset: u64,
        max_entries: usize,
    ) -> Result<OwnedDirectoryPage, MetaError> {
        self.has_been_read.store(true, Ordering::Release);
        if let Some(source) = &self.page_source {
            source.read_page_owned(self.ino, offset, max_entries).await
        } else {
            self.get_entries_page_raw(offset, max_entries)
                .await
                .map(OwnedDirectoryPage::from)
        }
    }

    pub(crate) fn is_paged(&self) -> bool {
        self.page_source.is_some()
    }

    /// Get total number of entries
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Check if directory is empty
    #[allow(dead_code)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Drop for DirHandle {
    fn drop(&mut self) {
        // Abort prefetch task if still running
        if let Some(task) = self.prefetch_task.take() {
            let is_done = self.prefetch_done.load(Ordering::Acquire);
            if !is_done {
                tracing::trace!("Aborting prefetch task for dir ino={}", self.ino);
                task.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct RawPageSource;

    #[async_trait]
    impl DirectoryPageSource for RawPageSource {
        async fn read_page(
            &self,
            _ino: i64,
            _child_offset: u64,
            _max_entries: usize,
        ) -> Result<Vec<RawDirEntry>, MetaError> {
            Ok(vec![RawDirEntry {
                name: vec![b'a', 0xff, b'b'],
                ino: 7,
                kind: crate::meta::store::FileType::File,
            }])
        }
    }

    #[tokio::test]
    async fn paged_handle_preserves_raw_name_bytes_until_fuse_boundary() {
        let handle = DirHandle::new_paged(1, Arc::new(RawPageSource));
        let raw = handle.get_entries_page_raw(0, 256).await.unwrap();
        assert_eq!(raw[0].name, vec![b'a', 0xff, b'b']);
        assert!(matches!(
            handle.get_entries_page(0, 256).await,
            Err(MetaError::InvalidFilename)
        ));
    }

    #[test]
    fn write_dirty_state_tracks_extending_writes_without_timestamp_update() {
        let state = WriteDirtyState::from_bits(WRITE_DIRTY_DATA);

        assert!(state.dirty);
        assert!(!state.needs_timestamp_update);
    }

    #[test]
    fn write_dirty_state_merge_keeps_timestamp_requirement() {
        let mut state = WriteDirtyState::from_bits(WRITE_DIRTY_DATA);
        state.merge(WriteDirtyState::from_bits(
            WRITE_DIRTY_DATA | WRITE_DIRTY_NEEDS_TIMESTAMP,
        ));

        assert!(state.dirty);
        assert!(state.needs_timestamp_update);
    }
}
