use super::*;
use crate::chunk::{ChunkLayout, store::InMemoryBlockStore};
use crate::vfs::fs::VFS;
use crate::workspace::catalog::MarkDeleting;
use crate::workspace::lifecycle::LeaseValidity;
use crate::workspace::meta_layer::row_cache::RowKey;
use asyncfuse::raw::{Filesystem, Request};
use std::ffi::OsStr;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

// Moved from tests/fuse_cache_ttl.rs so the clock can remain private and
// test-only while exercising the real metadata and FUSE entry points.
#[tokio::test]
async fn cache_fill_detects_other_writer_and_forced_discard() {
    let meta = Arc::new(test_meta().await);
    let other = WorkspaceMetaLayer::new(meta.store().clone(), meta.view_context().await);
    let root = meta.root_ino();
    let ino = other.create_file(root, "old".into()).await.unwrap();
    let ttl = Duration::from_millis(20);
    meta.kernel_cache.lock().await.now = Some(Instant::now());
    let deadline = meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();
    other.rename(root, "old", root, "new".into()).await.unwrap();

    // A hit just before expiry must preserve the original checked deadline,
    // regardless of how long the external rename actually took.
    meta.kernel_cache.lock().await.now = Some(deadline - Duration::from_nanos(1));
    assert_eq!(
        meta.kernel_metadata_cache_deadline(ttl).await.unwrap(),
        Some(deadline),
        "cache hits must not slide the checked deadline"
    );
    meta.kernel_cache.lock().await.now = Some(deadline);
    let refreshed = meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();
    assert!(refreshed > deadline);
    assert_eq!(refreshed, deadline + ttl);

    let fs = VFS::new_workspace(
        ChunkLayout::default(),
        InMemoryBlockStore::new(),
        meta.clone(),
    )
    .unwrap();
    fs.set_fuse_cache_ttl(ttl);
    let req = Request::default();
    assert!(
        Filesystem::lookup(&fs, req, root as u64, OsStr::new("old"))
            .await
            .is_err()
    );
    assert_eq!(
        Filesystem::lookup(&fs, req, root as u64, OsStr::new("new"))
            .await
            .unwrap()
            .attr
            .ino,
        ino as u64
    );
    meta.store()
        .mark_workspace_deleting(MarkDeleting {
            workspace_id: meta.view_context().await.workspace_id,
            force_fence_lease: true,
        })
        .await
        .unwrap();
    meta.kernel_cache.lock().await.now = Some(refreshed);
    assert!(meta.kernel_metadata_cache_deadline(ttl).await.is_err());
    assert!(
        Filesystem::getattr(&fs, req, ino as u64, None, 0)
            .await
            .is_err(),
        "a cached inode cannot refill after forced discard"
    );
}

#[tokio::test]
async fn local_commits_preserve_unrelated_upper_rows_across_kernel_cache_refresh() {
    let validity = Arc::new(LeaseValidity::new(Instant::now(), Duration::from_secs(60)));
    let meta = Arc::new(
        test_meta()
            .await
            .with_upper_row_cache(Duration::from_secs(60))
            .with_lease_bound_row_cache(validity),
    );
    let root = meta.root_ino();
    let dir = meta.mkdir(root, "dir".into()).await.unwrap();
    let keep = meta.create_file(dir, "keep.txt".into()).await.unwrap();
    let touched = meta.create_file(root, "touched.txt".into()).await.unwrap();

    let ttl = Duration::from_millis(20);
    let t0 = Instant::now();
    meta.kernel_cache.lock().await.now = Some(t0);
    let deadline = meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();

    // Warm unrelated Inode, Permission, Dentry, and Directory rows.
    assert_eq!(meta.lookup(dir, "keep.txt").await.unwrap(), Some(keep));
    assert!(meta.stat(keep).await.unwrap().is_some());
    assert!(meta.inode_permissions(keep).await.unwrap().is_some());
    assert_eq!(meta.readdir(dir).await.unwrap().len(), 1);

    let chain = meta.chain().await.unwrap();
    let layers = [chain[0].layer_id, chain[1].layer_id];
    let cache = meta.upper_rows.as_ref().unwrap();
    assert!(
        meta.row_cache_counters
            .retained_bytes
            .load(Ordering::Relaxed)
            > 0
    );
    assert!(cache.get(&RowKey::Inode(keep)).is_some());
    assert!(cache.get(&RowKey::Permission(keep)).is_some());
    assert!(
        cache
            .get(&RowKey::Dentry(dir, b"keep.txt".to_vec()))
            .is_some()
    );
    assert!(cache.get(&RowKey::Directory(layers, dir)).is_some());

    // Local commits on unrelated inodes/directories must NOT cause the next
    // kernel-cache refresh to wipe the entire UpperRowCache.
    meta.create_file(root, "sibling.txt".into()).await.unwrap();
    meta.set_attr(
        touched,
        &SetAttrRequest {
            mode: Some(0o600),
            ..Default::default()
        },
        SetAttrFlags::empty(),
    )
    .await
    .unwrap();

    meta.kernel_cache.lock().await.now = Some(deadline);
    let refreshed = meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refreshed, deadline + ttl);
    assert!(
        meta.row_cache_counters
            .retained_bytes
            .load(Ordering::Relaxed)
            > 0,
        "local commits must preserve retained upper rows across kernel-cache refresh"
    );
    assert!(cache.get(&RowKey::Inode(keep)).is_some());
    assert!(cache.get(&RowKey::Permission(keep)).is_some());
    assert!(
        cache
            .get(&RowKey::Dentry(dir, b"keep.txt".to_vec()))
            .is_some()
    );
    assert!(cache.get(&RowKey::Directory(layers, dir)).is_some());

    // An external writer mutating the head layer must still trigger full upper
    // row invalidation, even if this mount performs a subsequent local commit.
    let other = WorkspaceMetaLayer::new(meta.store().clone(), meta.view_context().await);
    other
        .create_file(root, "from-other.txt".into())
        .await
        .unwrap();
    meta.create_file(root, "after-other.txt".into())
        .await
        .unwrap();

    meta.kernel_cache.lock().await.now = Some(refreshed);
    meta.kernel_metadata_cache_deadline(ttl).await.unwrap();
    assert!(
        cache.get(&RowKey::Inode(keep)).is_none(),
        "external sequence jump must still invalidate upper rows"
    );
}

#[tokio::test]
async fn workspace_flush_elides_redundant_mtime_ctime_commit() {
    let meta = Arc::new(test_meta().await);
    let fs = VFS::new_workspace(
        ChunkLayout::default(),
        InMemoryBlockStore::new(),
        meta.clone(),
    )
    .unwrap();

    let root = meta.root_ino();
    let ino = meta.create_file(root, "flush-ts.bin".into()).await.unwrap();
    let initial_attr = meta.stat(ino).await.unwrap().unwrap();
    let fh = fs
        .open(ino, initial_attr.clone(), true, true, false)
        .await
        .unwrap();

    let head_seq = || {
        let store = meta.store().clone();
        let meta = meta.clone();
        async move {
            let view = meta.view_context().await;
            store
                .load_layer(view.head_layer_id)
                .await
                .unwrap()
                .next_sequence
        }
    };

    // 1. Extending write + flush: only 1 versioned data commit (1 inode + 1 extent = +2 seq),
    // no redundant update_mtime_ctime set_attr commit (+1 extra seq).
    let seq_before = head_seq().await;
    fs.write(fh, 0, b"hello").await.unwrap();
    fs.flush_dirty_handle_snapshot(fh).await.unwrap();
    let seq_after_extend = head_seq().await;
    assert_eq!(
        seq_after_extend - seq_before,
        2,
        "extending flush should issue only the MetaLayer::write commit"
    );
    let after_extend = meta.stat(ino).await.unwrap().unwrap();
    assert_eq!(after_extend.size, 5);
    assert!(after_extend.mtime >= initial_attr.mtime);
    assert!(after_extend.ctime >= initial_attr.ctime);

    // 2. Cached in-place overwrite + handle flush: still 1 commit (+2 seq), no second CAS.
    fs.write_cached_ino_for_handle(ino, fh, 0, b"world", 1)
        .await
        .unwrap();
    fs.flush_dirty_handle_snapshot(fh).await.unwrap();
    let seq_after_overwrite = head_seq().await;
    assert_eq!(
        seq_after_overwrite - seq_after_extend,
        2,
        "cached overwrite flush should not issue a second update_mtime_ctime commit"
    );
    let after_overwrite = meta.stat(ino).await.unwrap().unwrap();
    assert!(after_overwrite.mtime >= after_extend.mtime);
    assert!(after_overwrite.ctime >= after_extend.ctime);

    // 3. Stateless cached write + flush_inode_required: still 1 commit (+2 seq).
    fs.write_cached_ino(ino, 0, b"stat!", 2).await.unwrap();
    fs.flush_inode_required(ino as u64).await.unwrap();
    let seq_after_stateless = head_seq().await;
    assert_eq!(
        seq_after_stateless - seq_after_overwrite,
        2,
        "stateless flush_inode_required should not issue a second update_mtime_ctime commit"
    );
    assert_eq!(fs.read(fh, 0, 5).await.unwrap(), b"stat!");

    fs.close(fh).await.unwrap();
}
