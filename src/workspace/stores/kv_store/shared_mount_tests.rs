use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::{
    KvWorkspaceStore, MemoryBackend, RedisWorkspaceBackend, TiKvWorkspaceBackend, budgeted_kv_store,
};
use crate::chunk::layout::ChunkLayout;
use crate::chunk::store::InMemoryBlockStore;
use crate::meta::layer::MetaLayer;
use crate::vfs::config::VFSConfig;
use crate::vfs::error::VfsError;
use crate::vfs::fs::VFS;
use crate::workspace::admin::inspect_workspace;
use crate::workspace::catalog::{
    AcquireLease, CreateVolumeRoot, MarkDeleting, ReleaseLease, RenewLease, WorkspaceStore,
};
use crate::workspace::error::WorkspaceError;
use crate::workspace::gc::{CatalogGcBlocks, WorkspaceGc};
use crate::workspace::ids::{LayerId, LeaseId, WorkspaceId};
use crate::workspace::lifecycle::{WorkspaceLifecycle, WorkspaceMountSession};
use crate::workspace::meta_layer::WorkspaceMetaLayer;
use crate::workspace::model::{MountMode, WORKSPACE_SCHEMA_VERSION};
use crate::workspace::stores::kv_backend::WorkspaceKvBackend;

type SharedTestVfs<B> = VFS<InMemoryBlockStore, WorkspaceMetaLayer<KvWorkspaceStore<B>>>;

/// Deterministic non-repeating byte pattern (direct byte-for-byte testing only, no hashes).
fn pattern_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|i| {
            let mix = ((i as u64).wrapping_mul(131) ^ ((i as u64) >> 5)) as u8;
            mix.wrapping_add(seed).wrapping_add((i % 251) as u8)
        })
        .collect()
}

async fn read_entire_file<B: WorkspaceKvBackend>(fs: &SharedTestVfs<B>, path: &str) -> Vec<u8> {
    let attr = fs.stat(path).await.expect("stat file");
    let fh = fs
        .open(attr.ino, attr.clone(), true, false, false)
        .await
        .expect("open file for read");
    let mut out = Vec::with_capacity(attr.size as usize);
    let mut offset = 0u64;
    while offset < attr.size {
        let to_read = ((attr.size - offset) as usize).min(64 * 1024);
        let chunk = fs.read(fh, offset, to_read).await.expect("read file");
        assert!(!chunk.is_empty(), "unexpected early EOF on {path}");
        offset += chunk.len() as u64;
        out.extend_from_slice(&chunk);
    }
    fs.close(fh).await.expect("close read handle");
    out
}

async fn write_range_and_close<B: WorkspaceKvBackend>(
    fs: &SharedTestVfs<B>,
    path: &str,
    offset: u64,
    data: &[u8],
) {
    let attr = fs.stat(path).await.expect("stat file for write");
    let fh = fs
        .open(attr.ino, attr, true, true, false)
        .await
        .expect("open file for write");
    let written = fs.write(fh, offset, data).await.expect("write file");
    assert_eq!(written, data.len());
    fs.close(fh).await.expect("close write handle");
}

async fn open_shared_mount<B: WorkspaceKvBackend>(
    store: Arc<KvWorkspaceStore<B>>,
    blocks: Arc<InMemoryBlockStore>,
    workspace_id: WorkspaceId,
    holder_generation: u64,
    layout: ChunkLayout,
) -> (
    WorkspaceMountSession<KvWorkspaceStore<B>>,
    Arc<WorkspaceMetaLayer<KvWorkspaceStore<B>>>,
    SharedTestVfs<B>,
) {
    let session = WorkspaceMountSession::acquire_shared(
        store.clone(),
        workspace_id,
        holder_generation,
        Duration::from_secs(60),
        Duration::from_secs(20),
    )
    .await
    .expect("acquire shared mount session");
    let meta = Arc::new(
        WorkspaceMetaLayer::with_chunk_size(store, session.view.clone(), layout.chunk_size)
            .with_mount_mode(MountMode::Shared)
            .with_empty_query_cache(false)
            .with_untouched_upper_fast_path(false)
            .with_packed_untouched_tracker(false),
    );
    meta.initialize().await.expect("initialize shared meta");
    let fs = VFS::from_workspace_components(VFSConfig::new(layout), blocks, meta.clone())
        .expect("build shared VFS")
        .with_fuse_keep_cache(Some(false));
    fs.set_fuse_cache_ttl(Duration::from_secs(1));
    (session, meta, fs)
}

async fn setup_forked_workspace_with_base_file<B: WorkspaceKvBackend>(
    store: &Arc<KvWorkspaceStore<B>>,
    blocks: &Arc<InMemoryBlockStore>,
    layout: ChunkLayout,
    base_bytes: &[u8],
) -> WorkspaceId {
    store
        .initialize_workspace_schema()
        .await
        .expect("init schema");
    let seed_ws_id = WorkspaceId::new();
    store
        .create_volume_root(CreateVolumeRoot {
            upper_bucket: None,
            volume_format: "workspace".into(),
            schema_version: WORKSPACE_SCHEMA_VERSION,
            volume_id: Uuid::now_v7(),
            workspace_id: seed_ws_id,
            root_layer_id: LayerId::new(),
            writable_layer_id: LayerId::new(),
            owner_id: Some("shared-test-seed".into()),
        })
        .await
        .expect("create seed volume root");

    // Populate the seed workspace via Exclusive mount, seal it as an immutable
    // base layer, and fork a fresh child workspace so inherited-base overwrite
    // and truncate-extend boundaries are exercised end-to-end.
    let (seed_session, seed_meta, seed_fs) = {
        let session = WorkspaceMountSession::acquire(
            store.clone(),
            seed_ws_id,
            1,
            Duration::from_secs(60),
            Duration::from_secs(20),
        )
        .await
        .expect("acquire exclusive seed session");
        let meta = Arc::new(WorkspaceMetaLayer::with_chunk_size(
            store.clone(),
            session.view.clone(),
            layout.chunk_size,
        ));
        meta.initialize().await.expect("init seed meta");
        let fs =
            VFS::from_workspace_components(VFSConfig::new(layout), blocks.clone(), meta.clone())
                .expect("build seed VFS");
        (session, meta, fs)
    };
    seed_fs
        .create_file("/inherited.bin")
        .await
        .expect("create inherited.bin");
    write_range_and_close(&seed_fs, "/inherited.bin", 0, base_bytes).await;
    drop(seed_fs);
    drop(seed_meta);
    seed_session.release().await.expect("release seed session");

    let sealed = crate::workspace::test_base_fixture::install_test_base(store, seed_ws_id).await;
    let children = WorkspaceLifecycle::new(store.clone())
        .fork_revision(sealed.revision, 1, Some("shared-test-child".into()))
        .await
        .expect("fork child workspace");
    children[0].workspace_id
}

/// Full shared multi-mount correctness contract run identically against Memory,
/// real Redis, and real TiKV backends. All content checks are 100% direct
/// byte-for-byte comparisons (zero hashes/checksums).
async fn shared_multi_mount_contract<B: WorkspaceKvBackend>(
    store_a: Arc<KvWorkspaceStore<B>>,
    store_b: Arc<KvWorkspaceStore<B>>,
) {
    let layout = ChunkLayout::default();
    let blocks = Arc::new(InMemoryBlockStore::new());
    let base_bytes = pattern_bytes(64 * 1024, 0x11);
    let workspace_id =
        setup_forked_workspace_with_base_file(&store_a, &blocks, layout, &base_bytes).await;

    let (session_a, meta_a, fs_a) =
        open_shared_mount(store_a.clone(), blocks.clone(), workspace_id, 101, layout).await;
    let (session_b, meta_b, fs_b) =
        open_shared_mount(store_b.clone(), blocks.clone(), workspace_id, 202, layout).await;

    // 0. Both shared sessions are registered, lease_validity is non-authoritative,
    //    and Exclusive lease / non-force discard are rejected while active.
    assert!(!session_a.lease_validity().authoritative());
    assert!(!session_b.lease_validity().authoritative());
    assert!(meta_a.shared_multi_mount());
    assert!(meta_b.shared_multi_mount());
    let view = inspect_workspace(store_a.as_ref(), workspace_id)
        .await
        .expect("inspect workspace");
    assert_eq!(view.shared_sessions.len(), 2);
    assert!(matches!(
        store_a
            .acquire_lease(AcquireLease {
                workspace_id,
                lease_id: LeaseId::new(),
                holder_generation: 999,
                ttl_ns: Duration::from_secs(30).as_nanos() as u64,
            })
            .await,
        Err(WorkspaceError::Busy)
    ));
    assert!(matches!(
        store_a
            .mark_workspace_deleting(MarkDeleting {
                workspace_id,
                force_fence_lease: false,
            })
            .await,
        Err(WorkspaceError::Busy)
    ));

    // 1. Close-to-Open: Mount A creates + writes new file -> Mount B opens & reads byte-for-byte.
    let created_bytes = pattern_bytes(19 * 1024 + 37, 0x33);
    fs_a.create_file("/hello.bin")
        .await
        .expect("mount A create /hello.bin");
    write_range_and_close(&fs_a, "/hello.bin", 0, &created_bytes).await;
    let seen_by_b = read_entire_file(&fs_b, "/hello.bin").await;
    assert_eq!(seen_by_b, created_bytes);

    // 2. Close-to-Open sparse overwrite on inherited 64 KiB file:
    //    Mount B first reads the inherited file (warming Mount B's open stamp),
    //    Mount A overwrites middle 4 KiB [20480..24576] and closes,
    //    Mount B opens & reads byte-for-byte updated content.
    assert_eq!(read_entire_file(&fs_b, "/inherited.bin").await, base_bytes);
    let patch_4k = pattern_bytes(4096, 0x7A);
    write_range_and_close(&fs_a, "/inherited.bin", 20_480, &patch_4k).await;
    let mut expected_inherited = base_bytes.clone();
    expected_inherited[20_480..24_576].copy_from_slice(&patch_4k);
    assert_eq!(
        read_entire_file(&fs_b, "/inherited.bin").await,
        expected_inherited
    );

    // 3. Close-to-Open truncate-then-extend on inherited file (NO old base-byte resurrection!).
    fs_a.truncate("/inherited.bin", 4096)
        .await
        .expect("mount A truncate to 4K");
    assert_eq!(
        read_entire_file(&fs_b, "/inherited.bin").await,
        expected_inherited[..4096].to_vec()
    );
    fs_a.truncate("/inherited.bin", 32 * 1024)
        .await
        .expect("mount A extend to 32K");
    let mut expected_after_trunc_extend = vec![0u8; 32 * 1024];
    expected_after_trunc_extend[..4096].copy_from_slice(&base_bytes[..4096]);
    let actual_after_trunc_extend = read_entire_file(&fs_b, "/inherited.bin").await;
    assert_eq!(actual_after_trunc_extend, expected_after_trunc_extend);

    // 4. Close-to-Open rename & unlink visibility across mounts.
    fs_a.rename("/hello.bin", "/hello_renamed.bin")
        .await
        .expect("mount A rename");
    assert!(matches!(
        fs_b.stat("/hello.bin").await,
        Err(VfsError::NotFound { .. })
    ));
    assert_eq!(
        read_entire_file(&fs_b, "/hello_renamed.bin").await,
        created_bytes
    );
    fs_a.unlink("/hello_renamed.bin")
        .await
        .expect("mount A unlink");
    assert!(matches!(
        fs_b.stat("/hello_renamed.bin").await,
        Err(VfsError::NotFound { .. })
    ));

    // 5. Concurrent disjoint directory writes + concurrent same-directory writes.
    fs_a.mkdir_p("/dir_a").await.expect("mkdir /dir_a");
    fs_b.mkdir_p("/dir_b").await.expect("mkdir /dir_b");
    fs_a.mkdir_p("/shared_dir")
        .await
        .expect("mkdir /shared_dir");

    let (res_a, res_b) = tokio::join!(
        async {
            for i in 0..8usize {
                let p1 = format!("/dir_a/file_{i}.bin");
                fs_a.create_file(&p1).await.expect("create disjoint A");
                write_range_and_close(&fs_a, &p1, 0, &pattern_bytes(4096 + i * 17, 0x40 + i as u8))
                    .await;

                let p2 = format!("/shared_dir/a_{i}.bin");
                fs_a.create_file(&p2).await.expect("create shared A");
                write_range_and_close(&fs_a, &p2, 0, &pattern_bytes(2048 + i * 13, 0x80 + i as u8))
                    .await;
            }
        },
        async {
            for i in 0..8usize {
                let p1 = format!("/dir_b/file_{i}.bin");
                fs_b.create_file(&p1).await.expect("create disjoint B");
                write_range_and_close(&fs_b, &p1, 0, &pattern_bytes(4096 + i * 19, 0x60 + i as u8))
                    .await;

                let p2 = format!("/shared_dir/b_{i}.bin");
                fs_b.create_file(&p2).await.expect("create shared B");
                write_range_and_close(&fs_b, &p2, 0, &pattern_bytes(2048 + i * 23, 0xA0 + i as u8))
                    .await;
            }
        }
    );
    let _ = (res_a, res_b);
    for i in 0..8usize {
        assert_eq!(
            read_entire_file(&fs_b, &format!("/dir_a/file_{i}.bin")).await,
            pattern_bytes(4096 + i * 17, 0x40 + i as u8)
        );
        assert_eq!(
            read_entire_file(&fs_a, &format!("/dir_b/file_{i}.bin")).await,
            pattern_bytes(4096 + i * 19, 0x60 + i as u8)
        );
        assert_eq!(
            read_entire_file(&fs_b, &format!("/shared_dir/a_{i}.bin")).await,
            pattern_bytes(2048 + i * 13, 0x80 + i as u8)
        );
        assert_eq!(
            read_entire_file(&fs_a, &format!("/shared_dir/b_{i}.bin")).await,
            pattern_bytes(2048 + i * 23, 0xA0 + i as u8)
        );
    }
    let shared_dir_attr = fs_b.stat("/shared_dir").await.expect("stat /shared_dir");
    let mut names = meta_b
        .readdir(shared_dir_attr.ino)
        .await
        .expect("readdir /shared_dir")
        .into_iter()
        .map(|entry| entry.name)
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names.len(), 16);

    // 6. Concurrent same-file non-overlapping 4 KiB sparse overwrites -> CAS retry merges cleanly.
    fs_a.create_file("/striped.bin")
        .await
        .expect("create /striped.bin");
    let seg_a0 = pattern_bytes(4096, 0x12);
    let seg_b1 = pattern_bytes(4096, 0x23);
    let seg_a2 = pattern_bytes(4096, 0x34);
    let seg_b3 = pattern_bytes(4096, 0x45);
    let seg_a4 = pattern_bytes(4096, 0x56);
    let seg_b5 = pattern_bytes(4096, 0x67);
    tokio::join!(
        async {
            write_range_and_close(&fs_a, "/striped.bin", 0, &seg_a0).await;
            write_range_and_close(&fs_a, "/striped.bin", 8 * 1024, &seg_a2).await;
            write_range_and_close(&fs_a, "/striped.bin", 16 * 1024, &seg_a4).await;
        },
        async {
            write_range_and_close(&fs_b, "/striped.bin", 4 * 1024, &seg_b1).await;
            write_range_and_close(&fs_b, "/striped.bin", 12 * 1024, &seg_b3).await;
            write_range_and_close(&fs_b, "/striped.bin", 20 * 1024, &seg_b5).await;
        }
    );
    let mut expected_striped = Vec::with_capacity(24 * 1024);
    expected_striped.extend_from_slice(&seg_a0);
    expected_striped.extend_from_slice(&seg_b1);
    expected_striped.extend_from_slice(&seg_a2);
    expected_striped.extend_from_slice(&seg_b3);
    expected_striped.extend_from_slice(&seg_a4);
    expected_striped.extend_from_slice(&seg_b5);
    assert_eq!(
        read_entire_file(&fs_a, "/striped.bin").await,
        expected_striped
    );
    assert_eq!(
        read_entire_file(&fs_b, "/striped.bin").await,
        expected_striped
    );

    // 7. Concurrent rename race on the same source file: exactly one wins, bytes intact.
    let race_bytes = pattern_bytes(8192 + 55, 0x99);
    fs_a.create_file("/race_src.bin")
        .await
        .expect("create /race_src.bin");
    write_range_and_close(&fs_a, "/race_src.bin", 0, &race_bytes).await;
    let (ren_a, ren_b) = tokio::join!(
        fs_a.rename("/race_src.bin", "/race_dst_a.bin"),
        fs_b.rename("/race_src.bin", "/race_dst_b.bin"),
    );
    match (ren_a, ren_b) {
        (Ok(()), Err(VfsError::NotFound { .. })) => {
            assert_eq!(read_entire_file(&fs_b, "/race_dst_a.bin").await, race_bytes);
            assert!(matches!(
                fs_a.stat("/race_dst_b.bin").await,
                Err(VfsError::NotFound { .. })
            ));
        }
        (Err(VfsError::NotFound { .. }), Ok(())) => {
            assert_eq!(read_entire_file(&fs_a, "/race_dst_b.bin").await, race_bytes);
            assert!(matches!(
                fs_b.stat("/race_dst_a.bin").await,
                Err(VfsError::NotFound { .. })
            ));
        }
        other => panic!("unexpected concurrent rename race outcome: {other:?}"),
    }

    drop(fs_a);
    drop(fs_b);
    drop(meta_a);
    drop(meta_b);
    session_a.release().await.expect("release session A");
    session_b.release().await.expect("release session B");

    // After all shared sessions release, Exclusive lease acquisition succeeds again.
    let excl = store_a
        .acquire_lease(AcquireLease {
            workspace_id,
            lease_id: LeaseId::new(),
            holder_generation: 555,
            ttl_ns: Duration::from_secs(30).as_nanos() as u64,
        })
        .await
        .expect("exclusive lease succeeds after shared sessions release");
    // While Exclusive lease is active, Shared session acquisition is rejected with Busy.
    assert!(matches!(
        store_b
            .acquire_shared_session(AcquireLease {
                workspace_id,
                lease_id: LeaseId::new(),
                holder_generation: 556,
                ttl_ns: Duration::from_secs(30).as_nanos() as u64,
            })
            .await,
        Err(WorkspaceError::Busy)
    ));
    store_a
        .release_lease(ReleaseLease {
            lease_id: excl.lease_id,
            holder_generation: excl.holder_generation,
        })
        .await
        .expect("release exclusive lease");
}

#[tokio::test]
async fn memory_shared_multi_mount_contract_byte_for_byte() {
    let backend = MemoryBackend::default();
    let store_a = Arc::new(budgeted_kv_store(backend.clone()));
    let store_b = Arc::new(budgeted_kv_store(backend));
    shared_multi_mount_contract(store_a, store_b).await;
}

#[tokio::test]
async fn shared_mount_fuse_open_invalidates_keep_cache_on_remote_write() {
    use asyncfuse::raw::flags::FOPEN_KEEP_CACHE;
    use asyncfuse::raw::{Filesystem, Request};

    let backend = MemoryBackend::default();
    let store_a = Arc::new(budgeted_kv_store(backend.clone()));
    let store_b = Arc::new(budgeted_kv_store(backend));
    let layout = ChunkLayout::default();
    let blocks = Arc::new(InMemoryBlockStore::new());
    let base_bytes = pattern_bytes(16 * 1024, 0x21);
    let workspace_id =
        setup_forked_workspace_with_base_file(&store_a, &blocks, layout, &base_bytes).await;

    let (session_a, _meta_a, fs_a) =
        open_shared_mount(store_a.clone(), blocks.clone(), workspace_id, 11, layout).await;
    let (session_b, _meta_b, fs_b) =
        open_shared_mount(store_b.clone(), blocks.clone(), workspace_id, 22, layout).await;

    let attr = fs_b.stat("/inherited.bin").await.expect("stat on B");
    let ino = attr.ino as u64;

    // 1st FUSE open on B: stamp not yet observed -> FOPEN_KEEP_CACHE must be CLEAR.
    let first = Filesystem::open(&fs_b, Request::default(), ino, libc::O_RDONLY as u32)
        .await
        .expect("first open on B");
    assert_eq!(first.flags & FOPEN_KEEP_CACHE, 0);
    fs_b.close(first.fh).await.expect("close 1st");

    // 2nd FUSE open on B with no remote change -> FOPEN_KEEP_CACHE is SET.
    let second = Filesystem::open(&fs_b, Request::default(), ino, libc::O_RDONLY as u32)
        .await
        .expect("second open on B");
    assert_eq!(second.flags & FOPEN_KEEP_CACHE, FOPEN_KEEP_CACHE);
    fs_b.close(second.fh).await.expect("close 2nd");

    // Mount A overwrites middle bytes and closes.
    let patch = pattern_bytes(4096, 0xEE);
    write_range_and_close(&fs_a, "/inherited.bin", 4096, &patch).await;

    // 3rd FUSE open on B after remote write -> FOPEN_KEEP_CACHE MUST BE CLEAR!
    let third = Filesystem::open(&fs_b, Request::default(), ino, libc::O_RDONLY as u32)
        .await
        .expect("third open on B");
    assert_eq!(third.flags & FOPEN_KEEP_CACHE, 0);
    let data = fs_b
        .read(third.fh, 0, base_bytes.len())
        .await
        .expect("read updated bytes on B");
    fs_b.close(third.fh).await.expect("close 3rd");
    let mut expected = base_bytes.clone();
    expected[4096..8192].copy_from_slice(&patch);
    assert_eq!(data, expected);

    // 4th FUSE open on B with no further change -> FOPEN_KEEP_CACHE is SET again.
    let fourth = Filesystem::open(&fs_b, Request::default(), ino, libc::O_RDONLY as u32)
        .await
        .expect("fourth open on B");
    assert_eq!(fourth.flags & FOPEN_KEEP_CACHE, FOPEN_KEEP_CACHE);
    fs_b.close(fourth.fh).await.expect("close 4th");

    drop(fs_a);
    drop(fs_b);
    session_a.release().await.unwrap();
    session_b.release().await.unwrap();
}

#[tokio::test]
async fn shared_mount_peer_expiry_and_gc_retains_live_peer_slices() {
    let backend = MemoryBackend::default();
    let store = Arc::new(budgeted_kv_store(backend));
    let layout = ChunkLayout::default();
    let blocks = Arc::new(InMemoryBlockStore::new());
    let base_bytes = pattern_bytes(32 * 1024, 0x55);
    let workspace_id =
        setup_forked_workspace_with_base_file(&store, &blocks, layout, &base_bytes).await;

    let short_ttl_ns = Duration::from_millis(250).as_nanos() as u64;
    let long_ttl_ns = Duration::from_secs(60).as_nanos() as u64;
    let sess_a = store
        .acquire_shared_session(AcquireLease {
            workspace_id,
            lease_id: LeaseId::new(),
            holder_generation: 1001,
            ttl_ns: short_ttl_ns,
        })
        .await
        .expect("acquire short-lived shared session A");
    let sess_b = store
        .acquire_shared_session(AcquireLease {
            workspace_id,
            lease_id: LeaseId::new(),
            holder_generation: 1002,
            ttl_ns: long_ttl_ns,
        })
        .await
        .expect("acquire live shared session B");

    // Mount B writes data into the workspace upper head layer.
    let ws_rec = store
        .load_workspace(workspace_id)
        .await
        .expect("load workspace");
    let view_b = crate::workspace::model::ViewContext {
        workspace_id,
        head_layer_id: ws_rec.head_layer_id,
        head_epoch: ws_rec.head_epoch,
        lease_id: sess_b.session_id,
        holder_generation: sess_b.holder_generation,
    };
    let meta_b = Arc::new(
        WorkspaceMetaLayer::with_chunk_size(store.clone(), view_b, layout.chunk_size)
            .with_mount_mode(MountMode::Shared),
    );
    meta_b.initialize().await.expect("init meta B");
    let fs_b =
        VFS::from_workspace_components(VFSConfig::new(layout), blocks.clone(), meta_b.clone())
            .expect("build VFS B");
    let live_payload = pattern_bytes(20 * 1024 + 9, 0xCC);
    fs_b.create_file("/peer_live.bin")
        .await
        .expect("create /peer_live.bin");
    write_range_and_close(&fs_b, "/peer_live.bin", 0, &live_payload).await;

    // Wait for Mount A's TTL to expire (simulating Mount A crash without renewal),
    // while renewing Mount B.
    tokio::time::sleep(Duration::from_millis(350)).await;
    store
        .renew_shared_session(RenewLease {
            lease_id: sess_b.session_id,
            holder_generation: 1002,
            ttl_ns: long_ttl_ns,
        })
        .await
        .expect("renew live peer session B");

    let reaped = store
        .reap_expired_leases()
        .await
        .expect("reap expired leases");
    assert_eq!(reaped, 1, "only crashed session A should be reaped");

    let all_sessions = store
        .list_shared_sessions(workspace_id)
        .await
        .expect("list shared sessions");
    let active_sessions: Vec<_> = all_sessions
        .iter()
        .filter(|s| s.state == crate::workspace::model::LeaseState::Active)
        .collect();
    let expired_sessions: Vec<_> = all_sessions
        .iter()
        .filter(|s| s.state == crate::workspace::model::LeaseState::Expired)
        .collect();
    assert_eq!(active_sessions.len(), 1);
    assert_eq!(active_sessions[0].session_id, sess_b.session_id);
    assert_eq!(expired_sessions.len(), 1);
    assert_eq!(expired_sessions[0].session_id, sess_a.session_id);

    // Non-force discard is STILL rejected because peer session B is live.
    assert!(matches!(
        store
            .mark_workspace_deleting(MarkDeleting {
                workspace_id,
                force_fence_lease: false,
            })
            .await,
        Err(WorkspaceError::Busy)
    ));

    // Running GC MUST preserve Mount B's active layer & S3 slices.
    let gc = WorkspaceGc::new(
        store.clone(),
        Arc::new(CatalogGcBlocks::new(store.clone(), blocks.clone())),
        layout,
        Duration::ZERO,
        Duration::ZERO,
    );
    gc.run_once().await.expect("run GC with live shared peer");

    // Mount B continues to read its own data and base data byte-for-byte intact,
    // and can still write new data.
    assert_eq!(
        read_entire_file(&fs_b, "/peer_live.bin").await,
        live_payload
    );
    assert_eq!(
        read_entire_file(&fs_b, "/inherited.bin").await,
        base_bytes
    );
    let more_payload = pattern_bytes(8192, 0xDD);
    fs_b.create_file("/after_peer_crash.bin")
        .await
        .expect("create after peer crash");
    write_range_and_close(&fs_b, "/after_peer_crash.bin", 0, &more_payload).await;
    assert_eq!(
        read_entire_file(&fs_b, "/after_peer_crash.bin").await,
        more_payload
    );

    // Crashed session A can no longer renew.
    assert!(matches!(
        store
            .renew_shared_session(RenewLease {
                lease_id: sess_a.session_id,
                holder_generation: 1001,
                ttl_ns: long_ttl_ns,
            })
            .await,
        Err(WorkspaceError::Fenced | WorkspaceError::LeaseNotFound(_))
    ));

    drop(fs_b);
    drop(meta_b);
    store
        .release_shared_session(ReleaseLease {
            lease_id: sess_b.session_id,
            holder_generation: 1002,
        })
        .await
        .expect("release session B");
}

#[tokio::test]
#[ignore = "requires BREWFS_TEST_REDIS_URL"]
async fn redis_shared_multi_mount_contract() {
    let url = std::env::var("BREWFS_TEST_REDIS_URL")
        .expect("BREWFS_TEST_REDIS_URL must point at an isolated Redis");
    let namespace = format!("sharedtest{}", Uuid::now_v7().simple());
    let backend_a = RedisWorkspaceBackend::connect(&url, &namespace)
        .await
        .unwrap();
    let backend_b = RedisWorkspaceBackend::connect(&url, &namespace)
        .await
        .unwrap();
    shared_multi_mount_contract(
        Arc::new(budgeted_kv_store(backend_a)),
        Arc::new(budgeted_kv_store(backend_b)),
    )
    .await;
}

#[tokio::test]
#[ignore = "requires BREWFS_TEST_TIKV_PD_ENDPOINTS"]
async fn tikv_shared_multi_mount_contract() {
    let Some(endpoints) = crate::test_support::tikv_endpoints() else {
        eprintln!("skip: BREWFS_TEST_TIKV_PD_ENDPOINTS is unset or empty");
        return;
    };
    let namespace = format!("sharedtest{}", Uuid::now_v7().simple());
    let backend_a = TiKvWorkspaceBackend::connect(endpoints.clone(), &namespace)
        .await
        .unwrap();
    let backend_b = TiKvWorkspaceBackend::connect(endpoints, &namespace)
        .await
        .unwrap();
    shared_multi_mount_contract(
        Arc::new(budgeted_kv_store(backend_a)),
        Arc::new(budgeted_kv_store(backend_b)),
    )
    .await;
}
