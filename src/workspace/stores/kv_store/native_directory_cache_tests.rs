mod native_directory_cache_tests {
    use super::*;
    use crate::meta::layer::MetaLayer;
    use crate::workspace::lifecycle::{LeaseValidity, WorkspaceMountSession};
    use crate::workspace::meta_layer::WorkspaceMetaLayer;
    use std::time::{Duration, Instant};

    type DirectoryMeta = WorkspaceMetaLayer<KvWorkspaceStore<MemoryBackend>>;

    async fn fixture() -> (
        MemoryBackend,
        Arc<KvWorkspaceStore<MemoryBackend>>,
        WorkspaceMountSession<KvWorkspaceStore<MemoryBackend>>,
        DirectoryMeta,
        i64,
        i64,
    ) {
        let backend = MemoryBackend::default();
        let store = Arc::new(budgeted_kv_store(backend.clone()));
        store.initialize_workspace_schema().await.unwrap();
        let workspace = store.create_volume_root(create_request(0)).await.unwrap();
        let mount = WorkspaceMountSession::acquire(
            store.clone(),
            workspace.workspace_id,
            1,
            Duration::from_secs(600),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        let meta = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096)
            .with_upper_row_cache(Duration::from_secs(600))
            .with_lease_bound_row_cache(mount.lease_validity());
        let root = meta.root_ino();
        let left = meta.mkdir(root, "left".into()).await.unwrap();
        let right = meta.mkdir(root, "right".into()).await.unwrap();
        meta.create_file(right, "right-seed".into()).await.unwrap();
        for index in 0..512 {
            meta.create_file(left, format!("file-{index:04}"))
                .await
                .unwrap();
        }
        (backend, store, mount, meta, left, right)
    }

    async fn observed_readdir(
        backend: &MemoryBackend,
        meta: &DirectoryMeta,
        parent: i64,
    ) -> (Vec<String>, u64) {
        let before = backend.scans.load(Ordering::Relaxed);
        let mut names = meta
            .readdir(parent)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>();
        let scans = backend.scans.load(Ordering::Relaxed) - before;
        names.sort();
        (names, scans)
    }

    fn assert_name_present(names: &[String], expected: &str) {
        assert!(names.iter().any(|name| name == expected), "{expected}");
    }

    fn assert_name_absent(names: &[String], expected: &str) {
        assert!(!names.iter().any(|name| name == expected), "{expected}");
    }

    #[tokio::test]
    async fn native_readdir_caches_512_rows_and_invalidates_each_namespace_change() {
        let (backend, store, mount, meta, left, right) = fixture().await;

        // No cache and an insufficient shared byte budget must still return the
        // complete listing and keep querying the backend on every call.
        let uncached = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096);
        for _ in 0..2 {
            let (names, scans) = observed_readdir(&backend, &uncached, left).await;
            assert_eq!(names.len(), 512);
            assert!(scans > 0);
        }
        let tiny_validity = Arc::new(LeaseValidity::new(Instant::now(), Duration::from_secs(600)));
        let tiny = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096)
            .with_upper_row_cache_bytes(Duration::from_secs(600), 1)
            .with_lease_bound_row_cache(tiny_validity);
        for _ in 0..2 {
            let (names, scans) = observed_readdir(&backend, &tiny, left).await;
            assert_eq!(names.len(), 512);
            assert!(scans > 0);
        }

        let (initial, initial_scans) = observed_readdir(&backend, &meta, left).await;
        assert_eq!(initial.len(), 512);
        assert!(initial_scans > 0);
        let (warm, warm_scans) = observed_readdir(&backend, &meta, left).await;
        assert_eq!(warm, initial);
        assert_eq!(
            warm_scans, 0,
            "a retained complete directory avoids rescanning"
        );

        // Creating a child invalidates its parent's complete listing.
        meta.create_file(left, "created".into()).await.unwrap();
        let (after_create, create_scans) = observed_readdir(&backend, &meta, left).await;
        assert!(create_scans > 0);
        assert_eq!(after_create.len(), 513);
        assert_name_present(&after_create, "created");
        let (_, create_warm_scans) = observed_readdir(&backend, &meta, left).await;
        assert_eq!(create_warm_scans, 0);

        // Same-directory rename invalidates that directory's cached list.
        meta.rename(left, "file-0000", left, "renamed".into())
            .await
            .unwrap();
        let (after_same_dir_rename, same_dir_scans) = observed_readdir(&backend, &meta, left).await;
        assert!(same_dir_scans > 0);
        assert_eq!(after_same_dir_rename.len(), 513);
        assert_name_absent(&after_same_dir_rename, "file-0000");
        assert_name_present(&after_same_dir_rename, "renamed");
        let (_, same_dir_warm_scans) = observed_readdir(&backend, &meta, left).await;
        assert_eq!(same_dir_warm_scans, 0);

        // Cross-directory rename invalidates both source and destination lists.
        let _ = observed_readdir(&backend, &meta, left).await;
        let (right_before, _) = observed_readdir(&backend, &meta, right).await;
        assert_eq!(right_before, vec!["right-seed".to_owned()]);
        meta.rename(left, "file-0001", right, "cross-moved".into())
            .await
            .unwrap();
        let (after_cross_left, cross_left_scans) = observed_readdir(&backend, &meta, left).await;
        assert!(cross_left_scans > 0);
        assert_eq!(after_cross_left.len(), 512);
        assert_name_absent(&after_cross_left, "file-0001");
        assert_eq!(observed_readdir(&backend, &meta, left).await.1, 0);
        let (after_cross_right, cross_right_scans) = observed_readdir(&backend, &meta, right).await;
        assert!(cross_right_scans > 0);
        assert_eq!(after_cross_right.len(), 2);
        assert_name_present(&after_cross_right, "cross-moved");
        assert_eq!(observed_readdir(&backend, &meta, right).await.1, 0);

        // Unlink invalidates the destination directory and removes the entry.
        meta.unlink(right, "cross-moved").await.unwrap();
        let (after_unlink, unlink_scans) = observed_readdir(&backend, &meta, right).await;
        assert!(unlink_scans > 0);
        assert_eq!(after_unlink, vec!["right-seed".to_owned()]);
        assert_eq!(observed_readdir(&backend, &meta, right).await.1, 0);

        // Once the local lease proof is revoked, a write through another
        // metadata view must be visible through a fresh backend listing.
        let validity = mount.lease_validity();
        validity.revoke();
        let writer = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096);
        writer
            .create_file(right, "created-after-lease-revocation".into())
            .await
            .unwrap();
        let (after_revoke, revoke_scans) = observed_readdir(&backend, &meta, right).await;
        assert!(revoke_scans > 0);
        assert_name_present(&after_revoke, "created-after-lease-revocation");
        let (after_revoke_again, revoke_again_scans) =
            observed_readdir(&backend, &meta, right).await;
        assert_eq!(after_revoke_again, after_revoke);
        assert!(
            revoke_again_scans > 0,
            "a revoked lease keeps the directory cache disabled"
        );
    }
}
