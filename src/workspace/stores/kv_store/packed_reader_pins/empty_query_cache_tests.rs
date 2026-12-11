//! Exercise negative caching through production metadata mutations and fences.
use super::*;
use crate::workspace::lifecycle::LeaseValidity;

fn lease() -> Arc<LeaseValidity> {
    Arc::new(LeaseValidity::new(
        std::time::Instant::now(),
        std::time::Duration::from_secs(600),
    ))
}

fn metric(f: &Fixture, suffix: &str) -> u64 {
    let stats = crate::vfs::stats::FsStats::new();
    assert!(f.meta.install_row_cache_stats(&stats));
    let prefix = format!("brewfs_workspace_upper_{suffix}_total ");
    stats
        .render()
        .lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap()
        .parse()
        .unwrap()
}

async fn read(f: &Fixture, offset: u64, length: u64) -> Vec<u8> {
    let prepared = f
        .meta
        .prepare_unified_read(400, 0, offset, length)
        .await
        .unwrap()
        .unwrap();
    let mut bytes = vec![0xff; length as usize];
    execute_unified_into(
        prepared.fetcher.as_ref(),
        offset,
        &prepared.plan,
        &mut bytes,
    )
    .await
    .unwrap();
    bytes
}

async fn names(f: &Fixture) -> Vec<Vec<u8>> {
    f.meta
        .opendir(1)
        .await
        .unwrap()
        .get_entries_page_raw_owned(0, 100)
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.name)
        .collect()
}

#[tokio::test]
async fn empty_query_cache_hits_are_range_bound_and_revocation_bypasses_them() {
    let validity = lease();
    let f = fixture_with_lease(false, packed().await, Some(validity.clone())).await;
    assert_eq!(read(&f, 0, 64).await, f.payload[..64]);
    let cold = metric(&f, "extent_queries");
    for _ in 0..3 {
        assert_eq!(read(&f, 0, 64).await, f.payload[..64]);
    }
    assert_eq!(metric(&f, "extent_queries"), cold);
    assert_eq!(metric(&f, "extent_empty_cache_hits"), 3);
    assert_eq!(read(&f, 64, 64).await, f.payload[64..128]);
    assert_eq!(metric(&f, "extent_queries"), cold + 1);
    assert_eq!(names(&f).await, vec![b"nonzero".to_vec()]);
    let dirs = metric(&f, "directory_queries");
    assert_eq!(names(&f).await, vec![b"nonzero".to_vec()]);
    assert_eq!(metric(&f, "directory_queries"), dirs);
    assert!(metric(&f, "directory_empty_cache_hits") > 0);
    // Revoked local proof still permits the existing authoritative remote
    // fence when the real lease is alive, but may never use negative rows.
    validity.revoke();
    read(&f, 0, 64).await;
    names(&f).await;
    assert_eq!(metric(&f, "extent_queries"), cold + 2);
    assert_eq!(metric(&f, "directory_queries"), dirs + 2);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_query_cache_does_not_hide_overwrites_holes_or_truncate_extend() {
    let f = fixture_with_lease(false, packed().await, Some(lease())).await;
    read(&f, 0, 256).await;
    read(&f, 0, 256).await;
    let fh = f
        .vfs
        .open(
            400,
            f.vfs.stat("/nonzero").await.unwrap(),
            true,
            true,
            false,
        )
        .await
        .unwrap();
    f.vfs.write(fh, 32, OVERWRITE).await.unwrap();
    f.vfs.flush(fh).await.unwrap();
    let mut expected = f.payload[..256].to_vec();
    expected[32..32 + OVERWRITE.len()].copy_from_slice(OVERWRITE);
    assert_eq!(read(&f, 0, 256).await, expected);
    let queries = metric(&f, "extent_queries");
    assert_eq!(read(&f, 0, 256).await, expected);
    assert_eq!(
        metric(&f, "extent_queries"),
        queries + 1,
        "positive rows are not negative-cache entries"
    );
    f.vfs
        .workspace_hole_fallocate_from_fuse(fh, 400, 80, 32, true)
        .await
        .unwrap();
    expected[80..112].fill(0);
    assert_eq!(read(&f, 0, 256).await, expected);
    f.vfs.truncate_inode(400, 64).await.unwrap();
    f.vfs.truncate_inode(400, 256).await.unwrap();
    expected[64..].fill(0);
    assert_eq!(read(&f, 0, 256).await, expected);
    f.vfs.close(fh).await.unwrap();
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_query_cache_does_not_hide_directory_edits_or_whiteouts() {
    let f = fixture_with_lease(false, packed().await, Some(lease())).await;
    names(&f).await;
    names(&f).await;
    let ino = f.meta.create_file(1, "new".into()).await.unwrap();
    assert_eq!(names(&f).await, vec![b"new".to_vec(), b"nonzero".to_vec()]);
    f.meta.rename(1, "new", 1, "renamed".into()).await.unwrap();
    f.meta.link(ino, 1, "alias").await.unwrap();
    f.meta.unlink(1, "nonzero").await.unwrap();
    assert_eq!(
        names(&f).await,
        vec![b"alias".to_vec(), b"renamed".to_vec()]
    );
    let queries = metric(&f, "directory_queries");
    assert_eq!(
        names(&f).await,
        vec![b"alias".to_vec(), b"renamed".to_vec()]
    );
    assert_eq!(
        metric(&f, "directory_queries"),
        queries + 2,
        "whiteouts must keep the upper merge active"
    );
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_query_cache_view_replacement_forces_refill() {
    let f = fixture_with_lease(false, packed().await, Some(lease())).await;
    read(&f, 0, 64).await;
    read(&f, 0, 64).await;
    names(&f).await;
    names(&f).await;
    let extent = metric(&f, "extent_queries");
    let directory = metric(&f, "directory_queries");
    f.meta
        .replace_view_context(f.meta.view_context().await)
        .await;
    read(&f, 0, 64).await;
    names(&f).await;
    assert_eq!(metric(&f, "extent_queries"), extent + 1);
    assert_eq!(metric(&f, "directory_queries"), directory + 2);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_query_cache_requires_an_authoritative_local_lease() {
    let f = fixture(false).await;
    read(&f, 0, 64).await;
    read(&f, 0, 64).await;
    names(&f).await;
    names(&f).await;
    assert_eq!(metric(&f, "extent_queries"), 2);
    assert_eq!(metric(&f, "extent_empty_cache_hits"), 0);
    assert_eq!(metric(&f, "directory_queries"), 4);
    assert_eq!(metric(&f, "directory_empty_cache_hits"), 0);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn untouched_packed_upper_serves_lookup_open_read_and_close_with_zero_backend_reads() {
    let validity = lease();
    let f = fixture_with_options(false, packed().await, Some(validity.clone()), true).await;
    // Warm the layer_pair once if not already cached, then zero all backend counters.
    let _ = f.meta.stat(1).await.unwrap();
    f.backend.timed_reads.store(0, Ordering::SeqCst);
    f.backend.consistent_reads.store(0, Ordering::SeqCst);
    f.backend.point_reads.store(0, Ordering::SeqCst);
    f.backend.bounded_reads.store(0, Ordering::SeqCst);

    for range in [0u64..64, 64..128, 128..256] {
        let (ino, attr) = f
            .meta
            .lookup_with_attr(1, "nonzero")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ino, 400);
        let fh = f.vfs.open(ino, attr, true, false, false).await.unwrap();
        let bytes = f
            .vfs
            .read(fh, range.start, (range.end - range.start) as usize)
            .await
            .unwrap();
        assert_eq!(bytes, f.payload[range.start as usize..range.end as usize]);
        f.vfs.close(fh).await.unwrap();
    }

    assert_eq!(f.backend.timed_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.consistent_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.point_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.bounded_reads.load(Ordering::SeqCst), 0);
    assert_eq!(metric(&f, "extent_queries"), 0);
    assert_eq!(metric(&f, "extent_empty_cache_hits"), 3);

    // Revoking lease proof immediately restores remote fenced queries.
    validity.revoke();
    let fh = f
        .vfs
        .open(
            400,
            f.vfs.stat("/nonzero").await.unwrap(),
            true,
            false,
            false,
        )
        .await
        .unwrap();
    assert_eq!(f.vfs.read(fh, 0, 64).await.unwrap(), f.payload[..64]);
    f.vfs.close(fh).await.unwrap();
    assert!(metric(&f, "extent_queries") > 0);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn untouched_packed_upper_immediately_observes_first_local_mutation() {
    let f = fixture_with_options(false, packed().await, Some(lease()), true).await;
    assert_eq!(read(&f, 0, 256).await, f.payload[..256]);
    assert_eq!(metric(&f, "extent_queries"), 0);

    let fh = f
        .vfs
        .open(
            400,
            f.vfs.stat("/nonzero").await.unwrap(),
            true,
            true,
            false,
        )
        .await
        .unwrap();
    f.vfs.write(fh, 16, OVERWRITE).await.unwrap();
    f.vfs.flush(fh).await.unwrap();
    let mut expected = f.payload[..256].to_vec();
    expected[16..16 + OVERWRITE.len()].copy_from_slice(OVERWRITE);
    assert_eq!(read(&f, 0, 256).await, expected);
    f.vfs.close(fh).await.unwrap();

    let created = f.meta.create_file(1, "created".into()).await.unwrap();
    assert_eq!(f.meta.lookup(1, "created").await.unwrap(), Some(created));
    f.meta.unlink(1, "nonzero").await.unwrap();
    assert!(
        f.meta
            .lookup_with_attr(1, "nonzero")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(names(&f).await, vec![b"created".to_vec()]);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn untouched_packed_upper_refreshes_expired_kernel_cache_deadline_with_zero_backend_reads() {
    let validity = lease();
    let f = fixture_with_options(false, packed().await, Some(validity.clone()), true).await;
    let ttl = std::time::Duration::from_millis(5);
    let mut prev = f
        .meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();
    f.backend.timed_reads.store(0, Ordering::SeqCst);
    f.backend.consistent_reads.store(0, Ordering::SeqCst);
    f.backend.point_reads.store(0, Ordering::SeqCst);
    f.backend.bounded_reads.store(0, Ordering::SeqCst);

    for _ in 0..3 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let next = f
            .meta
            .kernel_metadata_cache_deadline(ttl)
            .await
            .unwrap()
            .unwrap();
        assert!(next > prev);
        prev = next;
    }
    assert_eq!(f.backend.timed_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.consistent_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.point_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.bounded_reads.load(Ordering::SeqCst), 0);

    // Revoking local lease proof immediately restores remote authority checks.
    validity.revoke();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let _ = f
        .meta
        .kernel_metadata_cache_deadline(ttl)
        .await
        .unwrap()
        .unwrap();
    let remote_reads = f.backend.timed_reads.load(Ordering::SeqCst)
        + f.backend.consistent_reads.load(Ordering::SeqCst)
        + f.backend.point_reads.load(Ordering::SeqCst)
        + f.backend.bounded_reads.load(Ordering::SeqCst);
    assert!(remote_reads > 0);

    // Stopping reader admission fences subsequent kernel-cache refreshes.
    f.reader.stop_admission();
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    assert!(f.meta.kernel_metadata_cache_deadline(ttl).await.is_err());
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn per_entity_untouched_packed_tracker_isolates_untouched_entries_across_mutations() {
    let validity = lease();
    let f = fixture_with_options(false, packed().await, Some(validity.clone()), true).await;

    // Mutate an unrelated upper directory & file so head_layer_touched becomes true.
    let work_dir = f.meta.mkdir(1, "work".into()).await.unwrap();
    let work_file = f
        .meta
        .create_file(work_dir, "churn.txt".into())
        .await
        .unwrap();
    let wfh = f
        .vfs
        .open(
            work_file,
            f.meta.stat(work_file).await.unwrap().unwrap(),
            true,
            true,
            false,
        )
        .await
        .unwrap();
    f.vfs.write(wfh, 0, b"mutated-work").await.unwrap();
    f.vfs.flush(wfh).await.unwrap();
    f.vfs.close(wfh).await.unwrap();
    f.meta
        .set_xattr(work_file, "user.tag", b"v1", 0)
        .await
        .unwrap();

    // Reset all backend counters; untouched packed inode 400 (/nonzero) must
    // still serve stat, get_xattr, open, read, and close with ZERO backend reads.
    f.backend.timed_reads.store(0, Ordering::SeqCst);
    f.backend.consistent_reads.store(0, Ordering::SeqCst);
    f.backend.point_reads.store(0, Ordering::SeqCst);
    f.backend.bounded_reads.store(0, Ordering::SeqCst);
    let extent_queries_before = metric(&f, "extent_queries");

    let attr = f.meta.stat(400).await.unwrap().unwrap();
    assert_eq!(attr.size, f.payload.len() as u64);
    assert!(f.meta.get_xattr(400, "user.tag").await.unwrap().is_none());
    let fh = f.vfs.open(400, attr, true, false, false).await.unwrap();
    assert_eq!(f.vfs.read(fh, 0, 128).await.unwrap(), f.payload[..128]);
    assert_eq!(f.vfs.read(fh, 128, 128).await.unwrap(), f.payload[128..256]);
    f.vfs.close(fh).await.unwrap();

    assert_eq!(f.backend.timed_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.consistent_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.point_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f.backend.bounded_reads.load(Ordering::SeqCst), 0);
    assert_eq!(metric(&f, "extent_queries"), extent_queries_before);

    // Mutating inode 400 itself must be immediately visible.
    let fh = f
        .vfs
        .open(
            400,
            f.meta.stat(400).await.unwrap().unwrap(),
            true,
            true,
            false,
        )
        .await
        .unwrap();
    f.vfs.write(fh, 16, OVERWRITE).await.unwrap();
    f.vfs.flush(fh).await.unwrap();
    f.vfs.close(fh).await.unwrap();
    let mut expected = f.payload[..256].to_vec();
    expected[16..16 + OVERWRITE.len()].copy_from_slice(OVERWRITE);
    assert_eq!(read(&f, 0, 256).await, expected);

    // Disabling lease proof must restore remote fenced reads.
    validity.revoke();
    assert_eq!(read(&f, 0, 256).await, expected);
    f.reader.shutdown().await.unwrap();
}

#[tokio::test]
async fn packed_untouched_tracker_respects_disable_and_path_scope_configuration() {
    // 1. Disabling per-entity tracker reverts to legacy whole-workspace fast path.
    let f_disabled = fixture_with_untouched_config(
        false,
        packed().await,
        Some(lease()),
        true,
        false,
        Vec::new(),
    )
    .await;
    let _ = f_disabled.meta.mkdir(1, "work".into()).await.unwrap();
    let extent_before = metric(&f_disabled, "extent_queries");
    assert_eq!(read(&f_disabled, 0, 64).await, f_disabled.payload[..64]);
    assert!(
        metric(&f_disabled, "extent_queries") > extent_before,
        "disabling per-entity tracker must query upper extents after unrelated mutation"
    );
    f_disabled.reader.shutdown().await.unwrap();

    // 2. Scoping untouched paths to a non-matching path prevents /nonzero bypass.
    let f_scoped = fixture_with_untouched_config(
        false,
        packed().await,
        Some(lease()),
        true,
        true,
        vec!["/only-other-dir".into()],
    )
    .await;
    let extent_before = metric(&f_scoped, "extent_queries");
    assert_eq!(read(&f_scoped, 0, 64).await, f_scoped.payload[..64]);
    assert!(
        metric(&f_scoped, "extent_queries") > extent_before,
        "path outside configured packed_untouched_paths must query upper extents"
    );
    f_scoped.reader.shutdown().await.unwrap();

    // 3. Scoping untouched paths to /nonzero keeps /nonzero at zero backend reads even after mutation.
    let f_matched = fixture_with_untouched_config(
        false,
        packed().await,
        Some(lease()),
        true,
        true,
        vec!["/nonzero".into()],
    )
    .await;
    let _ = f_matched.meta.mkdir(1, "work".into()).await.unwrap();
    f_matched.backend.timed_reads.store(0, Ordering::SeqCst);
    f_matched
        .backend
        .consistent_reads
        .store(0, Ordering::SeqCst);
    f_matched.backend.point_reads.store(0, Ordering::SeqCst);
    f_matched.backend.bounded_reads.store(0, Ordering::SeqCst);
    let attr = f_matched.meta.stat(400).await.unwrap().unwrap();
    let fh = f_matched
        .vfs
        .open(400, attr, true, false, false)
        .await
        .unwrap();
    assert_eq!(
        f_matched.vfs.read(fh, 0, 64).await.unwrap(),
        f_matched.payload[..64]
    );
    f_matched.vfs.close(fh).await.unwrap();
    assert_eq!(f_matched.backend.timed_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f_matched.backend.consistent_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f_matched.backend.point_reads.load(Ordering::SeqCst), 0);
    assert_eq!(f_matched.backend.bounded_reads.load(Ordering::SeqCst), 0);
    f_matched.reader.shutdown().await.unwrap();
}
