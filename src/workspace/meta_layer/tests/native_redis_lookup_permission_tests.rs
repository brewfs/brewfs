//! Real Redis coverage for Native Overlay lookup-to-open permission reuse.

use super::*;
use crate::meta::layer::{NamespaceActor, scope_namespace_actor};
use crate::meta::store::FileAttr;
use crate::workspace::lifecycle::WorkspaceMountSession;
use crate::workspace::model::WORKSPACE_SCHEMA_VERSION;
use crate::workspace::stores::kv_store::KvWorkspaceStore;
use crate::workspace::stores::redis::RedisWorkspaceBackend;
use std::time::Duration;

fn actor() -> NamespaceActor {
    NamespaceActor {
        uid: 1234,
        gid: 1234,
        groups: vec![1234],
    }
}

fn assert_complete_attr_eq(actual: &FileAttr, expected: &FileAttr) {
    assert_eq!(actual.ino, expected.ino);
    assert_eq!(actual.size, expected.size);
    assert_eq!(actual.blocks, expected.blocks);
    assert_eq!(actual.kind, expected.kind);
    assert_eq!(actual.mode, expected.mode);
    assert_eq!(actual.rdev, expected.rdev);
    assert_eq!(actual.uid, expected.uid);
    assert_eq!(actual.gid, expected.gid);
    assert_eq!(actual.atime, expected.atime);
    assert_eq!(actual.mtime, expected.mtime);
    assert_eq!(actual.ctime, expected.ctime);
    assert_eq!(actual.nlink, expected.nlink);
}

async fn mget_calls(connection: &mut redis::aio::MultiplexedConnection) -> u64 {
    command_calls(connection, "mget").await
}

async fn evalsha_successful_calls(connection: &mut redis::aio::MultiplexedConnection) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(connection)
        .await
        .unwrap();
    let Some(stats) = info
        .lines()
        .find_map(|line| line.strip_prefix("cmdstat_evalsha:"))
    else {
        return 0;
    };
    let field = |name: &str| {
        stats
            .split(',')
            .find_map(|part| part.strip_prefix(name))
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
    };
    field("calls=").saturating_sub(field("failed_calls="))
}

async fn command_calls(connection: &mut redis::aio::MultiplexedConnection, command: &str) -> u64 {
    let info: String = redis::cmd("INFO")
        .arg("commandstats")
        .query_async(connection)
        .await
        .unwrap();
    let prefix = format!("cmdstat_{command}:calls=");
    info.lines()
        .find_map(|line| line.strip_prefix(prefix.as_str()))
        .map(|stats| stats.split(',').next().unwrap().parse().unwrap())
        .unwrap_or(0)
}

fn encode_native_row<T: serde::Serialize>(row: &T) -> Vec<u8> {
    let mut value = b"BWSKV001".to_vec();
    value.extend_from_slice(&bincode::serialize(row).unwrap());
    value
}

fn scoped_native_key(namespace: &str, key: &[u8]) -> Vec<u8> {
    let mut scoped = format!("{{brewfs-ws-v1}}:{namespace}:ws:v1/").into_bytes();
    scoped.extend_from_slice(key);
    scoped
}

fn native_inode_component(ino: i64) -> String {
    format!("{:016x}", (ino as u64) ^ (1_u64 << 63))
}

fn native_dentry_key(layer: crate::workspace::ids::LayerId, parent: i64, name: &[u8]) -> Vec<u8> {
    format!(
        "delta/dentry/{layer}/{}/{hex_name}",
        native_inode_component(parent),
        hex_name = hex::encode(name)
    )
    .into_bytes()
}

fn native_inode_key(layer: crate::workspace::ids::LayerId, ino: i64) -> Vec<u8> {
    format!("delta/inode/{layer}/{}", native_inode_component(ino)).into_bytes()
}

fn native_xattr_key(layer: crate::workspace::ids::LayerId, ino: i64, name: &[u8]) -> Vec<u8> {
    format!(
        "delta/xattr/{layer}/{}/{}",
        native_inode_component(ino),
        hex::encode(name)
    )
    .into_bytes()
}

async fn set_raw_redis_value(
    connection: &mut redis::aio::MultiplexedConnection,
    key: Vec<u8>,
    value: Vec<u8>,
) {
    let _: () = redis::cmd("SET")
        .arg(key)
        .arg(value)
        .query_async(connection)
        .await
        .unwrap();
}

fn large_valid_access_acl() -> Vec<u8> {
    fn entry(bytes: &mut Vec<u8>, tag: u16, permissions: u16, id: u32) {
        bytes.extend_from_slice(&tag.to_le_bytes());
        bytes.extend_from_slice(&permissions.to_le_bytes());
        bytes.extend_from_slice(&id.to_le_bytes());
    }

    let mut bytes = 2_u32.to_le_bytes().to_vec();
    entry(&mut bytes, 1, 7, u32::MAX);
    for id in 0..600_u32 {
        entry(&mut bytes, 2, 7, id);
    }
    entry(&mut bytes, 4, 7, u32::MAX);
    entry(&mut bytes, 16, 7, u32::MAX);
    entry(&mut bytes, 32, 5, u32::MAX);
    bytes
}

#[tokio::test]
#[ignore = "requires BREWFS_TEST_REDIS_URL pointing at an isolated Redis instance"]
async fn real_redis_native_lookup_reuses_permission_snapshot_until_local_or_lease_invalidation() {
    let url = std::env::var("BREWFS_TEST_REDIS_URL").unwrap();
    let namespace = format!("native-lookup-{}", Uuid::new_v4().simple());
    let backend = RedisWorkspaceBackend::connect(&url, &namespace)
        .await
        .unwrap();
    let store = Arc::new(KvWorkspaceStore::new(backend).with_inode_id_blocks());
    assert!(store.single_request_permission_snapshot());
    store.initialize_workspace_schema().await.unwrap();

    let workspace_id = WorkspaceId::new();
    let workspace = store
        .create_volume_root(CreateVolumeRoot {
            upper_bucket: None,
            volume_format: "workspace".into(),
            schema_version: WORKSPACE_SCHEMA_VERSION,
            volume_id: Uuid::new_v4(),
            workspace_id,
            root_layer_id: LayerId::new(),
            writable_layer_id: LayerId::new(),
            owner_id: Some("native-lookup-permission-test".into()),
        })
        .await
        .unwrap();
    let mount = WorkspaceMountSession::acquire(
        store.clone(),
        workspace_id,
        1,
        Duration::from_secs(120),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    assert_eq!(mount.view.head_layer_id, workspace.head_layer_id);

    let meta = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096)
        .with_upper_row_cache(Duration::from_secs(60))
        .with_lease_bound_row_cache(mount.lease_validity());
    assert!(meta.packed_lower().is_none());
    let ino = meta
        .create_file(meta.root_ino(), "lookup-open-probe".into())
        .await
        .unwrap();
    let expected_attr = meta.stat(ino).await.unwrap().unwrap();
    meta.invalidate_upper_rows();

    let client = redis::Client::open(url).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    let warmed = meta
        .lookup_with_attr_bytes(meta.root_ino(), b"lookup-open-probe")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(warmed.0, ino);
    meta.invalidate_upper_rows();
    let before_lookup = mget_calls(&mut connection).await;
    let before_lookup_evalsha = evalsha_successful_calls(&mut connection).await;
    let (lookup_ino, lookup_attr) = meta
        .lookup_with_attr_bytes(meta.root_ino(), b"lookup-open-probe")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lookup_ino, ino);
    assert_complete_attr_eq(&lookup_attr, &expected_attr);
    let after_lookup = mget_calls(&mut connection).await;
    let after_lookup_evalsha = evalsha_successful_calls(&mut connection).await;
    let lookup_mgets = after_lookup.checked_sub(before_lookup).unwrap();
    let lookup_evalshas = after_lookup_evalsha
        .checked_sub(before_lookup_evalsha)
        .unwrap();
    assert_eq!(
        lookup_mgets, 2,
        "cold lookup uses one dentry MGET and one permission snapshot MGET inside Lua"
    );
    assert_eq!(
        lookup_evalshas, 1,
        "cold lookup uses one fused Native lookup EVALSHA"
    );

    let before_open = after_lookup;
    scope_namespace_actor(
        Some(actor()),
        meta.record_open(ino, lookup_attr.clone(), true, false, false),
    )
    .await
    .unwrap();
    let after_open = mget_calls(&mut connection).await;
    let record_open_mgets = after_open.checked_sub(before_open).unwrap();
    assert_eq!(
        record_open_mgets, 0,
        "record_open reuses lookup's permission snapshot"
    );
    println!(
        "NATIVE_REDIS_LOOKUP_OPEN mgets={{lookup:{lookup_mgets},record_open:{record_open_mgets}}}"
    );
    meta.record_close(ino).await.unwrap();

    let chmod_attr = meta.chmod(ino, 0o600).await.unwrap();
    let before_chmod_open = mget_calls(&mut connection).await;
    let denied = scope_namespace_actor(
        Some(actor()),
        meta.record_open(ino, chmod_attr, true, false, false),
    )
    .await
    .unwrap_err();
    assert!(matches!(denied, MetaError::Io(error) if error.raw_os_error() == Some(libc::EACCES)));
    let chmod_mgets = mget_calls(&mut connection)
        .await
        .checked_sub(before_chmod_open)
        .unwrap();
    assert_eq!(
        chmod_mgets, 1,
        "chmod invalidates the cached permission snapshot"
    );

    let allowed_acl = named_acl(0o640);
    meta.set_xattr(ino, "system.posix_acl_access", &allowed_acl, 0)
        .await
        .unwrap();
    let acl_attr = meta.stat(ino).await.unwrap().unwrap();
    let before_acl_open = mget_calls(&mut connection).await;
    scope_namespace_actor(
        Some(actor()),
        meta.record_open(ino, acl_attr, true, false, false),
    )
    .await
    .unwrap();
    let acl_mgets = mget_calls(&mut connection)
        .await
        .checked_sub(before_acl_open)
        .unwrap();
    assert_eq!(
        acl_mgets, 1,
        "setting an access ACL invalidates the cached permission snapshot"
    );
    meta.record_close(ino).await.unwrap();

    let denied_acl = named_acl(0o600);
    meta.set_xattr(ino, "system.posix_acl_access", &denied_acl, 0)
        .await
        .unwrap();
    let acl_attr = meta.stat(ino).await.unwrap().unwrap();
    let before_acl_denial = mget_calls(&mut connection).await;
    let denied = scope_namespace_actor(
        Some(actor()),
        meta.record_open(ino, acl_attr, true, false, false),
    )
    .await
    .unwrap_err();
    assert!(matches!(denied, MetaError::Io(error) if error.raw_os_error() == Some(libc::EACCES)));
    let acl_denial_mgets = mget_calls(&mut connection)
        .await
        .checked_sub(before_acl_denial)
        .unwrap();
    assert_eq!(
        acl_denial_mgets, 1,
        "replacing an access ACL invalidates the cached permission snapshot"
    );

    mount.release().await.unwrap();
    assert!(meta.upper_row_cache().is_none());
    let next_mount = WorkspaceMountSession::acquire(
        store.clone(),
        workspace_id,
        2,
        Duration::from_secs(120),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let writer = WorkspaceMetaLayer::with_chunk_size(store, next_mount.view.clone(), 4096);
    let refreshed_attr = writer.chmod(ino, 0o644).await.unwrap();

    let before_lost_lease_open = mget_calls(&mut connection).await;
    scope_namespace_actor(
        Some(actor()),
        meta.record_open(ino, refreshed_attr, true, false, false),
    )
    .await
    .unwrap();
    let lost_lease_mgets = mget_calls(&mut connection)
        .await
        .checked_sub(before_lost_lease_open)
        .unwrap();
    assert_eq!(
        lost_lease_mgets, 1,
        "a released lease bypasses the old permission cache"
    );
    println!(
        "NATIVE_REDIS_LOOKUP_OPEN invalidation_mgets={{chmod:{chmod_mgets},acl_set:{acl_mgets},acl_replace:{acl_denial_mgets},lease_loss:{lost_lease_mgets}}}"
    );
    meta.record_close(ino).await.unwrap();
    next_mount.release().await.unwrap();
}

#[tokio::test]
#[ignore = "requires BREWFS_TEST_REDIS_URL pointing at an isolated Redis instance"]
async fn real_redis_native_lookup_handles_child_inheritance_whiteout_and_head_override() {
    use crate::workspace::catalog::{CreateWorkspace, InstallTestBase, WorkspaceStore};

    let url = std::env::var("BREWFS_TEST_REDIS_URL").unwrap();
    let namespace = format!("native-lookup-child-{}", Uuid::new_v4().simple());
    let backend = RedisWorkspaceBackend::connect(&url, &namespace)
        .await
        .unwrap();
    let store = Arc::new(KvWorkspaceStore::new(backend));
    store.initialize_workspace_schema().await.unwrap();

    let parent_workspace_id = WorkspaceId::new();
    let parent = store
        .create_volume_root(CreateVolumeRoot {
            upper_bucket: None,
            volume_format: "workspace".into(),
            schema_version: WORKSPACE_SCHEMA_VERSION,
            volume_id: Uuid::new_v4(),
            workspace_id: parent_workspace_id,
            root_layer_id: LayerId::new(),
            writable_layer_id: LayerId::new(),
            owner_id: Some("native-lookup-child-test".into()),
        })
        .await
        .unwrap();
    let parent_mount = WorkspaceMountSession::acquire(
        store.clone(),
        parent_workspace_id,
        1,
        Duration::from_secs(120),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    assert_eq!(parent_mount.view.head_layer_id, parent.head_layer_id);
    let parent_meta =
        WorkspaceMetaLayer::with_chunk_size(store.clone(), parent_mount.view.clone(), 4096)
            .with_upper_row_cache(Duration::from_secs(60))
            .with_lease_bound_row_cache(parent_mount.lease_validity());
    let inherited_ino = parent_meta
        .create_file(parent_meta.root_ino(), "inherited".into())
        .await
        .unwrap();
    let whiteout_ino = parent_meta
        .create_file(parent_meta.root_ino(), "masked".into())
        .await
        .unwrap();
    let parent_view = parent_mount.view.clone();
    let parent_layers = store
        .load_layer_chain(parent_view.head_layer_id)
        .await
        .unwrap();
    assert_eq!(parent_layers.len(), 2);
    let compacted_layer_id = LayerId::new();
    let mut base_delta = store
        .load_layer_delta(parent_view.head_layer_id)
        .await
        .unwrap();
    for row in &mut base_delta.dentries {
        row.layer_id = compacted_layer_id;
    }
    for row in &mut base_delta.inodes {
        row.layer_id = compacted_layer_id;
    }
    for row in &mut base_delta.xattrs {
        row.layer_id = compacted_layer_id;
    }
    for row in &mut base_delta.acls {
        row.layer_id = compacted_layer_id;
    }
    for row in &mut base_delta.extents {
        row.layer_id = compacted_layer_id;
    }
    parent_mount.release().await.unwrap();
    let installed = store
        .install_test_base(InstallTestBase {
            workspace_id: parent_workspace_id,
            expected_head_layer_id: parent_view.head_layer_id,
            expected_head_epoch: parent_view.head_epoch,
            expected_parent_layer_id: parent_layers[1].layer_id,
            compacted_layer_id,
            replacement_head_layer_id: LayerId::new(),
            delta: base_delta,
        })
        .await
        .unwrap();

    let child_workspace_id = WorkspaceId::new();
    let child_head_layer_id = LayerId::new();
    store
        .create_workspace(CreateWorkspace {
            workspace_id: child_workspace_id,
            head_layer_id: child_head_layer_id,
            base_revision: installed.revision,
            owner_id: Some("native-lookup-child-test".into()),
            upper_bucket: None,
        })
        .await
        .unwrap();
    let child_mount = WorkspaceMountSession::acquire(
        store.clone(),
        child_workspace_id,
        1,
        Duration::from_secs(120),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    let child_meta =
        WorkspaceMetaLayer::with_chunk_size(store.clone(), child_mount.view.clone(), 4096)
            .with_upper_row_cache(Duration::from_secs(60))
            .with_lease_bound_row_cache(child_mount.lease_validity());
    let client = redis::Client::open(url).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();

    let warmed = child_meta
        .lookup_with_attr_bytes(child_meta.root_ino(), b"inherited")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(warmed.0, inherited_ino);
    child_meta.invalidate_upper_rows();
    let before_inherited_mgets = mget_calls(&mut connection).await;
    let before_inherited_evalsha = evalsha_successful_calls(&mut connection).await;
    let inherited = child_meta
        .lookup_with_attr_bytes(child_meta.root_ino(), b"inherited")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inherited.0, inherited_ino);
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_inherited_mgets)
            .unwrap(),
        2,
        "child lookup reads inherited dentry and permission rows in one Lua call"
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_inherited_evalsha)
            .unwrap(),
        1
    );

    child_meta
        .unlink(child_meta.root_ino(), "inherited")
        .await
        .unwrap();
    let override_ino = child_meta
        .create_file(child_meta.root_ino(), "inherited".into())
        .await
        .unwrap();
    assert_ne!(override_ino, inherited_ino);
    child_meta.invalidate_upper_rows();
    let before_override_mgets = mget_calls(&mut connection).await;
    let before_override_evalsha = evalsha_successful_calls(&mut connection).await;
    let overridden = child_meta
        .lookup_with_attr_bytes(child_meta.root_ino(), b"inherited")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(overridden.0, override_ino);
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_override_mgets)
            .unwrap(),
        2,
        "head dentry overrides the inherited base dentry"
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_override_evalsha)
            .unwrap(),
        1
    );

    child_meta
        .unlink(child_meta.root_ino(), "masked")
        .await
        .unwrap();
    child_meta.invalidate_upper_rows();
    let before_whiteout_mgets = mget_calls(&mut connection).await;
    let before_whiteout_evalsha = evalsha_successful_calls(&mut connection).await;
    assert!(
        child_meta
            .lookup_with_attr_bytes(child_meta.root_ino(), b"masked")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_whiteout_mgets)
            .unwrap(),
        1,
        "a head whiteout needs only the fused dentry MGET"
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_whiteout_evalsha)
            .unwrap(),
        1
    );
    assert_ne!(whiteout_ino, inherited_ino);

    child_meta.invalidate_upper_rows();
    let before_missing_mgets = mget_calls(&mut connection).await;
    let before_missing_evalsha = evalsha_successful_calls(&mut connection).await;
    assert!(
        child_meta
            .lookup_with_attr_bytes(child_meta.root_ino(), b"absent")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_missing_mgets)
            .unwrap(),
        1,
        "a negative lookup needs only the fused dentry MGET"
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_missing_evalsha)
            .unwrap(),
        1
    );

    child_mount.release().await.unwrap();
}

#[tokio::test]
#[ignore = "requires BREWFS_TEST_REDIS_URL pointing at an isolated Redis instance"]
async fn real_redis_native_lookup_preserves_raw_names_large_inode_and_oversize_fallback() {
    use crate::workspace::catalog::WorkspaceStore;
    use crate::workspace::model::{DentryDelta, InodeDelta, InodeState, ValueOp, XattrDelta};

    let url = std::env::var("BREWFS_TEST_REDIS_URL").unwrap();
    let namespace = format!("native-lookup-raw-{}", Uuid::new_v4().simple());
    let backend = RedisWorkspaceBackend::connect(&url, &namespace)
        .await
        .unwrap();
    let store = Arc::new(KvWorkspaceStore::new(backend));
    store.initialize_workspace_schema().await.unwrap();
    let workspace_id = WorkspaceId::new();
    let workspace = store
        .create_volume_root(CreateVolumeRoot {
            upper_bucket: None,
            volume_format: "workspace".into(),
            schema_version: WORKSPACE_SCHEMA_VERSION,
            volume_id: Uuid::new_v4(),
            workspace_id,
            root_layer_id: LayerId::new(),
            writable_layer_id: LayerId::new(),
            owner_id: Some("native-lookup-raw-test".into()),
        })
        .await
        .unwrap();
    let mount = WorkspaceMountSession::acquire(
        store.clone(),
        workspace_id,
        1,
        Duration::from_secs(120),
        Duration::from_secs(30),
    )
    .await
    .unwrap();
    assert_eq!(mount.view.head_layer_id, workspace.head_layer_id);
    let meta = WorkspaceMetaLayer::with_chunk_size(store.clone(), mount.view.clone(), 4096)
        .with_upper_row_cache(Duration::from_secs(60))
        .with_lease_bound_row_cache(mount.lease_validity());
    let base_ino = meta
        .create_file(meta.root_ino(), "base-target".into())
        .await
        .unwrap();
    let chain = store
        .load_layer_chain(mount.view.head_layer_id)
        .await
        .unwrap();
    assert_eq!(chain.len(), 2);
    let head_layer = chain[0].layer_id;
    let base_layer = chain[1].layer_id;
    let name = [0xff, 0x80, b'R'];
    let high_ino = 9_007_199_254_740_993_i64;
    let high_inode = InodeDelta {
        layer_id: head_layer,
        ino: high_ino,
        state: InodeState::Present,
        kind: 0,
        size: 123_456,
        mode: 0o775,
        uid: 1234,
        gid: 1234,
        rdev: 0,
        nlink: 1,
        atime_ns: 1,
        mtime_ns: 2,
        ctime_ns: 3,
        symlink_target: None,
        parent_hint: Some(meta.root_ino()),
        data_version: 1,
        sequence: 1,
    };
    let head_dentry = DentryDelta::put(head_layer, meta.root_ino(), name.to_vec(), high_ino, 0, 1);
    let base_dentry = DentryDelta::put(base_layer, meta.root_ino(), name.to_vec(), base_ino, 0, 1);
    let client = redis::Client::open(url).unwrap();
    let mut connection = client.get_multiplexed_async_connection().await.unwrap();
    set_raw_redis_value(
        &mut connection,
        scoped_native_key(
            &namespace,
            &native_dentry_key(base_layer, meta.root_ino(), &name),
        ),
        encode_native_row(&base_dentry),
    )
    .await;
    set_raw_redis_value(
        &mut connection,
        scoped_native_key(
            &namespace,
            &native_dentry_key(head_layer, meta.root_ino(), &name),
        ),
        encode_native_row(&head_dentry),
    )
    .await;
    set_raw_redis_value(
        &mut connection,
        scoped_native_key(&namespace, &native_inode_key(head_layer, high_ino)),
        encode_native_row(&high_inode),
    )
    .await;

    let raw_rows = store
        .native_lookup_rows([head_layer, base_layer], meta.root_ino(), &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_rows.dentries.len(), 2);
    assert_eq!(raw_rows.dentries[0].ino, Some(high_ino));
    assert_eq!(
        raw_rows.target.as_ref().map(|(ino, _)| *ino),
        Some(high_ino)
    );

    meta.invalidate_upper_rows();
    let before_fast_mgets = mget_calls(&mut connection).await;
    let before_fast_evalsha = evalsha_successful_calls(&mut connection).await;
    let (found_ino, attr) = meta
        .lookup_with_attr_bytes(meta.root_ino(), &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found_ino, high_ino);
    assert_eq!(attr.ino, high_ino);
    assert_eq!(attr.size, high_inode.size);
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_fast_mgets)
            .unwrap(),
        2
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_fast_evalsha)
            .unwrap(),
        1
    );

    let large_acl = large_valid_access_acl();
    assert!(large_acl.len() > 4096);
    assert!(large_acl.len() <= 65_536);
    let acl_row = XattrDelta {
        layer_id: head_layer,
        ino: high_ino,
        name: crate::meta::posix_acl::ACCESS_XATTR.to_vec(),
        op: ValueOp::Put,
        value: Some(large_acl),
        sequence: 1,
    };
    set_raw_redis_value(
        &mut connection,
        scoped_native_key(
            &namespace,
            &native_xattr_key(head_layer, high_ino, crate::meta::posix_acl::ACCESS_XATTR),
        ),
        encode_native_row(&acl_row),
    )
    .await;
    let fallback_rows = store
        .native_lookup_rows([head_layer, base_layer], meta.root_ino(), &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fallback_rows.dentries[0].ino, Some(high_ino));
    assert!(
        fallback_rows.target.is_none(),
        "oversize ACL row must use the ordinary permission read"
    );

    meta.invalidate_upper_rows();
    let before_fallback_mgets = mget_calls(&mut connection).await;
    let before_fallback_evalsha = evalsha_successful_calls(&mut connection).await;
    let (found_ino, attr) = meta
        .lookup_with_attr_bytes(meta.root_ino(), &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(found_ino, high_ino);
    assert_eq!(attr.ino, high_ino);
    assert_eq!(attr.size, high_inode.size);
    assert_eq!(
        mget_calls(&mut connection)
            .await
            .checked_sub(before_fallback_mgets)
            .unwrap(),
        2,
        "oversize permission rows fall back to the bounded Rust decode path"
    );
    assert_eq!(
        evalsha_successful_calls(&mut connection)
            .await
            .checked_sub(before_fallback_evalsha)
            .unwrap(),
        1
    );
    mount.release().await.unwrap();
}
