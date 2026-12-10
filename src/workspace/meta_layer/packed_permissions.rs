//! Merge only native absence with the actual authenticated immutable lower.

use super::*;
use crate::workspace::packed::snapshot::{SnapshotBudgetPool, SnapshotOwnedPermit};
use crate::workspace::packed_reader_lifecycle::PackedReaderRequestOwner;

const OPERATION_BYTES: u64 = 16 << 20;
// A frozen-base snapshot owns at most two inodes x two layers of rows plus
// three permission xattrs each (bounded at 96 KiB/value by the store) and
// the merged copies. Lower hot/cold reads admit their own charges.
const FROZEN_SNAPSHOT_BYTES: u64 = 2 << 20;

/// Keep copy-up templates and captured reader generation owned through the
/// caller's policy calculation and its actual conditional backend response.
pub(super) struct MutationVersion {
    layers: [LayerRecord; 2],
    _permit: Option<SnapshotOwnedPermit>,
    _reader: Option<PackedReaderRequestOwner>,
}
impl std::ops::Deref for MutationVersion {
    type Target = [LayerRecord; 2];
    fn deref(&self) -> &Self::Target {
        &self.layers
    }
}

impl<W: WorkspaceStore + 'static> WorkspaceMetaLayer<W> {
    /// Native inode mutations read the target and its version in one snapshot.
    /// Packed mutations retain their version guard through the target read and commit.
    pub(super) async fn retain_inode_mutation(
        &self,
        ino: i64,
        packed_version: Option<MutationVersion>,
    ) -> Result<(MutationVersion, PermissionInode), MetaError> {
        if let Some(version) = packed_version {
            let permission = self.permission_inode(&version, ino).await?;
            return Ok((version, permission));
        }
        if self.packed_lower().is_some() {
            return Err(workspace_to_meta(WorkspaceError::Fenced));
        }
        self.reset_shared_row_checks();
        let snapshot = self.permission_snapshot_once(vec![ino], None).await?;
        let permission = Self::decode_permission_inode(&snapshot, ino)?;
        Ok((
            MutationVersion {
                layers: snapshot.layers,
                _permit: None,
                _reader: None,
            },
            permission,
        ))
    }

    pub(super) async fn retain_mutation_version(&self) -> Result<MutationVersion, MetaError> {
        self.reset_shared_row_checks();
        if let Some(lower) = self.packed_lower() {
            if !self.store.supports_packed_permissions() {
                return Err(MetaError::NotSupported(
                    "conditional packed permission store".into(),
                ));
            }
            // Immutable lower: the mutation's own CAS re-authenticates the
            // binding, head and lease against these exact layers, so only
            // the current layer pair (fresh head, immutable base) is needed.
            // The commit admits its own bounded row/packet budget.
            let permit = lower
                .budget
                .admit(&[(SnapshotBudgetPool::Metadata, FROZEN_SNAPSHOT_BYTES)])
                .map_err(packed_lower::budget_to_meta)?;
            let layers = self.frozen_layer_pair(lower).await?;
            return Ok(MutationVersion {
                layers,
                _permit: Some(permit),
                _reader: None,
            });
        }
        if self.lease_validity.is_some() && self.row_caches_authoritative() {
            let guard = self.guard().await;
            if let Some(head) = self.store.take_committed_head(guard.expected_head_layer_id)
                && let [_, base] = self.chain().await?.as_slice()
            {
                return Ok(MutationVersion {
                    layers: [head, base.clone()],
                    _permit: None,
                    _reader: None,
                });
            }
        }
        let layers = self
            .permission_snapshot(vec![self.root_ino()], None)
            .await?
            .layers;
        Ok(MutationVersion {
            layers,
            _permit: None,
            _reader: None,
        })
    }

    /// Fresh writable head plus the mount's immutable sealed base.
    pub(super) async fn frozen_layer_pair(
        &self,
        lower: &WorkspacePackedLower,
    ) -> Result<[LayerRecord; 2], MetaError> {
        let guard = self.guard().await;
        let chain = self.chain().await?;
        // The head this mount just committed is the current head unless
        // something else wrote since, in which case the mutation CAS fails
        // with Busy and the caller's retry takes the fresh-read path.
        let head = match self.store.take_committed_head(guard.expected_head_layer_id) {
            Some(head) => head,
            None => self
                .store
                .load_layer(guard.expected_head_layer_id)
                .await
                .map_err(workspace_to_meta)?,
        };
        let layers = [head, chain[1].clone()];
        if layers[1].layer_id != lower.binding.base_layer_id {
            return Err(workspace_to_meta(WorkspaceError::Fenced));
        }
        validate_fixed_layer_pair(&layers).map_err(workspace_to_meta)?;
        Ok(layers)
    }

    pub(super) async fn merged_packed_permission_snapshot(
        &self,
        lower: &WorkspacePackedLower,
        inodes: Vec<i64>,
        dentry: Option<(i64, Vec<u8>)>,
    ) -> Result<PermissionSnapshot, MetaError> {
        self.merged_packed_permission_snapshot_with_mode(lower, inodes, dentry, None)
            .await
    }

    pub(super) async fn merged_packed_permission_snapshot_with_mode(
        &self,
        lower: &WorkspacePackedLower,
        inodes: Vec<i64>,
        dentry: Option<(i64, Vec<u8>)>,
        per_entity_untouched_layers: Option<[LayerRecord; 2]>,
    ) -> Result<PermissionSnapshot, MetaError> {
        let _permit = lower
            .budget
            .admit(&[(SnapshotBudgetPool::Metadata, FROZEN_SNAPSHOT_BYTES)])
            .map_err(packed_lower::budget_to_meta)?;
        let guard = self.guard().await;
        let chain = self.chain().await?;
        validate_fixed_layer_pair(&chain).map_err(workspace_to_meta)?;
        let query = PermissionSnapshotQuery {
            layer_ids: [guard.expected_head_layer_id, lower.binding.base_layer_id],
            inodes: inodes.clone(),
            dentry: dentry.clone(),
        };
        if [chain[0].layer_id, chain[1].layer_id] != query.layer_ids {
            return Err(workspace_to_meta(WorkspaceError::Fenced));
        }
        if let Some(reader) = lower.authority.reader_session()
            && reader.binding() != &lower.binding
        {
            return Err(workspace_to_meta(WorkspaceError::Fenced));
        }
        // One atomic native row read. Every mutation built on these layers
        // re-authenticates binding, head and lease in its CAS.
        let mut used_untouched = if let Some(ref layers) = per_entity_untouched_layers {
            self.packed_permission_targets_upper_empty(layers, &inodes, dentry.as_ref())
                .await
        } else {
            self.packed_upper_proven_root_only(&chain) && inodes.iter().all(|&ino| ino != 1)
        };
        loop {
            let before = if used_untouched {
                PermissionSnapshot {
                    layers: per_entity_untouched_layers
                        .clone()
                        .unwrap_or_else(|| [chain[0].clone(), chain[1].clone()]),
                    inodes: Vec::new(),
                    xattrs: Vec::new(),
                    dentries: Vec::new(),
                }
            } else {
                self.store
                    .read_permission_snapshot(query.clone())
                    .await
                    .map_err(workspace_to_meta)?
            };
            let mut merged = before.clone();
            for &ino in &inodes {
                let state = resolve_inode_state(&before.layers, &before.inodes, ino)
                    .map_err(workspace_to_meta)?;
                if matches!(state, Resolution::Masked) {
                    continue;
                }
                let needs_inode = matches!(state, Resolution::Absent);
                // Immutable lower inputs come from binding-lifetime memos; the
                // same conditions as before decide what is read.
                let hot = if needs_inode {
                    lower.inode_hot(ino).await?
                } else {
                    None
                };
                if needs_inode && hot.is_none() {
                    continue;
                }
                let mut needs_cold = needs_inode;
                for name in [ACCESS_XATTR, DEFAULT_XATTR, b"system.brewfs.acl".as_slice()] {
                    needs_cold |= matches!(
                        resolve_xattr_state(&before.layers, &before.xattrs, ino, name)
                            .map_err(workspace_to_meta)?,
                        Resolution::Absent
                    );
                }
                let cold = if needs_cold {
                    lower.inode_cold(ino).await?
                } else {
                    None
                };
                if let Some(hot) = &hot {
                    let attr = &hot.attr;
                    if attr.ino != ino {
                        return Err(MetaError::Internal("packed copy-up inode identity".into()));
                    }
                    let target = cold.as_ref().and_then(|value| value.symlink_target.clone());
                    if attr.kind == FileType::Symlink
                        && target
                            .as_ref()
                            .is_none_or(|value| value.len() as u64 != attr.size)
                    {
                        return Err(MetaError::Internal(
                            "packed copy-up symlink target/size".into(),
                        ));
                    }
                    merged.inodes.push(InodeDelta {
                        layer_id: lower.binding.base_layer_id,
                        ino,
                        state: InodeState::Present,
                        kind: file_type_code(attr.kind),
                        size: attr.size,
                        mode: attr.mode,
                        uid: attr.uid,
                        gid: attr.gid,
                        rdev: attr.rdev,
                        nlink: attr.nlink,
                        atime_ns: attr.atime,
                        mtime_ns: attr.mtime,
                        ctime_ns: attr.ctime,
                        symlink_target: target,
                        parent_hint: hot.parent_hint,
                        // The immutable packed format has no native data_version.
                        // Zero is the initial overlay version; current binding and
                        // head sequence independently fence every read generation.
                        data_version: 0,
                        sequence: 0,
                    });
                }
                if let Some(cold) = &cold {
                    for name in [ACCESS_XATTR, DEFAULT_XATTR, b"system.brewfs.acl".as_slice()] {
                        match resolve_xattr_state(&before.layers, &before.xattrs, ino, name)
                            .map_err(workspace_to_meta)?
                        {
                            Resolution::Present(_) | Resolution::Masked => {}
                            Resolution::Absent => {
                                if let Some((_, value)) =
                                    cold.xattrs.iter().find(|(stored, _)| stored == name)
                                {
                                    merged.xattrs.push(XattrDelta {
                                        layer_id: lower.binding.base_layer_id,
                                        ino,
                                        name: name.to_vec(),
                                        op: ValueOp::Put,
                                        value: Some(value.clone()),
                                        sequence: 0,
                                    });
                                }
                            }
                        }
                    }
                }
            }
            if used_untouched {
                let still_untouched = if let Some(ref layers) = per_entity_untouched_layers {
                    self.packed_permission_targets_upper_empty(layers, &inodes, dentry.as_ref())
                        .await
                } else {
                    self.packed_upper_proven_root_only(&chain)
                };
                if !still_untouched {
                    used_untouched = false;
                    continue;
                }
            }
            return Ok(merged);
        }
    }

    async fn packed_permission_targets_upper_empty(
        &self,
        layers: &[LayerRecord],
        inodes: &[i64],
        dentry: Option<&(i64, Vec<u8>)>,
    ) -> bool {
        for &ino in inodes {
            if !self.packed_inode_upper_empty(layers, ino).await
                || !self.packed_xattr_upper_empty(layers, ino).await
            {
                return false;
            }
        }
        if let Some((parent, _)) = dentry
            && !self.packed_dir_upper_empty(layers, *parent).await
        {
            return false;
        }
        true
    }

    pub(super) async fn commit_versioned_mutation(
        &self,
        request: VersionedMutation,
    ) -> Result<super::super::catalog::MutationResult, WorkspaceError> {
        let written = super::RowsWritten::of(&request);
        self.commit_with_written(request, written).await
    }

    /// Only `create` may call this: `ino` was freshly allocated by the caller
    /// and appears in exactly this commit's single new dentry.
    pub(super) async fn commit_created_mutation(
        &self,
        request: VersionedMutation,
        ino: i64,
    ) -> Result<super::super::catalog::MutationResult, WorkspaceError> {
        let written = super::RowsWritten::of_create(&request, ino);
        self.commit_with_written(request, written).await
    }

    /// The caller supplies every file whose aliases change, including an
    /// overwritten destination. Whiteouts alone cannot identify that set.
    /// Directory operations and unknown shapes retain global invalidation.
    pub(super) async fn commit_namespace_mutation(
        &self,
        request: VersionedMutation,
        files: Option<Vec<i64>>,
    ) -> Result<super::super::catalog::MutationResult, WorkspaceError> {
        let mut written = super::RowsWritten::of(&request);
        written.namespace_inodes = files;
        self.commit_with_written(request, written).await
    }

    async fn commit_with_written(
        &self,
        request: VersionedMutation,
        written: super::RowsWritten,
    ) -> Result<super::super::catalog::MutationResult, WorkspaceError> {
        self.head_layer_touched
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.upper_touched.record_mutation(&request);
        for inode in &request.inodes {
            if inode.state == InodeState::Present && inode.nlink == 0 {
                self.open_unlinked_inodes.insert(inode.ino);
            }
        }
        // Before and after: an uncertain/failed commit may still have
        // applied, and no concurrent read may cache pre-commit rows. Only
        // the keys this commit writes are dropped.
        let cache_commit = row_cache::CacheCommitGuard::new(
            self.upper_rows.as_deref(),
            self.namespace_rows.as_ref(),
        );
        let namespace_write = written
            .directory_entries
            .then(|| self.namespace_epoch.begin_write());
        let expected_head_id = request.expected_layers[0].layer_id;
        let expected_next_seq = request.expected_layers[0].next_sequence;
        self.invalidate_rows_written(&written);
        let result = if self.mount_mode.is_shared() {
            let row_checks = self.take_shared_row_checks();
            self.store
                .apply_shared_versioned_mutation(super::super::catalog::SharedVersionedMutation {
                    mutation: request,
                    row_checks,
                    packed_binding: self.packed_lower().map(|lower| lower.binding.clone()),
                })
                .await
        } else if let Some(lower) = self.packed_lower() {
            self.store
                .apply_packed_versioned_mutation(request, lower.binding.clone())
                .await
        } else {
            self.store.apply_versioned_mutation(request).await
        };
        self.invalidate_rows_written(&written);
        match &result {
            Ok(mutation) => {
                let committed_next_seq = mutation
                    .last_sequence
                    .map_or(expected_next_seq, |last| last.saturating_add(1));
                self.local_head_progress.lock().unwrap().record_commit(
                    expected_head_id,
                    expected_next_seq,
                    committed_next_seq,
                );
                cache_commit.resolved();
            }
            Err(WorkspaceError::Busy) => {
                cache_commit.resolved();
            }
            Err(_) => {
                self.upper_touched.poison();
                self.local_head_progress.lock().unwrap().clear();
            }
        }
        if let Some(namespace_write) = namespace_write {
            match &result {
                Ok(_) => namespace_write.committed(),
                Err(WorkspaceError::Busy) => namespace_write.unchanged(),
                // Drop disables local authority: the backend may still write.
                Err(_) => {}
            }
        }
        result
    }
}
