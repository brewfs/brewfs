//! Concurrent multi-mount (`MountMode::Shared`) session registry and per-row CAS
//! commit path for `KvWorkspaceStore`.
//!
//! All state is stored in additive sidecar keys (`shared-sessions-meta/`,
//! `shared-session/`, `shared-session-id/`, and `alloc/seq/`) so existing
//! bincode records (`WorkspaceRecord`, `SnapshotLease`, `LayerRecord`) remain
//! byte-for-byte compatible and `MountMode::Exclusive` hot paths are unchanged.

use super::*;
use crate::workspace::catalog::{SharedRowCheck, SharedVersionedMutation};
use crate::workspace::model::SharedMountSessionRecord;

pub(super) const SHARED_SESSION_PREFIX: &[u8] = b"shared-session/";
pub(super) const SHARED_SESSION_META_PREFIX: &[u8] = b"shared-sessions-meta/";
pub(super) const SHARED_SESSION_INDEX_PREFIX: &[u8] = b"shared-session-id/";

pub(super) fn is_shared_session_key(key: &[u8]) -> bool {
    key.starts_with(SHARED_SESSION_META_PREFIX)
        || key.starts_with(SHARED_SESSION_PREFIX)
        || key.starts_with(SHARED_SESSION_INDEX_PREFIX)
}

const SHARED_META_MAGIC: &[u8; 5] = b"BSM1\x01";
const SHARED_SESSION_MAGIC: &[u8; 5] = b"BMS1\x01";
const SHARED_SEQ_BLOCK: i64 = 64;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SharedSessionsMeta {
    pub(super) incarnation: u64,
    pub(super) active_sessions: BTreeSet<LeaseId>,
}

pub(super) fn shared_sessions_meta_key(workspace: WorkspaceId) -> Vec<u8> {
    [SHARED_SESSION_META_PREFIX, workspace.to_string().as_bytes()].concat()
}

pub(super) fn shared_session_key(workspace: WorkspaceId, session_id: LeaseId) -> Vec<u8> {
    format!("shared-session/{workspace}/{session_id}").into_bytes()
}

pub(super) fn shared_session_prefix(workspace: WorkspaceId) -> Vec<u8> {
    format!("shared-session/{workspace}/").into_bytes()
}

pub(super) fn shared_session_index_key(session_id: LeaseId) -> Vec<u8> {
    [
        SHARED_SESSION_INDEX_PREFIX,
        session_id.to_string().as_bytes(),
    ]
    .concat()
}

fn encode_shared_meta(meta: &SharedSessionsMeta) -> Result<Vec<u8>, WorkspaceError> {
    let mut bytes = SHARED_META_MAGIC.to_vec();
    bytes.extend(
        serde_json::to_vec(meta)
            .map_err(|error| WorkspaceError::Backend(format!("encode shared meta: {error}")))?,
    );
    Ok(bytes)
}

pub(super) fn decode_shared_meta(bytes: &[u8]) -> Result<SharedSessionsMeta, WorkspaceError> {
    let payload = bytes.strip_prefix(SHARED_META_MAGIC).ok_or_else(|| {
        WorkspaceError::CorruptMetadata("invalid shared-sessions-meta magic".into())
    })?;
    serde_json::from_slice(payload)
        .map_err(|error| WorkspaceError::CorruptMetadata(format!("decode shared meta: {error}")))
}

fn encode_shared_session(record: &SharedMountSessionRecord) -> Result<Vec<u8>, WorkspaceError> {
    let mut bytes = SHARED_SESSION_MAGIC.to_vec();
    bytes.extend(
        serde_json::to_vec(record)
            .map_err(|error| WorkspaceError::Backend(format!("encode shared session: {error}")))?,
    );
    Ok(bytes)
}

pub(super) fn decode_shared_session(
    bytes: &[u8],
) -> Result<SharedMountSessionRecord, WorkspaceError> {
    let payload = bytes
        .strip_prefix(SHARED_SESSION_MAGIC)
        .ok_or_else(|| WorkspaceError::CorruptMetadata("invalid shared-session magic".into()))?;
    serde_json::from_slice(payload)
        .map_err(|error| WorkspaceError::CorruptMetadata(format!("decode shared session: {error}")))
}

pub(super) fn checked_shared_hot_guard(
    workspace: &WorkspaceRecord,
    layer: &LayerRecord,
    session: &SharedMountSessionRecord,
    guard: &HeadGuard,
    now: i64,
) -> Result<(), WorkspaceError> {
    if workspace.workspace_id != guard.workspace_id
        || workspace.active_lease.is_some()
        || workspace.state != WorkspaceState::Active
        || workspace.head_layer_id != guard.expected_head_layer_id
        || workspace.head_epoch != guard.expected_head_epoch
        || layer.layer_id != guard.expected_head_layer_id
        || layer.state != LayerState::Writable
        || layer.owner_workspace_id != Some(guard.workspace_id)
        || session.session_id != guard.lease_id
        || session.workspace_id != guard.workspace_id
        || session.state != LeaseState::Active
        || !session.writable
        || session.holder_generation != guard.holder_generation
        || session.expires_at_ns <= now
    {
        return Err(WorkspaceError::Fenced);
    }
    Ok(())
}

fn shared_row_check_key_and_expected(
    head: LayerId,
    check: &SharedRowCheck,
) -> Result<(Vec<u8>, Option<Vec<u8>>), WorkspaceError> {
    match check {
        SharedRowCheck::Inode { ino, expected } => Ok((
            inode_identity_key(head, *ino),
            expected.as_ref().map(encode).transpose()?,
        )),
        SharedRowCheck::Dentry {
            parent_ino,
            name,
            expected,
        } => Ok((
            dentry_identity_key(head, *parent_ino, name),
            expected.as_ref().map(encode).transpose()?,
        )),
        SharedRowCheck::Xattr {
            ino,
            name,
            expected,
        } => Ok((
            xattr_identity_key(head, *ino, name),
            expected.as_ref().map(encode).transpose()?,
        )),
        SharedRowCheck::Acl {
            ino,
            acl_type,
            acl_id,
            expected,
        } => Ok((
            acl_identity_key(head, *ino, *acl_type, *acl_id),
            expected.as_ref().map(encode).transpose()?,
        )),
    }
}

impl<B: WorkspaceKvBackend> KvWorkspaceStore<B> {
    async fn allocate_shared_layer_sequences(
        &self,
        layer_id: LayerId,
        count: usize,
    ) -> Result<Option<(u64, u64)>, WorkspaceError> {
        if count == 0 {
            return Ok(None);
        }
        let block = self
            .layer_seq_ids
            .entry(layer_id)
            .or_insert_with(|| Arc::new(IdBlock::default()))
            .clone();
        let alloc_name = format!("seq/{layer_id}");
        let mut first = None;
        let mut last = 0u64;
        for _ in 0..count {
            let id = loop {
                if let Some(id) = block.take() {
                    break id;
                }
                let _gate = block.refill_gate.lock().await;
                if let Some(id) = block.take() {
                    break id;
                }
                let batch = SHARED_SEQ_BLOCK.max(count as i64);
                let start = self.allocate_id_block_named(&alloc_name, batch).await?;
                block.refill(start, batch);
            };
            let seq = u64::try_from(id)
                .map_err(|_| WorkspaceError::CorruptMetadata("negative layer sequence".into()))?;
            if first.is_none() {
                first = Some(seq);
            }
            last = seq;
        }
        Ok(first.map(|f| (f, last)))
    }

    /// Used by `acquire_lease` (Exclusive) to enforce mutual exclusion against
    /// any live `MountMode::Shared` sessions in the same atomic CAS.
    pub(super) async fn ensure_no_live_shared_sessions_in_txn(
        &self,
        txn: &mut TopologyTxn<'_, B>,
        workspace_id: WorkspaceId,
        now: i64,
    ) -> Result<(), WorkspaceError> {
        let meta_key = shared_sessions_meta_key(workspace_id);
        let Some(meta_raw) = txn.read_raw(meta_key.clone()).await? else {
            return Ok(());
        };
        let mut meta = decode_shared_meta(&meta_raw)?;
        if meta.active_sessions.is_empty() {
            return Ok(());
        }
        let mut changed = false;
        let sessions: Vec<LeaseId> = meta.active_sessions.iter().copied().collect();
        for sid in sessions {
            let key = shared_session_key(workspace_id, sid);
            if let Some(raw) = txn.read_raw(key.clone()).await? {
                let mut record = decode_shared_session(&raw)?;
                if record.state == LeaseState::Active && record.expires_at_ns > now {
                    return Err(WorkspaceError::Busy);
                }
                if record.state == LeaseState::Active {
                    record.state = LeaseState::Expired;
                    record.updated_at_ns = now;
                    txn.writes.insert(
                        key.clone(),
                        KvWrite::Put {
                            key,
                            value: encode_shared_session(&record)?,
                        },
                    );
                }
            }
            meta.active_sessions.remove(&sid);
            changed = true;
        }
        if changed {
            meta.incarnation = meta.incarnation.saturating_add(1);
            txn.writes.insert(
                meta_key.clone(),
                KvWrite::Put {
                    key: meta_key,
                    value: encode_shared_meta(&meta)?,
                },
            );
        }
        Ok(())
    }

    /// Used by `mark_workspace_deleting` to reject non-forced discard while any
    /// live `MountMode::Shared` session exists, or fence all live shared
    /// sessions atomically when `force_fence_lease == true`.
    pub(super) async fn fence_or_reject_shared_sessions_in_txn(
        &self,
        txn: &mut TopologyTxn<'_, B>,
        workspace_id: WorkspaceId,
        now: i64,
        force_fence_lease: bool,
    ) -> Result<(), WorkspaceError> {
        let meta_key = shared_sessions_meta_key(workspace_id);
        let Some(meta_raw) = txn.read_raw(meta_key.clone()).await? else {
            return Ok(());
        };
        let mut meta = decode_shared_meta(&meta_raw)?;
        if meta.active_sessions.is_empty() {
            return Ok(());
        }
        let sessions: Vec<LeaseId> = meta.active_sessions.iter().copied().collect();
        for sid in sessions {
            let key = shared_session_key(workspace_id, sid);
            if let Some(raw) = txn.read_raw(key.clone()).await? {
                let mut record = decode_shared_session(&raw)?;
                if record.state == LeaseState::Active
                    && record.expires_at_ns > now
                    && !force_fence_lease
                {
                    return Err(WorkspaceError::Busy);
                }
                if record.state == LeaseState::Active {
                    record.state = if force_fence_lease {
                        LeaseState::Released
                    } else {
                        LeaseState::Expired
                    };
                    record.updated_at_ns = now;
                    txn.writes.insert(
                        key.clone(),
                        KvWrite::Put {
                            key,
                            value: encode_shared_session(&record)?,
                        },
                    );
                }
            }
            meta.active_sessions.remove(&sid);
        }
        meta.incarnation = meta.incarnation.saturating_add(1);
        txn.writes.insert(
            meta_key.clone(),
            KvWrite::Put {
                key: meta_key,
                value: encode_shared_meta(&meta)?,
            },
        );
        Ok(())
    }

    pub(super) async fn acquire_shared_session_impl(
        &self,
        request: AcquireLease,
    ) -> Result<SharedMountSessionRecord, WorkspaceError> {
        if request.ttl_ns == 0 {
            return Err(WorkspaceError::CorruptMetadata(
                "shared session TTL must be positive".into(),
            ));
        }
        for attempt in 0..CAS_MAX_RETRIES {
            let now = self.now_ns().await?;
            let expires = checked_expiry(now, request.ttl_ns)?;
            let mut txn = self.topology_txn();
            let mut workspace = txn
                .read_workspace(request.workspace_id)
                .await?
                .ok_or(WorkspaceError::WorkspaceNotFound(request.workspace_id))?;
            if workspace.state != WorkspaceState::Active {
                return Err(WorkspaceError::Busy);
            }
            let head = txn
                .read_layer(workspace.head_layer_id)
                .await?
                .ok_or(WorkspaceError::LayerNotFound(workspace.head_layer_id))?;
            if head.state != LayerState::Writable
                || head.owner_workspace_id != Some(request.workspace_id)
            {
                return Err(WorkspaceError::Busy);
            }
            let parent = head.parent_layer_id.ok_or_else(|| {
                WorkspaceError::CorruptMetadata("writable head has no parent".into())
            })?;
            let base = txn
                .read_layer(parent)
                .await?
                .ok_or(WorkspaceError::LayerNotFound(parent))?;
            let base_revision = Self::sealed_ancestry(&mut txn, base).await?;

            // Enforce mutual exclusion with any live exclusive lease.
            if let Some(old_id) = workspace.active_lease {
                let mut old = txn.read_lease(request.workspace_id, old_id).await?;
                if old.as_ref().is_some_and(|lease| {
                    lease.state == LeaseState::Active && lease.expires_at_ns > now
                }) {
                    return Err(WorkspaceError::Busy);
                }
                if let Some(ref mut stale) = old
                    && stale.state == LeaseState::Active
                {
                    stale.state = LeaseState::Expired;
                    stale.updated_at_ns = now;
                    txn.put_lease(stale)?;
                }
                workspace.active_lease = None;
                workspace.updated_at_ns = now;
                txn.put_workspace(&workspace)?;
            }

            // If this workspace has a packed writer authority, reject if an
            // exclusive packed writer currently owns it.
            let writer_key = packed_writer_authority::packed_writer_key(request.workspace_id);
            if let Some(writer_raw) = txn.read_raw(writer_key).await? {
                let authority = packed_writer_authority::PackedWriterAuthority::decode(
                    &writer_raw,
                    request.workspace_id,
                )?;
                if let Some(owner) = authority.owner {
                    let (owner_lease_id, _) = owner.lease_identity();
                    let owner_lease = txn.read_lease(request.workspace_id, owner_lease_id).await?;
                    if owner_lease.as_ref().is_some_and(|lease| {
                        lease.state == LeaseState::Active && lease.expires_at_ns > now
                    }) {
                        return Err(WorkspaceError::Busy);
                    }
                }
            }

            let sid_index_key = shared_session_index_key(request.lease_id);
            let sid_key = shared_session_key(request.workspace_id, request.lease_id);
            if txn.read_raw(sid_index_key.clone()).await?.is_some()
                || txn.read_raw(sid_key.clone()).await?.is_some()
            {
                return Err(WorkspaceError::Busy);
            }

            let meta_key = shared_sessions_meta_key(request.workspace_id);
            let mut meta = match txn.read_raw(meta_key.clone()).await? {
                Some(raw) => decode_shared_meta(&raw)?,
                None => SharedSessionsMeta::default(),
            };
            // Opportunistically reap expired sessions from the set without
            // disturbing live peer sessions.
            let existing: Vec<LeaseId> = meta.active_sessions.iter().copied().collect();
            for other_sid in existing {
                let other_key = shared_session_key(request.workspace_id, other_sid);
                match txn.read_raw(other_key.clone()).await? {
                    Some(raw) => {
                        let mut other = decode_shared_session(&raw)?;
                        if other.state == LeaseState::Active && other.expires_at_ns <= now {
                            other.state = LeaseState::Expired;
                            other.updated_at_ns = now;
                            txn.writes.insert(
                                other_key.clone(),
                                KvWrite::Put {
                                    key: other_key,
                                    value: encode_shared_session(&other)?,
                                },
                            );
                            meta.active_sessions.remove(&other_sid);
                        } else if other.state != LeaseState::Active {
                            meta.active_sessions.remove(&other_sid);
                        }
                    }
                    None => {
                        meta.active_sessions.remove(&other_sid);
                    }
                }
            }

            let session = SharedMountSessionRecord {
                session_id: request.lease_id,
                workspace_id: request.workspace_id,
                base_revision,
                holder_generation: request.holder_generation,
                writable: true,
                state: LeaseState::Active,
                expires_at_ns: expires,
                created_at_ns: now,
                updated_at_ns: now,
            };
            meta.active_sessions.insert(request.lease_id);
            meta.incarnation = meta.incarnation.saturating_add(1);

            txn.deadline = Some(expires);
            txn.writes.insert(
                meta_key.clone(),
                KvWrite::Put {
                    key: meta_key,
                    value: encode_shared_meta(&meta)?,
                },
            );
            txn.writes.insert(
                sid_key.clone(),
                KvWrite::Put {
                    key: sid_key,
                    value: encode_shared_session(&session)?,
                },
            );
            txn.put(sid_index_key, &request.workspace_id)?;

            if txn.commit().await? {
                return Ok(session);
            }
            retry_backoff(attempt).await;
        }
        Err(WorkspaceError::Busy)
    }

    pub(super) async fn renew_shared_session_impl(
        &self,
        request: RenewLease,
    ) -> Result<SharedMountSessionRecord, WorkspaceError> {
        if request.ttl_ns == 0 {
            return Err(WorkspaceError::CorruptMetadata(
                "shared session TTL must be positive".into(),
            ));
        }
        for attempt in 0..CAS_MAX_RETRIES {
            self.current_control().await?;
            let workspace_id: WorkspaceId = self
                .load_hot(shared_session_index_key(request.lease_id))
                .await?
                .1
                .ok_or(WorkspaceError::Fenced)?;
            let ws_key = hot_workspace_key(workspace_id);
            let sid_key = shared_session_key(workspace_id, request.lease_id);
            let (values, now) = self
                .backend
                .get_many_consistent_with_time_bounded(
                    &[ws_key.clone(), sid_key.clone()],
                    topology_point_limits(2),
                )
                .await?;
            if values.len() != 2 {
                return Err(WorkspaceError::Backend(
                    "shared session renew returned short response".into(),
                ));
            }
            let workspace: WorkspaceRecord = decode_required(&values[0])?;
            if workspace.state != WorkspaceState::Active || workspace.active_lease.is_some() {
                return Err(WorkspaceError::Fenced);
            }
            let raw = values[1].as_deref().ok_or(WorkspaceError::Fenced)?;
            let mut session = decode_shared_session(raw)?;
            if session.holder_generation != request.holder_generation
                || session.state != LeaseState::Active
                || session.expires_at_ns <= now
            {
                return Err(WorkspaceError::Fenced);
            }
            let original_expiry = session.expires_at_ns;
            session.expires_at_ns = checked_expiry(now, request.ttl_ns)?;
            session.updated_at_ns = now;
            let checks = vec![
                KvCheck {
                    key: ws_key,
                    expected: values[0].clone(),
                },
                KvCheck {
                    key: sid_key.clone(),
                    expected: values[1].clone(),
                },
                KvCheck {
                    key: shared_session_index_key(request.lease_id),
                    expected: Some(encode(&workspace_id)?),
                },
            ];
            let writes = vec![KvWrite::Put {
                key: sid_key,
                value: encode_shared_session(&session)?,
            }];
            let packet = self
                .prepare_topology_packet(checks, writes, Some(original_expiry))
                .await?;
            if self.commit_prepared_topology_packet(&packet).await? {
                return Ok(session);
            }
            retry_backoff(attempt).await;
        }
        Err(WorkspaceError::Busy)
    }

    pub(super) async fn release_shared_session_impl(
        &self,
        request: ReleaseLease,
    ) -> Result<(), WorkspaceError> {
        let now = self.now_ns().await?;
        self.current_control().await?;
        let workspace_id: WorkspaceId = self
            .load_hot(shared_session_index_key(request.lease_id))
            .await?
            .1
            .ok_or(WorkspaceError::Fenced)?;
        for attempt in 0..CAS_MAX_RETRIES {
            let mut txn = self.topology_txn();
            let sid_key = shared_session_key(workspace_id, request.lease_id);
            let raw = txn
                .read_raw(sid_key.clone())
                .await?
                .ok_or(WorkspaceError::Fenced)?;
            let mut session = decode_shared_session(&raw)?;
            if session.holder_generation != request.holder_generation
                || session.state != LeaseState::Active
            {
                return Err(WorkspaceError::Fenced);
            }
            session.state = LeaseState::Released;
            session.updated_at_ns = now;
            txn.writes.insert(
                sid_key.clone(),
                KvWrite::Put {
                    key: sid_key,
                    value: encode_shared_session(&session)?,
                },
            );
            let meta_key = shared_sessions_meta_key(workspace_id);
            if let Some(meta_raw) = txn.read_raw(meta_key.clone()).await? {
                let mut meta = decode_shared_meta(&meta_raw)?;
                if meta.active_sessions.remove(&request.lease_id) {
                    meta.incarnation = meta.incarnation.saturating_add(1);
                    txn.writes.insert(
                        meta_key.clone(),
                        KvWrite::Put {
                            key: meta_key,
                            value: encode_shared_meta(&meta)?,
                        },
                    );
                }
            }
            if txn.commit().await? {
                return Ok(());
            }
            retry_backoff(attempt).await;
        }
        Err(WorkspaceError::Busy)
    }

    pub(super) async fn list_shared_sessions_impl(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<Vec<SharedMountSessionRecord>, WorkspaceError> {
        self.current_control().await?;
        let entries = self
            .scan_entries(shared_session_prefix(workspace_id))
            .await?;
        let mut rows = Vec::with_capacity(entries.len());
        for entry in entries {
            rows.push(decode_shared_session(&entry.value)?);
        }
        rows.sort_by_key(|row| (row.created_at_ns, row.session_id));
        Ok(rows)
    }

    pub(super) async fn reap_expired_shared_sessions_impl(&self) -> Result<u64, WorkspaceError> {
        let now = self.now_ns().await?;
        let entries = self.scan_entries(SHARED_SESSION_PREFIX.to_vec()).await?;
        let mut count = 0u64;
        for entry in entries {
            let candidate = decode_shared_session(&entry.value)?;
            if candidate.state != LeaseState::Active || candidate.expires_at_ns > now {
                continue;
            }
            for attempt in 0..CAS_MAX_RETRIES {
                let mut txn = self.topology_txn();
                let sid_key = shared_session_key(candidate.workspace_id, candidate.session_id);
                let Some(raw) = txn.read_raw(sid_key.clone()).await? else {
                    break;
                };
                let mut session = decode_shared_session(&raw)?;
                if session.state != LeaseState::Active || session.expires_at_ns > now {
                    break;
                }
                session.state = LeaseState::Expired;
                session.updated_at_ns = now;
                txn.writes.insert(
                    sid_key.clone(),
                    KvWrite::Put {
                        key: sid_key,
                        value: encode_shared_session(&session)?,
                    },
                );
                let meta_key = shared_sessions_meta_key(candidate.workspace_id);
                if let Some(meta_raw) = txn.read_raw(meta_key.clone()).await? {
                    let mut meta = decode_shared_meta(&meta_raw)?;
                    if meta.active_sessions.remove(&candidate.session_id) {
                        meta.incarnation = meta.incarnation.saturating_add(1);
                        txn.writes.insert(
                            meta_key.clone(),
                            KvWrite::Put {
                                key: meta_key,
                                value: encode_shared_meta(&meta)?,
                            },
                        );
                    }
                }
                if txn.commit().await? {
                    count += 1;
                    break;
                }
                retry_backoff(attempt).await;
                if attempt + 1 == CAS_MAX_RETRIES {
                    return Err(WorkspaceError::Busy);
                }
            }
        }
        Ok(count)
    }

    /// Collect all layer IDs pinned by live or grace-period `MountMode::Shared`
    /// sessions so GC cannot delete layers or slices referenced by any shared
    /// mount.
    pub(super) async fn shared_session_gc_roots(
        &self,
        now_ns: i64,
        lease_grace_ns: u64,
        workspaces: &BTreeMap<WorkspaceId, WorkspaceRecord>,
    ) -> Result<BTreeSet<LayerId>, WorkspaceError> {
        let lease_cutoff = now_ns.saturating_sub(u64_to_i64(lease_grace_ns, "lease grace")?);
        let entries = self.scan_entries(SHARED_SESSION_PREFIX.to_vec()).await?;
        let mut roots = BTreeSet::new();
        for entry in entries {
            let session = decode_shared_session(&entry.value)?;
            let protected = match session.state {
                LeaseState::Active | LeaseState::Releasing | LeaseState::Expired => {
                    session.expires_at_ns > lease_cutoff
                }
                LeaseState::Released => session.updated_at_ns > lease_cutoff,
            };
            if protected {
                roots.insert(session.base_revision.layer_id);
                if let Some(ws) = workspaces.get(&session.workspace_id) {
                    roots.insert(ws.head_layer_id);
                }
            }
        }
        Ok(roots)
    }

    pub(super) async fn prune_terminal_shared_sessions_impl(
        &self,
        now_ns: i64,
        grace_ns: u64,
    ) -> Result<(), WorkspaceError> {
        let cutoff = now_ns.saturating_sub(u64_to_i64(grace_ns, "terminal record grace")?);
        let entries = self.scan_entries(SHARED_SESSION_PREFIX.to_vec()).await?;
        for entry in entries {
            let candidate = decode_shared_session(&entry.value)?;
            if !matches!(candidate.state, LeaseState::Released | LeaseState::Expired)
                || candidate.updated_at_ns > cutoff
            {
                continue;
            }
            for attempt in 0..CAS_MAX_RETRIES {
                let mut txn = self.topology_txn();
                let sid_key = shared_session_key(candidate.workspace_id, candidate.session_id);
                let Some(raw) = txn.read_raw(sid_key.clone()).await? else {
                    break;
                };
                let session = decode_shared_session(&raw)?;
                if !matches!(session.state, LeaseState::Released | LeaseState::Expired)
                    || session.updated_at_ns > cutoff
                {
                    break;
                }
                let meta_key = shared_sessions_meta_key(candidate.workspace_id);
                if let Some(meta_raw) = txn.read_raw(meta_key).await? {
                    let meta = decode_shared_meta(&meta_raw)?;
                    if meta.active_sessions.contains(&candidate.session_id) {
                        break;
                    }
                }
                let idx_key = shared_session_index_key(candidate.session_id);
                txn.read_raw(idx_key.clone()).await?;
                txn.delete(sid_key)?;
                txn.delete(idx_key)?;
                if txn.commit().await? {
                    break;
                }
                retry_backoff(attempt).await;
                if attempt + 1 == CAS_MAX_RETRIES {
                    return Err(WorkspaceError::Busy);
                }
            }
        }
        Ok(())
    }

    pub(super) async fn validate_shared_read_fence_impl(
        &self,
        guard: HeadGuard,
        expected_layers: [LayerRecord; 2],
    ) -> Result<(), WorkspaceError> {
        let keys = vec![
            hot_workspace_key(guard.workspace_id),
            hot_layer_key(guard.expected_head_layer_id),
            shared_session_key(guard.workspace_id, guard.lease_id),
            hot_layer_key(expected_layers[1].layer_id),
        ];
        let (values, now) = self.backend.get_many_consistent_with_time(&keys).await?;
        if values.len() != keys.len() {
            return Err(WorkspaceError::Backend(
                "short KV shared read-fence read".into(),
            ));
        }
        let workspace: WorkspaceRecord = decode_required(&values[0])?;
        let head: LayerRecord = decode_required(&values[1])?;
        let session = decode_shared_session(values[2].as_deref().ok_or(WorkspaceError::Fenced)?)?;
        checked_shared_hot_guard(&workspace, &head, &session, &guard, now)?;
        let observed_base: LayerRecord = decode_required(&values[3])?;
        if observed_base != expected_layers[1] {
            return Err(WorkspaceError::Busy);
        }
        Ok(())
    }

    pub(super) async fn read_shared_fenced_layers_impl(
        &self,
        guard: HeadGuard,
        base: LayerRecord,
    ) -> Result<[LayerRecord; 2], WorkspaceError> {
        let keys = vec![
            hot_workspace_key(guard.workspace_id),
            hot_layer_key(guard.expected_head_layer_id),
            shared_session_key(guard.workspace_id, guard.lease_id),
            hot_layer_key(base.layer_id),
        ];
        let (values, now) = self.backend.get_many_consistent_with_time(&keys).await?;
        if values.len() != keys.len() {
            return Err(WorkspaceError::Backend(
                "short KV shared layer-fence snapshot".into(),
            ));
        }
        let workspace: WorkspaceRecord = decode_required(&values[0])?;
        let head: LayerRecord = decode_required(&values[1])?;
        let session = decode_shared_session(values[2].as_deref().ok_or(WorkspaceError::Fenced)?)?;
        checked_shared_hot_guard(&workspace, &head, &session, &guard, now)?;
        let observed_base: LayerRecord = decode_required(&values[3])?;
        if observed_base != base {
            return Err(WorkspaceError::Busy);
        }
        Ok([head, observed_base])
    }

    /// Per-row CAS commit for `MountMode::Shared`.
    ///
    /// Disjoint directories and files commit concurrently without modifying
    /// `layer/{head_layer_id}`. Conflicting edits to any checked inode, dentry,
    /// xattr, or ACL return `WorkspaceError::Busy` immediately so the caller
    /// re-resolves the latest state and recalculates.
    pub(super) async fn apply_shared_versioned_mutation_impl(
        &self,
        request: SharedVersionedMutation,
    ) -> Result<MutationResult, WorkspaceError> {
        let count = request.mutation.validate()?;
        let guard = &request.mutation.guard;
        let head_id = guard.expected_head_layer_id;
        let base_id = request.mutation.expected_layers[1].layer_id;

        if count == 0 {
            self.validate_shared_read_fence_impl(
                guard.clone(),
                request.mutation.expected_layers.clone(),
            )
            .await?;
            return Ok(MutationResult {
                first_sequence: None,
                last_sequence: None,
            });
        }

        // Pre-encode caller's per-row preconditions and deduplicate by key.
        let mut expected_rows = BTreeMap::<Vec<u8>, Option<Vec<u8>>>::new();
        for check in &request.row_checks {
            let (key, expected) = shared_row_check_key_and_expected(head_id, check)?;
            if let Some(prev) = expected_rows.get(&key)
                && prev != &expected
            {
                return Err(WorkspaceError::CorruptMetadata(
                    "conflicting shared row checks for the same key".into(),
                ));
            }
            expected_rows.insert(key, expected);
        }

        // Collect all target keys we will write so we also read existing inode
        // rows (to guarantee strictly increasing per-inode extent sequences).
        let mut extra_target_keys = BTreeSet::<Vec<u8>>::new();
        for row in &request.mutation.inodes {
            let k = inode_key(row);
            if !expected_rows.contains_key(&k) {
                extra_target_keys.insert(k);
            }
        }
        for row in &request.mutation.dentries {
            let k = dentry_key(row);
            if !expected_rows.contains_key(&k) {
                extra_target_keys.insert(k);
            }
        }
        for row in &request.mutation.xattrs {
            let k = xattr_key(row);
            if !expected_rows.contains_key(&k) {
                extra_target_keys.insert(k);
            }
        }
        for row in &request.mutation.acls {
            let k = acl_key(row);
            if !expected_rows.contains_key(&k) {
                extra_target_keys.insert(k);
            }
        }

        let Some((alloc_first, _alloc_last)) =
            self.allocate_shared_layer_sequences(head_id, count).await?
        else {
            return Ok(MutationResult {
                first_sequence: None,
                last_sequence: None,
            });
        };

        let workspace_key = hot_workspace_key(guard.workspace_id);
        let layer_key = hot_layer_key(head_id);
        let base_key = hot_layer_key(base_id);
        let session_key = shared_session_key(guard.workspace_id, guard.lease_id);

        for attempt in 0..CAS_MAX_RETRIES {
            let mut keys = vec![
                workspace_key.clone(),
                layer_key.clone(),
                base_key.clone(),
                session_key.clone(),
            ];
            let packed_start = keys.len();
            if let Some(binding) = &request.packed_binding {
                keys.push(packed_current_key(guard.workspace_id));
                keys.push(packed_claim_key(guard.workspace_id));
                keys.push(packed_history_key(
                    guard.workspace_id,
                    binding.binding_version,
                ));
                keys.push(packed_writer_authority::packed_writer_key(
                    guard.workspace_id,
                ));
            }
            let row_checks_start = keys.len();
            let checked_keys: Vec<Vec<u8>> = expected_rows.keys().cloned().collect();
            keys.extend(checked_keys.iter().cloned());
            let extra_start = keys.len();
            let extra_keys: Vec<Vec<u8>> = extra_target_keys.iter().cloned().collect();
            keys.extend(extra_keys.iter().cloned());

            let (values, now) = self.backend.get_many_consistent_with_time(&keys).await?;
            if values.len() != keys.len() {
                return Err(WorkspaceError::Backend(
                    "short KV shared versioned mutation read".into(),
                ));
            }

            let workspace: WorkspaceRecord = decode_required(&values[0])?;
            let head: LayerRecord = decode_required(&values[1])?;
            let base: LayerRecord = decode_required(&values[2])?;
            let session =
                decode_shared_session(values[3].as_deref().ok_or(WorkspaceError::Fenced)?)?;
            checked_shared_hot_guard(&workspace, &head, &session, guard, now)?;
            if base != request.mutation.expected_layers[1] {
                return Err(WorkspaceError::Busy);
            }

            // Validate optional packed lower binding and absence of exclusive packed writer.
            if let Some(binding) = &request.packed_binding {
                let current_raw = &values[packed_start];
                let claim_raw = &values[packed_start + 1];
                let history_raw = &values[packed_start + 2];
                let writer_raw = &values[packed_start + 3];
                let Some(record) =
                    decode_packed_pair(guard.workspace_id, current_raw, claim_raw, history_raw)?
                else {
                    return Err(WorkspaceError::Fenced);
                };
                if record.binding != *binding
                    || record.head_layer_id != head_id
                    || record.head_epoch != guard.expected_head_epoch
                {
                    return Err(WorkspaceError::Fenced);
                }
                if let Some(raw) = writer_raw.as_deref() {
                    let auth = packed_writer_authority::PackedWriterAuthority::decode(
                        raw,
                        guard.workspace_id,
                    )?;
                    if auth.owner.is_some() {
                        return Err(WorkspaceError::Fenced);
                    }
                }
            }

            // Check every caller-supplied row precondition; mismatch => Busy so
            // caller re-resolves latest metadata/intervals.
            let mut observed_inode_seq = BTreeMap::<i64, u64>::new();
            for (idx, key) in checked_keys.iter().enumerate() {
                let observed = &values[row_checks_start + idx];
                let expected = expected_rows.get(key).expect("key from map");
                if observed != expected {
                    return Err(WorkspaceError::Busy);
                }
                if key.starts_with(b"delta/inode/")
                    && let Some(raw) = observed.as_deref()
                {
                    let row: InodeDelta = decode(raw)?;
                    observed_inode_seq.insert(row.ino, row.sequence);
                }
            }
            for (idx, key) in extra_keys.iter().enumerate() {
                let observed = &values[extra_start + idx];
                if key.starts_with(b"delta/inode/")
                    && let Some(raw) = observed.as_deref()
                {
                    let row: InodeDelta = decode(raw)?;
                    observed_inode_seq.insert(row.ino, row.sequence);
                }
            }

            // Compute strictly monotonic sequence floor across all touched inodes.
            let min_required_seq = observed_inode_seq
                .values()
                .copied()
                .max()
                .unwrap_or(0)
                .saturating_add(1);
            let mut seq = alloc_first.max(min_required_seq);
            let first_seq = seq;

            let mut write_map = BTreeMap::<Vec<u8>, KvWrite>::new();
            for template in &request.mutation.dentries {
                let mut row = template.clone();
                row.sequence = seq;
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| WorkspaceError::CorruptMetadata("sequence overflow".into()))?;
                let k = dentry_key(&row);
                write_map.insert(k.clone(), put(k, &row)?);
            }
            for template in &request.mutation.xattrs {
                let mut row = template.clone();
                row.sequence = seq;
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| WorkspaceError::CorruptMetadata("sequence overflow".into()))?;
                let k = xattr_key(&row);
                write_map.insert(k.clone(), put(k, &row)?);
            }
            for template in &request.mutation.acls {
                let mut row = template.clone();
                row.sequence = seq;
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| WorkspaceError::CorruptMetadata("sequence overflow".into()))?;
                let k = acl_key(&row);
                write_map.insert(k.clone(), put(k, &row)?);
            }
            // Assign extent sequences before writing inode so inode.sequence >= max extent.sequence
            // for every inode, preserving strict per-inode monotonic ordering across interleaved mounts.
            let mut max_seq_per_inode = BTreeMap::<i64, u64>::new();
            for template in &request.mutation.extents {
                let mut row = template.clone();
                row.sequence = seq;
                seq = seq
                    .checked_add(1)
                    .ok_or_else(|| WorkspaceError::CorruptMetadata("sequence overflow".into()))?;
                max_seq_per_inode.insert(row.ino, row.sequence);
                let k = extent_key(&row);
                write_map.insert(k.clone(), put(k, &row)?);
            }
            for template in &request.mutation.inodes {
                let mut row = template.clone();
                let target_seq = seq.max(
                    max_seq_per_inode
                        .get(&row.ino)
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(1),
                );
                row.sequence = target_seq;
                seq = target_seq
                    .checked_add(1)
                    .ok_or_else(|| WorkspaceError::CorruptMetadata("sequence overflow".into()))?;
                let k = inode_key(&row);
                write_map.insert(k.clone(), put(k, &row)?);
            }
            let last_seq = seq.saturating_sub(1);

            // Build canonically sorted, deduplicated CAS checks (no write to layer/{head}!).
            let mut check_map = BTreeMap::<Vec<u8>, Option<Vec<u8>>>::new();
            for (k, v) in keys.into_iter().zip(values.into_iter()) {
                check_map.insert(k, v);
            }
            let checks = check_map
                .into_iter()
                .map(|(key, expected)| KvCheck { key, expected })
                .collect::<Vec<_>>();
            let writes = write_map.into_values().collect::<Vec<_>>();

            let packet = self
                .prepare_topology_packet(checks, writes, Some(session.expires_at_ns))
                .await?;
            let committed = match self.commit_prepared_topology_packet(&packet).await {
                Ok(committed) => committed,
                Err(WorkspaceError::Fenced) => false,
                Err(error) => return Err(error),
            };
            if committed {
                return Ok(MutationResult {
                    first_sequence: Some(first_seq),
                    last_sequence: Some(last_seq),
                });
            }
            // CAS failed: either a peer mutated a checked row (next loop
            // iteration detects mismatch and returns Busy immediately) or only
            // a derived/session key advanced (retries transparently!).
            if attempt + 1 < CAS_MAX_RETRIES {
                retry_backoff(attempt).await;
            }
        }
        Err(WorkspaceError::Busy)
    }
}
