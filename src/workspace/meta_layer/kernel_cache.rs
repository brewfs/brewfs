//! Bounded metadata freshness without a cross-mount invalidation channel.
//!
//! Replies expire at one shared deadline measured BEFORE the remote check.
//! Hits never extend it. Once it expires, revalidate the workspace, writer
//! lease, head/base generations and independent packed binding, then discard
//! older upper rows before allowing another cache fill. Local commits already
//! invalidate their upper rows. Kernel mutation replies handle local dentries.

use super::*;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct KernelCache {
    layers: Option<[LayerRecord; 2]>,
    deadline: Option<Instant>,
    guard: Option<HeadGuard>,
    ttl: Duration,
    #[cfg(test)]
    pub(super) now: Option<Instant>,
}

/// Tracks unbroken head-layer sequence progress committed exclusively by this
/// `WorkspaceMetaLayer` instance. Every local `commit_with_written` invalidates
/// its written `RowKey`s before and after the backend CAS, so observing a
/// refreshed head sequence inside this unbroken local range proves no other
/// writer touched the head layer since the previous refresh.
#[derive(Default, Debug, Clone, Copy)]
pub(super) struct LocalHeadProgress {
    head_layer_id: Option<LayerId>,
    base_next_sequence: u64,
    tip_next_sequence: u64,
}

impl LocalHeadProgress {
    pub(super) fn record_commit(&mut self, head_layer_id: LayerId, from_seq: u64, to_seq: u64) {
        if self.head_layer_id == Some(head_layer_id) && self.tip_next_sequence == from_seq {
            self.tip_next_sequence = to_seq;
        } else {
            *self = Self {
                head_layer_id: Some(head_layer_id),
                base_next_sequence: from_seq,
                tip_next_sequence: to_seq,
            };
        }
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    fn covers_advance(&self, head_layer_id: LayerId, prev_seq: u64, observed_seq: u64) -> bool {
        self.head_layer_id == Some(head_layer_id)
            && observed_seq > prev_seq
            && prev_seq >= self.base_next_sequence
            && observed_seq <= self.tip_next_sequence
    }

    fn sync_observed(&mut self, head_layer_id: LayerId, observed_seq: u64) {
        if self.head_layer_id == Some(head_layer_id)
            && self.base_next_sequence <= observed_seq
            && observed_seq <= self.tip_next_sequence
        {
            self.base_next_sequence = observed_seq;
        } else {
            *self = Self {
                head_layer_id: Some(head_layer_id),
                base_next_sequence: observed_seq,
                tip_next_sequence: observed_seq,
            };
        }
    }
}

fn same_head_identity(prev: &LayerRecord, current: &LayerRecord) -> bool {
    prev.layer_id == current.layer_id
        && prev.parent_layer_id == current.parent_layer_id
        && prev.state == current.state
        && prev.schema_version == current.schema_version
        && prev.sealed_version == current.sealed_version
        && prev.delta_digest == current.delta_digest
        && prev.root_hash == current.root_hash
        && prev.depth == current.depth
        && prev.owner_workspace_id == current.owner_workspace_id
        && prev.created_at_ns == current.created_at_ns
        && prev.sealed_at_ns == current.sealed_at_ns
}

impl KernelCache {
    fn now(&self) -> Instant {
        // Keep boundary tests independent of SQLite latency and scheduling.
        // The override belongs to this cache instance, never a global clock.
        #[cfg(test)]
        if let Some(now) = self.now {
            return now;
        }
        Instant::now()
    }
}

impl<W: WorkspaceStore + 'static> WorkspaceMetaLayer<W> {
    pub(super) async fn kernel_cache_deadline(
        &self,
        ttl: Duration,
    ) -> Result<Option<Instant>, MetaError> {
        if ttl.is_zero() || !self.store.supports_versioned_permissions() {
            return Ok(None);
        }
        // Align shared multi-mount kernel entry/attr caching with JuiceFS's
        // bounded 1s TTL so cross-mount updates become visible promptly.
        let ttl = if self.mount_mode.is_shared() {
            ttl.min(Duration::from_secs(1))
        } else {
            ttl
        };
        // Serialize refreshes, not metadata operations. No background worker
        // or notifications can deadlock a FUSE mutation awaiting its reply.
        let mut cache = self.kernel_cache.lock().await;
        let guard = self.guard().await;
        if let Some(deadline) = cache.deadline
            && deadline > cache.now()
            && cache.guard.as_ref() == Some(&guard)
            && cache.ttl == ttl
        {
            return Ok(Some(deadline));
        }
        let started = cache.now();
        // An unrepresentable operator TTL must fail closed, never become an
        // unbounded cache lifetime.
        let Some(deadline) = started.checked_add(ttl) else {
            return Ok(None);
        };
        if cache.layers.is_some()
            && cache.guard.as_ref() == Some(&guard)
            && self.untouched_upper_fast_path
            && self.lease_validity.is_some()
            && self.row_caches_authoritative()
            && self.packed_lower().is_none_or(|lower| {
                lower
                    .authority
                    .reader_session()
                    .is_none_or(|reader| reader.is_accepting())
            })
        {
            cache.deadline = Some(deadline);
            cache.ttl = ttl;
            return Ok(Some(deadline));
        }
        let layers = retry_busy_metadata_read(|| async {
            let chain = self
                .store
                .load_layer_chain(guard.expected_head_layer_id)
                .await
                .map_err(workspace_to_meta)?;
            validate_fixed_layer_pair(&chain).map_err(workspace_to_meta)?;
            let layers: [LayerRecord; 2] = chain
                .try_into()
                .map_err(|_| workspace_to_meta(WorkspaceError::Fenced))?;
            if let Some(lower) = self.packed_lower() {
                if layers[1].layer_id != lower.binding.base_layer_id {
                    return Err(workspace_to_meta(WorkspaceError::Fenced));
                }
                lower
                    .authority
                    .validate(&guard, &lower.binding)
                    .await
                    .map_err(workspace_to_meta)?;
            }
            if self.mount_mode.is_shared() {
                self.store
                    .validate_shared_read_fence(guard.clone(), layers.clone())
                    .await
                    .map_err(workspace_to_meta)?;
            } else {
                self.store
                    .validate_read_fence(guard.clone(), layers.clone())
                    .await
                    .map_err(workspace_to_meta)?;
            }
            Ok(layers)
        })
        .await?;
        if cache.layers.as_ref() != Some(&layers) {
            let preserve_upper_rows = cache.layers.as_ref().is_some_and(|prev| {
                self.lease_validity.is_some()
                    && self.row_caches_authoritative()
                    && prev[1] == layers[1]
                    && same_head_identity(&prev[0], &layers[0])
                    && layers[0].owned_slice_count >= prev[0].owned_slice_count
                    && layers[0].owned_bytes >= prev[0].owned_bytes
                    && self.local_head_progress.lock().unwrap().covers_advance(
                        layers[0].layer_id,
                        prev[0].next_sequence,
                        layers[0].next_sequence,
                    )
            });
            if !preserve_upper_rows {
                self.invalidate_upper_rows();
            }
            self.local_head_progress
                .lock()
                .unwrap()
                .sync_observed(layers[0].layer_id, layers[0].next_sequence);
            cache.layers = Some(layers);
        }
        cache.deadline = Some(deadline);
        cache.guard = Some(guard);
        cache.ttl = ttl;
        Ok(Some(deadline))
    }
}

/// Rebuild a read-only metadata snapshot after a transient routing conflict.
/// Every attempt performs all authority checks; successful cache lifetimes
/// retain the caller's original deadline.
pub(super) async fn retry_busy_metadata_read<T, F, Fut>(mut read: F) -> Result<T, MetaError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, MetaError>>,
{
    for attempt in 0..8 {
        match read().await {
            Err(MetaError::Io(ref error))
                if error.raw_os_error() == Some(libc::EBUSY) && attempt < 7 =>
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            result => return result,
        }
    }
    unreachable!("the final metadata read attempt always returns")
}
