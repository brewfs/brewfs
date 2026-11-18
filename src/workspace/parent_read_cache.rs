//! Host-local read-through cache for immutable Native parent extents.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, ensure};
use redis::aio::MultiplexedConnection;

use crate::chunk::{BlockKey, BlockStore};

pub struct ParentReadCache {
    connection: MultiplexedConnection,
    namespace: String,
    hits: AtomicU64,
    bytes: AtomicU64,
    misses: AtomicU64,
}

impl std::fmt::Debug for ParentReadCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParentReadCache").finish_non_exhaustive()
    }
}

impl ParentReadCache {
    pub(crate) async fn connect(socket: &Path, namespace: String) -> anyhow::Result<Self> {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        ensure!(socket.is_absolute(), "parent cache socket must be absolute");
        let parent = socket.parent().context("missing parent cache directory")?;
        let directory = std::fs::symlink_metadata(parent)?;
        let endpoint = std::fs::symlink_metadata(socket)?;
        ensure!(
            directory.is_dir()
                && directory.mode() & 0o077 == 0
                && endpoint.file_type().is_socket()
                && directory.uid() == endpoint.uid()
                && directory.uid() == unsafe { libc::geteuid() },
            "parent cache requires a socket in a private directory owned by the mount user"
        );
        let client = redis::Client::open(redis::ConnectionInfo {
            addr: redis::ConnectionAddr::Unix(socket.to_owned()),
            redis: Default::default(),
        })?;
        let config = redis::AsyncConnectionConfig::new()
            .set_connection_timeout(Duration::from_secs(2))
            .set_response_timeout(Duration::from_millis(100));
        let mut connection = client
            .get_multiplexed_async_connection_with_config(&config)
            .await?;
        let settings: std::collections::BTreeMap<String, String> = redis::cmd("CONFIG")
            .arg("GET")
            .arg(
                &[
                    "maxmemory",
                    "maxmemory-policy",
                    "port",
                    "save",
                    "appendonly",
                ][..],
            )
            .query_async(&mut connection)
            .await?;
        ensure!(
            settings
                .get("maxmemory")
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|n| n > 0)
                && matches!(
                    settings.get("maxmemory-policy").map(String::as_str),
                    Some("allkeys-lru" | "allkeys-lfu")
                )
                && settings.get("port").is_some_and(|s| s == "0")
                && settings.get("save").is_some_and(String::is_empty)
                && settings.get("appendonly").is_some_and(|s| s == "no"),
            "parent cache requires a bounded, socket-only Redis with allkeys eviction and persistence disabled"
        );
        Ok(Self {
            connection,
            namespace,
            hits: AtomicU64::default(),
            bytes: AtomicU64::default(),
            misses: AtomicU64::default(),
        })
    }

    pub(crate) async fn read<B: BlockStore>(
        &self,
        store: &B,
        key: BlockKey,
        offset: u64,
        output: &mut [u8],
    ) -> anyhow::Result<()> {
        let name = format!(
            "brewfs:parent:v1:{}:{}:{}:{}:{}",
            self.namespace,
            key.0,
            key.1,
            offset,
            output.len()
        );
        let mut conn = self.connection.clone();
        let cached: redis::RedisResult<Option<Vec<u8>>> =
            redis::cmd("GET").arg(&name).query_async(&mut conn).await;
        if let Ok(Some(bytes)) = &cached
            && bytes.len() == output.len()
        {
            output.copy_from_slice(bytes);
            self.hits.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(output.len() as u64, Ordering::Relaxed);
            return Ok(());
        }
        self.misses.fetch_add(1, Ordering::Relaxed);
        store.read_range(key, offset, output).await?;
        if cached.is_ok() {
            // Concurrent fills read the same immutable extent. Replacing also repairs short entries.
            let _: redis::RedisResult<()> = redis::cmd("SET")
                .arg(name)
                .arg(&*output)
                .query_async(&mut conn)
                .await;
        }
        Ok(())
    }

    pub(crate) fn render_into(&self, output: &mut dyn std::fmt::Write) {
        for (name, counter) in [
            ("hits", &self.hits),
            ("hit_bytes", &self.bytes),
            ("misses", &self.misses),
        ] {
            let _ = writeln!(
                output,
                "brewfs_native_parent_cache_{name}_total {}",
                counter.load(Ordering::Relaxed)
            );
        }
    }
}

#[cfg(test)]
mod tests;
