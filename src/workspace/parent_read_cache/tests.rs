#![cfg(unix)]

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::Context;
use tempfile::TempDir;
use tokio::time::Instant;

use crate::chunk::{BlockKey, BlockStore};

use super::ParentReadCache;

struct IsolatedRedis {
    child: Child,
    _directory: TempDir,
    socket: PathBuf,
    stopped: bool,
}

impl IsolatedRedis {
    async fn start() -> anyhow::Result<Self> {
        let directory = tempfile::tempdir()?;
        std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
        let socket = directory.path().join("redis.sock");
        let executable = std::env::var_os("BREWFS_PARENT_READ_CACHE_REDIS_SERVER")
            .unwrap_or_else(|| OsString::from("redis-server"));
        let child = Command::new(&executable)
            .args(["--port", "0", "--unixsocket"])
            .arg(&socket)
            .args([
                "--unixsocketperm",
                "700",
                "--maxmemory",
                "16mb",
                "--maxmemory-policy",
                "allkeys-lru",
                "--save",
                "",
                "--appendonly",
                "no",
                "--daemonize",
                "no",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .with_context(|| {
                format!(
                    "start isolated Redis from {}; set BREWFS_PARENT_READ_CACHE_REDIS_SERVER to its executable if needed",
                    executable.to_string_lossy()
                )
            })?;

        let client = redis::Client::open(redis::ConnectionInfo {
            addr: redis::ConnectionAddr::Unix(socket.clone()),
            redis: Default::default(),
        })?;
        let mut server = Self {
            child,
            _directory: directory,
            socket,
            stopped: false,
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = server.child.try_wait()? {
                anyhow::bail!("isolated redis-server exited during startup: {status}");
            }
            match client.get_multiplexed_async_connection().await {
                Ok(_) => return Ok(server),
                Err(_error) if Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => {
                    anyhow::bail!(
                        "isolated redis-server did not accept a Unix socket connection: {error}"
                    );
                }
            }
        }
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if self.child.try_wait()?.is_none() {
            self.child.kill()?;
        }
        let _ = self.child.wait()?;
        self.stopped = true;
        Ok(())
    }
}

impl Drop for IsolatedRedis {
    fn drop(&mut self) {
        if !self.stopped {
            if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.kill();
            }
            let _ = self.child.wait();
        }
    }
}

#[derive(Default)]
struct MemoryBlockStore {
    blocks: Mutex<HashMap<BlockKey, Vec<u8>>>,
    reads: AtomicUsize,
    fail_next_read: AtomicBool,
}

impl MemoryBlockStore {
    fn insert(&self, key: BlockKey, bytes: &[u8]) {
        self.blocks.lock().unwrap().insert(key, bytes.to_vec());
    }

    fn read_count(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl BlockStore for MemoryBlockStore {
    async fn write_fresh_range(
        &self,
        key: BlockKey,
        offset: u64,
        data: &[u8],
    ) -> anyhow::Result<u64> {
        let start = usize::try_from(offset)?;
        let end = start
            .checked_add(data.len())
            .context("test block range overflows")?;
        let mut blocks = self.blocks.lock().unwrap();
        let block = blocks.entry(key).or_default();
        if block.len() < end {
            block.resize(end, 0);
        }
        block[start..end].copy_from_slice(data);
        Ok(data.len() as u64)
    }

    async fn read_range(
        &self,
        key: BlockKey,
        offset: u64,
        output: &mut [u8],
    ) -> anyhow::Result<()> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_next_read.swap(false, Ordering::SeqCst) {
            output.fill(0xee);
            anyhow::bail!("injected block-store read failure");
        }
        let start = usize::try_from(offset)?;
        let end = start
            .checked_add(output.len())
            .context("test block range overflows")?;
        let blocks = self.blocks.lock().unwrap();
        let block = blocks.get(&key).context("test block is absent")?;
        let bytes = block.get(start..end).context("test block range is short")?;
        output.copy_from_slice(bytes);
        Ok(())
    }

    async fn delete_range(&self, key: BlockKey, block_count: u64) -> anyhow::Result<()> {
        let mut blocks = self.blocks.lock().unwrap();
        for index in 0..block_count {
            let block_index = key
                .1
                .checked_add(u32::try_from(index)?)
                .context("test block index overflows")?;
            blocks.remove(&(key.0, block_index));
        }
        Ok(())
    }
}

async fn block_cache(socket: &Path, namespace: &str) -> anyhow::Result<ParentReadCache> {
    ParentReadCache::connect(socket, namespace.to_owned()).await
}

#[tokio::test]
#[ignore = "requires redis-server in PATH or BREWFS_PARENT_READ_CACHE_REDIS_SERVER; starts a private Unix-socket Redis"]
async fn connections_in_the_same_namespace_share_cached_parent_ranges() -> anyhow::Result<()> {
    let redis = IsolatedRedis::start().await?;
    let first = block_cache(&redis.socket, "shared-parent").await?;
    let second = block_cache(&redis.socket, "shared-parent").await?;
    let store = MemoryBlockStore::default();
    let key = (41, 3);
    store.insert(key, b"immutable-parent-block");

    let mut first_read = [0; 8];
    first.read(&store, key, 2, &mut first_read).await?;
    assert_eq!(&first_read, b"mutable-");
    assert_eq!(store.read_count(), 1);

    let mut second_read = [0; 8];
    second.read(&store, key, 2, &mut second_read).await?;
    assert_eq!(second_read, first_read);
    assert_eq!(store.read_count(), 1, "second connection should hit Redis");
    Ok(())
}

#[tokio::test]
#[ignore = "requires redis-server in PATH or BREWFS_PARENT_READ_CACHE_REDIS_SERVER; starts a private Unix-socket Redis"]
async fn namespace_block_and_offset_keep_parent_ranges_separate() -> anyhow::Result<()> {
    let redis = IsolatedRedis::start().await?;
    let shared = block_cache(&redis.socket, "parent-a").await?;
    let same_namespace = block_cache(&redis.socket, "parent-a").await?;
    let other_namespace = block_cache(&redis.socket, "parent-b").await?;
    let store = MemoryBlockStore::default();
    let first_key = (52, 7);
    let second_key = (52, 8);
    store.insert(first_key, b"abcdefghijklmnop");
    store.insert(second_key, b"QRSTUVWXYZabcdef");

    let mut output = [0; 4];
    shared.read(&store, first_key, 0, &mut output).await?;
    assert_eq!(&output, b"abcd");
    assert_eq!(store.read_count(), 1);

    same_namespace
        .read(&store, first_key, 0, &mut output)
        .await?;
    assert_eq!(&output, b"abcd");
    assert_eq!(
        store.read_count(),
        1,
        "same namespace should reuse the range"
    );

    other_namespace
        .read(&store, first_key, 0, &mut output)
        .await?;
    assert_eq!(&output, b"abcd");
    assert_eq!(
        store.read_count(),
        2,
        "another namespace must read its own entry"
    );

    same_namespace
        .read(&store, second_key, 0, &mut output)
        .await?;
    assert_eq!(&output, b"QRST");
    assert_eq!(
        store.read_count(),
        3,
        "another block must not alias the first"
    );

    same_namespace
        .read(&store, first_key, 4, &mut output)
        .await?;
    assert_eq!(&output, b"efgh");
    assert_eq!(
        store.read_count(),
        4,
        "another offset must not alias the first range"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires redis-server in PATH or BREWFS_PARENT_READ_CACHE_REDIS_SERVER; starts a private Unix-socket Redis"]
async fn failed_block_reads_are_not_cached() -> anyhow::Result<()> {
    let redis = IsolatedRedis::start().await?;
    let cache = block_cache(&redis.socket, "parent-read-failure").await?;
    let store = MemoryBlockStore::default();
    let key = (63, 1);
    store.insert(key, b"read-after-failure");
    store.fail_next_read.store(true, Ordering::SeqCst);

    let mut output = [0; 5];
    assert!(cache.read(&store, key, 0, &mut output).await.is_err());
    assert_eq!(output, [0xee; 5]);
    assert_eq!(store.read_count(), 1);

    cache.read(&store, key, 0, &mut output).await?;
    assert_eq!(&output, b"read-");
    assert_eq!(
        store.read_count(),
        2,
        "failed bytes must not satisfy the next read"
    );

    cache.read(&store, key, 0, &mut output).await?;
    assert_eq!(&output, b"read-");
    assert_eq!(
        store.read_count(),
        2,
        "successful retry should populate Redis"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires redis-server in PATH or BREWFS_PARENT_READ_CACHE_REDIS_SERVER; starts a private Unix-socket Redis"]
async fn a_short_cached_range_is_reloaded_and_repaired() -> anyhow::Result<()> {
    let redis = IsolatedRedis::start().await?;
    let cache = block_cache(&redis.socket, "short-parent-entry").await?;
    let client = redis::Client::open(redis::ConnectionInfo {
        addr: redis::ConnectionAddr::Unix(redis.socket.clone()),
        redis: Default::default(),
    })?;
    let mut connection = client.get_multiplexed_async_connection().await?;
    let store = MemoryBlockStore::default();
    let key = (74, 2);
    let offset = 4;
    let mut output = [0; 5];
    store.insert(key, b"0123456789-parent-data");
    cache.read(&store, key, offset, &mut output).await?;
    assert_eq!(&output, b"45678");
    assert_eq!(store.read_count(), 1);

    let cache_key = format!(
        "brewfs:parent:v1:short-parent-entry:{}:{}:{}:{}",
        key.0,
        key.1,
        offset,
        output.len()
    );
    let _: () = redis::cmd("SET")
        .arg(cache_key)
        .arg(&b"456"[..])
        .query_async(&mut connection)
        .await?;

    cache.read(&store, key, offset, &mut output).await?;
    assert_eq!(&output, b"45678");
    assert_eq!(
        store.read_count(),
        2,
        "short cache value must use the block store"
    );

    cache.read(&store, key, offset, &mut output).await?;
    assert_eq!(&output, b"45678");
    assert_eq!(
        store.read_count(),
        2,
        "the corrected range should replace the short value"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires redis-server in PATH or BREWFS_PARENT_READ_CACHE_REDIS_SERVER; starts a private Unix-socket Redis"]
async fn a_redis_failure_falls_back_to_the_block_store() -> anyhow::Result<()> {
    let mut redis = IsolatedRedis::start().await?;
    let cache = block_cache(&redis.socket, "redis-exit-parent").await?;
    let store = MemoryBlockStore::default();
    let key = (85, 6);
    store.insert(key, b"fallback-after-redis-exit");

    let mut output = [0; 8];
    cache.read(&store, key, 0, &mut output).await?;
    assert_eq!(&output, b"fallback");
    assert_eq!(store.read_count(), 1);

    redis.stop()?;
    cache.read(&store, key, 0, &mut output).await?;
    assert_eq!(&output, b"fallback");
    assert_eq!(
        store.read_count(),
        2,
        "Redis failure should read from the block store"
    );
    Ok(())
}
