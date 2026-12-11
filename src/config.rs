use clap::{ArgAction, Args, Parser, Subcommand, ValueEnum};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::PathBuf;
use url::Url;

use crate::cadapter::s3::{RustfsEcBlockSizeHint, validate_rustfs_ec_block_size_hint};
use crate::chunk::bandwidth::BandwidthConfig;
use crate::chunk::cache_integrity::CacheIntegrityMode;
use crate::chunk::compress::Compression;
use crate::chunk::layout::{DEFAULT_BLOCK_SIZE, DEFAULT_CHUNK_SIZE};
use crate::chunk::store::ReadFetchPolicy;
use crate::meta::config::CompactConfig;
use crate::vfs::cache::config::{CacheConfig as VfsCacheConfig, WriteBackMode};

pub const DEFAULT_DATA_DIR: &str = "./data";
pub const DEFAULT_META_URL: &str = "sqlite::memory:";
pub const DEFAULT_S3_PART_SIZE: usize = 16 * 1024 * 1024;
pub const DEFAULT_S3_MAX_CONCURRENCY: usize = 32;
pub const DEFAULT_FUSE_MAX_BACKGROUND: usize = 512;
pub const DEFAULT_ENTITY_READ_CACHE_BYTES: u64 = 512 * 1024 * 1024;

fn default_fuse_workers() -> usize {
    fuse_workers_from_parallelism(std::thread::available_parallelism())
}

fn fuse_workers_from_parallelism(parallelism: std::io::Result<std::num::NonZeroUsize>) -> usize {
    parallelism
        .map(|cpus| fuse_workers_for(cpus.get()))
        .unwrap_or(1)
}

fn fuse_workers_for(parallelism: usize) -> usize {
    // Allow backend waits to overlap without unbounded worker pool growth.
    parallelism.saturating_mul(2).clamp(1, 64)
}

fn parse_rustfs_ec_block_size_hint(value: &str) -> Result<RustfsEcBlockSizeHint, String> {
    let hint = value.parse()?;
    validate_rustfs_ec_block_size_hint(Some(hint)).map_err(|error| error.to_string())?;
    Ok(hint)
}

fn long_version() -> &'static str {
    concat!(
        env!("CARGO_PKG_VERSION"),
        "\ncommit: ",
        env!("BREWFS_GIT_COMMIT"),
        "\ncommit_short: ",
        env!("BREWFS_GIT_COMMIT_SHORT"),
        "\nbranch: ",
        env!("BREWFS_GIT_BRANCH"),
        "\ndirty: ",
        env!("BREWFS_GIT_DIRTY"),
        "\nbuilt: ",
        env!("BREWFS_BUILD_TIMESTAMP")
    )
}

#[derive(Parser)]
#[command(
    name = "brewfs",
    version,
    long_version = long_version(),
    about = "BrewFS FUSE CLI"
)]
pub struct Cli {
    /// Expose Prometheus metrics for this mount (requires observability build).
    #[cfg(feature = "observability")]
    #[arg(long, global = true, env = "BREWFS_METRICS", default_value_t = false)]
    pub metrics: bool,
    #[cfg(feature = "observability")]
    #[arg(
        long,
        global = true,
        env = "BREWFS_METRICS_ADDR",
        default_value = "127.0.0.1:9567"
    )]
    pub metrics_addr: std::net::SocketAddr,
    #[command(subcommand)]
    pub cmd: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Display live QPS, estimated P50/P99, object traffic and writeback debt.
    #[cfg(feature = "observability")]
    Stats(crate::observability::stats::StatsArgs),
    /// Mount BrewFS via FUSE.
    #[command(
        after_help = "Examples:\n  brewfs mount --config examples/mount-config.local.yaml\n  brewfs mount --config examples/mount-config.s3.yaml\n  brewfs mount --config examples/mount-config.local.yaml /mnt/slayer\n  brewfs mount --config examples/mount-config.s3.yaml --s3-bucket override-bucket"
    )]
    Mount(Box<MountArgs>),

    /// Manage isolated BrewFS workspaces.
    #[cfg(feature = "workspace")]
    Workspace(WorkspaceArgs),

    /// Talk to a mounted BrewFS instance and run orphan gc.
    Gc(GcArgs),

    /// Talk to a mounted BrewFS instance and print mount information.
    Info(InfoArgs),

    /// Run the BrewFS web console.
    Console(ConsoleArgs),

    /// Run protocol gateways that expose a BrewFS volume over S3/WebDAV/NFS
    /// without a FUSE mount.
    #[cfg(any(feature = "gateway-s3", feature = "gateway-webdav"))]
    Gateway(Box<GatewayArgs>),

    /// Run a direct S3 object PUT benchmark without going through FUSE.
    #[command(hide = true)]
    ObjectPutBench(ObjectPutBenchArgs),
}

#[cfg(any(feature = "gateway-s3", feature = "gateway-webdav"))]
#[derive(Subcommand, Debug)]
pub enum GatewayProtocol {
    /// S3-compatible gateway (see doc/protocols/s3-gateway.md).
    #[cfg(feature = "gateway-s3")]
    S3(S3GatewayArgs),

    /// WebDAV gateway for filesystem clients.
    #[cfg(feature = "gateway-webdav")]
    #[command(name = "webdav")]
    WebDav(WebDavGatewayArgs),
}

#[cfg(any(feature = "gateway-s3", feature = "gateway-webdav"))]
#[derive(Args, Debug)]
pub struct GatewayArgs {
    #[command(subcommand)]
    pub protocol: GatewayProtocol,
}

#[cfg(feature = "gateway-webdav")]
#[derive(Args, Debug)]
pub struct WebDavGatewayArgs {
    /// HTTP or HTTPS listen address of the WebDAV endpoint.
    #[arg(long, value_name = "ADDR", default_value = "0.0.0.0:9001")]
    pub listen: std::net::SocketAddr,

    /// Basic authentication username (or env BREWFS_WEBDAV_USER).
    #[arg(long, value_name = "USER", env = "BREWFS_WEBDAV_USER")]
    pub user: Option<String>,

    /// Basic authentication password (or env BREWFS_WEBDAV_PASSWORD).
    #[arg(long, value_name = "PASSWORD", env = "BREWFS_WEBDAV_PASSWORD")]
    pub password: Option<String>,

    /// PEM certificate chain for HTTPS.
    #[arg(long, value_name = "FILE", env = "BREWFS_WEBDAV_TLS_CERT")]
    pub tls_cert: Option<PathBuf>,

    /// PEM private key for HTTPS.
    #[arg(long, value_name = "FILE", env = "BREWFS_WEBDAV_TLS_KEY")]
    pub tls_key: Option<PathBuf>,

    /// Allow unauthenticated read/write access.
    #[arg(long, default_value_t = false)]
    pub allow_anonymous: bool,

    /// Publish PUT/PATCH content atomically after a successful flush.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub atomic_put: bool,

    /// Volume backend options; the same set accepted by `brewfs mount`.
    #[command(flatten)]
    pub mount: MountArgs,
}

#[cfg(feature = "gateway-s3")]
#[derive(Args, Debug)]
pub struct S3GatewayArgs {
    /// HTTP listen address of the S3 endpoint.
    #[arg(long, value_name = "ADDR", default_value = "0.0.0.0:9000")]
    pub listen: std::net::SocketAddr,

    /// Static access key for SigV4 (or env BREWFS_S3_ACCESS_KEY).
    #[arg(long, value_name = "KEY", env = "BREWFS_S3_ACCESS_KEY")]
    pub access_key: Option<String>,

    /// Static secret key for SigV4 (or env BREWFS_S3_SECRET_KEY).
    #[arg(long, value_name = "KEY", env = "BREWFS_S3_SECRET_KEY")]
    pub secret_key: Option<String>,

    /// Bucket name exposed in single-bucket mode (defaults to "brewfs").
    #[arg(long, value_name = "NAME", default_value = "brewfs")]
    pub bucket: String,

    /// Expose top-level directories as buckets instead of a single bucket.
    #[arg(long, default_value_t = false)]
    pub multi_buckets: bool,

    /// Hide directory objects in listings.
    #[arg(long, default_value_t = false)]
    pub hide_dir_objects: bool,

    /// Volume backend options; the same set accepted by `brewfs mount`.
    #[command(flatten)]
    pub mount: MountArgs,
}

#[derive(Args, Debug, Clone)]
pub struct MountArgs {
    /// YAML config file path.
    #[arg(long, value_name = "FILE")]
    pub config: Option<PathBuf>,

    /// On-disk metadata format. Existing configurations default to flat.
    #[cfg_attr(feature = "workspace", arg(long, value_enum))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub volume_format: Option<VolumeFormat>,

    /// Workspace mounted by a workspace volume.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "WORKSPACE_ID"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace: Option<uuid::Uuid>,

    /// Opt into the fresh-only experimental entity FUSE path. Production
    /// admission and reopening an existing entity namespace remain disabled.
    #[cfg_attr(feature = "workspace", arg(long, default_value_t = false))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub experimental_entity_mount: bool,

    /// Fresh entity volume identity, required by --experimental-entity-mount.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "UUID"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub entity_volume_id: Option<uuid::Uuid>,

    /// Capture a private quiescent directory as a frozen native entity lower.
    #[cfg_attr(feature = "workspace", arg(long, conflicts_with_all = ["packed_manifest_key", "entity_native_manifest_key"]))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub entity_native_source: Option<PathBuf>,
    /// Reuse a frozen native entity lower (individual Redis rows and raw S3 objects).
    #[cfg_attr(
        feature = "workspace",
        arg(long, conflicts_with = "packed_manifest_key")
    )]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub entity_native_manifest_key: Option<String>,
    /// Upload pending original entity objects from the local spool, then exit without mounting.
    #[cfg_attr(feature = "workspace", arg(long, default_value_t = false))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub entity_recover_uploads: bool,

    /// Retained authenticated payload budget for the experimental packed entity mount.
    /// Defaults to 512 MiB for that mount only; zero disables it.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "BYTES"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub entity_read_cache_bytes: Option<u64>,

    /// Object-store key of the immutable packed-metadata manifest.
    #[arg(long, value_name = "KEY")]
    pub packed_manifest_key: Option<String>,

    /// Workspace Packed lower object cache (default: on).
    #[cfg_attr(
        feature = "workspace",
        arg(long, value_enum, env = "BREWFS_PACKED_CACHE")
    )]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub packed_cache: Option<PackedCacheMode>,
    /// Workspace Packed disk cache capacity in bytes (default: 268435456).
    #[cfg_attr(feature = "workspace", arg(long, env = "BREWFS_PACKED_CACHE_BYTES"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub packed_cache_bytes: Option<u64>,

    /// Key namespace for the workspace overlay catalog.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "NAMESPACE"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace_namespace: Option<String>,

    /// Disable mount-local workspace recovery and garbage collection. The
    /// Kubernetes operator owns those control-plane duties in this mode.
    #[cfg_attr(feature = "workspace", arg(long, default_value_t = false))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace_operator_managed: bool,

    /// Enable the untouched upper-layer fast path on lease-bound workspace mounts (default: true).
    /// CLI and YAML override BREWFS_WORKSPACE_UNTOUCHED_UPPER_FAST_PATH.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "BOOL"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace_untouched_upper_fast_path: Option<bool>,

    /// Enable per-directory / per-inode untouched upper tracking on packed-overlay
    /// workspaces (default: true when untouched upper fast path is enabled).
    /// CLI and YAML override BREWFS_WORKSPACE_PACKED_UNTOUCHED_TRACKER.
    #[cfg_attr(feature = "workspace", arg(long, value_name = "BOOL"))]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace_packed_untouched_tracker: Option<bool>,

    /// Restrict the packed-overlay untouched upper fast path to specific lower
    /// path prefixes (comma-separated, e.g. `/dataset,/readonly`). Empty means
    /// all untouched packed directories and files are eligible automatically.
    /// CLI and YAML override BREWFS_WORKSPACE_PACKED_UNTOUCHED_PATHS.
    #[cfg_attr(
        feature = "workspace",
        arg(long, value_name = "PATHS", value_delimiter = ',')
    )]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub workspace_packed_untouched_paths: Option<Vec<String>>,

    /// Workspace mount concurrency mode (`exclusive` default single-writer lease, or `shared` multi-mount).
    #[cfg_attr(
        feature = "workspace",
        arg(long, value_enum, env = "BREWFS_MOUNT_MODE")
    )]
    #[cfg_attr(not(feature = "workspace"), arg(skip))]
    pub mount_mode: Option<WorkspaceMountModeArg>,

    /// Directory to mount the filesystem.
    #[arg(value_name = "MOUNT_POINT")]
    pub mount_point: Option<PathBuf>,

    /// Data storage backend type.
    #[arg(long, value_enum)]
    pub data_backend: Option<DataBackendKind>,

    /// Local directory used as object storage backend (only for localfs backend).
    #[arg(long, value_name = "DIR")]
    pub data_dir: Option<PathBuf>,

    /// S3 bucket name (only for s3 backend).
    #[arg(long, value_name = "BUCKET")]
    pub s3_bucket: Option<String>,

    /// Object read policy, independent of the EC write hint. Sparse disables
    /// speculative full-object prefetch for random small uncompressed reads;
    /// sequential streams (including readahead-sized reads of 128 KiB or more)
    /// and densely read slices keep whole-block background prefetch.
    /// Omit to preserve the backend's current behavior.
    #[arg(long, value_enum)]
    pub read_fetch_policy: Option<ReadFetchPolicy>,

    /// Factor applied to the block cache's memory budget to bound the
    /// estimated working set that still justifies a speculative whole-block
    /// background prefetch. A range miss downloads one page but prefetches the
    /// whole block; past this working set the prefetched block is evicted
    /// before it is reused, so the download is pure waste. Zero keeps the
    /// unconditional prefetch.
    #[arg(long, value_name = "FACTOR")]
    pub range_prefetch_working_set_factor: Option<u32>,

    /// S3-compatible endpoint URL (only for s3 backend).
    #[arg(long, value_name = "URL")]
    pub s3_endpoint: Option<String>,

    /// S3 region (optional, for s3 backend).
    #[arg(long, value_name = "REGION")]
    pub s3_region: Option<String>,

    /// S3 part size in bytes for multipart upload (only for s3 backend).
    #[arg(long)]
    pub s3_part_size: Option<usize>,

    /// S3 maximum concurrent multipart upload parts (only for s3 backend).
    #[arg(long)]
    pub s3_max_concurrency: Option<usize>,

    /// Force path-style S3 access (required for MinIO, localstack, etc.).
    #[arg(long)]
    pub s3_force_path_style: Option<bool>,

    /// Disable S3 payload checksum (SigV4 SHA-256 signing of request body).
    /// Reduces CPU usage by ~20% on write paths. Safe for self-hosted S3 backends.
    #[arg(long)]
    pub s3_disable_payload_checksum: Option<bool>,

    /// RustFS EC block size: auto (omit for objects <=1 MiB, else 1 MiB),
    /// tiered (candidate size table), tiered:MAX=off,MAX=B,MAX=B,MAX=B,*=B,
    /// range-heavy[:INLINE_BYTES] (omit through 256 KiB or INLINE_BYTES, 64 KiB through 8 MiB,
    /// else 256 KiB; defaults read_fetch_policy to sparse),
    /// off, or fixed bytes (65536, 262144, 1048576 or 4194304).
    /// Omit to disable. Requires the s3 backend and a compatible RustFS server.
    /// Requires compilation with the rustfs-ec-block-size-hint Cargo feature.
    #[arg(long, value_name = "off|auto|tiered[:TABLE]|range-heavy[:INLINE_BYTES]|BYTES", value_parser = parse_rustfs_ec_block_size_hint,
        hide = !cfg!(feature = "rustfs-ec-block-size-hint"))]
    pub s3_rustfs_ec_block_size_hint: Option<RustfsEcBlockSizeHint>,

    /// Metadata backend (sqlx, etcd, redis or tikv).
    #[arg(long, value_enum)]
    pub meta_backend: Option<MetaBackendKind>,

    /// Metadata backend URL (sqlx or redis, e.g. sqlite::memory:, postgres://... or redis://...).
    #[arg(long, value_name = "URL")]
    pub meta_url: Option<String>,

    /// Etcd endpoint URLs (comma-separated).
    #[arg(long, value_name = "URLS", value_delimiter = ',')]
    pub meta_etcd_urls: Option<Vec<String>>,

    /// TiKV PD endpoint URLs (comma-separated).
    #[arg(long, value_name = "URLS", value_delimiter = ',')]
    pub meta_tikv_pd_endpoints: Option<Vec<String>>,

    /// TiKV metadata key namespace.
    #[arg(long, value_name = "NAMESPACE")]
    pub meta_tikv_namespace: Option<String>,

    /// Chunk size in bytes.
    #[arg(long)]
    pub chunk_size: Option<u64>,

    /// Block size in bytes.
    #[arg(long)]
    pub block_size: Option<u32>,

    /// Number of asyncfuse worker tasks. Use 0 or 1 to keep legacy session dispatch.
    /// Defaults to twice the available CPU parallelism, clamped to 1..=64 (1 if detection fails).
    #[arg(long)]
    pub fuse_workers: Option<usize>,

    /// Maximum in-flight FUSE requests when asyncfuse worker mode is enabled.
    #[arg(long)]
    pub fuse_max_background: Option<usize>,

    /// Kernel attribute and directory entry cache TTL in milliseconds.
    /// Packed snapshots default to 3600000 and writable workspaces to 1000.
    /// An explicit CLI or YAML value overrides BREWFS_CACHE_TTL_MS.
    #[arg(long, value_name = "MILLIS")]
    pub fuse_cache_ttl_ms: Option<u64>,
    /// Retain kernel data pages across opens. Enabled by default for immutable
    /// packed snapshots. On writable mounts, external changes with unchanged
    /// size and mtime may remain cached when this option is enabled.
    #[arg(long, value_name = "BOOL")]
    pub fuse_keep_cache: Option<bool>,

    /// Use privileged mount mode (requires root or fuse group membership).
    /// Uses /dev/fuse directly instead of fusermount3.
    #[arg(long, default_value_t = false)]
    pub privileged: bool,
}

#[derive(ValueEnum, Deserialize, Clone, Copy, Debug, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum PackedCacheMode {
    On,
    Off,
}

#[derive(ValueEnum, Deserialize, Clone, Copy, Debug, Default, Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum WorkspaceMountModeArg {
    #[default]
    Exclusive,
    Shared,
}

#[cfg(feature = "workspace")]
impl From<WorkspaceMountModeArg> for crate::workspace::model::MountMode {
    fn from(value: WorkspaceMountModeArg) -> Self {
        match value {
            WorkspaceMountModeArg::Exclusive => Self::Exclusive,
            WorkspaceMountModeArg::Shared => Self::Shared,
        }
    }
}

#[derive(ValueEnum, Deserialize, Clone, Copy, Debug, Default, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum VolumeFormat {
    #[default]
    Flat,
    Workspace,
    /// Experimental entity namespace; production mount admission is not enabled.
    EntityWorkspace,
    NativeWorkspace,
    #[cfg(feature = "workspace")]
    PackedSnapshot,
}

#[cfg(feature = "workspace")]
#[derive(Args, Debug, Clone)]
pub struct WorkspaceArgs {
    /// Workspace catalog backend (sqlx, redis or tikv).
    #[arg(long, global = true, value_enum, default_value = "sqlx")]
    pub meta_backend: WorkspaceMetaBackendKind,

    /// SQLite or Redis URL containing the workspace catalog.
    #[arg(long, global = true, default_value = DEFAULT_META_URL)]
    pub meta_url: String,

    /// TiKV PD endpoint URLs (comma-separated).
    #[arg(long, global = true, value_name = "URLS", value_delimiter = ',')]
    pub meta_tikv_pd_endpoints: Vec<String>,

    /// CA PEM for an authenticated TiKV workspace connection.
    #[arg(long, global = true, requires_all = ["meta_tikv_cert_path", "meta_tikv_key_path"])]
    pub meta_tikv_ca_path: Option<PathBuf>,
    /// Client certificate PEM for an authenticated TiKV workspace connection.
    #[arg(long, global = true, requires_all = ["meta_tikv_ca_path", "meta_tikv_key_path"])]
    pub meta_tikv_cert_path: Option<PathBuf>,
    /// Client private key PEM for an authenticated TiKV workspace connection.
    #[arg(long, global = true, requires_all = ["meta_tikv_ca_path", "meta_tikv_cert_path"])]
    pub meta_tikv_key_path: Option<PathBuf>,

    /// Key namespace for the workspace overlay catalog.
    #[arg(long, global = true, default_value = "brewfs")]
    pub workspace_namespace: String,

    #[command(subcommand)]
    pub command: WorkspaceCommand,
}

#[cfg(feature = "workspace")]
#[derive(Args, Debug, Clone)]
pub struct PackedMountRecoveryArgs {
    /// The original mount configuration, using its same persistent cache PVC.
    #[arg(long)]
    pub config: PathBuf,
    #[arg(long)]
    pub workspace: crate::workspace::ids::WorkspaceId,
    #[arg(long)]
    pub head_layer: crate::workspace::ids::LayerId,
    #[arg(long)]
    pub head_epoch: u64,
    #[arg(long)]
    pub original_lease: crate::workspace::ids::LeaseId,
    #[arg(long)]
    pub original_generation: u64,
    #[arg(long)]
    pub mount_uid: uuid::Uuid,
    #[arg(long)]
    pub original_pod_uid: uuid::Uuid,
    #[arg(long)]
    pub recovery_lease: crate::workspace::ids::LeaseId,
    #[arg(long)]
    pub recovery_generation: u64,
    #[arg(long)]
    pub recovery_pod_uid: uuid::Uuid,
    #[arg(long, default_value_t = 30)]
    pub ttl_seconds: u64,
}

#[cfg(feature = "workspace")]
#[derive(Args, Debug, Clone)]
pub struct NativeReverseIndexArgs {
    /// Private JSON file containing independent administrator/runtime identities.
    #[arg(long)]
    pub admin_credentials: PathBuf,
    #[arg(long)]
    pub layer: crate::workspace::ids::LayerId,
    /// Start a new build, replacing any earlier build's progress.
    #[arg(long, conflicts_with = "initialize_gc_incarnation")]
    pub start: bool,
    /// Give an old Deleting layer a GC identity without claiming index readiness.
    #[arg(long, conflicts_with = "start")]
    pub initialize_gc_incarnation: bool,
    /// Maximum 16-row pages to persist in this invocation; rerun to resume.
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u16).range(1..=256))]
    pub max_pages: u16,
}

#[cfg(feature = "workspace")]
#[derive(Subcommand, Debug, Clone)]
pub enum WorkspaceCommand {
    /// Build or resume the bounded native reverse index for a packed layer.
    IndexNativeReverse(Box<NativeReverseIndexArgs>),
    /// Recover an expired packed mount from its original persistent cache.
    /// Metadata and PVC checks authorize replay; arguments only route it.
    RecoverPackedMount(Box<PackedMountRecoveryArgs>),
    /// Initialize a new workspace volume and its default workspace.
    InitVolume {
        #[arg(long)]
        owner: Option<String>,
        /// Object configuration; S3 volumes allocate an independent upper bucket.
        #[arg(long)]
        data_config: PathBuf,
    },
    /// Initialize a new workspace volume whose default workspace overlays
    /// an existing authenticated packed manifest as its read-only lower.
    InitPackedVolume {
        /// Content-addressed packed manifest object key (wire 005).
        #[arg(long)]
        manifest_key: String,
        /// Mount configuration whose `data` section selects the object store
        /// holding the manifest; no other section is used.
        #[arg(long)]
        data_config: PathBuf,
        #[arg(long)]
        owner: Option<String>,
        /// Reuse the S3 bucket from `--data-config` (`upper_bucket = None`)
        /// instead of creating a dedicated per-workspace upper bucket.
        #[arg(long, default_value_t = false)]
        shared_bucket: bool,
        /// Initialize multiple namespaces concurrently in one process after
        /// authenticating the packed manifest once (repeatable, Redis/TiKV).
        #[arg(long = "batch-namespace")]
        batch_namespaces: Vec<String>,
    },
    /// Add the explicit native workspace control header for an existing workspace
    /// catalog. This never rewrites the catalog header or migrates data.
    #[cfg(feature = "native-packed-base")]
    InitNative,
    /// Migrate an existing workspace catalog to the current entity format.
    Migrate,
    /// Create a workspace overlay on an exact immutable revision.
    Create {
        #[arg(long)]
        data_config: PathBuf,
        #[arg(long = "from", value_name = "REVISION")]
        revision: Option<crate::workspace::model::BaseRevision>,
        #[arg(long)]
        owner: Option<String>,
        /// Reuse the shared lower S3 bucket for upper writes instead of creating
        /// a dedicated per-workspace upper bucket (avoids N x CreateBucket latency).
        #[arg(long, default_value_t = false)]
        shared_bucket: bool,
    },
    /// Fork one or more workspace overlays from an exact immutable revision.
    /// A live workspace is never sealed to produce one.
    Fork {
        #[arg(long)]
        data_config: PathBuf,
        #[arg(value_name = "REVISION")]
        source: crate::workspace::model::BaseRevision,
        #[arg(long, default_value_t = 1)]
        count: usize,
        #[arg(long)]
        owner: Option<String>,
        /// Reuse the shared lower S3 bucket for upper writes instead of creating
        /// a dedicated per-workspace upper bucket (avoids N x CreateBucket latency).
        #[arg(long, default_value_t = false)]
        shared_bucket: bool,
    },
    /// List workspaces.
    List,
    /// Inspect one workspace and its active lease state.
    Inspect {
        workspace: crate::workspace::ids::WorkspaceId,
    },
    /// Show path-level changes against the fork base or an exact revision.
    Diff {
        workspace: crate::workspace::ids::WorkspaceId,
        #[arg(long, value_name = "REVISION")]
        against: Option<crate::workspace::model::BaseRevision>,
        #[arg(long, default_value_t = DEFAULT_CHUNK_SIZE)]
        chunk_size: u64,
    },
    /// Merge an unmounted Native Overlay child into an unmounted target.
    Merge {
        child: crate::workspace::ids::WorkspaceId,
        target: crate::workspace::ids::WorkspaceId,
        /// Persist this ID and reuse it after an interrupted invocation.
        #[arg(long)]
        operation: uuid::Uuid,
    },
    /// Mark a workspace for lease-aware garbage collection.
    Discard {
        workspace: crate::workspace::ids::WorkspaceId,
        #[arg(long)]
        force: bool,
    },
    /// Permanently empty and delete a discarded workspace's upper bucket.
    DropUpperBucket {
        workspace: crate::workspace::ids::WorkspaceId,
        #[arg(long)]
        data_config: PathBuf,
        #[arg(long, required = true)]
        force: bool,
    },
}

#[derive(Args, Debug, Clone)]
pub struct GcArgs {
    /// Optional mount point used to locate the target instance.
    #[arg(value_name = "MOUNT_POINT")]
    pub mount_point: Option<PathBuf>,

    /// Scan only; do not delete orphan data.
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,
}

#[derive(Args, Debug, Clone)]
pub struct InfoArgs {
    /// Optional mount point used to locate the target instance.
    #[arg(value_name = "MOUNT_POINT")]
    pub mount_point: Option<PathBuf>,
}

#[derive(Args, Debug, Clone)]
pub struct ConsoleArgs {
    /// HTTP listen address for the console server.
    #[arg(long, default_value = "127.0.0.1:8080")]
    pub listen: std::net::SocketAddr,

    /// Console registry and runtime state directory.
    #[arg(long, value_name = "DIR")]
    pub state_dir: Option<PathBuf>,

    /// BrewFS runtime registry directory.
    #[arg(long, value_name = "DIR")]
    pub runtime_dir: Option<PathBuf>,

    /// Pre-built frontend static asset directory.
    #[arg(long, value_name = "DIR")]
    pub static_dir: Option<PathBuf>,

    /// Bearer-token file used for console API authentication.
    #[arg(long, value_name = "FILE")]
    pub auth_token_file: Option<PathBuf>,

    /// Kubernetes config path for CSI dashboard discovery.
    #[arg(long, value_name = "FILE")]
    pub kubeconfig: Option<PathBuf>,

    /// Kubernetes CSI driver name used to discover BrewFS resources.
    #[arg(long, default_value = "csi.brewfs.io")]
    pub csi_driver_name: String,

    /// Disable auth for local development. Only allowed with loopback listeners.
    #[arg(long, default_value_t = false)]
    pub dev_no_auth: bool,

    /// Enable read-only Kubernetes CSI dashboard endpoints.
    #[arg(long, default_value_t = false)]
    pub enable_csi_dashboard: bool,
}

#[derive(Args, Debug, Clone)]
pub struct ObjectPutBenchArgs {
    /// S3 bucket name.
    #[arg(long, value_name = "BUCKET")]
    pub s3_bucket: String,

    /// S3-compatible endpoint URL.
    #[arg(long, value_name = "URL")]
    pub s3_endpoint: Option<String>,

    /// S3 region.
    #[arg(long, value_name = "REGION", default_value = "us-east-1")]
    pub s3_region: String,

    /// S3 part size in bytes.
    #[arg(long, default_value_t = DEFAULT_S3_PART_SIZE)]
    pub s3_part_size: usize,

    /// S3 maximum concurrent multipart upload parts.
    #[arg(long, default_value_t = DEFAULT_S3_MAX_CONCURRENCY)]
    pub s3_max_concurrency: usize,

    /// Force path-style S3 access.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub s3_force_path_style: bool,

    /// Disable S3 payload checksum/signing.
    #[arg(long, default_value_t = true, action = ArgAction::Set)]
    pub s3_disable_payload_checksum: bool,

    /// RustFS EC block size: auto (omit for objects <=1 MiB, else 1 MiB),
    /// tiered (candidate size table), tiered:MAX=off,MAX=B,MAX=B,MAX=B,*=B,
    /// range-heavy[:INLINE_BYTES] (omit through 256 KiB or INLINE_BYTES, 64 KiB through 8 MiB,
    /// else 256 KiB; defaults read_fetch_policy to sparse),
    /// off, or fixed bytes (65536, 262144, 1048576 or 4194304).
    /// Omit to disable. Requires a compatible RustFS server.
    /// Requires compilation with the rustfs-ec-block-size-hint Cargo feature.
    #[arg(long, value_name = "off|auto|tiered[:TABLE]|range-heavy[:INLINE_BYTES]|BYTES", value_parser = parse_rustfs_ec_block_size_hint,
        hide = !cfg!(feature = "rustfs-ec-block-size-hint"))]
    pub s3_rustfs_ec_block_size_hint: Option<RustfsEcBlockSizeHint>,

    /// Object payload size in bytes.
    #[arg(long, default_value_t = DEFAULT_BLOCK_SIZE as usize)]
    pub object_size: usize,

    /// Number of concurrent object PUT workers.
    #[arg(long, default_value_t = DEFAULT_S3_MAX_CONCURRENCY)]
    pub workers: usize,

    /// Maximum benchmark duration. Use 0 to rely only on --objects.
    #[arg(long, default_value_t = 60)]
    pub duration_secs: u64,

    /// Maximum objects to upload. Use 0 for duration-only mode.
    #[arg(long, default_value_t = 0)]
    pub objects: u64,

    /// Object key prefix.
    #[arg(long, default_value = "bench/direct-put")]
    pub prefix: String,
}

#[derive(ValueEnum, Deserialize, Clone, Copy, Debug)]
#[serde(rename_all = "kebab-case")]
pub enum DataBackendKind {
    LocalFs,
    S3,
}

#[derive(ValueEnum, Deserialize, Clone, Copy, Debug)]
#[serde(rename_all = "kebab-case")]
pub enum MetaBackendKind {
    Sqlx,
    Etcd,
    Redis,
    #[value(name = "tikv", alias = "ti-kv")]
    #[serde(rename = "tikv", alias = "ti-kv")]
    TiKv,
}

#[cfg(feature = "workspace")]
#[derive(ValueEnum, Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkspaceMetaBackendKind {
    Sqlx,
    Redis,
    #[value(name = "tikv", alias = "ti-kv")]
    TiKv,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct MountFileConfig {
    pub mount_point: Option<PathBuf>,
    pub volume_format: Option<VolumeFormat>,
    pub volume: Option<VolumeFileConfig>,
    pub native_base: Option<NativeBaseFileConfig>,
    pub workspace: Option<uuid::Uuid>,
    /// Immutable packed-metadata manifest object key (read-only format).
    pub packed_manifest_key: Option<String>,
    pub workspace_namespace: Option<String>,
    #[serde(default)]
    pub workspace_operator_managed: bool,
    pub workspace_untouched_upper_fast_path: Option<bool>,
    pub workspace_packed_untouched_tracker: Option<bool>,
    pub workspace_packed_untouched_paths: Option<Vec<String>>,
    pub mount_mode: Option<WorkspaceMountModeArg>,
    pub data: Option<DataFileConfig>,
    pub meta: Option<MetaFileConfig>,
    pub layout: Option<LayoutFileConfig>,
    pub fuse: Option<FuseFileConfig>,
    pub cache: Option<CacheFileConfig>,
    pub compact: Option<CompactConfig>,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct VolumeFileConfig {
    pub format: Option<VolumeFormat>,
    pub schema_version: Option<u32>,
    pub native_control_version: Option<u32>,
    pub chunk_size: Option<u64>,
    pub block_size: Option<u32>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeBaseFileConfig {
    pub release_profile: String,
    pub format_version: u16,
    pub namespace_mode: String,
    pub packing: NativePackingFileConfig,
    pub reader: NativeReaderFileConfig,
    pub cache: NativeCacheFileConfig,
    pub prefetch: NativePrefetchFileConfig,
    pub commit: NativeCommitFileConfig,
    pub durability: NativeDurabilityFileConfig,
    pub retention: NativeRetentionFileConfig,
    pub cleanup: NativeCleanupFileConfig,
    pub repack: NativeRepackFileConfig,
    pub limits: NativeLimitsFileConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativePackingFileConfig {
    pub payload_format: String,
    pub pack_target_bytes: u64,
    pub codec: String,
    pub multipart_part_target_bytes: u64,
    pub retention_grouping: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeReaderFileConfig {
    pub capture_protocol: String,
    pub ordered_inode_commits: bool,
    pub capture_deadline_ms: u64,
    pub capture_max_retries: u32,
    pub max_read_capture_bytes: u64,
    pub max_plan_segments: u64,
    pub max_plan_bytes: u64,
    pub demand_get_concurrency: usize,
    pub request_deadline_ms: u64,
    pub inflight_encoded_bytes: u64,
    pub inflight_decoded_bytes: u64,
    pub physical_coalescing: bool,
    pub exact_range_response_required: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCacheFileConfig {
    pub scope: String,
    pub shared_service: bool,
    pub metadata_ram_bytes: u64,
    pub decoded_data_bytes: u64,
    pub encoded_disk_bytes: u64,
    pub trust_domain_isolation: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativePrefetchFileConfig {
    pub enabled: bool,
    pub get_concurrency: usize,
    pub metadata_only_ops_fetch_data: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCommitFileConfig {
    pub max_receipts: usize,
    pub max_payload_bytes: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeDurabilityFileConfig {
    pub write_mode: String,
    pub remote_verification: String,
    pub require_atomic_create_only: bool,
    pub coordinator_profile: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeRetentionFileConfig {
    pub published: String,
    pub published_gc: bool,
    pub read_retention_leases: bool,
    pub promotion: String,
    pub private_write_domain: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeCleanupFileConfig {
    pub mode: String,
    pub closed_private_domains_only: bool,
    pub require_close_certificate: bool,
    pub backend_mode: String,
    pub allow_legacy_slice_gc: bool,
    pub unknown_upload_policy: String,
    pub count_delete_markers_as_freed_bytes: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeRepackFileConfig {
    pub automatic: bool,
    pub reclaim_published: bool,
    pub require_explicit_extra_bytes_budget: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeLimitsFileConfig {
    pub namespace_hard_bytes: u64,
    pub private_domain_soft_bytes: u64,
    pub private_domain_hard_bytes: u64,
    pub completion_reserve_bytes: u64,
    pub on_hard_limit: String,
}

impl NativeBaseFileConfig {
    fn validate_p1(&self) -> anyhow::Result<()> {
        if !matches!(
            self.release_profile.as_str(),
            "p1-retained-trial" | "p1-private-cleanup"
        ) {
            anyhow::bail!(
                "unsupported native_base.release_profile {}",
                self.release_profile
            )
        }
        if self.format_version != 3 {
            anyhow::bail!(
                "unsupported native_base.format_version {}",
                self.format_version
            )
        }
        if self.namespace_mode != "kv" {
            anyhow::bail!(
                "PR07 requires native_base.namespace_mode=kv; found {}",
                self.namespace_mode
            )
        }
        if self.packing.payload_format != "native-block"
            || self.packing.codec != "none"
            || self.packing.retention_grouping != "required"
        {
            anyhow::bail!(
                "PR07 supports only native-block/none packing with required retention grouping"
            )
        }
        if self.packing.pack_target_bytes == 0
            || self.packing.multipart_part_target_bytes == 0
            || self.reader.capture_deadline_ms == 0
            || self.reader.capture_max_retries == 0
            || self.reader.max_read_capture_bytes == 0
            || self.reader.max_plan_segments == 0
            || self.reader.max_plan_bytes == 0
            || self.reader.demand_get_concurrency == 0
            || self.reader.request_deadline_ms == 0
            || self.reader.inflight_encoded_bytes == 0
            || self.reader.inflight_decoded_bytes == 0
            || self.cache.metadata_ram_bytes == 0
            || self.cache.decoded_data_bytes == 0
            || self.cache.encoded_disk_bytes == 0
            || self.commit.max_receipts == 0
            || self.commit.max_payload_bytes == 0
        {
            anyhow::bail!("native_base P1 budgets and limits must be greater than zero")
        }
        if self.reader.capture_protocol != "single-writer-bounded-capture"
            || !self.reader.ordered_inode_commits
            || self.reader.physical_coalescing
            || !self.reader.exact_range_response_required
        {
            anyhow::bail!("native_base.reader does not match the supported PR07 P1 profile")
        }
        if self.cache.scope != "per-mount"
            || self.cache.shared_service
            || !self.cache.trust_domain_isolation
        {
            anyhow::bail!("native_base.cache does not match the supported PR07 P1 profile")
        }
        if self.prefetch.enabled
            || self.prefetch.get_concurrency != 0
            || self.prefetch.metadata_only_ops_fetch_data
        {
            anyhow::bail!("native_base.prefetch must be disabled for the PR07 P1 profile")
        }
        if self.durability.write_mode != "upload-before-commit"
            || self.durability.remote_verification != "exact-readback"
            || !self.durability.require_atomic_create_only
            || self.durability.coordinator_profile.trim().is_empty()
        {
            anyhow::bail!("native_base.durability does not satisfy the PR07 P1 contract")
        }
        if self.retention.published != "forever"
            || self.retention.published_gc
            || self.retention.read_retention_leases
            || self.retention.promotion != "exact-object-retain-batches"
            || self.retention.private_write_domain != "workspace-lifetime"
        {
            anyhow::bail!("native_base.retention violates permanent published retention")
        }
        if !matches!(self.cleanup.mode.as_str(), "disabled" | "dry-run" | "apply")
            || !self.cleanup.closed_private_domains_only
            || !self.cleanup.require_close_certificate
            || self.cleanup.backend_mode != "unversioned-only"
            || self.cleanup.allow_legacy_slice_gc
            || self.cleanup.unknown_upload_policy != "quarantine"
            || self.cleanup.count_delete_markers_as_freed_bytes
        {
            anyhow::bail!("native_base.cleanup violates the private-domain cleanup contract")
        }
        if self.release_profile == "p1-retained-trial" && self.cleanup.mode != "disabled" {
            anyhow::bail!("p1-retained-trial requires native_base.cleanup.mode=disabled")
        }
        if self.release_profile == "p1-private-cleanup" && self.cleanup.mode == "disabled" {
            anyhow::bail!("p1-private-cleanup requires dry-run or apply cleanup mode")
        }
        if self.repack.automatic
            || self.repack.reclaim_published
            || !self.repack.require_explicit_extra_bytes_budget
        {
            anyhow::bail!("native_base.repack cannot reclaim published objects")
        }
        if self.limits.namespace_hard_bytes == 0
            || self.limits.private_domain_soft_bytes == 0
            || self.limits.private_domain_hard_bytes == 0
            || self.limits.completion_reserve_bytes == 0
            || self.limits.private_domain_soft_bytes > self.limits.private_domain_hard_bytes
            || self.limits.private_domain_hard_bytes > self.limits.namespace_hard_bytes
            || self.limits.on_hard_limit != "reject-new-admissions-not-accepted-drain"
        {
            anyhow::bail!("native_base.limits are invalid for the PR07 P1 profile")
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct DataFileConfig {
    pub backend: Option<DataBackendKind>,
    /// S3 bucket name template with {bucket} and {workspace_id} placeholders.
    pub workspace_bucket_template: Option<String>,
    pub localfs: Option<LocalFsFileConfig>,
    pub s3: Option<S3FileConfig>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct LocalFsFileConfig {
    pub data_dir: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct S3FileConfig {
    pub bucket: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub part_size: Option<usize>,
    pub max_concurrency: Option<usize>,
    pub force_path_style: Option<bool>,
    pub disable_payload_checksum: Option<bool>,
    pub rustfs_ec_block_size_hint: Option<RustfsEcBlockSizeHint>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct MetaFileConfig {
    pub backend: Option<MetaBackendKind>,
    pub sqlx: Option<UrlBackedMetaFileConfig>,
    pub redis: Option<UrlBackedMetaFileConfig>,
    pub etcd: Option<EtcdMetaFileConfig>,
    pub tikv: Option<TiKvMetaFileConfig>,
    pub open_file_cache_ttl_ms: Option<u64>,
    pub open_file_cache_capacity: Option<u64>,
    pub read_plan_cache_max_weight: Option<u64>,
    pub allow_write_open_cache: Option<bool>,
    pub slice_version_check_interval_ms: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct UrlBackedMetaFileConfig {
    pub url: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct EtcdMetaFileConfig {
    pub urls: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct TiKvMetaFileConfig {
    pub pd_endpoints: Option<Vec<String>>,
    pub namespace: Option<String>,
    pub tls: Option<TiKvTlsFileConfig>,
}

/// TLS is all-or-none. A missing or misspelled field cannot silently select a
/// plaintext TiKV connection.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TiKvTlsFileConfig {
    pub ca_path: PathBuf,
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

impl TiKvTlsFileConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        if [&self.ca_path, &self.cert_path, &self.key_path]
            .iter()
            .any(|path| path.as_os_str().is_empty())
        {
            anyhow::bail!("TiKV TLS requires nonempty ca_path, cert_path and key_path");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct LayoutFileConfig {
    pub chunk_size: Option<u64>,
    pub block_size: Option<u32>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct FuseFileConfig {
    pub workers: Option<usize>,
    pub max_background: Option<usize>,
    pub cache_ttl_ms: Option<u64>,
    pub keep_cache: Option<bool>,
    pub privileged: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct CacheFileConfig {
    #[serde(alias = "root")]
    pub cache_root: Option<PathBuf>,
    pub read_memory_bytes: Option<u64>,
    pub read_ssd_bytes: Option<u64>,
    pub packed_cache: Option<PackedCacheMode>,
    pub packed_cache_bytes: Option<u64>,
    pub write_memory_bytes: Option<u64>,
    pub write_ssd_bytes: Option<u64>,
    pub dirty_slice_target_size: Option<u64>,
    pub dirty_slice_max_age_ms: Option<u64>,
    pub upload_concurrency: Option<usize>,
    pub native_write_coalesce_window_ms: Option<u64>,
    pub prefetch_enabled: Option<bool>,
    pub prefetch_max_bytes: Option<u64>,
    pub prefetch_concurrency: Option<usize>,
    pub range_background_prefetch: Option<bool>,
    pub range_prefetch_working_set_factor: Option<u32>,
    pub read_fetch_policy: Option<ReadFetchPolicy>,
    pub populate_write_cache_after_upload: Option<bool>,
    pub persist_write_cache_after_upload: Option<bool>,
    pub memory_budget_bytes: Option<u64>,
    pub compression: Option<String>,
    pub zstd_level: Option<i32>,
    pub verify_cache_checksum: Option<String>,
    pub writeback_mode: Option<String>,
    pub writeback_persist_sync: Option<bool>,
    pub writeback_require_stage_before_commit: Option<bool>,
    pub writeback_recent_pending_soft_bytes: Option<u64>,
    pub writeback_recent_pending_hard_bytes: Option<u64>,
    pub bandwidth: Option<BandwidthFileConfig>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct BandwidthFileConfig {
    pub upload_limit_mibps: Option<u64>,
    pub download_limit_mibps: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct MountConfig {
    pub mount_point: PathBuf,
    pub volume_format: VolumeFormat,
    pub workspace: Option<uuid::Uuid>,
    pub experimental_entity_mount: bool,
    pub entity_volume_id: Option<uuid::Uuid>,
    pub entity_native_source: Option<PathBuf>,
    pub entity_native_manifest_key: Option<String>,
    pub entity_recover_uploads: bool,
    pub entity_read_cache_bytes: u64,
    pub packed_manifest_key: Option<String>,
    pub workspace_namespace: String,
    pub workspace_operator_managed: bool,
    pub workspace_untouched_upper_fast_path: Option<bool>,
    pub workspace_packed_untouched_tracker: Option<bool>,
    pub workspace_packed_untouched_paths: Option<Vec<String>>,
    #[cfg(feature = "workspace")]
    pub mount_mode: crate::workspace::model::MountMode,
    pub data_backend: DataBackendKind,
    pub data_dir: PathBuf,
    pub s3_bucket: Option<String>,
    pub workspace_bucket_template: String,
    pub s3_endpoint: Option<String>,
    pub s3_region: Option<String>,
    pub s3_part_size: usize,
    pub s3_max_concurrency: usize,
    pub s3_force_path_style: bool,
    pub s3_disable_payload_checksum: bool,
    pub s3_rustfs_ec_block_size_hint: Option<RustfsEcBlockSizeHint>,
    pub meta_backend: MetaBackendKind,
    pub meta_url: String,
    pub meta_etcd_urls: Vec<String>,
    pub meta_tikv_pd_endpoints: Vec<String>,
    pub meta_tikv_namespace: String,
    pub meta_tikv_tls: Option<TiKvTlsFileConfig>,
    pub meta_open_file_cache_ttl_ms: Option<u64>,
    pub meta_open_file_cache_capacity: Option<u64>,
    pub meta_read_plan_cache_max_weight: Option<u64>,
    pub meta_allow_write_open_cache: bool,
    pub meta_slice_version_check_interval_ms: Option<u64>,
    pub chunk_size: u64,
    pub block_size: u32,
    pub fuse_workers: usize,
    pub fuse_max_background: usize,
    pub fuse_cache_ttl_ms: u64,
    pub fuse_keep_cache: Option<bool>,
    pub privileged: bool,
    pub cache: VfsCacheConfig,
    pub compact: CompactConfig,
    pub native_base: Option<NativeBaseFileConfig>,
}

fn resolve_volume_size<T>(
    name: &str,
    cli: Option<T>,
    legacy: Option<T>,
    volume: Option<T>,
    default: T,
) -> anyhow::Result<T>
where
    T: Copy + Eq + std::fmt::Display,
{
    if let Some(contract) = volume {
        for (source, value) in [("CLI", cli), ("layout", legacy)] {
            if value.is_some_and(|value| value != contract) {
                anyhow::bail!(
                    "{source} {name} conflicts with the declared volume {name} {contract}"
                );
            }
        }
        return Ok(contract);
    }
    Ok(cli.or(legacy).unwrap_or(default))
}

impl MountConfig {
    pub fn from_sources(args: MountArgs) -> anyhow::Result<Self> {
        let file_cfg = match args.config.as_ref() {
            Some(path) => {
                let content = std::fs::read_to_string(path)?;
                serde_yaml::from_str::<MountFileConfig>(&content)?
            }
            None => MountFileConfig::default(),
        };

        let volume_cfg = file_cfg.volume.unwrap_or_default();
        let native_base = file_cfg.native_base;
        let data_cfg = file_cfg.data.unwrap_or_default();
        let localfs_cfg = data_cfg.localfs.unwrap_or_default();
        let s3_cfg = data_cfg.s3.unwrap_or_default();
        let meta_cfg = file_cfg.meta.unwrap_or_default();
        let sqlx_cfg = meta_cfg.sqlx.unwrap_or_default();
        let redis_cfg = meta_cfg.redis.unwrap_or_default();
        let etcd_cfg = meta_cfg.etcd.unwrap_or_default();
        let tikv_cfg = meta_cfg.tikv.unwrap_or_default();
        let layout_cfg = file_cfg.layout.unwrap_or_default();
        let fuse_cfg = file_cfg.fuse.unwrap_or_default();
        let cache_cfg = file_cfg.cache.unwrap_or_default();
        let compact = file_cfg.compact.unwrap_or_default();
        let workspace = args.workspace.or(file_cfg.workspace);
        let packed_manifest_key = args
            .packed_manifest_key
            .or(file_cfg.packed_manifest_key)
            .filter(|key| !key.is_empty());
        if let (Some(legacy), Some(nested)) = (file_cfg.volume_format, volume_cfg.format)
            && legacy != nested
        {
            anyhow::bail!("volume_format conflicts with volume.format");
        }
        let file_volume_format = volume_cfg.format.or(file_cfg.volume_format);
        if let (Some(cli), Some(nested)) = (args.volume_format, volume_cfg.format)
            && cli != nested
        {
            anyhow::bail!("--volume-format conflicts with config volume.format");
        }
        let volume_format = args
            .volume_format
            .or(file_volume_format)
            .unwrap_or_else(|| {
                if workspace.is_some() {
                    VolumeFormat::Workspace
                } else {
                    VolumeFormat::Flat
                }
            });
        if workspace.is_some() && volume_format == VolumeFormat::Flat {
            anyhow::bail!("workspace id cannot be used with volume_format=flat");
        }
        if workspace.is_none() && volume_format == VolumeFormat::NativeWorkspace {
            anyhow::bail!("workspace id is required with volume_format=native-workspace");
        }
        if workspace.is_none() && volume_format == VolumeFormat::EntityWorkspace {
            anyhow::bail!("workspace id is required with volume_format=entity-workspace");
        }
        if volume_format == VolumeFormat::EntityWorkspace
            && args.fuse_keep_cache.or(fuse_cfg.keep_cache) == Some(true)
        {
            anyhow::bail!("fuse.keep_cache is unsupported by the direct-I/O entity adapter");
        }
        let entity_read_cache_bytes = args.entity_read_cache_bytes.unwrap_or_else(|| {
            if args.experimental_entity_mount
                && packed_manifest_key.is_some()
                && !args.entity_recover_uploads
            {
                DEFAULT_ENTITY_READ_CACHE_BYTES
            } else {
                0
            }
        });
        if (args.experimental_entity_mount
            || args.entity_volume_id.is_some()
            || args.entity_native_source.is_some()
            || args.entity_native_manifest_key.is_some()
            || args.entity_recover_uploads
            || entity_read_cache_bytes != 0)
            && volume_format != VolumeFormat::EntityWorkspace
        {
            anyhow::bail!("experimental entity options require volume_format=entity-workspace");
        }
        if entity_read_cache_bytes != 0
            && (!args.experimental_entity_mount
                || packed_manifest_key.is_none()
                || args.entity_recover_uploads)
        {
            anyhow::bail!("entity read cache requires an experimental packed entity mount");
        }
        if args.experimental_entity_mount
            && (args.entity_volume_id.is_none_or(|id| id.is_nil())
                || workspace.is_none_or(|id| id.is_nil())
                || (!args.entity_recover_uploads
                    && [
                        packed_manifest_key.is_some(),
                        args.entity_native_source.is_some(),
                        args.entity_native_manifest_key.is_some(),
                    ]
                    .into_iter()
                    .filter(|selected| *selected)
                    .count()
                        != 1))
        {
            anyhow::bail!(
                "experimental entity mount requires non-nil --entity-volume-id, --workspace and exactly one of --packed-manifest-key, --entity-native-source, --entity-native-manifest-key"
            );
        }
        #[cfg(feature = "workspace")]
        if volume_format == VolumeFormat::PackedSnapshot {
            if workspace.is_some() {
                anyhow::bail!("packed-snapshot is a standalone read-only volume");
            }
            if packed_manifest_key.is_none() {
                anyhow::bail!(
                    "packed-snapshot requires --packed-manifest-key or packed_manifest_key"
                );
            }
            if native_base.is_some()
                || volume_cfg.schema_version.is_some()
                || volume_cfg.native_control_version.is_some()
            {
                anyhow::bail!("native workspace controls cannot be used with packed-snapshot");
            }
        }
        if volume_format == VolumeFormat::NativeWorkspace {
            if volume_cfg.format != Some(VolumeFormat::NativeWorkspace) {
                anyhow::bail!("native-workspace requires an explicit volume.format declaration");
            }
            if volume_cfg.schema_version != Some(2) {
                anyhow::bail!("native-workspace requires volume.schema_version=2");
            }
            if volume_cfg.native_control_version != Some(2) {
                anyhow::bail!("native-workspace requires volume.native_control_version=2");
            }
            if volume_cfg.chunk_size.is_none() || volume_cfg.block_size.is_none() {
                anyhow::bail!("native-workspace requires volume.chunk_size and volume.block_size");
            }
            native_base
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("native-workspace requires native_base config"))?
                .validate_p1()?;
        } else if native_base.is_some()
            || volume_cfg.schema_version.is_some()
            || volume_cfg.native_control_version.is_some()
        {
            anyhow::bail!("native volume controls require volume.format=native-workspace");
        }
        let explicit_read_fetch_policy = args.read_fetch_policy.or(cache_cfg.read_fetch_policy);
        #[cfg(feature = "workspace")]
        let packed_snapshot = volume_format == VolumeFormat::PackedSnapshot;
        #[cfg(not(feature = "workspace"))]
        let packed_snapshot = false;
        let mut cache = cache_cfg.into_cache_config(packed_snapshot)?;
        if (args.packed_cache.is_some() || args.packed_cache_bytes.is_some())
            && volume_format != VolumeFormat::Workspace
            && !packed_snapshot
        {
            anyhow::bail!("packed cache options require a workspace or packed-snapshot mount");
        }
        if let Some(mode) = args.packed_cache {
            cache.packed_cache_enabled = mode == PackedCacheMode::On;
        }
        if let Some(bytes) = args.packed_cache_bytes {
            cache.packed_cache_bytes = bytes;
        }
        if let Some(policy) = args.read_fetch_policy {
            cache.read_fetch_policy = policy;
        }
        if let Some(factor) = args.range_prefetch_working_set_factor {
            cache.range_prefetch_working_set_factor = factor;
        }
        let data_backend = args
            .data_backend
            .or(data_cfg.backend)
            .unwrap_or(DataBackendKind::LocalFs);
        let s3_rustfs_ec_block_size_hint = args
            .s3_rustfs_ec_block_size_hint
            .or(s3_cfg.rustfs_ec_block_size_hint);
        validate_rustfs_ec_block_size_hint(s3_rustfs_ec_block_size_hint)?;
        if s3_rustfs_ec_block_size_hint.is_some_and(RustfsEcBlockSizeHint::enabled)
            && !matches!(data_backend, DataBackendKind::S3)
        {
            anyhow::bail!("RustFS EC block size hint requires data.backend=s3");
        }
        // An enabled hint makes the backend default fetch whole objects, which
        // would leave a range-heavy layout with its full-GET cost and no Range reads.
        if s3_rustfs_ec_block_size_hint.is_some_and(RustfsEcBlockSizeHint::implies_sparse_reads) {
            match explicit_read_fetch_policy {
                None => cache.read_fetch_policy = ReadFetchPolicy::Sparse,
                Some(ReadFetchPolicy::Sparse) => {}
                Some(policy) => tracing::warn!(
                    read_fetch_policy = ?policy,
                    "range-heavy RustFS layout without sparse reads: small EC blocks add full-GET cost but no Range reads"
                ),
            }
        }

        if matches!(cache.writeback_mode, WriteBackMode::CommitBeforeUpload)
            && !matches!(data_backend, DataBackendKind::S3)
        {
            anyhow::bail!("cache.writeback_mode=commit_before_upload requires data.backend=s3");
        }
        if volume_format == VolumeFormat::NativeWorkspace
            && matches!(cache.writeback_mode, WriteBackMode::CommitBeforeUpload)
        {
            anyhow::bail!(
                "volume_format=native-workspace requires cache.writeback_mode=upload_before_commit"
            );
        }

        let mount_point = args.mount_point.or(file_cfg.mount_point).ok_or_else(|| {
            anyhow::anyhow!("mount point is required (positional arg or config.mount_point)")
        })?;

        let meta_backend = args
            .meta_backend
            .or(meta_cfg.backend)
            .unwrap_or(MetaBackendKind::Sqlx);

        if args.experimental_entity_mount {
            if !matches!(meta_backend, MetaBackendKind::Redis | MetaBackendKind::TiKv)
                || !matches!(data_backend, DataBackendKind::S3)
            {
                anyhow::bail!(
                    "experimental entity mount requires Redis or TiKV metadata and S3 objects"
                );
            }
            if args.workspace_operator_managed || file_cfg.workspace_operator_managed {
                anyhow::bail!("experimental entity mount cannot use legacy operator management");
            }
            if matches!(cache.writeback_mode, WriteBackMode::CommitBeforeUpload)
                && (!cache.writeback_persist_sync
                    || !cache.writeback_require_stage_before_commit
                    || cache.write_ssd_bytes == 0)
            {
                anyhow::bail!(
                    "entity commit_before_upload requires durable staging and positive cache.write_ssd_bytes"
                );
            }
        } else if args.entity_native_source.is_some()
            || args.entity_native_manifest_key.is_some()
            || args.entity_recover_uploads
        {
            anyhow::bail!("native entity lower and recovery require --experimental-entity-mount");
        }

        if volume_format == VolumeFormat::NativeWorkspace
            && !matches!(meta_backend, MetaBackendKind::Redis | MetaBackendKind::TiKv)
        {
            anyhow::bail!("volume_format=native-workspace requires meta.backend=redis or tikv");
        }

        let meta_url_from_file = match meta_backend {
            MetaBackendKind::Sqlx => sqlx_cfg.url,
            MetaBackendKind::Redis => redis_cfg.url,
            MetaBackendKind::Etcd => None,
            MetaBackendKind::TiKv => None,
        };
        if meta_cfg.read_plan_cache_max_weight == Some(0) {
            anyhow::bail!("meta.read_plan_cache_max_weight must be greater than 0");
        }
        let chunk_size = resolve_volume_size(
            "chunk_size",
            args.chunk_size,
            layout_cfg.chunk_size,
            volume_cfg.chunk_size,
            DEFAULT_CHUNK_SIZE,
        )?;
        let block_size = resolve_volume_size(
            "block_size",
            args.block_size,
            layout_cfg.block_size,
            volume_cfg.block_size,
            DEFAULT_BLOCK_SIZE,
        )?;
        if block_size == 0 || chunk_size == 0 || chunk_size % u64::from(block_size) != 0 {
            anyhow::bail!("chunk_size must be a non-zero multiple of block_size");
        }

        if let Some(tls) = tikv_cfg.tls.as_ref() {
            tls.validate()?;
            if !matches!(meta_backend, MetaBackendKind::TiKv)
                || volume_format != VolumeFormat::Workspace
            {
                anyhow::bail!("meta.tikv.tls is supported only by the TiKV workspace catalog");
            }
        }

        let default_fuse_cache_ttl_ms = std::env::var("BREWFS_CACHE_TTL_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(if packed_snapshot {
                3_600_000
            } else if volume_format == VolumeFormat::Workspace {
                1_000
            } else {
                0
            });

        Ok(Self {
            mount_point,
            volume_format,
            workspace,
            experimental_entity_mount: args.experimental_entity_mount,
            entity_volume_id: args.entity_volume_id,
            entity_native_source: args.entity_native_source,
            entity_native_manifest_key: args.entity_native_manifest_key,
            entity_recover_uploads: args.entity_recover_uploads,
            entity_read_cache_bytes,
            packed_manifest_key,
            workspace_namespace: args
                .workspace_namespace
                .or(file_cfg.workspace_namespace)
                .unwrap_or_else(|| "brewfs".to_string()),
            workspace_operator_managed: args.workspace_operator_managed
                || file_cfg.workspace_operator_managed,
            workspace_untouched_upper_fast_path: args
                .workspace_untouched_upper_fast_path
                .or(file_cfg.workspace_untouched_upper_fast_path),
            workspace_packed_untouched_tracker: args
                .workspace_packed_untouched_tracker
                .or(file_cfg.workspace_packed_untouched_tracker),
            workspace_packed_untouched_paths: args
                .workspace_packed_untouched_paths
                .or(file_cfg.workspace_packed_untouched_paths),
            #[cfg(feature = "workspace")]
            mount_mode: args
                .mount_mode
                .or(file_cfg.mount_mode)
                .unwrap_or(WorkspaceMountModeArg::Exclusive)
                .into(),
            data_backend,
            data_dir: args
                .data_dir
                .or(localfs_cfg.data_dir)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_DATA_DIR)),
            s3_bucket: args.s3_bucket.or(s3_cfg.bucket),
            workspace_bucket_template: data_cfg
                .workspace_bucket_template
                .unwrap_or_else(|| "{bucket}-{workspace_id}".into()),
            s3_endpoint: args.s3_endpoint.or(s3_cfg.endpoint),
            s3_region: args.s3_region.or(s3_cfg.region),
            s3_part_size: args
                .s3_part_size
                .or(s3_cfg.part_size)
                .unwrap_or(DEFAULT_S3_PART_SIZE),
            s3_max_concurrency: args
                .s3_max_concurrency
                .or(s3_cfg.max_concurrency)
                .unwrap_or(DEFAULT_S3_MAX_CONCURRENCY),
            s3_force_path_style: args
                .s3_force_path_style
                .or(s3_cfg.force_path_style)
                .unwrap_or(false),
            s3_disable_payload_checksum: args
                .s3_disable_payload_checksum
                .or(s3_cfg.disable_payload_checksum)
                .unwrap_or(true),
            s3_rustfs_ec_block_size_hint,
            meta_backend,
            meta_url: args
                .meta_url
                .or(meta_url_from_file)
                .unwrap_or_else(|| DEFAULT_META_URL.to_string()),
            meta_etcd_urls: args.meta_etcd_urls.or(etcd_cfg.urls).unwrap_or_default(),
            meta_tikv_pd_endpoints: args
                .meta_tikv_pd_endpoints
                .or(tikv_cfg.pd_endpoints)
                .unwrap_or_default(),
            meta_tikv_namespace: args
                .meta_tikv_namespace
                .or(tikv_cfg.namespace)
                .unwrap_or_else(crate::meta::config::default_tikv_namespace),
            meta_tikv_tls: tikv_cfg.tls,
            meta_open_file_cache_ttl_ms: meta_cfg.open_file_cache_ttl_ms,
            meta_open_file_cache_capacity: meta_cfg.open_file_cache_capacity,
            meta_read_plan_cache_max_weight: meta_cfg.read_plan_cache_max_weight,
            meta_allow_write_open_cache: meta_cfg.allow_write_open_cache.unwrap_or(false),
            meta_slice_version_check_interval_ms: meta_cfg.slice_version_check_interval_ms,
            chunk_size,
            block_size,
            fuse_workers: args
                .fuse_workers
                .or(fuse_cfg.workers)
                .unwrap_or_else(default_fuse_workers),
            fuse_max_background: args
                .fuse_max_background
                .or(fuse_cfg.max_background)
                .unwrap_or(DEFAULT_FUSE_MAX_BACKGROUND),
            fuse_cache_ttl_ms: args
                .fuse_cache_ttl_ms
                .or(fuse_cfg.cache_ttl_ms)
                .unwrap_or(default_fuse_cache_ttl_ms),
            // The FUSE adapter reads an explicit environment setting when this is None.
            fuse_keep_cache: args.fuse_keep_cache.or(fuse_cfg.keep_cache).or_else(|| {
                (packed_snapshot && std::env::var_os("BREWFS_FUSE_KEEP_CACHE").is_none())
                    .then_some(true)
            }),
            privileged: args.privileged || fuse_cfg.privileged.unwrap_or(false),
            cache,
            compact,
            native_base,
        })
    }

    /// Derive a stable, non-secret identity for the persistent state owned by
    /// a flat volume. Both halves are required: metadata identifies the inode
    /// and slice namespace, while the data backend identifies the objects to
    /// which those slice IDs refer.
    pub(crate) fn flat_volume_cache_scope(&self) -> anyhow::Result<String> {
        let mut parts = vec!["flat".to_string()];

        match self.meta_backend {
            MetaBackendKind::Sqlx => {
                parts.push("meta:sqlx".to_string());
                if crate::meta::stores::database::is_sqlite_memory_url(&self.meta_url) {
                    // In-memory metadata has no identity that survives a
                    // restart, so it must never recover persistent cache state
                    // produced by an earlier mount.
                    parts.push(format!("ephemeral:{}", uuid::Uuid::new_v4()));
                } else {
                    parts.push(scrubbed_url_identity(&self.meta_url));
                }
            }
            MetaBackendKind::Redis => {
                parts.push("meta:redis".to_string());
                parts.push(scrubbed_url_identity(&self.meta_url));
            }
            MetaBackendKind::Etcd => {
                parts.push("meta:etcd".to_string());
                let mut endpoints = self
                    .meta_etcd_urls
                    .iter()
                    .map(|endpoint| scrubbed_url_identity(endpoint))
                    .collect::<Vec<_>>();
                endpoints.sort_unstable();
                parts.extend(endpoints);
            }
            MetaBackendKind::TiKv => {
                parts.push("meta:tikv".to_string());
                let mut endpoints = self
                    .meta_tikv_pd_endpoints
                    .iter()
                    .map(|endpoint| scrubbed_url_identity(endpoint))
                    .collect::<Vec<_>>();
                endpoints.sort_unstable();
                parts.extend(endpoints);
                parts.push(format!("namespace:{}", self.meta_tikv_namespace));
            }
        }

        match self.data_backend {
            DataBackendKind::LocalFs => {
                parts.push("data:localfs".to_string());
                // Keep this lexical rather than canonical: the identity must
                // not change merely because the directory is created between
                // two mounts, and treating symlink aliases as separate cache
                // owners is safe.
                let identity = std::path::absolute(&self.data_dir)?;
                parts.push(identity.to_string_lossy().into_owned());
            }
            DataBackendKind::S3 => {
                parts.push("data:s3".to_string());
                parts.push(format!(
                    "endpoint:{}",
                    self.s3_endpoint
                        .as_deref()
                        .map(scrubbed_url_identity)
                        // Without an explicit endpoint the AWS SDK may resolve
                        // a different service from the environment or active
                        // profile. Do not persistently reuse cache state when
                        // that identity cannot be derived from MountConfig.
                        .unwrap_or_else(|| format!("ephemeral:{}", uuid::Uuid::new_v4()))
                ));
                parts.push(format!(
                    "bucket:{}",
                    self.s3_bucket.as_deref().unwrap_or_default()
                ));
                parts.push(format!(
                    "region:{}",
                    self.s3_region.as_deref().unwrap_or_default()
                ));
            }
        }

        let mut hasher = Sha256::new();
        for part in parts {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part.as_bytes());
        }
        Ok(hex::encode(hasher.finalize()))
    }
}

fn scrubbed_url_identity(raw: &str) -> String {
    fn is_secret_query_key(key: &str) -> bool {
        let key = key.to_ascii_lowercase().replace('-', "_");
        key.contains("password")
            || key.contains("passwd")
            || key.contains("secret")
            || key.contains("credential")
            || key == "token"
            || key.starts_with("token_")
            || key.ends_with("_token")
            || key == "api_key"
            || key == "access_key"
            || key == "access_key_id"
            || key == "signature"
            || key.ends_with("_signature")
            || key == "authorization"
    }

    fn scrub(mut url: Url) -> String {
        let _ = url.set_username("");
        let _ = url.set_password(None);
        let mut query = url
            .query_pairs()
            .map(|(key, value)| {
                let key = key.into_owned();
                let value = if is_secret_query_key(&key) {
                    "<redacted>".to_string()
                } else {
                    value.into_owned()
                };
                (key, value)
            })
            .collect::<Vec<_>>();
        query.sort_unstable();
        url.set_query(None);
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(
                query
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            );
        }
        url.set_fragment(None);
        url.to_string()
    }

    let raw = raw.trim();
    if let Ok(url) = Url::parse(raw)
        && url.has_host()
    {
        return scrub(url);
    }
    if let Ok(url) = Url::parse(&format!("http://{raw}"))
        && url.has_host()
    {
        return scrub(url)
            .strip_prefix("http://")
            .unwrap_or(raw)
            .to_string();
    }
    raw.to_string()
}

impl CacheFileConfig {
    fn into_cache_config(self, packed_snapshot: bool) -> anyhow::Result<VfsCacheConfig> {
        let mut cache = VfsCacheConfig::default();
        if packed_snapshot {
            // The immutable reader serves payloads through its own Pack object cache.
            cache.read_memory_bytes = 0;
            cache.read_ssd_bytes = 0;
            cache.prefetch_enabled = false;
            cache.range_background_prefetch = false;
        }
        if let Some(mode) = self.packed_cache {
            cache.packed_cache_enabled = mode == PackedCacheMode::On;
        }
        if let Some(bytes) = self.packed_cache_bytes {
            cache.packed_cache_bytes = bytes;
        }

        if let Some(cache_root) = self.cache_root {
            cache.cache_root = cache_root;
        }
        if let Some(read_memory_bytes) = self.read_memory_bytes {
            cache.read_memory_bytes = read_memory_bytes;
        }
        if let Some(read_ssd_bytes) = self.read_ssd_bytes {
            cache.read_ssd_bytes = read_ssd_bytes;
        }
        if let Some(write_memory_bytes) = self.write_memory_bytes {
            cache.write_memory_bytes = write_memory_bytes;
        }
        if let Some(write_ssd_bytes) = self.write_ssd_bytes {
            cache.write_ssd_bytes = write_ssd_bytes;
        }
        if let Some(dirty_slice_target_size) = self.dirty_slice_target_size {
            cache.dirty_slice_target_size = dirty_slice_target_size;
        }
        if let Some(dirty_slice_max_age_ms) = self.dirty_slice_max_age_ms {
            cache.dirty_slice_max_age_ms = dirty_slice_max_age_ms;
        }
        if let Some(upload_concurrency) = self.upload_concurrency {
            cache.upload_concurrency = upload_concurrency.max(1);
        }
        if let Some(window) = self.native_write_coalesce_window_ms {
            cache.native_write_coalesce_window_ms = window;
        }
        if let Some(prefetch_enabled) = self.prefetch_enabled {
            cache.prefetch_enabled = prefetch_enabled;
        }
        if let Some(prefetch_max_bytes) = self.prefetch_max_bytes {
            cache.prefetch_max_bytes = prefetch_max_bytes;
        }
        if let Some(prefetch_concurrency) = self.prefetch_concurrency {
            cache.prefetch_concurrency = prefetch_concurrency;
        }
        if let Some(range_background_prefetch) = self.range_background_prefetch {
            cache.range_background_prefetch = range_background_prefetch;
        }
        if let Some(range_prefetch_working_set_factor) = self.range_prefetch_working_set_factor {
            cache.range_prefetch_working_set_factor = range_prefetch_working_set_factor;
        }
        if let Some(policy) = self.read_fetch_policy {
            cache.read_fetch_policy = policy;
        }
        if let Some(populate_write_cache_after_upload) = self.populate_write_cache_after_upload {
            cache.populate_write_cache_after_upload = populate_write_cache_after_upload;
        }
        if let Some(persist_write_cache_after_upload) = self.persist_write_cache_after_upload {
            cache.persist_write_cache_after_upload = persist_write_cache_after_upload;
        }
        if let Some(memory_budget_bytes) = self.memory_budget_bytes {
            cache.memory_budget_bytes = memory_budget_bytes;
        }
        if let Some(compression) = self.compression {
            cache.compression = parse_compression(&compression, self.zstd_level)?;
        }
        if let Some(verify_cache_checksum) = self.verify_cache_checksum {
            cache.verify_cache_checksum = parse_cache_integrity_mode(&verify_cache_checksum)?;
        }
        if let Some(writeback_mode) = self.writeback_mode {
            cache.writeback_mode = parse_writeback_mode(&writeback_mode)?;
        }
        if let Some(writeback_persist_sync) = self.writeback_persist_sync {
            cache.writeback_persist_sync = writeback_persist_sync;
        }
        if let Some(writeback_require_stage_before_commit) =
            self.writeback_require_stage_before_commit
        {
            cache.writeback_require_stage_before_commit = writeback_require_stage_before_commit;
        }
        if let Some(writeback_recent_pending_soft_bytes) = self.writeback_recent_pending_soft_bytes
        {
            cache.writeback_recent_pending_soft_bytes = writeback_recent_pending_soft_bytes;
        }
        if let Some(writeback_recent_pending_hard_bytes) = self.writeback_recent_pending_hard_bytes
        {
            cache.writeback_recent_pending_hard_bytes = writeback_recent_pending_hard_bytes;
        }
        if let Some(bandwidth) = self.bandwidth {
            cache.bandwidth = BandwidthConfig {
                upload_limit_mibps: bandwidth.upload_limit_mibps,
                download_limit_mibps: bandwidth.download_limit_mibps,
            };
        }

        Ok(cache)
    }
}

fn parse_cache_integrity_mode(value: &str) -> anyhow::Result<CacheIntegrityMode> {
    match value.to_ascii_lowercase().replace('-', "_").as_str() {
        "none" | "off" | "false" | "disable" | "disabled" => Ok(CacheIntegrityMode::None),
        "full" | "on" | "true" | "enable" | "enabled" | "crc32c" | "extend" | "shrink" => {
            Ok(CacheIntegrityMode::Full)
        }
        other => {
            anyhow::bail!(
                "unsupported cache.verify_cache_checksum '{other}' (expected none or full)"
            )
        }
    }
}

fn parse_compression(value: &str, zstd_level: Option<i32>) -> anyhow::Result<Compression> {
    match value.to_ascii_lowercase().as_str() {
        "none" | "off" | "disable" | "disabled" => Ok(Compression::None),
        "lz4" => Ok(Compression::Lz4),
        "zstd" | "zstd-default" => Ok(Compression::Zstd(zstd_level.unwrap_or(3))),
        other => {
            anyhow::bail!("unsupported cache.compression '{other}' (expected none, lz4, or zstd)")
        }
    }
}

fn parse_writeback_mode(value: &str) -> anyhow::Result<WriteBackMode> {
    let normalized = value.trim().to_ascii_lowercase().replace('-', "_");
    match normalized.as_str() {
        "upload_before_commit" | "upload_first" | "safe" | "default" => {
            Ok(WriteBackMode::UploadBeforeCommit)
        }
        "commit_before_upload" | "commit_first" | "writeback" | "s3_writeback" => {
            Ok(WriteBackMode::CommitBeforeUpload)
        }
        other => anyhow::bail!(
            "unsupported cache.writeback_mode '{other}' (expected upload_before_commit or commit_before_upload)"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tikv_tls_schema_rejects_partial_or_misspelled_configuration() {
        let tls: TiKvTlsFileConfig = serde_yaml::from_str(
            "ca_path: /run/brewfs/metadata/ca.crt\ncert_path: /run/brewfs/metadata/tls.crt\nkey_path: /run/brewfs/metadata/tls.key\n",
        ).unwrap();
        tls.validate().unwrap();
        for source in [
            "ca_path: ca\ncert_path: cert\n",
            "ca_path: ca\ncert_path: cert\nkey_path: key\nkeypath: ignored\n",
        ] {
            assert!(serde_yaml::from_str::<TiKvTlsFileConfig>(source).is_err());
        }
    }

    use clap::CommandFactory;
    use clap::Parser;
    use clap::error::ErrorKind;

    #[test]
    fn read_fetch_policy_is_opt_in_and_cli_overrides_yaml() {
        let config =
            MountConfig::from_sources(empty_mount_args(None, Some("/mnt/test".into()))).unwrap();
        assert_eq!(
            config.cache.read_fetch_policy,
            ReadFetchPolicy::BackendDefault
        );
        assert_eq!(config.s3_rustfs_ec_block_size_hint, None);

        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "mount_point: /mnt/test\ncache:\n  read_fetch_policy: sparse\n",
        )
        .unwrap();
        let args = empty_mount_args(Some(file.path().into()), None);
        let config = MountConfig::from_sources(args).unwrap();
        assert_eq!(config.cache.read_fetch_policy, ReadFetchPolicy::Sparse);
        // Selecting sparse must not need a second prefetch flag.
        assert!(config.cache.range_background_prefetch);

        let cli = Cli::try_parse_from([
            "brewfs",
            "mount",
            "--config",
            file.path().to_str().unwrap(),
            "--read-fetch-policy",
            "whole-object",
        ])
        .unwrap();
        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount")
        };
        let config = MountConfig::from_sources(*args).unwrap();
        assert_eq!(config.cache.read_fetch_policy, ReadFetchPolicy::WholeObject);
        assert_eq!(config.s3_rustfs_ec_block_size_hint, None);
        assert!(serde_yaml::from_str::<CacheFileConfig>("read_fetch_policy: invalid").is_err());
    }

    fn empty_mount_args(config: Option<PathBuf>, mount_point: Option<PathBuf>) -> MountArgs {
        MountArgs {
            config,
            volume_format: None,
            workspace: None,
            experimental_entity_mount: false,
            entity_volume_id: None,
            entity_native_source: None,
            entity_native_manifest_key: None,
            entity_recover_uploads: false,
            entity_read_cache_bytes: None,
            packed_manifest_key: None,
            packed_cache: None,
            packed_cache_bytes: None,
            workspace_namespace: None,
            workspace_operator_managed: false,
            workspace_untouched_upper_fast_path: None,
            workspace_packed_untouched_tracker: None,
            workspace_packed_untouched_paths: None,
            mount_mode: None,
            mount_point,
            data_backend: None,
            data_dir: None,
            s3_bucket: None,
            read_fetch_policy: None,
            range_prefetch_working_set_factor: None,
            s3_endpoint: None,
            s3_region: None,
            s3_part_size: None,
            s3_max_concurrency: None,
            s3_force_path_style: None,
            s3_disable_payload_checksum: None,
            s3_rustfs_ec_block_size_hint: None,
            meta_backend: None,
            meta_url: None,
            meta_etcd_urls: None,
            meta_tikv_pd_endpoints: None,
            meta_tikv_namespace: None,
            chunk_size: None,
            block_size: None,
            fuse_workers: None,
            fuse_max_background: None,
            fuse_cache_ttl_ms: None,
            fuse_keep_cache: None,
            privileged: false,
        }
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn workspace_migrate_parses_catalog_configuration() {
        let cli = Cli::parse_from([
            "brewfs",
            "workspace",
            "--meta-backend",
            "redis",
            "--meta-url",
            "redis://localhost:6379/0",
            "migrate",
        ]);
        let Command::Workspace(args) = cli.cmd else {
            panic!("expected workspace command");
        };
        assert_eq!(args.meta_backend, WorkspaceMetaBackendKind::Redis);
        assert_eq!(args.meta_url, "redis://localhost:6379/0");
        assert!(matches!(args.command, WorkspaceCommand::Migrate));
    }

    #[test]
    fn info_subcommand_parses_mount_point() {
        let cli = Cli::parse_from(["brewfs", "info", "/mnt/slayer"]);

        match cli.cmd {
            Command::Info(args) => {
                assert_eq!(args.mount_point, Some(PathBuf::from("/mnt/slayer")));
            }
            other => panic!("expected info command, got {other:?}"),
        }
    }

    #[test]
    fn parses_console_command_defaults() {
        let cli = Cli::parse_from(["brewfs", "console", "--dev-no-auth"]);

        let Command::Console(args) = cli.cmd else {
            panic!("expected console command");
        };

        assert_eq!(
            args.listen,
            std::net::SocketAddr::from(([127, 0, 0, 1], 8080))
        );
        assert!(args.dev_no_auth);
        assert!(!args.enable_csi_dashboard);
        assert!(args.state_dir.is_none());
        assert!(args.runtime_dir.is_none());
        assert!(args.static_dir.is_none());
        assert!(args.kubeconfig.is_none());
        assert_eq!(args.csi_driver_name, "csi.brewfs.io");
        assert!(args.auth_token_file.is_none());
    }

    #[test]
    fn object_put_bench_parses_s3_options() {
        let cli = Cli::parse_from([
            "brewfs",
            "object-put-bench",
            "--s3-bucket",
            "bench-bucket",
            "--s3-endpoint",
            "http://rustfs:9000",
            "--s3-force-path-style",
            "false",
            "--s3-disable-payload-checksum",
            "false",
            "--workers",
            "7",
            "--duration-secs",
            "3",
        ]);

        let Command::ObjectPutBench(args) = cli.cmd else {
            panic!("expected object-put-bench command");
        };

        assert_eq!(args.s3_bucket, "bench-bucket");
        assert_eq!(args.s3_endpoint.as_deref(), Some("http://rustfs:9000"));
        assert!(!args.s3_force_path_style);
        assert!(!args.s3_disable_payload_checksum);
        assert_eq!(args.workers, 7);
        assert_eq!(args.duration_secs, 3);
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_subcommand_accepts_rustfs_ec_block_size_hint() {
        let cli = Cli::try_parse_from([
            "brewfs",
            "mount",
            "/mnt/slayer",
            "--data-backend",
            "s3",
            "--s3-bucket",
            "test-bucket",
            "--s3-rustfs-ec-block-size-hint",
            "4194304",
        ])
        .expect("mount should accept the optional RustFS EC block size hint");

        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount command");
        };
        assert_eq!(
            args.s3_rustfs_ec_block_size_hint,
            Some(RustfsEcBlockSizeHint::Fixed(4_194_304))
        );
    }

    #[test]
    fn rustfs_ec_block_size_hint_is_disabled_by_default() {
        let config =
            MountConfig::from_sources(empty_mount_args(None, Some(PathBuf::from("/mnt/slayer"))))
                .unwrap();
        assert_eq!(config.s3_rustfs_ec_block_size_hint, None);

        let cli = Cli::try_parse_from(["brewfs", "object-put-bench", "--s3-bucket", "test-bucket"])
            .unwrap();
        let Command::ObjectPutBench(args) = cli.cmd else {
            panic!("expected object-put-bench command");
        };
        assert_eq!(args.s3_rustfs_ec_block_size_hint, None);
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn rustfs_ec_hint_auto_cli_yaml_and_override() {
        for command in ["mount", "object-put-bench"] {
            let cli = Cli::try_parse_from([
                "brewfs",
                command,
                "--s3-bucket",
                "test-bucket",
                "--s3-rustfs-ec-block-size-hint",
                "auto",
            ])
            .unwrap();
            let hint = match cli.cmd {
                Command::Mount(args) => args.s3_rustfs_ec_block_size_hint,
                Command::ObjectPutBench(args) => args.s3_rustfs_ec_block_size_hint,
                _ => unreachable!(),
            };
            assert_eq!(hint, Some("auto".parse().unwrap()));
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: auto\n").unwrap();
        let args = || empty_mount_args(Some(file.path().to_path_buf()), None);
        let config = MountConfig::from_sources(args()).unwrap();
        assert_eq!(
            config.s3_rustfs_ec_block_size_hint,
            Some("auto".parse().unwrap())
        );
        assert_eq!(config.block_size, DEFAULT_BLOCK_SIZE);
        let mut fixed = args();
        fixed.s3_rustfs_ec_block_size_hint = Some("262144".parse().unwrap());
        let config = MountConfig::from_sources(fixed).unwrap();
        assert_eq!(
            config.s3_rustfs_ec_block_size_hint,
            Some("262144".parse().unwrap())
        );
        let mut local = args();
        local.data_backend = Some(DataBackendKind::LocalFs);
        assert!(
            MountConfig::from_sources(local)
                .unwrap_err()
                .to_string()
                .contains("requires data.backend=s3")
        );
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn range_heavy_defaults_reads_to_sparse_but_keeps_explicit_read_policy() {
        // An enabled hint otherwise makes the backend default fetch whole objects,
        // so a range-heavy layout would add its full-GET cost without any Range read.
        let yaml = |extra: &str| {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), format!("mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: range-heavy\n{extra}")).unwrap();
            file
        };
        let implicit = yaml("");
        let config =
            MountConfig::from_sources(empty_mount_args(Some(implicit.path().into()), None))
                .unwrap();
        assert_eq!(config.cache.read_fetch_policy, ReadFetchPolicy::Sparse);

        for (policy, expected) in [
            ("whole-object", ReadFetchPolicy::WholeObject),
            ("backend-default", ReadFetchPolicy::BackendDefault),
        ] {
            let explicit = yaml(&format!("cache:\n  read_fetch_policy: {policy}\n"));
            let config =
                MountConfig::from_sources(empty_mount_args(Some(explicit.path().into()), None))
                    .unwrap();
            assert_eq!(config.cache.read_fetch_policy, expected, "YAML {policy}");
            let mut args = empty_mount_args(Some(implicit.path().into()), None);
            args.read_fetch_policy = Some(expected);
            let config = MountConfig::from_sources(args).unwrap();
            assert_eq!(config.cache.read_fetch_policy, expected, "CLI {policy}");
        }

        for value in ["auto", "tiered", "65536"] {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), format!("mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: '{value}'\n")).unwrap();
            let config =
                MountConfig::from_sources(empty_mount_args(Some(file.path().into()), None))
                    .unwrap();
            assert_eq!(
                config.cache.read_fetch_policy,
                ReadFetchPolicy::BackendDefault,
                "{value}"
            );
        }
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn rustfs_ec_hint_profiles_cli_yaml_and_off_override_preserve_read_policy() {
        for value in [
            "range-heavy",
            "tiered",
            "tiered:524288=off,2097152=65536,8388608=65536,33554432=65536,*=65536",
        ] {
            for command in ["mount", "object-put-bench"] {
                let cli = Cli::try_parse_from([
                    "brewfs",
                    command,
                    "--s3-bucket",
                    "test",
                    "--s3-rustfs-ec-block-size-hint",
                    value,
                ])
                .unwrap();
                let hint = match cli.cmd {
                    Command::Mount(args) => args.s3_rustfs_ec_block_size_hint,
                    Command::ObjectPutBench(args) => args.s3_rustfs_ec_block_size_hint,
                    _ => unreachable!(),
                };
                assert_eq!(hint, Some(value.parse().unwrap()));
            }
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), format!("mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: '{value}'\ncache:\n  read_fetch_policy: sparse\n")).unwrap();
            let args = || empty_mount_args(Some(file.path().to_path_buf()), None);
            let config = MountConfig::from_sources(args()).unwrap();
            assert_eq!(
                config.s3_rustfs_ec_block_size_hint,
                Some(value.parse().unwrap())
            );
            assert_eq!(config.cache.read_fetch_policy, ReadFetchPolicy::Sparse);
            assert_eq!(config.block_size, DEFAULT_BLOCK_SIZE);
            let mut off = args();
            off.s3_rustfs_ec_block_size_hint = Some("off".parse().unwrap());
            let config = MountConfig::from_sources(off).unwrap();
            assert_eq!(
                config.s3_rustfs_ec_block_size_hint,
                Some(RustfsEcBlockSizeHint::Off)
            );
            assert_eq!(config.cache.read_fetch_policy, ReadFetchPolicy::Sparse);
        }
    }

    #[cfg(not(feature = "rustfs-ec-block-size-hint"))]
    #[test]
    fn rustfs_ec_hint_range_heavy_requires_feature_at_startup() {
        for command in ["mount", "object-put-bench"] {
            let error = Cli::try_parse_from([
                "brewfs",
                command,
                "--s3-bucket",
                "test",
                "--s3-rustfs-ec-block-size-hint",
                "range-heavy",
            ])
            .err()
            .expect("range-heavy requires the feature");
            assert!(
                error
                    .to_string()
                    .contains("feature not compiled: rustfs-ec-block-size-hint")
            );
        }
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: range-heavy\n").unwrap();
        let args = || empty_mount_args(Some(file.path().to_path_buf()), None);
        assert_eq!(
            MountConfig::from_sources(args()).unwrap_err().to_string(),
            "feature not compiled: rustfs-ec-block-size-hint"
        );
        let mut off = args();
        off.s3_rustfs_ec_block_size_hint = Some("off".parse().unwrap());
        assert!(MountConfig::from_sources(off).is_ok());
    }

    #[test]
    fn rustfs_ec_hint_unknown_profiles_fail_cli_and_yaml_startup() {
        for value in ["range_heavy", "range-heavy:65536", "range-light", "unknown"] {
            for command in ["mount", "object-put-bench"] {
                let error = Cli::try_parse_from([
                    "brewfs",
                    command,
                    "--s3-bucket",
                    "test",
                    "--s3-rustfs-ec-block-size-hint",
                    value,
                ])
                .err()
                .expect("unknown profile must be rejected");
                assert!(
                    error
                        .to_string()
                        .contains("RustFS EC block size hint must be")
                );
            }
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), format!("mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: {value}\n")).unwrap();
            let error =
                MountConfig::from_sources(empty_mount_args(Some(file.path().to_path_buf()), None))
                    .unwrap_err();
            assert!(format!("{error:#}").contains("RustFS EC block size hint must be"));
        }
    }

    #[cfg(not(feature = "rustfs-ec-block-size-hint"))]
    #[test]
    fn rustfs_ec_hint_tiered_requires_feature_but_off_does_not() {
        let cli = Cli::try_parse_from([
            "brewfs",
            "mount",
            "--s3-rustfs-ec-block-size-hint",
            "tiered",
        ])
        .err()
        .expect("tiered must be rejected without the feature");
        assert!(
            cli.to_string()
                .contains("feature not compiled: rustfs-ec-block-size-hint")
        );
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: tiered\n").unwrap();
        let args = || empty_mount_args(Some(file.path().to_path_buf()), None);
        assert_eq!(
            MountConfig::from_sources(args()).unwrap_err().to_string(),
            "feature not compiled: rustfs-ec-block-size-hint"
        );
        let mut off = args();
        off.s3_rustfs_ec_block_size_hint = Some("off".parse().unwrap());
        assert!(MountConfig::from_sources(off).is_ok());
    }

    #[cfg(not(feature = "rustfs-ec-block-size-hint"))]
    #[test]
    fn rustfs_ec_hint_auto_yaml_and_programmatic_require_feature() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "mount_point: /mnt/test\ndata:\n  backend: s3\n  s3:\n    rustfs_ec_block_size_hint: auto\n").unwrap();
        let yaml = empty_mount_args(Some(file.path().to_path_buf()), None);
        let mut direct = empty_mount_args(None, Some(PathBuf::from("/mnt/test")));
        direct.data_backend = Some(DataBackendKind::S3);
        direct.s3_rustfs_ec_block_size_hint = Some(RustfsEcBlockSizeHint::Auto);
        for args in [yaml, direct] {
            assert_eq!(
                MountConfig::from_sources(args).unwrap_err().to_string(),
                "feature not compiled: rustfs-ec-block-size-hint"
            );
        }
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_rustfs_ec_block_size_hint_accepts_supported_sizes() {
        for size in [65_536, 262_144, 1_048_576, 4_194_304] {
            let value = size.to_string();
            let cli = Cli::try_parse_from([
                "brewfs",
                "mount",
                "/mnt/slayer",
                "--data-backend",
                "s3",
                "--s3-rustfs-ec-block-size-hint",
                &value,
            ])
            .unwrap();
            let Command::Mount(args) = cli.cmd else {
                panic!("expected mount command");
            };
            let config = MountConfig::from_sources(*args).unwrap();
            assert_eq!(
                config.s3_rustfs_ec_block_size_hint,
                Some(RustfsEcBlockSizeHint::Fixed(size))
            );
            assert_eq!(config.block_size, DEFAULT_BLOCK_SIZE);
        }
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn object_put_bench_rustfs_ec_block_size_hint_accepts_supported_sizes() {
        for size in [65_536, 262_144, 1_048_576, 4_194_304] {
            let value = size.to_string();
            let cli = Cli::try_parse_from([
                "brewfs",
                "object-put-bench",
                "--s3-bucket",
                "test-bucket",
                "--s3-rustfs-ec-block-size-hint",
                &value,
            ])
            .unwrap();
            let Command::ObjectPutBench(args) = cli.cmd else {
                panic!("expected object-put-bench command");
            };
            assert_eq!(
                args.s3_rustfs_ec_block_size_hint,
                Some(RustfsEcBlockSizeHint::Fixed(size))
            );
        }
    }

    #[test]
    fn rustfs_ec_block_size_hint_cli_rejects_unsupported_values() {
        for value in ["0", "65535", "131072", "2097152", "4194305", "-1", "bad"] {
            assert!(
                Cli::try_parse_from([
                    "brewfs",
                    "mount",
                    "/mnt/slayer",
                    "--s3-rustfs-ec-block-size-hint",
                    value,
                ])
                .is_err(),
                "mount accepted unsupported hint {value}"
            );
            assert!(
                Cli::try_parse_from([
                    "brewfs",
                    "object-put-bench",
                    "--s3-bucket",
                    "test-bucket",
                    "--s3-rustfs-ec-block-size-hint",
                    value,
                ])
                .is_err(),
                "object-put-bench accepted unsupported hint {value}"
            );
        }
    }

    fn rustfs_hint_config_file(backend: &str, size: usize) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            format!(
                "mount_point: /mnt/slayer\ndata:\n  backend: {backend}\n  s3:\n    rustfs_ec_block_size_hint: {size}\n"
            ),
        )
        .unwrap();
        file
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_rustfs_ec_block_size_hint_accepts_yaml_sizes() {
        for size in [65_536, 262_144, 1_048_576, 4_194_304] {
            let file = rustfs_hint_config_file("s3", size);
            let config =
                MountConfig::from_sources(empty_mount_args(Some(file.path().to_path_buf()), None))
                    .unwrap();
            assert_eq!(
                config.s3_rustfs_ec_block_size_hint,
                Some(RustfsEcBlockSizeHint::Fixed(size))
            );
            assert_eq!(config.block_size, DEFAULT_BLOCK_SIZE);
        }
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_rustfs_ec_block_size_hint_cli_overrides_yaml() {
        let file = rustfs_hint_config_file("s3", 4_194_304);
        let mut args = empty_mount_args(Some(file.path().to_path_buf()), None);
        args.s3_rustfs_ec_block_size_hint = Some(RustfsEcBlockSizeHint::Fixed(262_144));
        let config = MountConfig::from_sources(args).unwrap();
        assert_eq!(
            config.s3_rustfs_ec_block_size_hint,
            Some(RustfsEcBlockSizeHint::Fixed(262_144))
        );
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_rustfs_ec_block_size_hint_rejects_unsupported_yaml_and_programmatic_values() {
        for size in [0, 131_072, 2_097_152] {
            let file = rustfs_hint_config_file("s3", size);
            let error =
                MountConfig::from_sources(empty_mount_args(Some(file.path().to_path_buf()), None))
                    .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("RustFS EC block size hint must be")
            );

            let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/slayer")));
            args.data_backend = Some(DataBackendKind::S3);
            args.s3_rustfs_ec_block_size_hint = Some(RustfsEcBlockSizeHint::Fixed(size));
            assert!(MountConfig::from_sources(args).is_err());
        }
    }

    #[cfg(feature = "rustfs-ec-block-size-hint")]
    #[test]
    fn mount_rustfs_ec_block_size_hint_requires_s3_backend() {
        let cli = Cli::try_parse_from([
            "brewfs",
            "mount",
            "/mnt/slayer",
            "--s3-rustfs-ec-block-size-hint",
            "65536",
        ])
        .unwrap();
        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount command");
        };
        let error = MountConfig::from_sources(*args).unwrap_err();
        assert!(error.to_string().contains("requires data.backend=s3"));

        let file = rustfs_hint_config_file("local-fs", 65_536);
        let error =
            MountConfig::from_sources(empty_mount_args(Some(file.path().to_path_buf()), None))
                .unwrap_err();
        assert!(error.to_string().contains("requires data.backend=s3"));
    }

    #[cfg(not(feature = "rustfs-ec-block-size-hint"))]
    #[test]
    fn rustfs_ec_block_size_hint_cli_requires_compiled_feature() {
        for value in ["auto", "65536", "262144", "1048576", "4194304"] {
            for command in ["mount", "object-put-bench"] {
                let error = Cli::try_parse_from([
                    "brewfs",
                    command,
                    "--s3-rustfs-ec-block-size-hint",
                    value,
                ])
                .err()
                .expect("hint accepted without compiled feature");
                assert!(
                    error
                        .to_string()
                        .contains("feature not compiled: rustfs-ec-block-size-hint")
                );
            }
        }
    }

    #[cfg(not(feature = "rustfs-ec-block-size-hint"))]
    #[test]
    fn rustfs_ec_block_size_hint_yaml_and_sdk_args_require_compiled_feature() {
        for size in [65_536, 262_144, 1_048_576, 4_194_304] {
            let file = rustfs_hint_config_file("s3", size);
            let error =
                MountConfig::from_sources(empty_mount_args(Some(file.path().to_path_buf()), None))
                    .unwrap_err();
            assert_eq!(
                error.to_string(),
                "feature not compiled: rustfs-ec-block-size-hint"
            );
            let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/slayer")));
            args.data_backend = Some(DataBackendKind::S3);
            args.s3_rustfs_ec_block_size_hint = Some(RustfsEcBlockSizeHint::Fixed(size));
            let error = MountConfig::from_sources(args).unwrap_err();
            assert_eq!(
                error.to_string(),
                "feature not compiled: rustfs-ec-block-size-hint"
            );
        }
    }

    #[test]
    fn fuse_workers_for_scales_and_caps_parallelism() {
        for (cpus, expected) in [
            (0, 1),
            (1, 2),
            (8, 16),
            (32, 64),
            (64, 64),
            (200, 64),
            (usize::MAX, 64),
        ] {
            assert_eq!(fuse_workers_for(cpus), expected, "parallelism={cpus}");
        }
    }

    #[test]
    fn fuse_workers_from_parallelism_uses_detected_cpus() {
        let cpus = std::num::NonZeroUsize::new(8).unwrap();
        assert_eq!(fuse_workers_from_parallelism(Ok(cpus)), 16);
    }

    #[test]
    fn fuse_workers_from_parallelism_falls_back_on_error() {
        let error = std::io::Error::other("CPU parallelism unavailable");
        assert_eq!(fuse_workers_from_parallelism(Err(error)), 1);
    }

    #[test]
    fn mount_config_fuse_worker_overrides_take_precedence() {
        for workers in [0, 1, 16, 128] {
            // Perf runners translate BREWFS_FUSE_WORKERS into this YAML field.
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(
                file.path(),
                format!("mount_point: /mnt/slayer\nfuse:\n  workers: {workers}\n"),
            )
            .unwrap();
            for cli_workers in [None, Some(0), Some(1), Some(4), Some(128)] {
                let mut args = empty_mount_args(Some(file.path().to_path_buf()), None);
                args.fuse_workers = cli_workers;
                let config = MountConfig::from_sources(args).unwrap();
                assert_eq!(config.fuse_workers, cli_workers.unwrap_or(workers));
                assert_eq!(config.fuse_max_background, DEFAULT_FUSE_MAX_BACKGROUND);
            }
        }
    }

    #[test]
    fn mount_config_fuse_cache_ttl_defaults_and_overrides() {
        let config =
            MountConfig::from_sources(empty_mount_args(None, Some(PathBuf::from("/mnt/slayer"))))
                .unwrap();
        assert_eq!(config.fuse_cache_ttl_ms, 0);

        let mut workspace_args = empty_mount_args(None, Some(PathBuf::from("/mnt/workspace")));
        workspace_args.volume_format = Some(VolumeFormat::Workspace);
        workspace_args.workspace = Some(uuid::Uuid::now_v7());
        let workspace_config = MountConfig::from_sources(workspace_args).unwrap();
        assert_eq!(workspace_config.fuse_cache_ttl_ms, 1_000);

        for yaml_ttl in [None, Some(0), Some(1000), Some(u64::MAX)] {
            let file = tempfile::NamedTempFile::new().unwrap();
            let section = yaml_ttl
                .map(|ttl| format!("fuse:\n  cache_ttl_ms: {ttl}\n"))
                .unwrap_or_default();
            std::fs::write(file.path(), format!("mount_point: /mnt/slayer\n{section}")).unwrap();
            for cli_ttl in [None, Some(0), Some(7), Some(1000)] {
                let mut args = empty_mount_args(Some(file.path().to_path_buf()), None);
                args.fuse_cache_ttl_ms = cli_ttl;
                let config = MountConfig::from_sources(args).unwrap();
                assert_eq!(config.fuse_cache_ttl_ms, cli_ttl.or(yaml_ttl).unwrap_or(0));
            }
        }

        let mut explicit_workspace =
            empty_mount_args(None, Some(PathBuf::from("/mnt/workspace-explicit")));
        explicit_workspace.volume_format = Some(VolumeFormat::Workspace);
        explicit_workspace.workspace = Some(uuid::Uuid::now_v7());
        explicit_workspace.fuse_cache_ttl_ms = Some(0);
        assert_eq!(
            MountConfig::from_sources(explicit_workspace)
                .unwrap()
                .fuse_cache_ttl_ms,
            0
        );
    }

    #[test]
    fn fuse_keep_cache_is_opt_in_and_cli_overrides_yaml() {
        let defaults =
            MountConfig::from_sources(empty_mount_args(None, Some(PathBuf::from("/mnt/slayer"))))
                .unwrap();
        assert_eq!(defaults.fuse_keep_cache, None);

        for configured in [false, true] {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(
                file.path(),
                format!("mount_point: /mnt/slayer\nfuse:\n  keep_cache: {configured}\n"),
            )
            .unwrap();
            let args = empty_mount_args(Some(file.path().to_path_buf()), None);
            assert_eq!(
                MountConfig::from_sources(args).unwrap().fuse_keep_cache,
                Some(configured)
            );
            for explicit in ["false", "true"] {
                let cli = Cli::parse_from([
                    "brewfs",
                    "mount",
                    "--config",
                    file.path().to_str().unwrap(),
                    "--fuse-keep-cache",
                    explicit,
                ]);
                let Command::Mount(args) = cli.cmd else {
                    panic!("expected mount command");
                };
                assert_eq!(
                    MountConfig::from_sources(*args).unwrap().fuse_keep_cache,
                    Some(explicit == "true")
                );
            }
        }
    }

    #[test]
    fn mount_subcommand_accepts_explicit_fuse_cache_ttl() {
        for millis in ["0", "1000", "18446744073709551615"] {
            assert!(
                Cli::try_parse_from([
                    "brewfs",
                    "mount",
                    "/mnt/slayer",
                    "--fuse-cache-ttl-ms",
                    millis,
                ])
                .is_ok()
            );
        }
        for millis in ["-1", "1.5", "18446744073709551616"] {
            assert!(
                Cli::try_parse_from([
                    "brewfs",
                    "mount",
                    "/mnt/slayer",
                    "--fuse-cache-ttl-ms",
                    millis,
                ])
                .is_err()
            );
        }
    }

    #[test]
    fn entity_mount_rejects_kernel_data_cache_opt_in() {
        let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/entity")));
        args.volume_format = Some(VolumeFormat::EntityWorkspace);
        args.workspace = Some(uuid::Uuid::from_u128(77));
        args.fuse_keep_cache = Some(true);
        let error = MountConfig::from_sources(args).unwrap_err().to_string();
        assert!(error.contains("fuse.keep_cache is unsupported"), "{error}");
    }

    #[test]
    fn mount_subcommand_parses_fuse_worker_args() {
        let cli = Cli::parse_from([
            "brewfs",
            "mount",
            "/mnt/slayer",
            "--fuse-workers",
            "4",
            "--fuse-max-background",
            "64",
        ]);

        match cli.cmd {
            Command::Mount(args) => {
                assert_eq!(args.mount_point, Some(PathBuf::from("/mnt/slayer")));
                assert_eq!(args.fuse_workers, Some(4));
                assert_eq!(args.fuse_max_background, Some(64));
            }
            other => panic!("expected mount command, got {other:?}"),
        }
    }

    #[test]
    fn version_output_includes_build_commit() {
        let mut cmd = Cli::command();
        let err = cmd
            .try_get_matches_from_mut(["brewfs", "--version"])
            .expect_err("--version should exit through clap DisplayVersion");
        assert_eq!(err.kind(), ErrorKind::DisplayVersion);

        let version = err.to_string();
        assert!(
            version.starts_with(&format!("brewfs {}\n", env!("CARGO_PKG_VERSION"))),
            "version output should start with package version, got: {version}"
        );

        assert!(
            version.contains("commit:"),
            "version output should include git commit metadata, got: {version}"
        );
        assert!(
            version.contains(env!("BREWFS_GIT_COMMIT")),
            "version output should include concrete git commit, got: {version}"
        );
    }

    #[test]
    fn mount_config_defaults_scale_fuse_workers_with_available_parallelism() {
        let config = MountConfig::from_sources(MountArgs {
            config: None,
            volume_format: None,
            workspace: None,
            experimental_entity_mount: false,
            entity_volume_id: None,
            entity_native_source: None,
            entity_native_manifest_key: None,
            entity_recover_uploads: false,
            entity_read_cache_bytes: None,
            packed_manifest_key: None,
            packed_cache: None,
            packed_cache_bytes: None,
            workspace_namespace: None,
            workspace_operator_managed: false,
            workspace_untouched_upper_fast_path: None,
            workspace_packed_untouched_tracker: None,
            workspace_packed_untouched_paths: None,
            mount_mode: None,
            mount_point: Some(PathBuf::from("/mnt/slayer")),
            data_backend: None,
            data_dir: None,
            s3_bucket: None,
            read_fetch_policy: None,
            range_prefetch_working_set_factor: None,
            s3_endpoint: None,
            s3_region: None,
            s3_part_size: None,
            s3_max_concurrency: None,
            s3_force_path_style: None,
            s3_disable_payload_checksum: None,
            s3_rustfs_ec_block_size_hint: None,
            meta_backend: None,
            meta_url: None,
            meta_etcd_urls: None,
            meta_tikv_pd_endpoints: None,
            meta_tikv_namespace: None,
            chunk_size: None,
            block_size: None,
            fuse_workers: None,
            fuse_max_background: None,
            fuse_cache_ttl_ms: None,
            fuse_keep_cache: None,
            privileged: false,
        })
        .unwrap();

        let parallelism = std::thread::available_parallelism();
        let expected_workers = parallelism
            .as_ref()
            .map(|cpus| cpus.get().saturating_mul(2).clamp(1, 64))
            .unwrap_or(1);
        eprintln!(
            "available_parallelism={parallelism:?}, fuse_workers={}",
            config.fuse_workers
        );
        assert_eq!(config.fuse_workers, expected_workers);
        assert_eq!(config.fuse_max_background, DEFAULT_FUSE_MAX_BACKGROUND);
        assert_eq!(config.volume_format, VolumeFormat::Flat);
        assert!(config.workspace.is_none());
    }

    #[test]
    fn default_cli_surface_does_not_expose_workspace_commands() {
        let help = Cli::command().render_long_help().to_string();

        #[cfg(not(feature = "workspace"))]
        assert!(!help.contains("workspace"));
        #[cfg(feature = "workspace")]
        assert!(help.contains("workspace"));
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn workspace_mount_flags_are_feature_gated_and_parse() {
        let id = uuid::Uuid::from_u128(77);
        let cli = Cli::parse_from([
            "brewfs",
            "mount",
            "/mnt/workspace",
            "--volume-format",
            "workspace",
            "--workspace",
            &id.to_string(),
        ]);
        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount command");
        };
        assert_eq!(args.volume_format, Some(VolumeFormat::Workspace));
        assert_eq!(args.workspace, Some(id));
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn workspace_untouched_path_options_parse_from_cli_and_yaml() {
        let id = uuid::Uuid::from_u128(88);
        let cli = Cli::parse_from([
            "brewfs",
            "mount",
            "/mnt/workspace",
            "--volume-format",
            "workspace",
            "--workspace",
            &id.to_string(),
            "--workspace-untouched-upper-fast-path",
            "true",
            "--workspace-packed-untouched-tracker",
            "false",
            "--workspace-packed-untouched-paths",
            "/dataset,/readonly",
        ]);
        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount command");
        };
        let cfg = MountConfig::from_sources(*args).unwrap();
        assert_eq!(cfg.workspace_untouched_upper_fast_path, Some(true));
        assert_eq!(cfg.workspace_packed_untouched_tracker, Some(false));
        assert_eq!(
            cfg.workspace_packed_untouched_paths,
            Some(vec!["/dataset".to_string(), "/readonly".to_string()])
        );
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn mount_mode_defaults_to_exclusive_and_accepts_shared_flag_and_yaml() {
        let cli_default = Cli::parse_from(["brewfs", "mount", "/mnt/default"]);
        let Command::Mount(args_default) = cli_default.cmd else {
            panic!("expected mount command");
        };
        let cfg_default = MountConfig::from_sources(*args_default).unwrap();
        assert_eq!(
            cfg_default.mount_mode,
            crate::workspace::model::MountMode::Exclusive
        );

        let cli_shared =
            Cli::parse_from(["brewfs", "mount", "--mount-mode", "shared", "/mnt/shared"]);
        let Command::Mount(args_shared) = cli_shared.cmd else {
            panic!("expected mount command");
        };
        let cfg_shared = MountConfig::from_sources(*args_shared).unwrap();
        assert_eq!(
            cfg_shared.mount_mode,
            crate::workspace::model::MountMode::Shared
        );

        let temp = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            temp.path(),
            "mount_point: /mnt/yaml-shared\nmount_mode: shared\n",
        )
        .unwrap();
        let cli_yaml =
            Cli::parse_from(["brewfs", "mount", "--config", temp.path().to_str().unwrap()]);
        let Command::Mount(args_yaml) = cli_yaml.cmd else {
            panic!("expected mount command");
        };
        let cfg_yaml = MountConfig::from_sources(*args_yaml).unwrap();
        assert_eq!(
            cfg_yaml.mount_mode,
            crate::workspace::model::MountMode::Shared
        );
    }

    #[test]
    fn mount_config_defaults_raise_s3_concurrency() {
        let config = MountConfig::from_sources(MountArgs {
            config: None,
            volume_format: None,
            workspace: None,
            experimental_entity_mount: false,
            entity_volume_id: None,
            entity_native_source: None,
            entity_native_manifest_key: None,
            entity_recover_uploads: false,
            entity_read_cache_bytes: None,
            packed_manifest_key: None,
            packed_cache: None,
            packed_cache_bytes: None,
            workspace_namespace: None,
            workspace_operator_managed: false,
            workspace_untouched_upper_fast_path: None,
            workspace_packed_untouched_tracker: None,
            workspace_packed_untouched_paths: None,
            mount_mode: None,
            mount_point: Some(PathBuf::from("/mnt/slayer")),
            data_backend: None,
            data_dir: None,
            s3_bucket: None,
            read_fetch_policy: None,
            range_prefetch_working_set_factor: None,
            s3_endpoint: None,
            s3_region: None,
            s3_part_size: None,
            s3_max_concurrency: None,
            s3_force_path_style: None,
            s3_disable_payload_checksum: None,
            s3_rustfs_ec_block_size_hint: None,
            meta_backend: None,
            meta_url: None,
            meta_etcd_urls: None,
            meta_tikv_pd_endpoints: None,
            meta_tikv_namespace: None,
            chunk_size: None,
            block_size: None,
            fuse_workers: None,
            fuse_max_background: None,
            fuse_cache_ttl_ms: None,
            fuse_keep_cache: None,
            privileged: false,
        })
        .unwrap();

        assert_eq!(config.s3_max_concurrency, DEFAULT_S3_MAX_CONCURRENCY);
        assert_eq!(config.s3_max_concurrency, 32);
    }

    #[test]
    fn legacy_config_defaults_flat_but_workspace_marker_is_parseable() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-workspace-format-config-{}-{}.yaml",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::write(
            &path,
            "mount_point: /mnt/workspace\nvolume_format: workspace\nworkspace: 00000000-0000-0000-0000-000000000077\n",
        )
        .unwrap();
        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(config.volume_format, VolumeFormat::Workspace);
        assert_eq!(config.workspace, Some(uuid::Uuid::from_u128(0x77)));
    }

    #[test]
    fn workspace_operator_managed_mode_is_opt_in() {
        let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/workspace")));
        assert!(
            !MountConfig::from_sources(args.clone())
                .unwrap()
                .workspace_operator_managed
        );

        args.workspace_operator_managed = true;
        assert!(
            MountConfig::from_sources(args)
                .unwrap()
                .workspace_operator_managed
        );
    }

    #[test]
    fn workspace_id_selects_workspace_format_and_rejects_explicit_flat_format() {
        let workspace = uuid::Uuid::from_u128(88);
        let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/workspace")));
        args.workspace = Some(workspace);
        let config = MountConfig::from_sources(args.clone()).unwrap();
        assert_eq!(config.volume_format, VolumeFormat::Workspace);
        assert_eq!(config.workspace, Some(workspace));

        args.volume_format = Some(VolumeFormat::Flat);
        assert!(
            MountConfig::from_sources(args)
                .unwrap_err()
                .to_string()
                .contains("workspace id cannot be used")
        );
    }

    #[test]
    fn retired_versioned_formats_are_rejected_before_backend_access() {
        for format in [
            "flat-v1",
            "workspace-v1",
            "packed-metadata-v1",
            "packed-metadata-v2",
            "packed-metadata-v3",
        ] {
            assert!(
                Cli::try_parse_from(["brewfs", "mount", "/mnt/old", "--volume-format", format])
                    .is_err(),
                "{format}"
            );
            for selector in [
                format!("volume_format: {format}\n"),
                format!("volume:\n  format: {format}\n"),
            ] {
                let yaml = tempfile::NamedTempFile::new().unwrap();
                std::fs::write(yaml.path(), format!("mount_point: /mnt/old\n{selector}")).unwrap();
                let error =
                    MountConfig::from_sources(empty_mount_args(Some(yaml.path().to_owned()), None))
                        .unwrap_err();
                let error = format!("{error:#}");
                assert!(error.contains(format), "{error}");
            }
        }
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn packed_metadata_snapshot_mount_remains_supported_from_cli_and_yaml() {
        let cli = Cli::parse_from([
            "brewfs",
            "mount",
            "/mnt/packed",
            "--volume-format",
            "packed-snapshot",
            "--packed-manifest-key",
            "snapshots/manifest",
        ]);
        let Command::Mount(args) = cli.cmd else {
            panic!("expected mount command");
        };
        let config = MountConfig::from_sources(*args).unwrap();
        assert_eq!(config.volume_format, VolumeFormat::PackedSnapshot);
        assert_eq!(
            config.packed_manifest_key.as_deref(),
            Some("snapshots/manifest")
        );
        assert!(config.workspace.is_none());

        let yaml = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            yaml.path(),
            "mount_point: /mnt/packed\nvolume:\n  format: packed-snapshot\npacked_manifest_key: snapshots/manifest\nfuse:\n  cache_ttl_ms: 0\n  keep_cache: false\n",
        )
        .unwrap();
        let config =
            MountConfig::from_sources(empty_mount_args(Some(yaml.path().to_owned()), None))
                .unwrap();
        assert_eq!(config.volume_format, VolumeFormat::PackedSnapshot);
        assert_eq!(config.fuse_cache_ttl_ms, 0);
        assert_eq!(config.fuse_keep_cache, Some(false));
        let mut args = empty_mount_args(Some(yaml.path().to_owned()), None);
        args.packed_cache = Some(PackedCacheMode::Off);
        args.packed_cache_bytes = Some(4096);
        let explicit = MountConfig::from_sources(args).unwrap();
        assert!(!explicit.cache.packed_cache_enabled);
        assert_eq!(explicit.cache.packed_cache_bytes, 4096);
        assert_eq!(
            config.packed_manifest_key.as_deref(),
            Some("snapshots/manifest")
        );
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn experimental_entity_mount_requires_explicit_fresh_inputs() {
        let mut args = empty_mount_args(None, Some("/unused-entity".into()));
        assert!(
            !MountConfig::from_sources(args.clone())
                .unwrap()
                .experimental_entity_mount
        );
        args.experimental_entity_mount = true;
        assert!(
            MountConfig::from_sources(args.clone())
                .unwrap_err()
                .to_string()
                .contains("volume_format")
        );
        args.volume_format = Some(VolumeFormat::EntityWorkspace);
        args.workspace = Some(uuid::Uuid::new_v4());
        assert!(
            MountConfig::from_sources(args.clone())
                .unwrap_err()
                .to_string()
                .contains("--entity-volume-id")
        );
        args.entity_volume_id = Some(uuid::Uuid::new_v4());
        args.packed_manifest_key = Some("standalone/manifest".into());
        assert!(
            MountConfig::from_sources(args.clone())
                .unwrap_err()
                .to_string()
                .contains("Redis or TiKV metadata and S3")
        );
        args.meta_backend = Some(MetaBackendKind::Redis);
        args.data_backend = Some(DataBackendKind::S3);
        args.s3_bucket = Some("isolated-experiment".into());
        assert!(
            MountConfig::from_sources(args)
                .unwrap()
                .experimental_entity_mount
        );
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn entity_tikv_is_explicit_and_keeps_synchronous_upload_default() {
        let mut args = empty_mount_args(None, Some("/unused-entity-tikv".into()));
        args.experimental_entity_mount = true;
        args.volume_format = Some(VolumeFormat::EntityWorkspace);
        args.workspace = Some(uuid::Uuid::new_v4());
        args.entity_volume_id = Some(uuid::Uuid::new_v4());
        args.meta_backend = Some(MetaBackendKind::TiKv);
        args.meta_tikv_pd_endpoints = Some(vec!["127.0.0.1:2379".into()]);
        args.data_backend = Some(DataBackendKind::S3);
        args.s3_bucket = Some("isolated-entity".into());
        args.packed_manifest_key = Some("standalone/manifest".into());
        for native in [false, true] {
            if native {
                args.packed_manifest_key = None;
                args.entity_native_source = Some("/private-frozen-source".into());
            }
            let config = MountConfig::from_sources(args.clone()).unwrap();
            assert_eq!(
                config.cache.writeback_mode,
                WriteBackMode::UploadBeforeCommit
            );
            assert!(matches!(config.meta_backend, MetaBackendKind::TiKv));
            assert_eq!(config.meta_tikv_pd_endpoints, ["127.0.0.1:2379"]);
        }
        args.experimental_entity_mount = false;
        assert!(MountConfig::from_sources(args).is_err());
    }

    #[test]
    fn entity_payload_cache_defaults_are_scoped_and_preserve_sync() {
        let mut args = empty_mount_args(None, Some("/unused-cache".into()));
        assert_eq!(
            MountConfig::from_sources(args.clone())
                .unwrap()
                .entity_read_cache_bytes,
            0
        );
        args.entity_read_cache_bytes = Some(512 << 20);
        assert!(MountConfig::from_sources(args.clone()).is_err());
        args.volume_format = Some(VolumeFormat::EntityWorkspace);
        args.workspace = Some(uuid::Uuid::new_v4());
        args.entity_volume_id = Some(uuid::Uuid::new_v4());
        args.meta_backend = Some(MetaBackendKind::TiKv);
        args.meta_tikv_pd_endpoints = Some(vec!["127.0.0.1:2379".into()]);
        args.data_backend = Some(DataBackendKind::S3);
        args.s3_bucket = Some("isolated-entity".into());
        args.packed_manifest_key = Some("immutable/manifest".into());
        assert!(MountConfig::from_sources(args.clone()).is_err());
        args.experimental_entity_mount = true;
        args.entity_read_cache_bytes = None;
        let config = MountConfig::from_sources(args.clone()).unwrap();
        assert_eq!(config.entity_read_cache_bytes, 512 << 20);
        assert_eq!(
            config.cache.writeback_mode,
            WriteBackMode::UploadBeforeCommit
        );
        for capacity in [0, 8 << 20] {
            args.entity_read_cache_bytes = Some(capacity);
            let config = MountConfig::from_sources(args.clone()).unwrap();
            assert_eq!(config.entity_read_cache_bytes, capacity);
            assert_eq!(
                config.cache.writeback_mode,
                WriteBackMode::UploadBeforeCommit
            );
        }
        args.entity_recover_uploads = true;
        assert!(MountConfig::from_sources(args.clone()).is_err());
        args.entity_read_cache_bytes = None;
        assert_eq!(
            MountConfig::from_sources(args.clone())
                .unwrap()
                .entity_read_cache_bytes,
            0
        );
        args.entity_recover_uploads = false;
        args.packed_manifest_key = None;
        args.entity_native_source = Some("/private-source".into());
        assert_eq!(
            MountConfig::from_sources(args.clone())
                .unwrap()
                .entity_read_cache_bytes,
            0
        );
        args.entity_read_cache_bytes = Some(512 << 20);
        assert!(MountConfig::from_sources(args).is_err());
    }

    #[cfg(feature = "workspace")]
    #[test]
    fn entity_lower_selection_and_durable_writeback_are_explicit() {
        let mut args = empty_mount_args(None, Some("/unused-entity".into()));
        args.experimental_entity_mount = true;
        args.volume_format = Some(VolumeFormat::EntityWorkspace);
        args.workspace = Some(uuid::Uuid::new_v4());
        args.entity_volume_id = Some(uuid::Uuid::new_v4());
        args.meta_backend = Some(MetaBackendKind::Redis);
        args.data_backend = Some(DataBackendKind::S3);
        args.s3_bucket = Some("isolated-entity".into());
        args.entity_native_source = Some("/private-frozen-source".into());
        assert_eq!(
            MountConfig::from_sources(args.clone())
                .unwrap()
                .cache
                .writeback_mode,
            WriteBackMode::UploadBeforeCommit
        );
        args.packed_manifest_key = Some("manifest".into());
        assert!(MountConfig::from_sources(args.clone()).is_err());
        args.packed_manifest_key = None;
        let directory = tempfile::tempdir().unwrap();
        let config = directory.path().join("entity.yaml");
        std::fs::write(&config, "cache:\n  writeback_mode: commit_before_upload\n").unwrap();
        args.config = Some(config.clone());
        assert_eq!(
            MountConfig::from_sources(args.clone())
                .unwrap()
                .cache
                .writeback_mode,
            WriteBackMode::CommitBeforeUpload
        );
        std::fs::write(
            &config,
            "cache:\n  writeback_mode: commit_before_upload\n  writeback_persist_sync: false\n",
        )
        .unwrap();
        assert!(
            MountConfig::from_sources(args.clone())
                .unwrap_err()
                .to_string()
                .contains("durable staging")
        );
        args.config = None;
        args.entity_native_source = None;
        args.entity_recover_uploads = true;
        assert!(MountConfig::from_sources(args).is_ok());
    }

    #[test]
    fn mount_config_parses_tikv_meta_section() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-tikv-meta-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
meta:
  backend: tikv
  tikv:
    pd_endpoints:
      - 127.0.0.1:2379
      - 127.0.0.1:2380
    namespace: tenant-a
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert!(matches!(config.meta_backend, MetaBackendKind::TiKv));
        assert_eq!(
            config.meta_tikv_pd_endpoints,
            vec!["127.0.0.1:2379", "127.0.0.1:2380"]
        );
        assert_eq!(config.meta_tikv_namespace, "tenant-a");
    }

    #[test]
    fn mount_config_parses_write_open_cache_opt_in() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-write-open-cache-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
meta:
  open_file_cache_ttl_ms: 1000
  open_file_cache_capacity: 65536
  read_plan_cache_max_weight: 32768
  allow_write_open_cache: true
  slice_version_check_interval_ms: 250
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(config.meta_open_file_cache_ttl_ms, Some(1000));
        assert_eq!(config.meta_open_file_cache_capacity, Some(65536));
        assert_eq!(config.meta_read_plan_cache_max_weight, Some(32768));
        assert!(config.meta_allow_write_open_cache);
        assert_eq!(config.meta_slice_version_check_interval_ms, Some(250));
    }

    #[test]
    fn mount_config_rejects_zero_read_plan_cache_weight() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-read-plan-cache-config-{}-{}",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::write(
            &path,
            "mount_point: /mnt/slayer\nmeta:\n  read_plan_cache_max_weight: 0\n",
        )
        .unwrap();

        let error = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None))
            .expect_err("zero read-plan cache weight should be rejected");
        let _ = std::fs::remove_file(path);

        assert!(
            error
                .to_string()
                .contains("meta.read_plan_cache_max_weight must be greater than 0")
        );
    }

    #[test]
    fn mount_config_parses_cache_section() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-cache-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
cache:
  root: /tmp/slayer-cache
  read_memory_bytes: 1048576
  read_ssd_bytes: 2097152
  write_memory_bytes: 3145728
  write_ssd_bytes: 4194304
  dirty_slice_target_size: 524288
  dirty_slice_max_age_ms: 250
  upload_concurrency: 7
  prefetch_enabled: false
  prefetch_max_bytes: 8388608
  prefetch_concurrency: 7
  range_background_prefetch: false
  populate_write_cache_after_upload: true
  persist_write_cache_after_upload: true
  memory_budget_bytes: 9437184
  compression: zstd
  zstd_level: 5
  verify_cache_checksum: none
  writeback_mode: upload_before_commit
  writeback_persist_sync: false
  writeback_require_stage_before_commit: false
  writeback_recent_pending_soft_bytes: 1073741824
  writeback_recent_pending_hard_bytes: 2147483648
  bandwidth:
    upload_limit_mibps: 10
    download_limit_mibps: 20
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(config.cache.cache_root, PathBuf::from("/tmp/slayer-cache"));
        assert_eq!(config.cache.read_memory_bytes, 1048576);
        assert_eq!(config.cache.read_ssd_bytes, 2097152);
        assert_eq!(config.cache.write_memory_bytes, 3145728);
        assert_eq!(config.cache.write_ssd_bytes, 4194304);
        assert_eq!(config.cache.dirty_slice_target_size, 524288);
        assert_eq!(config.cache.dirty_slice_max_age_ms, 250);
        assert_eq!(config.cache.upload_concurrency, 7);
        assert!(!config.cache.prefetch_enabled);
        assert_eq!(config.cache.prefetch_max_bytes, 8388608);
        assert_eq!(config.cache.prefetch_concurrency, 7);
        assert!(!config.cache.range_background_prefetch);
        assert!(config.cache.populate_write_cache_after_upload);
        assert!(config.cache.persist_write_cache_after_upload);
        assert_eq!(config.cache.memory_budget_bytes, 9437184);
        assert_eq!(config.cache.compression, Compression::Zstd(5));
        assert_eq!(config.cache.verify_cache_checksum, CacheIntegrityMode::None);
        assert_eq!(
            config.cache.writeback_mode,
            WriteBackMode::UploadBeforeCommit
        );
        assert!(!config.cache.writeback_persist_sync);
        assert!(!config.cache.writeback_require_stage_before_commit);
        assert_eq!(config.cache.writeback_recent_pending_soft_bytes, 1073741824);
        assert_eq!(config.cache.writeback_recent_pending_hard_bytes, 2147483648);
        assert_eq!(config.cache.bandwidth.upload_limit_mibps, Some(10));
        assert_eq!(config.cache.bandwidth.download_limit_mibps, Some(20));
    }

    #[test]
    fn mount_config_parses_compact_section() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-compact-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
compact:
  min_slice_count: 7
  min_fragment_ratio: 0.25
  async_threshold: 64
  sync_threshold: 128
  interval:
    secs: 2
    nanos: 0
  max_chunks_per_run: 32
  max_concurrent_tasks: 3
  light_enabled: true
  light_threshold: 3
  heavy_enabled: false
  heavy_fragment_threshold: 0.4
  heavy_slice_threshold: 48
  heavy_force_fragment_threshold: 0.8
  lock_ttl:
    async_ttl_secs: 4
    sync_ttl_secs: 12
    ttl_per_slice_ms: 25
    min_ttl_secs: 3
    max_ttl_secs: 60
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(config.compact.min_slice_count, 7);
        assert_eq!(config.compact.min_fragment_ratio, 0.25);
        assert_eq!(config.compact.async_threshold, 64);
        assert_eq!(config.compact.sync_threshold, 128);
        assert_eq!(config.compact.interval, std::time::Duration::from_secs(2));
        assert_eq!(config.compact.max_chunks_per_run, 32);
        assert_eq!(config.compact.max_concurrent_tasks, 3);
        assert!(config.compact.light_enabled);
        assert_eq!(config.compact.light_threshold, 3);
        assert!(!config.compact.heavy_enabled);
        assert_eq!(config.compact.heavy_fragment_threshold, 0.4);
        assert_eq!(config.compact.heavy_slice_threshold, 48);
        assert_eq!(config.compact.heavy_force_fragment_threshold, 0.8);
        assert_eq!(config.compact.lock_ttl.async_ttl_secs, 4);
        assert_eq!(config.compact.lock_ttl.sync_ttl_secs, 12);
        assert_eq!(config.compact.lock_ttl.ttl_per_slice_ms, 25);
        assert_eq!(config.compact.lock_ttl.min_ttl_secs, 3);
        assert_eq!(config.compact.lock_ttl.max_ttl_secs, 60);
    }

    #[test]
    fn mount_config_parses_partial_compact_section_with_defaults() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-partial-compact-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
compact:
  interval:
    secs: 2
    nanos: 0
  async_threshold: 64
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert_eq!(config.compact.interval, std::time::Duration::from_secs(2));
        assert_eq!(config.compact.async_threshold, 64);
        assert_eq!(
            config.compact.min_slice_count,
            CompactConfig::default().min_slice_count
        );
        assert_eq!(
            config.compact.sync_threshold,
            CompactConfig::default().sync_threshold
        );
        assert_eq!(
            config.compact.lock_ttl.async_ttl_secs,
            CompactConfig::default().lock_ttl.async_ttl_secs
        );
    }

    #[test]
    fn parse_compression_rejects_unknown_values() {
        assert!(parse_compression("gzip", None).is_err());
    }

    #[test]
    fn mount_config_parses_s3_writeback_mode() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-writeback-config-{}-{}.yaml",
            std::process::id(),
            "parse"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
data:
  backend: s3
cache:
  writeback_mode: commit_before_upload
"#,
        )
        .unwrap();

        let config = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap();
        let _ = std::fs::remove_file(path);

        assert!(matches!(config.data_backend, DataBackendKind::S3));
        assert_eq!(
            config.cache.writeback_mode,
            WriteBackMode::CommitBeforeUpload
        );
    }

    #[test]
    fn mount_config_rejects_commit_before_upload_for_localfs() {
        let path = std::env::temp_dir().join(format!(
            "brewfs-writeback-config-{}-{}.yaml",
            std::process::id(),
            "reject"
        ));
        std::fs::write(
            &path,
            r#"
mount_point: /mnt/slayer
cache:
  writeback_mode: commit_before_upload
"#,
        )
        .unwrap();

        let err = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None))
            .expect_err("commit-before-upload should require s3");
        let _ = std::fs::remove_file(path);

        assert!(err.to_string().contains("requires data.backend=s3"));
    }

    #[test]
    fn flat_cache_scope_is_stable_across_credential_rotation() {
        let data_dir = std::env::temp_dir().join("brewfs-flat-cache-scope-data");
        let mut first = empty_mount_args(None, Some(PathBuf::from("/mnt/first")));
        first.data_backend = Some(DataBackendKind::S3);
        first.s3_bucket = Some("volume-bucket".to_string());
        first.s3_region = Some("us-test-1".to_string());
        first.s3_endpoint =
            Some("https://alice:old-secret@objects.example.test?token=old".to_string());
        first.meta_url = Some(
            "postgres://alice:old-secret@metadata.example.test/brewfs?password=old".to_string(),
        );
        first.data_dir = Some(data_dir.clone());

        let mut second = first.clone();
        second.s3_endpoint =
            Some("https://bob:new-secret@objects.example.test?token=new".to_string());
        second.meta_url =
            Some("postgres://bob:new-secret@metadata.example.test/brewfs?password=new".to_string());

        let first = MountConfig::from_sources(first).unwrap();
        let second = MountConfig::from_sources(second).unwrap();
        assert_eq!(
            first.flat_volume_cache_scope().unwrap(),
            second.flat_volume_cache_scope().unwrap()
        );
    }

    #[test]
    fn flat_cache_scope_changes_with_either_volume_identity() {
        let mut base = empty_mount_args(None, Some(PathBuf::from("/mnt/base")));
        base.data_dir = Some(PathBuf::from("/var/lib/brewfs/objects-a"));
        base.meta_url = Some("postgres://metadata.example.test/volume-a".to_string());

        let mut other_metadata = base.clone();
        other_metadata.meta_url = Some("postgres://metadata.example.test/volume-b".to_string());
        let mut other_objects = base.clone();
        other_objects.data_dir = Some(PathBuf::from("/var/lib/brewfs/objects-b"));

        let base = MountConfig::from_sources(base).unwrap();
        let other_metadata = MountConfig::from_sources(other_metadata).unwrap();
        let other_objects = MountConfig::from_sources(other_objects).unwrap();
        let base_scope = base.flat_volume_cache_scope().unwrap();

        assert_ne!(
            base_scope,
            other_metadata.flat_volume_cache_scope().unwrap()
        );
        assert_ne!(base_scope, other_objects.flat_volume_cache_scope().unwrap());
    }

    #[test]
    fn flat_cache_scope_preserves_non_secret_metadata_query_identity() {
        let mut first = empty_mount_args(None, Some(PathBuf::from("/mnt/first")));
        first.data_dir = Some(PathBuf::from("/var/lib/brewfs/objects"));
        first.meta_url = Some(
            "postgres://metadata.example.test/brewfs?options=-csearch_path%3Dvolume_a&password=old"
                .to_string(),
        );

        let mut second = first.clone();
        second.meta_url = Some(
            "postgres://metadata.example.test/brewfs?password=new&options=-csearch_path%3Dvolume_b"
                .to_string(),
        );
        let mut reordered = first.clone();
        reordered.meta_url = Some(
            "postgres://metadata.example.test/brewfs?password=rotated&options=-csearch_path%3Dvolume_a"
                .to_string(),
        );

        let first = MountConfig::from_sources(first).unwrap();
        let second = MountConfig::from_sources(second).unwrap();
        let reordered = MountConfig::from_sources(reordered).unwrap();
        assert_eq!(
            first.flat_volume_cache_scope().unwrap(),
            reordered.flat_volume_cache_scope().unwrap()
        );
        assert_ne!(
            first.flat_volume_cache_scope().unwrap(),
            second.flat_volume_cache_scope().unwrap()
        );
    }

    #[test]
    fn implicit_s3_endpoint_never_reuses_persistent_cache_scope() {
        let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/first")));
        args.data_backend = Some(DataBackendKind::S3);
        args.s3_bucket = Some("volume-bucket".to_string());
        args.s3_region = Some("us-test-1".to_string());
        args.meta_url = Some("postgres://metadata.example.test/brewfs".to_string());

        let first = MountConfig::from_sources(args).unwrap();
        let second = first.clone();
        assert_ne!(
            first.flat_volume_cache_scope().unwrap(),
            second.flat_volume_cache_scope().unwrap()
        );
    }

    #[test]
    fn in_memory_metadata_never_reuses_persistent_cache_scope() {
        let first =
            MountConfig::from_sources(empty_mount_args(None, Some(PathBuf::from("/mnt/first"))))
                .unwrap();
        let second = first.clone();

        assert_ne!(
            first.flat_volume_cache_scope().unwrap(),
            second.flat_volume_cache_scope().unwrap()
        );
    }

    #[test]
    fn sqlite_file_memory_metadata_never_reuses_persistent_cache_scope() {
        let mut args = empty_mount_args(None, Some(PathBuf::from("/mnt/first")));
        args.meta_url = Some("sqlite:file::memory:?cache=shared".to_string());

        let first = MountConfig::from_sources(args).unwrap();
        let second = first.clone();
        assert_ne!(
            first.flat_volume_cache_scope().unwrap(),
            second.flat_volume_cache_scope().unwrap()
        );
    }

    #[test]
    fn parse_writeback_mode_accepts_aliases() {
        assert_eq!(
            parse_writeback_mode("upload-first").unwrap(),
            WriteBackMode::UploadBeforeCommit
        );
        assert_eq!(
            parse_writeback_mode("s3_writeback").unwrap(),
            WriteBackMode::CommitBeforeUpload
        );
        assert!(parse_writeback_mode("fastest").is_err());
    }

    const NATIVE_P1_CONFIG: &str = r#"
volume:
  format: native-workspace
  schema_version: 2
  native_control_version: 2
  chunk_size: 67108864
  block_size: 4194304
native_base:
  release_profile: p1-retained-trial
  format_version: 3
  namespace_mode: kv
  packing:
    payload_format: native-block
    pack_target_bytes: 134217728
    codec: none
    multipart_part_target_bytes: 16777216
    retention_grouping: required
  reader:
    capture_protocol: single-writer-bounded-capture
    ordered_inode_commits: true
    capture_deadline_ms: 5000
    capture_max_retries: 3
    max_read_capture_bytes: 16777216
    max_plan_segments: 65536
    max_plan_bytes: 8388608
    demand_get_concurrency: 16
    request_deadline_ms: 30000
    inflight_encoded_bytes: 134217728
    inflight_decoded_bytes: 268435456
    physical_coalescing: false
    exact_range_response_required: true
  cache:
    scope: per-mount
    shared_service: false
    metadata_ram_bytes: 134217728
    decoded_data_bytes: 268435456
    encoded_disk_bytes: 4294967296
    trust_domain_isolation: true
  prefetch:
    enabled: false
    get_concurrency: 0
    metadata_only_ops_fetch_data: false
  commit:
    max_receipts: 128
    max_payload_bytes: 1048576
  durability:
    write_mode: upload-before-commit
    remote_verification: exact-readback
    require_atomic_create_only: true
    coordinator_profile: test-profile
  retention:
    published: forever
    published_gc: false
    read_retention_leases: false
    promotion: exact-object-retain-batches
    private_write_domain: workspace-lifetime
  cleanup:
    mode: disabled
    closed_private_domains_only: true
    require_close_certificate: true
    backend_mode: unversioned-only
    allow_legacy_slice_gc: false
    unknown_upload_policy: quarantine
    count_delete_markers_as_freed_bytes: false
  repack:
    automatic: false
    reclaim_published: false
    require_explicit_extra_bytes_budget: true
  limits:
    namespace_hard_bytes: 68719476736
    private_domain_soft_bytes: 8589934592
    private_domain_hard_bytes: 17179869184
    completion_reserve_bytes: 536870912
    on_hard_limit: reject-new-admissions-not-accepted-drain
"#;

    const NATIVE_PREFIX: &str = "mount_point: /mnt/native\nworkspace: 00000000-0000-0000-0000-000000000077\nmeta:\n  backend: redis";

    fn native_mount_config(prefix: &str) -> anyhow::Result<MountConfig> {
        mount_config_from_yaml(&format!("{prefix}\n{NATIVE_P1_CONFIG}"))
    }

    /// Parse a mount config whose native_base block is `native_block`, so a
    /// test can mutate exactly one shipped field and assert the gate refuses it.
    fn native_mount_config_from(native_block: &str) -> anyhow::Result<MountConfig> {
        mount_config_from_yaml(&format!("{NATIVE_PREFIX}\n{native_block}"))
    }

    fn mount_config_from_yaml(yaml: &str) -> anyhow::Result<MountConfig> {
        let path = std::env::temp_dir().join(format!(
            "brewfs-native-mount-config-{}-{}.yaml",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::write(&path, yaml).unwrap();
        let result = MountConfig::from_sources(empty_mount_args(Some(path.clone()), None));
        let _ = std::fs::remove_file(path);
        result
    }

    #[test]
    fn native_volume_requires_explicit_workspace_and_transactional_control_backend() {
        let missing_workspace =
            native_mount_config("mount_point: /mnt/native\nmeta:\n  backend: redis").unwrap_err();
        assert!(
            missing_workspace
                .to_string()
                .contains("workspace id is required")
        );

        let unsupported_backend = native_mount_config(
            "mount_point: /mnt/native\nworkspace: 00000000-0000-0000-0000-000000000077",
        )
        .unwrap_err();
        assert!(
            unsupported_backend
                .to_string()
                .contains("requires meta.backend=redis or tikv")
        );

        let config = native_mount_config(
            "mount_point: /mnt/native\nworkspace: 00000000-0000-0000-0000-000000000077\nmeta:\n  backend: redis",
        )
        .unwrap();
        assert_eq!(config.volume_format, VolumeFormat::NativeWorkspace);
        assert!(matches!(config.meta_backend, MetaBackendKind::Redis));
    }

    #[test]
    fn native_volume_rejects_commit_before_upload_even_for_s3() {
        let error = native_mount_config(
            "mount_point: /mnt/native\nworkspace: 00000000-0000-0000-0000-000000000077\ndata:\n  backend: s3\nmeta:\n  backend: redis\ncache:\n  writeback_mode: commit_before_upload",
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires cache.writeback_mode=upload_before_commit")
        );
    }

    /// GATE-001: only the shipped P1 release profiles are admissible, the
    /// retained-trial profile must not claim private cleanup, and the P1
    /// capacity limits must stay coherent.  This admits the retained-trial
    /// profile only; it does not certify the full P1 private-cleanup delivery.
    #[test]
    fn native_release_profile_gate_admits_only_the_shipped_p1_profiles() {
        let unshipped = native_mount_config_from(&NATIVE_P1_CONFIG.replace(
            "release_profile: p1-retained-trial",
            "release_profile: p2-frozen-read",
        ))
        .unwrap_err();
        assert!(
            unshipped
                .to_string()
                .contains("unsupported native_base.release_profile p2-frozen-read"),
            "{unshipped}"
        );

        let cleanup_claimed = native_mount_config_from(
            &NATIVE_P1_CONFIG.replace("    mode: disabled", "    mode: apply"),
        )
        .unwrap_err();
        assert!(
            cleanup_claimed
                .to_string()
                .contains("p1-retained-trial requires native_base.cleanup.mode=disabled"),
            "{cleanup_claimed}"
        );

        let incoherent_limits = native_mount_config_from(&NATIVE_P1_CONFIG.replace(
            "    private_domain_hard_bytes: 17179869184",
            "    private_domain_hard_bytes: 137438953472",
        ))
        .unwrap_err();
        assert!(
            incoherent_limits
                .to_string()
                .contains("native_base.limits are invalid"),
            "{incoherent_limits}"
        );

        native_mount_config_from(NATIVE_P1_CONFIG).unwrap();
    }

    /// GATE-004: durability is an explicit verified contract.  A brand-name
    /// or no-op claim never admits a native volume.
    #[test]
    fn native_durability_profile_must_be_an_explicit_verified_contract() {
        for (from, to) in [
            (
                "write_mode: upload-before-commit",
                "write_mode: commit-before-upload",
            ),
            (
                "remote_verification: exact-readback",
                "remote_verification: trust-the-brand",
            ),
            (
                "require_atomic_create_only: true",
                "require_atomic_create_only: false",
            ),
            (
                "coordinator_profile: test-profile",
                "coordinator_profile: \"  \"",
            ),
        ] {
            let error = native_mount_config_from(&NATIVE_P1_CONFIG.replace(from, to))
                .expect_err(&format!("{from} must be refused"));
            assert!(
                error
                    .to_string()
                    .contains("native_base.durability does not satisfy the PR07 P1 contract"),
                "{from} produced {error}"
            );
        }
    }

    /// RET-021: the retired TTL / published_gc / read-retention-lease options
    /// fail closed instead of being silently ignored.
    #[test]
    fn native_retention_rejects_retired_ttl_gc_and_lease_options() {
        for (from, to) in [
            ("    published_gc: false", "    published_gc: true"),
            (
                "    read_retention_leases: false",
                "    read_retention_leases: true",
            ),
        ] {
            let error = native_mount_config_from(&NATIVE_P1_CONFIG.replace(from, to))
                .expect_err(&format!("{from} must be refused"));
            assert!(
                error
                    .to_string()
                    .contains("native_base.retention violates permanent published retention"),
                "{from} produced {error}"
            );
        }

        let retired = NATIVE_P1_CONFIG.replace(
            "  retention:\n    published: forever",
            "  retention:\n    retention_ttl_seconds: 60\n    published: forever",
        );
        let error = native_mount_config_from(&retired).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("unknown field `retention_ttl_seconds`"),
            "{error}"
        );
    }

    /// CLN-024: purge / force / age-based cleanup rules are not part of this
    /// release, and there is no hidden switch that silently enables them.
    #[test]
    fn native_cleanup_rejects_purge_force_and_age_rules() {
        for mode in ["purge", "force", "by-age"] {
            let block = NATIVE_P1_CONFIG
                .replace(
                    "release_profile: p1-retained-trial",
                    "release_profile: p1-private-cleanup",
                )
                .replace("    mode: disabled", &format!("    mode: {mode}"));
            let error = native_mount_config_from(&block)
                .expect_err(&format!("cleanup mode {mode} must be refused"));
            assert!(
                error
                    .to_string()
                    .contains("native_base.cleanup violates the private-domain cleanup contract"),
                "cleanup mode {mode} produced {error}"
            );
        }

        let hidden = NATIVE_P1_CONFIG.replace(
            "    mode: disabled",
            "    mode: disabled\n    by_age_days: 30",
        );
        let error = native_mount_config_from(&hidden).unwrap_err();
        assert!(
            error.to_string().contains("unknown field `by_age_days`"),
            "{error}"
        );
    }

    #[test]
    fn native_volume_control_versions_and_unknown_fields_fail_closed() {
        let invalid_version =
            NATIVE_P1_CONFIG.replace("native_control_version: 2", "native_control_version: 1");
        let prefix = "mount_point: /mnt/native\nworkspace: 00000000-0000-0000-0000-000000000077\nmeta:\n  backend: redis";
        let path = std::env::temp_dir().join(format!(
            "brewfs-native-invalid-config-{}-{}.yaml",
            std::process::id(),
            uuid::Uuid::now_v7()
        ));
        std::fs::write(&path, format!("{prefix}\n{invalid_version}")).unwrap();
        let error =
            MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap_err();
        let _ = std::fs::remove_file(&path);
        assert!(error.to_string().contains("native_control_version=2"));

        let unknown = NATIVE_P1_CONFIG.replace(
            "  namespace_mode: kv",
            "  namespace_mode: kv\n  published_ttl_days: 30",
        );
        std::fs::write(&path, format!("{prefix}\n{unknown}")).unwrap();
        let error =
            MountConfig::from_sources(empty_mount_args(Some(path.clone()), None)).unwrap_err();
        let _ = std::fs::remove_file(path);
        assert!(
            error
                .to_string()
                .contains("unknown field `published_ttl_days`")
        );
    }
}
