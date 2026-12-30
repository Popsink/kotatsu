//! Object-storage access layer (S3 and GCS).
//!
//! Reads Tansu's native object storage directly via `object_store`. No Kafka
//! client, no broker. Every method is invoked on-demand from an API handler;
//! there are no background tasks or timers here.

mod catalog;
mod cluster;
mod error;
mod footer_cache;
mod footer_pass;
mod groups;
mod keys;
mod model;
mod reader;
mod routing;
#[cfg(test)]
mod scale_bench;
mod segment;
mod segview;
mod topics;

pub use cluster::ClusterSummary;
pub use error::StorageError;
pub use footer_cache::FooterCacheStats;
pub use groups::{ConsumingGroup, GroupDetailView, GroupLag, GroupOffset, GroupSummary, LagMode};
pub use keys::Keys;
pub use model::{decode_batch, BatchHeader, DecodedRecord, OffsetSpec, RecordHeader, Watermark};
pub use topics::{PartitionInfo, TopicDetail, TopicSummary, TreeNode, CONNECTOR_DEPTH};

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use object_store::{
    aws::AmazonS3Builder, gcp::GoogleCloudStorageBuilder, path::Path, ObjectStore, ObjectStoreExt,
};
use serde::de::DeserializeOwned;

use crate::config::{S3Config, StorageProvider};

/// How many independent object-store reads are kept in flight at once —
/// consumer groups for lag (#107), topic rows, prefixes and segment footers
/// (#130), the partitions of a `partition=all` read. Enough to hide S3
/// round-trip latency, not so much that a cluster with thousands of items (or a
/// 200-partition topic) opens thousands of concurrent reads.
pub(crate) const FANOUT: usize = 8;

/// A configured, ready-to-read S3 source bound to a single Tansu cluster.
#[derive(Clone)]
pub struct StorageSource {
    store: Arc<dyn ObjectStore>,
    keys: Keys,
    /// In-memory high-watermark cache, keyed by (topic, partition). The high
    /// watermark is monotonic, so a cached value is always a valid floor for the
    /// next bounded tail scan — no TTL. Shared across clones (and thus requests)
    /// via the `Arc`.
    high_cache: Arc<Mutex<HashMap<(String, i32), i64>>>,
    /// In-memory segment-footer cache, keyed by the segment object's full path.
    /// Segments are immutable and create-only, so a decoded footer never changes
    /// — no TTL. New/compacted segments are discovered by re-listing the prefix
    /// (see [`Self::segment_listings`]); this only spares re-reading a footer
    /// already seen. Bounded in bytes, least recently used first out (DEV-664).
    /// Shared across clones via the `Arc`.
    segment_footers: Arc<footer_cache::FooterCache>,
    /// Cached topic catalog (name index + per-row summaries) for the list/search
    /// views, short-TTL and lazily warmed (#84). `None` until first filled.
    topic_catalog: Arc<Mutex<Option<catalog::Catalog<TopicSummary>>>>,
    /// Cached consumer-group catalog, same scheme as [`Self::topic_catalog`].
    group_catalog: Arc<Mutex<Option<catalog::Catalog<GroupSummary>>>>,
    /// Memoized topic routes (`topic-routing/{topic}.json`, #92) — the routed
    /// prefix and the sub-stream identity (#118) — keyed by topic name. The pin
    /// is decided at topic creation and immutable for the topic's lifetime, so —
    /// like a segment footer — a resolved value never goes stale and needs no
    /// TTL. Shared across clones via the `Arc`.
    topic_routes: Arc<Mutex<HashMap<String, routing::TopicRoute>>>,
    /// The consumer-group layout the cluster declares (`schema/groups.json`),
    /// with when it was read. The decomposed layout is permanent once claimed,
    /// so it never expires; the legacy answer is re-probed, because the broker
    /// can be upgraded under a running Kotatsu.
    group_layout: Arc<Mutex<Option<(groups::GroupLayout, std::time::Instant)>>>,
    /// The latest assignment read per group, keyed by group name and stamped
    /// with its generation. An assignment object is create-only and immutable,
    /// so a hit for the current generation never goes stale; a new generation
    /// replaces the entry, which keeps this to one entry per group.
    group_assignments: Arc<Mutex<HashMap<String, groups::CachedAssignment>>>,
    /// Short-TTL listings of each routed prefix's segment sequences
    /// (Popsink/data-plane#6096), keyed by prefix. One slot per prefix; its
    /// async lock makes the listing single-flight, so concurrent reads of the
    /// topics of one connector share one LIST. Footers stay in
    /// [`Self::segment_footers`]. Shared across clones via the `Arc`.
    segment_listings: segview::SegmentListings,
    /// The cold footer passes running now, one per prefix
    /// (Popsink/data-plane#7702). Shared across clones.
    footer_passes: footer_pass::FooterPasses,
    /// How long a prefix listing is served from [`Self::segment_listings`].
    listing_ttl: std::time::Duration,
    /// How often a prefix is listed again in full, in the background.
    full_listing_interval: std::time::Duration,
}

impl StorageSource {
    /// Builds the source from config. Does not touch the network — connectivity
    /// is verified lazily via [`StorageSource::check`].
    ///
    /// **S3 credentials**: when explicit static keys are configured they win;
    /// otherwise `object_store` resolves them from the ambient AWS chain —
    /// environment, web identity (IRSA), ECS/EKS Pod Identity container
    /// credentials, then the EC2/ECS instance role (IMDS).
    ///
    /// **GCS credentials**: `object_store` reads `GOOGLE_SERVICE_ACCOUNT` (JSON
    /// key content), `GOOGLE_SERVICE_ACCOUNT_PATH`, or
    /// `GOOGLE_APPLICATION_CREDENTIALS` from the environment; on GKE, Workload
    /// Identity is picked up automatically.
    pub fn from_config(cfg: &S3Config) -> anyhow::Result<Self> {
        let store: Arc<dyn ObjectStore> = match cfg.provider {
            StorageProvider::Gcs => Arc::new(
                GoogleCloudStorageBuilder::from_env()
                    .with_bucket_name(&cfg.bucket)
                    .build()?,
            ),
            StorageProvider::S3 => {
                let mut builder = AmazonS3Builder::from_env()
                    .with_bucket_name(&cfg.bucket)
                    .with_region(&cfg.region)
                    .with_virtual_hosted_style_request(!cfg.force_path_style);

                if let Some(endpoint) = &cfg.endpoint {
                    builder = builder.with_endpoint(endpoint);
                }
                if cfg.allow_http {
                    builder = builder.with_allow_http(true);
                }

                // Explicit static keys take precedence over the ambient
                // credential chain. Set both together so a partial config
                // never shadows it.
                if let (Some(key), Some(secret)) = (&cfg.access_key, &cfg.secret_key) {
                    builder = builder
                        .with_access_key_id(key)
                        .with_secret_access_key(secret);
                    if let Some(token) = &cfg.session_token {
                        builder = builder.with_token(token);
                    }
                }

                Arc::new(builder.build()?)
            }
        };

        Ok(Self {
            store,
            keys: Keys::new(&cfg.cluster),
            high_cache: Arc::new(Mutex::new(HashMap::new())),
            segment_footers: Arc::new(footer_cache::FooterCache::from_env()),
            topic_catalog: Arc::new(Mutex::new(None)),
            group_catalog: Arc::new(Mutex::new(None)),
            topic_routes: Arc::new(Mutex::new(HashMap::new())),
            group_layout: Arc::new(Mutex::new(None)),
            group_assignments: Arc::new(Mutex::new(HashMap::new())),
            segment_listings: Default::default(),
            footer_passes: Default::default(),
            listing_ttl: segview::LISTING_TTL,
            full_listing_interval: segview::FULL_LISTING_INTERVAL,
        })
    }

    /// The segment-footer cache's current size and bound (DEV-664).
    pub fn footer_cache_stats(&self) -> FooterCacheStats {
        self.segment_footers.stats()
    }

    pub fn keys(&self) -> &Keys {
        &self.keys
    }

    /// Builds a source over an arbitrary (e.g. in-memory) store for tests.
    #[cfg(test)]
    pub(crate) fn with_store(store: Arc<dyn ObjectStore>, cluster: &str) -> Self {
        Self {
            store,
            keys: Keys::new(cluster),
            high_cache: Arc::new(Mutex::new(HashMap::new())),
            segment_footers: Arc::new(footer_cache::FooterCache::new(
                footer_cache::DEFAULT_CAPACITY_BYTES,
            )),
            topic_catalog: Arc::new(Mutex::new(None)),
            group_catalog: Arc::new(Mutex::new(None)),
            topic_routes: Arc::new(Mutex::new(HashMap::new())),
            group_layout: Arc::new(Mutex::new(None)),
            group_assignments: Arc::new(Mutex::new(HashMap::new())),
            segment_listings: Default::default(),
            footer_passes: Default::default(),
            listing_ttl: segview::LISTING_TTL,
            full_listing_interval: segview::FULL_LISTING_INTERVAL,
        }
    }

    /// Overrides the footer cache's bound, in bytes.
    #[cfg(test)]
    pub(crate) fn with_footer_cache_bytes(mut self, bytes: usize) -> Self {
        self.segment_footers = Arc::new(footer_cache::FooterCache::new(bytes));
        self
    }

    /// Overrides the prefix-listing TTL; zero lists on every read, as before
    /// the cache existed.
    #[cfg(test)]
    pub(crate) fn with_listing_ttl(mut self, ttl: std::time::Duration) -> Self {
        self.listing_ttl = ttl;
        self
    }

    /// Overrides how often a prefix is listed again in full.
    #[cfg(test)]
    pub(crate) fn with_full_listing_interval(mut self, interval: std::time::Duration) -> Self {
        self.full_listing_interval = interval;
        self
    }

    /// The underlying object store, for modules that need raw reads (#9).
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Verifies the source is reachable and the configured cluster exists.
    ///
    /// Probes `meta.json`; if absent, falls back to listing the cluster prefix
    /// so we can tell "bucket reachable, cluster missing" from "unreachable".
    pub async fn check(&self) -> Result<(), StorageError> {
        let meta = self.keys.meta();
        match self.store.head(&meta).await {
            Ok(_) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => {
                let prefix = Path::from(format!("clusters/{}", self.keys.cluster()));
                match self.store.list(Some(&prefix)).next().await {
                    Some(Ok(_)) => Ok(()),
                    Some(Err(e)) => Err(StorageError::Unreachable(e.to_string())),
                    None => Err(StorageError::ClusterNotFound(
                        self.keys.cluster().to_string(),
                    )),
                }
            }
            Err(e) => Err(StorageError::Unreachable(e.to_string())),
        }
    }

    /// Fetches and deserializes a JSON object (meta.json, watermark.json, …).
    pub async fn get_json<T: DeserializeOwned>(&self, path: &Path) -> Result<T, StorageError> {
        let result = self
            .store
            .get(path)
            .await
            .map_err(|e| StorageError::from_object(e, path))?;
        let bytes = result
            .bytes()
            .await
            .map_err(|e| StorageError::from_object(e, path))?;
        serde_json::from_slice(&bytes).map_err(|source| StorageError::Parse {
            path: path.clone(),
            source,
        })
    }
}
