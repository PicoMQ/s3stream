//! s3stream: streams stored in shards on object storage.
//!
//! A host splits its streams over shards and decides which node serves each
//! shard. It keeps one thing durable for the engine, each shard's list of
//! objects, behind [`Manifest`]. Everything else about a stream is read from
//! the objects themselves.

pub mod config;

use std::sync::Arc;
use std::time::Duration;

use s3stream_core::cache::block_cache::S3BlockCache;
use s3stream_core::cache::blockcache::StreamReaders;
use s3stream_core::failover::WalRecover;
use s3stream_core::shard::{CompactConfig, Compactor, Readers, Shards, Unlimited, sweep};
pub use s3stream_core::storage::path::{Adaptive, Always, WritePath, WritePolicy};
use s3stream_core::storage::s3_storage::{LogStorageFailureHandler, S3Storage, S3StorageConfig};
use s3stream_core::stream_client::S3StreamClient;
use s3stream_core::throttle::build_network_limiters;
use s3stream_core::{Storage, ThrottledObjectStorage};
use s3stream_object::{ObjectStorage, RetryingObjectStorage};
use s3stream_wal::WriteAheadLog;

pub use config::{Config, NetworkBandwidthMode};

pub use s3stream_codec::StreamRecordBatch;
pub use s3stream_core::api::{
    AppendResult, Budget, FetchResult, Memory, PendingAppend, RecordBatch, Stream, Utilization,
};
pub use s3stream_core::context::{AppendContext, FetchContext};
/// Metric names/labels (`kafka_stream_*`) and recording helpers. Hosts install a
/// [`metrics`](https://docs.rs/metrics) recorder to export them.
pub use s3stream_core::metrics;
pub use s3stream_core::shard::{
    Change, Extent, Manifest, MemoryManifest, Object, Retention, RetentionPolicy, ShardChange,
    ShardContents, ShardEpoch, Trim, apply,
};
pub use s3stream_core::stream_client::OPEN_STREAM_BYTES;
pub use s3stream_core::{
    DefaultFailoverFactory, Failover, FailoverFactory, FailoverRequest, FailoverResponse,
    StorageFailureHandler, StreamClient, StreamError as Error,
};
pub use s3stream_object::ObjectStorage as ObjectStorageTrait;
pub use s3stream_object::{IdUri, MemoryObjectStorage, ObjectAttributes, ObjectStoreAdapter};
pub use s3stream_object::{ObjectError, ObjectPath, gen_object_key};
pub use s3stream_wal::object::{ObjectReservationService, ObjectWalConfig, ObjectWalService};
pub use s3stream_wal::{
    OpenMode, ReservationService, WalError, WriteAheadLog as WriteAheadLogTrait,
};

/// A wired, started engine: storage pipeline, stream client and failover.
pub struct S3StreamEngine {
    stream_client: Arc<S3StreamClient>,
    storage: Arc<S3Storage>,
    failover: Arc<Failover>,
    shards: Arc<Shards>,
    readers: Arc<Readers>,
    block_cache: Arc<StreamReaders>,
    compactor: Arc<Compactor>,
    object_storage: Arc<dyn ObjectStorage>,
    compaction: Option<tokio::task::JoinHandle<()>>,
}

impl S3StreamEngine {
    pub fn stream_client(&self) -> Arc<dyn StreamClient> {
        Arc::clone(&self.stream_client) as Arc<dyn StreamClient>
    }

    /// Replays a dead node's WAL into the shards adopted from it. The host
    /// adopts those shards here first.
    pub async fn failover(&self, request: FailoverRequest) -> Result<FailoverResponse, Error> {
        self.failover.failover(request).await
    }

    /// Tells the engine how busy the node is. Work that can wait is done
    /// only while the node is under half utilized.
    pub fn set_utilization(&self, utilization: Utilization) {
        self.compactor.set_utilization(utilization);
    }

    /// How busy the host last said the node is.
    pub fn utilization(&self) -> Utilization {
        self.compactor.utilization()
    }

    /// Compacts every served shard once, now. Returns how many rewrites it
    /// made.
    pub async fn compact(&self) -> usize {
        self.compactor.run(&self.shards, now_ms()).await
    }

    /// Deletes the files of up to `limit` objects that were dropped from
    /// their shard at or before `before_ms`. The host runs this on one node
    /// and chooses how long a dropped object waits.
    pub async fn sweep(&self, before_ms: i64, limit: usize) -> Result<usize, Error> {
        let manifest = self.shards.manifest();
        sweep(manifest.as_ref(), &*self.object_storage, before_ms, limit).await
    }

    /// What the engine holds in memory right now, by holder.
    pub fn memory(&self) -> Memory {
        Memory {
            log_cache: self.storage.log_cache_budget(),
            block_cache: self.block_cache.budget(),
            index_cache: self.readers.budget(),
            wal: self.storage.wal_budget(),
            wal_uploads: self.storage.wal_uploads(),
            open_streams: self.stream_client.open_streams(),
            open_stream_count: self.stream_client.open_stream_count(),
        }
    }

    /// Uploads what is buffered, then stops the storage pipeline and WAL.
    pub async fn shutdown(&self) {
        if let Some(compaction) = &self.compaction {
            compaction.abort();
        }
        self.stream_client.shutdown().await;
        self.storage.shutdown().await;
    }
}

fn now_ms() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Builder wiring the engine from config and the host's manifest: object
/// storage from bucket URIs, the object WAL from `wal_config`, then storage,
/// block cache and the stream client.
pub struct S3StreamBuilder {
    config: Config,
    object_storage: Option<Arc<dyn ObjectStorage>>,
    wal: Option<Arc<dyn WriteAheadLog>>,
    manifest: Option<Arc<dyn Manifest>>,
    policy: Option<Arc<dyn RetentionPolicy>>,
    write_policy: Option<Arc<dyn WritePolicy>>,
    failure_handler: Option<Arc<dyn StorageFailureHandler>>,
    failover_factory: Option<Arc<dyn FailoverFactory>>,
}

impl S3StreamBuilder {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            object_storage: None,
            wal: None,
            manifest: None,
            policy: None,
            write_policy: None,
            failure_handler: None,
            failover_factory: None,
        }
    }

    /// Override the data object storage (default: built from `config.data_buckets`).
    pub fn object_storage(mut self, storage: Arc<dyn ObjectStorage>) -> Self {
        self.object_storage = Some(storage);
        self
    }

    /// Override the WAL (default: object WAL built from `config.wal_config`).
    pub fn write_ahead_log(mut self, wal: Arc<dyn WriteAheadLog>) -> Self {
        self.wal = Some(wal);
        self
    }

    pub fn manifest(mut self, manifest: Arc<dyn Manifest>) -> Self {
        self.manifest = Some(manifest);
        self
    }

    /// What compaction keeps (default: everything, forever).
    pub fn policy(mut self, policy: Arc<dyn RetentionPolicy>) -> Self {
        self.policy = Some(policy);
        self
    }

    /// How each shard's appends are made durable (default: always the WAL).
    pub fn write_policy(mut self, policy: Arc<dyn WritePolicy>) -> Self {
        self.write_policy = Some(policy);
        self
    }

    /// Override the storage-failure handler (default: log only). Hosts that
    /// want self-eviction should pass a chain ending in Halt. Halt must not
    /// be wired in tests.
    pub fn storage_failure_handler(mut self, handler: Arc<dyn StorageFailureHandler>) -> Self {
        self.failure_handler = Some(handler);
        self
    }

    /// Override the failover factory (default: `DefaultFailoverFactory`
    /// building the dead node's WAL from the request URI).
    pub fn failover_factory(mut self, factory: Arc<dyn FailoverFactory>) -> Self {
        self.failover_factory = Some(factory);
        self
    }

    /// Wires everything and opens the WAL. The host then adopts this node's
    /// shards and calls `recover` on the stream client before serving.
    pub async fn build(self) -> Result<S3StreamEngine, Error> {
        let config = self.config;
        config.validate()?;
        let manifest = self
            .manifest
            .ok_or_else(|| Error::Unexpected("manifest is required".into()))?;

        // Zero rate disables throttling.
        let limiters = if config.network_baseline_bandwidth > 0 {
            let (inbound, outbound) = build_network_limiters(
                config.network_bandwidth_mode,
                config.network_baseline_bandwidth,
                config.refill_period_ms,
            )?;
            Some((inbound, outbound))
        } else {
            None
        };
        // The same limiters go into every object storage built here. Retry
        // wraps outermost so each retry attempt debits bandwidth.
        let resilient = |storage: Arc<dyn ObjectStorage>| -> Arc<dyn ObjectStorage> {
            let storage: Arc<dyn ObjectStorage> = match &limiters {
                Some((inbound, outbound)) => Arc::new(ThrottledObjectStorage::new(
                    storage,
                    Some(Arc::clone(inbound)),
                    Some(Arc::clone(outbound)),
                )),
                None => storage,
            };
            Arc::new(RetryingObjectStorage::new(storage))
        };

        // Data object storage: explicit override, else the first data bucket URI.
        let object_storage: Arc<dyn ObjectStorage> = resilient(match self.object_storage {
            Some(storage) => storage,
            None => {
                let uri = config
                    .data_buckets
                    .first()
                    .ok_or_else(|| Error::Unexpected("config.data_buckets is empty".into()))?;
                Arc::new(ObjectStoreAdapter::from_bucket_uri(uri)?)
            }
        });

        // WAL: explicit override, else an object WAL on the wal_config bucket.
        // An overridden WAL owns its storage. Only the WAL built here gets the
        // retry and throttle wrappers.
        let wal: Arc<dyn WriteAheadLog> = match self.wal {
            Some(wal) => wal,
            None => {
                let mut wal_config = ObjectWalConfig::from_uri_or_defaults(&config.wal_config)
                    .map_err(Error::from)?;
                wal_config.cluster_id = config.cluster_id.clone();
                wal_config.node_id = config.node_id;
                wal_config.epoch = config.node_epoch;
                let wal_storage: Arc<dyn ObjectStorage> = resilient(Arc::new(
                    ObjectStoreAdapter::from_bucket_uri(&config.wal_config)?,
                ));
                Arc::new(ObjectWalService::new(wal_storage, wal_config))
            }
        };

        let index_cache_size = usize::try_from(config.index_cache_size).unwrap_or(usize::MAX);
        let readers = Arc::new(Readers::new(Arc::clone(&object_storage), index_cache_size));
        let shards = Arc::new(Shards::new(manifest, Arc::clone(&readers)));
        let block_cache = StreamReaders::new(config.block_cache_size, 4);

        let storage_config = S3StorageConfig {
            wal_cache_size: config.wal_cache_size,
            wal_upload_threshold: config.wal_upload_threshold,
            wal_upload_interval_ms: config.wal_upload_interval_ms,
            flush_interval_ms: config.flush_interval_ms,
            object_block_size: config.object_block_size,
            object_part_size: config.object_part_size,
        };
        let storage = Arc::new(S3Storage::new(
            storage_config.clone(),
            Arc::clone(&wal),
            Arc::clone(&block_cache) as Arc<dyn S3BlockCache>,
            Arc::clone(&object_storage),
            Arc::clone(&shards),
            self.failure_handler
                .unwrap_or_else(|| Arc::new(LogStorageFailureHandler)),
            self.write_policy
                .unwrap_or_else(|| Arc::new(Always(WritePath::Wal))),
        ));
        storage.startup().await?;

        let stream_client = Arc::new(S3StreamClient::new(
            Arc::clone(&storage) as Arc<dyn Storage>,
            Arc::clone(&shards),
            config.max_open_streams,
        ));

        let failover_factory: Arc<dyn FailoverFactory> = match self.failover_factory {
            Some(factory) => factory,
            None => Arc::new(DefaultFailoverFactory::new(config.cluster_id.clone())),
        };
        let recover: WalRecover = {
            let object_storage = Arc::clone(&object_storage);
            let shards = Arc::clone(&shards);
            Arc::new(move |wal| {
                let storage_config = storage_config.clone();
                let object_storage = Arc::clone(&object_storage);
                let shards = Arc::clone(&shards);
                Box::pin(async move {
                    S3Storage::recover(&storage_config, &*wal, &object_storage, &shards).await
                })
            })
        };
        let failover = Arc::new(Failover::new(failover_factory, recover));

        let compactor = Arc::new(Compactor::new(
            Arc::clone(&object_storage),
            self.policy.unwrap_or_else(|| Arc::new(Unlimited)),
            CompactConfig {
                object_block_size: config.object_block_size,
                object_part_size: config.object_part_size,
                ..CompactConfig::default()
            },
        ));
        let compaction = (config.compaction_interval_ms > 0).then(|| {
            let compactor = Arc::clone(&compactor);
            let shards = Arc::clone(&shards);
            let interval = Duration::from_millis(config.compaction_interval_ms);
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    compactor.run(&shards, now_ms()).await;
                }
            })
        });

        Ok(S3StreamEngine {
            stream_client,
            storage,
            failover,
            shards,
            readers,
            block_cache,
            compactor,
            object_storage,
            compaction,
        })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const CLUSTER: &str = "facade-test";
    const WAL_URI: &str = "0@mem://wal";
    const SHARD: u64 = 3;
    const STREAM: u64 = 42;

    struct Cluster {
        manifest: Arc<MemoryManifest>,
        storage: Arc<dyn ObjectStorage>,
        reservation: Arc<ObjectReservationService>,
    }

    impl Cluster {
        fn new() -> Self {
            let storage: Arc<dyn ObjectStorage> = Arc::new(MemoryObjectStorage::new(0));
            Self {
                manifest: Arc::new(MemoryManifest::new()),
                reservation: Arc::new(ObjectReservationService::new(
                    Arc::clone(&storage),
                    CLUSTER.into(),
                    0,
                )),
                storage,
            }
        }

        async fn node(&self, node_id: u32, node_epoch: u64) -> S3StreamEngine {
            let manifest = self.manifest.clone();
            let handler = Arc::new(LogStorageFailureHandler);
            self.engine(node_id, node_epoch, Config::default(), manifest, handler)
                .await
        }

        async fn engine(
            &self,
            node_id: u32,
            node_epoch: u64,
            config: Config,
            manifest: Arc<dyn Manifest>,
            handler: Arc<dyn StorageFailureHandler>,
        ) -> S3StreamEngine {
            self.reservation
                .acquire(node_id, node_epoch, false)
                .await
                .unwrap();
            let mut wal_config = ObjectWalConfig::from_uri(WAL_URI).unwrap();
            wal_config.cluster_id = CLUSTER.into();
            wal_config.node_id = node_id;
            wal_config.epoch = node_epoch;
            wal_config.batch_interval = Duration::from_millis(5);
            wal_config.reservation_service =
                Arc::clone(&self.reservation) as Arc<dyn ReservationService>;
            let wal = Arc::new(ObjectWalService::new(Arc::clone(&self.storage), wal_config));

            S3StreamBuilder::new(config)
                .object_storage(Arc::clone(&self.storage))
                .write_ahead_log(wal)
                .manifest(manifest)
                .storage_failure_handler(handler)
                .failover_factory(Arc::new(DefaultFailoverFactory::with_storage(
                    CLUSTER,
                    Arc::clone(&self.storage),
                )))
                .build()
                .await
                .unwrap()
        }
    }

    fn batch(byte: u8) -> RecordBatch {
        RecordBatch::new(1, 0, Bytes::from(vec![byte; 128]))
    }

    async fn append(stream: &Arc<dyn Stream>, count: u8) {
        for _ in 0..count {
            let byte = u8::try_from(stream.next_offset()).unwrap();
            stream
                .append(AppendContext::default(), batch(byte))
                .await
                .unwrap();
        }
    }

    async fn check(stream: &Arc<dyn Stream>, end: u64) {
        assert_eq!(stream.next_offset(), end);
        assert_eq!(stream.confirm_offset(), end);
        let fetched = stream
            .fetch(FetchContext::default(), 0, end, usize::MAX)
            .await
            .unwrap();
        let offsets: Vec<u64> = fetched.records.iter().map(|r| r.base_offset).collect();
        assert_eq!(offsets, (0..end).collect::<Vec<_>>());
        for record in &fetched.records {
            let byte = u8::try_from(record.base_offset).unwrap();
            assert_eq!(record.payload, Bytes::from(vec![byte; 128]));
        }
    }

    #[tokio::test]
    async fn memory_reports_each_holder_against_its_limit() {
        let cluster = Cluster::new();
        let engine = cluster.node(1, 1).await;
        let config = Config::default();
        let idle = engine.memory();
        assert_eq!(idle.log_cache.used, 0);
        assert_eq!(idle.log_cache.limit, config.wal_cache_size);
        assert_eq!(idle.block_cache.limit, config.block_cache_size);
        assert_eq!(idle.index_cache.limit, config.index_cache_size);
        assert_eq!(
            idle.open_streams.limit,
            config.max_open_streams as u64 * OPEN_STREAM_BYTES
        );
        assert!(idle.wal.limit > 0);

        let client = engine.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        client.recover().await.unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 3).await;

        let held = engine.memory();
        assert!(held.log_cache.used >= 3 * 128);
        assert_eq!(held.open_streams.used, OPEN_STREAM_BYTES);
        assert_eq!(held.open_stream_count, 1);
        assert_eq!(
            held.wal.used, 0,
            "nothing waits once the appends are durable"
        );
        assert_eq!(held.wal_uploads, 0);
    }

    #[tokio::test]
    async fn a_stream_is_written_and_read_back() {
        let cluster = Cluster::new();
        let engine = cluster.node(1, 1).await;
        let client = engine.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        client.recover().await.unwrap();

        let stream = client.stream(SHARD, STREAM).await.unwrap();
        assert_eq!(stream.start_offset().await.unwrap(), 0);
        append(&stream, 10).await;
        check(&stream, 10).await;

        let again = client.stream(SHARD, STREAM).await.unwrap();
        assert!(Arc::ptr_eq(&again, &stream));
        assert!(matches!(
            client.stream(SHARD + 1, STREAM + 1).await,
            Err(Error::NotServed { .. })
        ));
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD + 1,
                epoch: cluster.manifest.assign(SHARD + 1),
            }])
            .await
            .unwrap();
        assert!(matches!(
            client.stream(SHARD + 1, STREAM).await,
            Err(Error::Unexpected(_))
        ));
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn a_released_shard_is_served_whole_by_the_next_node() {
        let cluster = Cluster::new();
        let first = cluster.node(1, 1).await;
        let client = first.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 10).await;

        client.release(&[SHARD]).await.unwrap();
        assert!(matches!(
            stream.append(AppendContext::default(), batch(0)).await,
            Err(Error::Closed { .. })
        ));
        assert!(matches!(
            client.stream(SHARD, STREAM).await,
            Err(Error::NotServed { .. })
        ));

        let second = cluster.node(2, 1).await;
        let client = second.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        check(&stream, 10).await;
        append(&stream, 5).await;
        check(&stream, 15).await;

        first.shutdown().await;
        second.shutdown().await;
    }

    #[tokio::test]
    async fn compaction_merges_uploads_and_reads_stay_whole() {
        let cluster = Cluster::new();
        let engine = cluster.node(1, 1).await;
        let client = engine.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        for _ in 0..4 {
            let stream = client.stream(SHARD, STREAM).await.unwrap();
            append(&stream, 5).await;
            client.release(&[SHARD]).await.unwrap();
            client
                .adopt(&[ShardEpoch {
                    shard_id: SHARD,
                    epoch: cluster.manifest.assign(SHARD),
                }])
                .await
                .unwrap();
        }
        assert_eq!(
            cluster
                .manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            4
        );

        assert_eq!(engine.compact().await, 1);
        assert_eq!(
            cluster
                .manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .len(),
            1
        );
        assert_eq!(engine.sweep(i64::MAX, 100).await.unwrap(), 4);

        let stream = client.stream(SHARD, STREAM).await.unwrap();
        check(&stream, 20).await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn a_trim_outlives_the_node_and_compaction_reclaims_it() {
        let cluster = Cluster::new();
        let first = cluster.node(1, 1).await;
        let client = first.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 10).await;
        assert_eq!(stream.trim(6).await.unwrap(), 6);
        client.release(&[SHARD]).await.unwrap();

        let second = cluster.node(2, 1).await;
        let client = second.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        assert_eq!(stream.start_offset().await.unwrap(), 6);
        assert_eq!(stream.next_offset(), 10);
        assert!(matches!(
            stream
                .fetch(FetchContext::default(), 0, 10, usize::MAX)
                .await,
            Err(Error::OffsetOutOfRange { valid_start: 6, .. })
        ));
        let fetched = stream
            .fetch(FetchContext::default(), 6, 10, usize::MAX)
            .await
            .unwrap();
        assert_eq!(fetched.records[0].base_offset, 6);

        assert_eq!(stream.trim(10).await.unwrap(), 10);
        second.compact().await;
        assert_eq!(stream.start_offset().await.unwrap(), 10);
        append(&stream, 1).await;
        assert_eq!(stream.next_offset(), 11);

        first.shutdown().await;
        second.shutdown().await;
    }

    #[tokio::test]
    async fn a_restarted_node_replays_its_own_wal() {
        let cluster = Cluster::new();
        let before = cluster.node(1, 1).await;
        let client = before.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        append(&stream, 10).await;

        // The node stops without uploading anything. Its records are in the
        // WAL only.
        let after = cluster.node(1, 2).await;
        let client = after.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        client.recover().await.unwrap();

        let stream = client.stream(SHARD, STREAM).await.unwrap();
        check(&stream, 10).await;
        after.shutdown().await;
    }

    #[tokio::test]
    async fn a_dead_nodes_acked_records_are_served_by_the_node_that_takes_over() {
        let cluster = Cluster::new();
        let dead = cluster.node(7, 1).await;
        let client = dead.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let zombie = client.stream(SHARD, STREAM).await.unwrap();
        append(&zombie, 10).await;

        let alive = cluster.node(8, 1).await;
        let client = alive.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        alive
            .failover(FailoverRequest {
                node_id: 7,
                node_epoch: 1,
                wal_config: WAL_URI.into(),
            })
            .await
            .unwrap();

        let stream = client.stream(SHARD, STREAM).await.unwrap();
        check(&stream, 10).await;

        // The dead node comes back to life. Nothing it writes is
        // acknowledged, and what the new owner writes is untouched.
        assert!(
            zombie
                .append(AppendContext::default(), batch(0))
                .await
                .is_err()
        );
        append(&stream, 5).await;
        check(&stream, 15).await;
        alive.shutdown().await;
    }
    /// A manifest that refuses to lease object ids a number of times.
    struct FailingManifest {
        manifest: Arc<MemoryManifest>,
        refusals: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Manifest for FailingManifest {
        async fn load(&self, shard_ids: &[u64]) -> Result<Vec<ShardContents>, Error> {
            self.manifest.load(shard_ids).await
        }

        async fn prepare(&self, count: u64, ttl_ms: u64) -> Result<u64, Error> {
            use std::sync::atomic::Ordering::SeqCst;
            let refuse = |left: usize| left.checked_sub(1);
            if self.refusals.fetch_update(SeqCst, SeqCst, refuse).is_ok() {
                return Err(Error::Unexpected("prepare refused".into()));
            }
            self.manifest.prepare(count, ttl_ms).await
        }

        async fn commit(&self, changes: Vec<ShardChange>) -> Result<Vec<Result<(), Error>>, Error> {
            self.manifest.commit(changes).await
        }

        async fn removed(&self, before_ms: i64, limit: usize) -> Result<Vec<u64>, Error> {
            self.manifest.removed(before_ms, limit).await
        }

        async fn delete(&self, object_ids: &[u64]) -> Result<(), Error> {
            self.manifest.delete(object_ids).await
        }
    }

    #[derive(Default)]
    struct RecordingHandler(std::sync::Mutex<Vec<String>>);

    #[async_trait::async_trait]
    impl StorageFailureHandler for RecordingHandler {
        async fn handle(&self, error: &Error) {
            if let Error::UploadsStopped { reason } = error {
                self.0.lock().unwrap().push(reason.clone());
            }
        }
    }

    #[tokio::test]
    async fn an_upload_that_fails_stops_every_later_one_and_loses_nothing() {
        let cluster = Cluster::new();
        let manifest = Arc::new(FailingManifest {
            manifest: cluster.manifest.clone(),
            refusals: 1.into(),
        });
        let stalls = Arc::new(RecordingHandler::default());
        let config = Config {
            wal_upload_interval_ms: 20,
            ..Config::default()
        };
        let engine = cluster.engine(1, 1, config, manifest, stalls.clone()).await;
        let client = engine.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();

        append(&stream, 5).await;
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while stalls.0.lock().unwrap().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "uploads never stopped"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        // Nothing more is taken once uploads have stopped: it could only
        // ever be replayed from the WAL.
        let refused = stream.append(AppendContext::default(), batch(5)).await;
        assert!(matches!(refused, Err(Error::UploadsStopped { .. })));
        assert!(
            cluster
                .manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
        assert_eq!(stalls.0.lock().unwrap().len(), 1);
        assert!(matches!(
            client.release(&[SHARD]).await,
            Err(Error::UploadsStopped { .. })
        ));

        let after = cluster.node(1, 2).await;
        let client = after.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        client.recover().await.unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();
        check(&stream, 5).await;
        after.shutdown().await;
    }

    #[tokio::test]
    async fn a_shard_adopted_again_gets_new_stream_handles() {
        let cluster = Cluster::new();
        let engine = cluster.node(1, 1).await;
        let client = engine.stream_client();
        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let earlier = client.stream(SHARD, STREAM).await.unwrap();
        append(&earlier, 3).await;

        client
            .adopt(&[ShardEpoch {
                shard_id: SHARD,
                epoch: cluster.manifest.assign(SHARD),
            }])
            .await
            .unwrap();
        let stream = client.stream(SHARD, STREAM).await.unwrap();

        assert!(matches!(
            earlier.append(AppendContext::default(), batch(0)).await,
            Err(Error::Closed { .. })
        ));
        append(&stream, 2).await;
        check(&stream, 5).await;
        client.release(&[SHARD]).await.unwrap();
        assert!(
            !cluster
                .manifest
                .load(&[SHARD])
                .await
                .unwrap()
                .remove(0)
                .objects
                .is_empty()
        );
        engine.shutdown().await;
    }
}
